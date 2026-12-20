//! `AdaptiveRing` - shape-morphing ring with a pinned-handle layer.
//!
//! Single typed ring primitive that morphs its protocol shape at
//! runtime based on observed peer counts, plus a pinned-handle
//! layer that drops to near-native primitive speed once the
//! shape stabilizes.
//!
//! # Two execution paths
//!
//! - [`AdaptiveRing::try_send`] / [`AdaptiveRing::try_recv`] do
//!   the full atomic dispatch: one Acquire load on the shape tag,
//!   one branch to the matching backend, then the backend's native
//!   op. Cost ~3-5 ns above the underlying primitive. Used when
//!   the shape is uncertain or the caller does not want to manage
//!   a pin lifetime.
//! - [`AdaptiveRing::pin_current_shape`] returns a
//!   [`PinnedRing<'_>`] handle that exposes the current backend
//!   directly. Hot-loop cost matches the underlying primitive
//!   ([`SpscRingCore`], [`SharedRingMpsc`](crate::SharedRingMpsc),
//!   [`SharedRingMpmc`](crate::SharedRingMpmc), or [`SharedRing`])
//!   plus one Acquire load when the caller calls
//!   [`PinnedRing::is_still_valid`].
//!
//! # Morph trigger
//!
//! Automatic by default: every [`AdaptiveRing::register_producer`] /
//! [`AdaptiveRing::register_consumer`] / unregister re-morphs the
//! shape to the live peer counts (read from the shared peer
//! directory, so registrations in other processes propagate through
//! the topology epoch the hot paths poll), and registration past
//! the construction sizing grows the per-producer backings on
//! demand. An explicit [`AdaptiveRing::morph_to`] (or
//! [`AdaptiveRing::pin_shape`]) is the user override that pins the
//! shape; a declared [`AdaptiveRing::with_contract`] ceiling is the
//! only thing that makes registration fallible. Every morph bumps a
//! generation counter that invalidates outstanding pins; pin
//! holders see [`PinnedRing::is_still_valid`] return `false` and
//! re-acquire through the adaptive layer.

use std::cell::Cell;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use subetha_core::SwapCell;

use crate::cross_process_waker::CrossProcessWaker;
use crate::frame_ring::{FrameClass, LayoutHint};
use crate::frame_region::FrameRegion;
use crate::move_watch::MoveWatch;
use crate::peer_directory::{PeerDirectory, CONSUMER_SLOT_CEILING};

use crate::ordering::{
    default_stamp_kind, ordering_region_size, stamp_now, OrderingMode,
    OrderingRegion, StampKind, STAMPED_PAYLOAD_BYTES, STAMP_BYTES,
};
use crate::qos_policy::Ordering as QosOrdering;
use crate::shared_ring::{RingError, SharedRing, PAYLOAD_BYTES};
use crate::spsc_ring::{SpscRingCore, SPSC_PAYLOAD_BYTES};

/// The four ring shapes this primitive can host. Stored in the
/// shape tag as the discriminant `u8`.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingShape {
    /// 1 producer + 1 consumer, Lamport SPSC core. Cheapest shape.
    Spsc = 0,
    /// N producers + 1 consumer, composed N Lamport SPSC rings.
    Mpsc = 1,
    /// N producers + M consumers, composed N x M Lamport grid.
    Mpmc = 2,
    /// Vyukov MPMC override; preserves global FIFO across producers.
    Vyukov = 3,
}

impl RingShape {
    fn from_u8(tag: u8) -> Self {
        match tag {
            0 => Self::Spsc,
            1 => Self::Mpsc,
            2 => Self::Mpmc,
            3 => Self::Vyukov,
            _ => panic!("AdaptiveRing shape_tag corrupted: {tag}"),
        }
    }
}

/// What a slot holds, as its kind: a Lamport slot's last byte, a Vyukov
/// slot's sequence-word high bits. A plain item is zero, which a plain push
/// leaves there without writing it.
const KIND_PLAIN: u8 = 0;
/// A slot holding an inline frame.
const KIND_INLINE_FRAME: u8 = 1;
/// A slot holding an offset frame's descriptor.
pub(crate) const KIND_OFFSET_FRAME: u8 = 2;

/// Bytes a plain item may carry on a shape built of Lamport cores: all of
/// the slot but its last byte, which holds the item's kind.
pub const PLAIN_ITEM_BYTES: usize = SPSC_PAYLOAD_BYTES - 1;

/// Refuse a plain item longer than [`PLAIN_ITEM_BYTES`].
fn plain_fits(payload: &[u8]) -> Result<(), RingError> {
    if payload.len() > PLAIN_ITEM_BYTES {
        return Err(RingError::PayloadTooLarge);
    }
    Ok(())
}

/// `payload` as a whole slot: its bytes, then zeros.
#[inline]
fn slot_image(payload: &[u8]) -> [u8; SPSC_PAYLOAD_BYTES] {
    let mut image = [0u8; SPSC_PAYLOAD_BYTES];
    image[..payload.len()].copy_from_slice(payload);
    image
}

/// What [`AdaptiveRing::recv_any`] took off the ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingItem {
    /// A plain item, sent with [`try_send`](AdaptiveRing::try_send): its
    /// slot's payload bytes.
    Plain,
    /// A frame, sent with [`send_frame`](AdaptiveRing::send_frame): its
    /// payload, by the class it travelled as.
    Frame(FrameClass),
}

/// What [`AdaptiveRing::take_record`] took off the ring.
#[cfg(any(feature = "tcp-bridge", feature = "quic-bridge"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Took {
    /// A plain item or an inline frame, in the record.
    Record,
    /// An offset frame, its payload in the frame buffer.
    Frame,
}

/// Shape-morphing ring with all four backing protocols pre-
/// allocated so morphs do not allocate on the hot path.
///
/// **Caller contract on construction**: `max_producers` and
/// `max_consumers` are sizing hints - the per-producer backings
/// pre-allocated up front. Registration past them grows the ring
/// on demand (new backings, published through the shared peer
/// directory). Registration refuses in two cases, both reported as
/// `TooMany*`: a ceiling the caller pinned with
/// [`with_contract`](AdaptiveRing::with_contract), and the peer
/// directory's own slot ceiling (`PRODUCER_SLOT_CEILING` 4096 /
/// `CONSUMER_SLOT_CEILING` 256 concurrent peers, slots recycled on
/// unregister). Growth happens on the registration slow path;
/// steady-state ops pay one relaxed epoch load.
/// Who a single-reader shape serves while no consumer slot is claimed.
/// A caller may pop without registering - the id is then its own claim
/// that it is the only reader - so this stays slot 0 rather than naming
/// nobody, which would refuse that caller its own ring.
const SINGLE_READER_DEFAULT: u64 = 0;


/// Whether `SUBETHA_RING_DEBUG` asks the MPMC ownership path to report
/// what it decides. A consumer draining nothing because it owns no ring
/// reads the same from outside as an idle one, so the table it scanned
/// is what separates them.
fn ring_debug() -> bool {
    static EN: OnceLock<bool> = OnceLock::new();
    *EN.get_or_init(|| std::env::var("SUBETHA_RING_DEBUG").is_ok())
}

/// Emit one diagnostic line, stamped with the process that produced it.
///
/// Formatted whole and written once. A ring under test spans several
/// processes writing to one stderr, and a line assembled by `eprintln!`
/// leaves the formatter in several writes, so their output interleaves
/// mid-word and no line can be attributed to a process. A write that
/// fails has nowhere left to report it, which is why this is the one
/// place a discarded result is the whole story.
fn ring_note(args: std::fmt::Arguments<'_>) {
    use std::io::Write;
    let line = format!("subetha ring [pid {}]: {args}\n", std::process::id());
    std::io::stderr().write_all(line.as_bytes()).ok();
}

pub struct AdaptiveRing {
    /// Current shape; one Acquire load per dispatched op.
    shape_tag: AtomicU8,

    /// One bit per shape this ring has ever been in, the current one
    /// included. The pop path drains every other set shape before the
    /// current one, so a morph moves no data and needs no target
    /// capacity.
    ///
    /// The set only grows, and that is what makes it correct. A
    /// producer resolves `shape_tag` and pushes some instructions
    /// later, so a backing can receive a push after it stops being
    /// current; nothing can know that push is coming, and a backing
    /// dropped from the walk strands it. There are four shapes, so
    /// never forgetting one costs a bounded walk and answers the
    /// question instead of racing it.
    used_shapes: AtomicU8,

    /// Bumped on every successful morph. Pinned handles capture
    /// this value at pin time and compare on `is_still_valid`.
    pin_generation: AtomicU64,

    /// Shared payload region for the self-describing frame path
    /// ([`send_frame`](Self::send_frame) / [`recv_frame`](Self::recv_frame)).
    /// Records too large to inline in a ring slot spill here as
    /// concurrently-allocated blocks; the descriptor in the slot then
    /// carries the block index. Lazily created on the first oversized
    /// frame so rings that never send large payloads pay nothing.
    /// One region serves every shape (SPSC / MPSC / MPMC / Vyukov)
    /// because its allocator is multi-producer / multi-consumer safe.
    frame_region: OnceLock<Arc<FrameRegion>>,

    /// SPSC backing: one Lamport SPSC ring.
    spsc: Arc<SpscRingCore>,

    /// MPSC backing: factory + producer/consumer handles for the
    /// N-producer single-consumer composed shape.
    mpsc: Arc<MpscBacking>,

    /// MPMC backing: factory + producer/consumer handles for the
    /// N x M composed grid.
    mpmc: Arc<MpmcBacking>,

    /// Vyukov MPMC backing (global-FIFO override).
    vyukov: Arc<SharedRing>,

    /// Sizing hints captured at construction: how many per-producer
    /// backings are pre-allocated up front. They are not ceilings - the ring
    /// grows past them on demand. A ceiling exists only when the
    /// caller declares one via [`with_contract`](Self::with_contract).
    max_producers: usize,
    max_consumers: usize,

    /// Per-sub-ring slot capacity, kept for on-demand growth
    /// (grown backings are created at the same capacity).
    capacity: usize,

    /// The shared peer directory: cross-process slot claims, ring
    /// publication, MPMC ring ownership, and the topology epoch the
    /// hot paths poll.
    directory: Arc<PeerDirectory>,

    /// Last directory epoch this process synced its arrays + shape
    /// to. `u64::MAX` = never synced (first op syncs).
    synced_epoch: AtomicU64,

    /// The consumer slot a single-reader shape is served to: the lowest
    /// claimed consumer slot, re-derived on every topology sync, and
    /// [`SINGLE_READER_DEFAULT`] while none is claimed.
    ///
    /// A Lamport core has one reader by contract, and which slot that is
    /// cannot be assumed to be zero: slots come from the directory's
    /// lowest-free-bit claim, so a consumer that outlives the others
    /// keeps whatever slot it claimed at the start. Naming the reader by
    /// slot zero leaves that survivor reading empty on a ring that is
    /// not empty. Derived per process rather than shared, so it costs
    /// one relaxed load on the pop path and no layout.
    single_reader: AtomicU64,

    /// Whether the composed shape auto-morphs to the active peer counts
    /// on every register / unregister (the default). Cleared by
    /// [`pin_shape`](Self::pin_shape) or an explicit
    /// [`morph_to`](Self::morph_to) when the caller commits to a fixed
    /// shape - the only cases where the automatic reshape is suppressed.
    shape_auto: AtomicBool,

    /// Declared ring contract - the user override. `None` (the
    /// default) means unbounded: registration never fails, peers grow
    /// the ring on demand. Set via
    /// [`with_contract`](Self::with_contract); its ceilings are the
    /// only source of `TooMany*` errors. Read at attach time
    /// ([`register_producer`](Self::register_producer)) and by policies
    /// as a feasible-region filter; never on the hot path.
    contract: Option<crate::ring_contract::RingContract>,

    /// Ordering substrate, present only on rings constructed via
    /// [`with_ordering_stamps`](Self::with_ordering_stamps). Fixed
    /// at construction: a runtime stamping toggle would change slot
    /// interpretation under in-flight unstamped items. The merge
    /// flag inside the region stays runtime-dynamic because stamps
    /// are always present once this is `Some`.
    ordering: Option<Arc<OrderingState>>,

    /// Where the ring backings live; lets `with_ordering_stamps`
    /// place (or open) the ordering region at the matching locale.
    backing_id: BackingId,

    /// Sidecar handshake + observation ring (inversion events ride
    /// these to the sidecar's drain).
    header_sidecar: subetha_core::HandshakeHeader,
    ring_sidecar: Box<subetha_core::ObservationRing>,

    /// Shape morphs the ring refused where the caller had no result to
    /// hand back - a resumed auto-shape, a deferred morph landing, a
    /// sidecar's policy - so the ring stayed in a shape the caller did
    /// not ask for.
    morph_refusals: AtomicU64,

    /// Ordering-mode flips the ring refused on the same kind of path,
    /// so the ring stayed in a mode the caller did not ask for.
    mode_refusals: AtomicU64,

    /// This process's hold on the ring, present only when the caller
    /// asked for last-holder-unlinks via
    /// [`with_last_holder`](Self::with_last_holder). `None` is the
    /// default and means the backings outlive every handle, which is the
    /// normal cross-process shape: a ring is usually created so that
    /// something else can attach to it later.
    holders: Option<crate::ring_holders::RingHolders>,

    /// Suffixes a layer above keeps beside the ring, removed by the last
    /// holder with the ring's own backings. Empty unless that layer named
    /// them, which only it can: this one does not know they exist.
    also_remove_on_last: Vec<String>,

    /// Whether this handle removes the ring's shared-memory names when it
    /// drops. Only a ring no other handle ever reaches asks for it: a
    /// capacity ring's generation, which the capacity ring builds, drains
    /// and prunes alone. Every other ring's names outlive its handles.
    remove_names_on_drop: bool,

    /// The blocking types' wakers this ring wakes after every shape morph;
    /// shared with the capacity or locale ring this one backs.
    moves: Arc<MoveWatch>,

    /// Each producer slot's shape at its last push through this handle,
    /// plus one, zero before any: a producer stays on that shape's lane
    /// until the consumer has emptied it, so none of its items overtakes
    /// an earlier one across a morph.
    lane_shape: Box<[AtomicU8]>,
}

/// A lane record per producer slot the directory can hand out, none set.
fn lane_table() -> Box<[AtomicU8]> {
    (0..crate::peer_directory::PRODUCER_SLOT_CEILING).map(|_| AtomicU8::new(0)).collect()
}

unsafe impl Send for AdaptiveRing {}
unsafe impl Sync for AdaptiveRing {}

impl Drop for AdaptiveRing {
    fn drop(&mut self) {
        if self.remove_names_on_drop {
            if let BackingId::Shm { prefix, ns, .. } = &self.backing_id {
                let mut report = UnlinkReport::default();
                let published = self.directory.published().max(self.max_producers);
                Self::remove_shm_regions(&mut report, prefix, *ns, published);
                name_first_refusal(&report, "the only handle", prefix);
            }
            return;
        }
        // Otherwise only a ring the caller asked to be unlinked has
        // anything to do here; every other ring's backings outlive it on
        // purpose.
        let Some(holders) = self.holders.as_mut() else {
            return;
        };
        if !holders.release() {
            return;
        }
        // This process was the last live holder. The ring's own regions
        // go first and the holders region last, because the holders
        // region is what a process arriving mid-teardown reads to decide
        // whether the ring is still held: removing it first would let
        // that process take a hold on a ring whose backings are being
        // deleted underneath it.
        //
        // Whatever the layer above keeps beside the ring goes in the same
        // pass and into the same report, so a caller reading the counts
        // sees one removal rather than the ring's half of one.
        let (report, prefix) = match &self.backing_id {
            BackingId::File { prefix, .. } => {
                let mut report = UnlinkReport::default();
                let published = self.directory.published().max(self.max_producers);
                Self::remove_file_regions(&mut report, prefix, published);
                for suffix in &self.also_remove_on_last {
                    report.remove(with_suffix(prefix, suffix));
                }
                (report, prefix.display().to_string())
            }
            BackingId::Shm { prefix, ns, .. } => {
                let mut report = UnlinkReport::default();
                let published = self.directory.published().max(self.max_producers);
                Self::remove_shm_regions(&mut report, prefix, *ns, published);
                for suffix in &self.also_remove_on_last {
                    report.remove_shm(&format!("{prefix}{suffix}"), *ns);
                }
                (report, prefix.clone())
            }
            // with_last_holder refuses an anonymous ring, so a hold
            // cannot exist here.
            BackingId::Anon => return,
        };
        name_first_refusal(&report, "the last holder", &prefix);
        #[cfg(test)]
        crate::test_races::pause_point();
        if let Some(holders) = self.holders.take()
            && let Err(e) = holders.unlink_self()
        {
            eprintln!("subetha: the last holder of {prefix} could not remove its holders region: {e}");
        }
    }
}

/// Name the first removal `report` counts as refused. A Drop has no
/// caller to hand this to, and the names are the user's to find, so this
/// is the only way the reason reaches anyone.
fn name_first_refusal(report: &UnlinkReport, who: &str, prefix: &str) {
    if report.failed != 0
        && let Some((path, kind, text)) = &report.first_failure
    {
        eprintln!("subetha: {who} of {prefix} could not remove {}: {kind:?} {text}", path.display());
    }
}

impl subetha_sidecar::AdaptiveInstance for AdaptiveRing {
    fn header(&self) -> &subetha_core::HandshakeHeader { &self.header_sidecar }
    fn ring(&self) -> &subetha_core::ObservationRing { &self.ring_sidecar }
    fn make_policy(&self) -> Box<dyn subetha_sidecar::Policy> {
        Box::new(subetha_sidecar::NoMigrationPolicy)
    }
}

/// Locale identity captured at construction so the ordering region
/// can be created (or opened) next to the ring backings.
enum BackingId {
    Anon,
    File { prefix: std::path::PathBuf, created: bool },
    /// Named shm. Carries the namespace and security descriptor as well
    /// as the prefix: the ordering and payload regions are created after
    /// construction, so either held only in a constructor argument is
    /// gone by the time they are named. `created` is true on the handle
    /// that built the ring, which builds the ordering region; an
    /// attached handle opens the one that is there.
    Shm {
        prefix: String,
        ns: crate::shm_file::ShmNamespace,
        sddl: Option<String>,
        created: bool,
    },
}

impl BackingId {
    /// The ring's name as a message to the user gives it: its path or
    /// shared-memory prefix.
    fn label(&self) -> String {
        match self {
            BackingId::Anon => "an anonymous ring".to_owned(),
            BackingId::File { prefix, .. } => prefix.display().to_string(),
            BackingId::Shm { prefix, .. } => prefix.clone(),
        }
    }
}

/// Ordering state attached to a stamped ring: the shared region
/// plus process-local per-consumer inversion bookkeeping.
struct OrderingState {
    region: OrderingRegion,
    /// Per-consumer last-popped stamp + the mode it was popped
    /// under. Cache-line padded so partitioned MPMC consumers do
    /// not false-share.
    seen: Vec<SeenLine>,
}

#[repr(align(64))]
struct SeenLine {
    stamp: AtomicU64,
    mode_tag: AtomicU32,
}

impl SeenLine {
    fn new() -> Self {
        Self {
            stamp: AtomicU64::new(0),
            mode_tag: AtomicU32::new(OrderingMode::Unordered as u32),
        }
    }
}

struct MpscBacking {
    /// Per-producer rings behind a `SwapCell` so producer growth
    /// appends without stopping traffic: one guarded load per op
    /// while unpinned, and pinned handles capture the `Arc` at pin
    /// time (growth bumps the pin generation).
    rings: SwapCell<Vec<Arc<SpscRingCore>>>,
    next_drain: AtomicUsize,
}

struct MpmcBacking {
    rings: SwapCell<Vec<Arc<SpscRingCore>>>,
    /// Per-consumer round-robin cursors. Index by consumer_id.
    /// Each entry is cache-line aligned to keep one consumer's
    /// writes from invalidating another consumer's L1 line. Sized
    /// to [`CONSUMER_SLOT_CEILING`] so consumer slots grow / shrink
    /// with no reallocation.
    consumer_cursors: Vec<PaddedCursor>,
}

/// One MPMC consumer's pop count, on a cache line of its own so one
/// consumer's writes do not pollute a sibling's L1 line.
#[repr(align(64))]
struct PaddedCursor {
    /// MPMC pops this consumer has made, the FOREIGN_EVERY count.
    calls: AtomicUsize,
}

/// An MPMC pop looks at one ring besides its own first once in this many
/// calls.
const FOREIGN_EVERY: usize = 64;

fn consumer_cursor_table() -> Vec<PaddedCursor> {
    (0..CONSUMER_SLOT_CEILING)
        .map(|_| PaddedCursor { calls: AtomicUsize::new(0) })
        .collect()
}

/// Allocate one huge / large page region sized for a ring backing of
/// `bytes`. Linux uses anonymous 2 MB hugepages (`MAP_HUGETLB`);
/// Windows uses a `MEM_LARGE_PAGES` region. Both implement
/// [`RegionOwner`](crate::spsc_ring::RegionOwner), so the ring's
/// `create_in_region` accepts either. Returns `Err` when hugepages are
/// unavailable (no reservation / privilege) so the caller can fall back
/// to a standard backing. Only this allocation is platform-gated; the
/// `create_hugepage` layout that consumes it is shared.
#[cfg(target_os = "linux")]
fn hugepage_region(bytes: usize) -> std::io::Result<crate::hugepages::HugepageRegion> {
    use crate::hugepages::{HugepageRegion, HugepageSize, HUGEPAGE_2MB};
    let pages = bytes.div_ceil(HUGEPAGE_2MB).max(1);
    HugepageRegion::allocate(pages, HugepageSize::Mb2)
}

#[cfg(windows)]
fn hugepage_region(bytes: usize) -> std::io::Result<crate::large_pages::LargePageRegion> {
    use crate::large_pages::{enable_lock_memory_privilege, LargePageRegion};
    // Enabling the privilege is a precondition; `allocate` rounds
    // `bytes` up to a whole number of large pages internally.
    enable_lock_memory_privilege()?;
    LargePageRegion::allocate(bytes)
}

#[cfg(any(target_os = "freebsd", target_os = "macos"))]
fn hugepage_region(bytes: usize) -> std::io::Result<crate::super_pages::SuperPageRegion> {
    // Superpage-backed: FreeBSD `MAP_ALIGNED_SUPER` (a transparent hint
    // with no pre-reserved pool), macOS x86_64 `VM_FLAGS_SUPERPAGE_SIZE_2MB`
    // (the Darwin anonymous-superpage overload). `allocate` rounds `bytes`
    // up to a whole number of 2 MB superpages and returns Err only when the
    // aligned mapping cannot be made (or on Apple Silicon, which has no
    // userspace superpage API), so the caller falls back to `create_anon`.
    crate::super_pages::SuperPageRegion::allocate(bytes)
}

impl AdaptiveRing {
    /// Construct an adaptive ring with all backings pre-allocated.
    ///
    /// `max_producers` and `max_consumers` size the composed
    /// MPSC + MPMC backings; runtime peer registration past these
    /// maxima is rejected. Initial shape is [`RingShape::Spsc`].
    pub fn create_anon(
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1, "max_producers must be >= 1");
        assert!(max_consumers >= 1, "max_consumers must be >= 1");

        let spsc = Arc::new(SpscRingCore::create_anon(capacity)?);

        let mpsc_rings: Vec<Arc<SpscRingCore>> = (0..max_producers)
            .map(|_| SpscRingCore::create_anon(capacity).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });

        let mpmc_rings: Vec<Arc<SpscRingCore>> = (0..max_producers)
            .map(|_| SpscRingCore::create_anon(capacity).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        let vyukov = Arc::new(SharedRing::create_anon(capacity)?);

        let directory = Arc::new(PeerDirectory::create_anon()?);
        directory.publish_rings(max_producers);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc,
            mpsc,
            mpmc,
            vyukov,
            max_producers,
            max_consumers,
            capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            backing_id: BackingId::Anon,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// Hugepage / large-page-backed adaptive ring (opt-in). Every
    /// backing (SPSC, each MPSC + MPMC producer ring, Vyukov) is laid
    /// out in its own huge / large page region instead of standard 4 KB
    /// pages, cutting TLB pressure for large rings: a 16 MB ring fits in
    /// a handful of 2 MB hugepages instead of thousands of 4 KB pages.
    ///
    /// Cross-platform: Linux `MAP_HUGETLB`, Windows `MEM_LARGE_PAGES`,
    /// FreeBSD `MAP_ALIGNED_SUPER`, macOS x86_64 `VM_FLAGS_SUPERPAGE_SIZE_2MB`;
    /// only the per-backing region allocation is platform-gated, the
    /// compose-and-wire logic is shared with `create_anon`.
    ///
    /// Requires a hugepage reservation (Linux `vm.nr_hugepages`) or the
    /// `SeLockMemoryPrivilege` (Windows); FreeBSD and macOS need no
    /// reservation (superpages are a transparent / on-demand hint, macOS
    /// x86_64 only). Returns `Err` when the backing cannot be allocated so
    /// the caller can fall back to `create_anon`.
    #[cfg(any(target_os = "linux", windows, target_os = "freebsd", target_os = "macos"))]
    pub fn create_hugepage(
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1, "max_producers must be >= 1");
        assert!(max_consumers >= 1, "max_consumers must be >= 1");

        let spsc_bytes = crate::spsc_ring::spsc_ring_file_size(capacity);
        let vyukov_bytes = crate::shared_ring::ring_file_size(capacity);

        let spsc = Arc::new(SpscRingCore::create_in_region(
            hugepage_region(spsc_bytes)?, capacity)?);

        let mut mpsc_rings = Vec::with_capacity(max_producers);
        for _ in 0..max_producers {
            mpsc_rings.push(Arc::new(SpscRingCore::create_in_region(
                hugepage_region(spsc_bytes)?, capacity)?));
        }
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });

        let mut mpmc_rings = Vec::with_capacity(max_producers);
        for _ in 0..max_producers {
            mpmc_rings.push(Arc::new(SpscRingCore::create_in_region(
                hugepage_region(spsc_bytes)?, capacity)?));
        }
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        let vyukov = Arc::new(SharedRing::create_in_region(
            hugepage_region(vyukov_bytes)?, capacity)?);

        let directory = Arc::new(PeerDirectory::create_anon()?);
        directory.publish_rings(max_producers);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc,
            mpsc,
            mpmc,
            vyukov,
            max_producers,
            max_consumers,
            capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            // The hugepage backing is anonymous (no path / name); reuse
            // the Anon id so ordering-region creation stays uniform.
            // Backings grown past the pre-allocated hint use standard
            // anonymous pages (hugepage regions are pre-reserved).
            backing_id: BackingId::Anon,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// File-backed adaptive ring. One file per backing (SPSC,
    /// each MPSC producer ring, each MPMC producer ring, Vyukov),
    /// named `<path_prefix>.{role}.bin` /
    /// `<path_prefix>.mpsc.{i}.bin` / `<path_prefix>.mpmc.{i}.bin`.
    pub fn create(
        path_prefix: impl AsRef<Path>,
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1 && max_consumers >= 1);
        let base = path_prefix.as_ref();

        let spsc_path = with_suffix(base, ".spsc.bin");
        let spsc = Arc::new(SpscRingCore::create(&spsc_path, capacity)?);

        let mut mpsc_rings = Vec::with_capacity(max_producers);
        for i in 0..max_producers {
            let p = with_suffix(base, &format!(".mpsc.{i}.bin"));
            mpsc_rings.push(Arc::new(SpscRingCore::create(&p, capacity)?));
        }
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });

        let mut mpmc_rings = Vec::with_capacity(max_producers);
        for i in 0..max_producers {
            let p = with_suffix(base, &format!(".mpmc.{i}.bin"));
            mpmc_rings.push(Arc::new(SpscRingCore::create(&p, capacity)?));
        }
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        let vyukov_path = with_suffix(base, ".vyukov.bin");
        let vyukov = Arc::new(SharedRing::create_or_attach(&vyukov_path, capacity)?);

        let directory = Arc::new(
            PeerDirectory::create(with_suffix(base, ".peers.bin"))?,
        );
        directory.publish_rings(max_producers);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc,
            mpsc,
            mpmc,
            vyukov,
            max_producers,
            max_consumers,
            capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            backing_id: BackingId::File {
                prefix: base.to_path_buf(),
                created: true,
            },
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// Open an existing file-backed adaptive ring created by
    /// another process via [`AdaptiveRing::create`] with the same
    /// `path_prefix` + sizing. Validates each backing's magic +
    /// capacity; does not re-initialize any layout, so in-flight
    /// items in the creator's backings survive the attach.
    ///
    /// The shape tag + pin generation are process-local: each
    /// process morphs / pins its own view. Cross-process callers
    /// coordinate the active shape out-of-band (or follow the
    /// creator's sidecar) and call [`AdaptiveRing::morph_to`] to
    /// the agreed shape before pinning.
    pub fn open(
        path_prefix: impl AsRef<Path>,
        max_producers: usize,
        max_consumers: usize,
        expected_capacity: usize,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1 && max_consumers >= 1);
        let base = path_prefix.as_ref();

        // The peer directory is the source of truth for how many
        // per-producer backings exist at this moment - the creator's
        // hint may have grown since. The caller's count args stay
        // as pre-open floor hints only.
        let directory = Arc::new(
            PeerDirectory::open(with_suffix(base, ".peers.bin"))?,
        );
        let n_rings = directory.published().max(1);

        let spsc_path = with_suffix(base, ".spsc.bin");
        let spsc = Arc::new(SpscRingCore::open(&spsc_path, expected_capacity)?);

        let mut mpsc_rings = Vec::with_capacity(n_rings);
        for i in 0..n_rings {
            let p = with_suffix(base, &format!(".mpsc.{i}.bin"));
            mpsc_rings.push(Arc::new(SpscRingCore::open(&p, expected_capacity)?));
        }
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });

        let mut mpmc_rings = Vec::with_capacity(n_rings);
        for i in 0..n_rings {
            let p = with_suffix(base, &format!(".mpmc.{i}.bin"));
            mpmc_rings.push(Arc::new(SpscRingCore::open(&p, expected_capacity)?));
        }
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        let vyukov_path = with_suffix(base, ".vyukov.bin");
        let vyukov = Arc::new(SharedRing::open(&vyukov_path, expected_capacity)?);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc,
            mpsc,
            mpmc,
            vyukov,
            max_producers,
            max_consumers,
            capacity: expected_capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            backing_id: BackingId::File {
                prefix: base.to_path_buf(),
                created: false,
            },
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// Construct an AdaptiveRing whose four backings live in named
    /// RAM-resident shared memory regions (the ShmFs locale).
    /// Cross-process visible; never touches the page cache.
    ///
    /// `name_prefix` becomes part of each backing's logical shm
    /// name: `{prefix}_spsc`, `{prefix}_mpsc_{i}`,
    /// `{prefix}_mpmc_{i}`, `{prefix}_vyukov`, and the peer directory
    /// `{prefix}_peers`. The same prefix on another process resolves to
    /// the same shared memory.
    ///
    /// The names outlive every handle, as a file-backed ring's files do,
    /// including the ones made later by whichever handle needed them: a
    /// per-producer pair a peer grew, the payload region the first
    /// oversized frame made, the ordering region.
    /// [`unlink_shmfs`](Self::unlink_shmfs) removes them, as does the last
    /// holder of a ring that took holds with
    /// [`with_last_holder`](Self::with_last_holder). On Windows a name
    /// goes with the last handle to its region whatever this ring does.
    pub fn create_shmfs(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
    ) -> Result<Self, RingError> {
        Self::create_shmfs_in(
            name_prefix,
            max_producers,
            max_consumers,
            capacity,
            crate::shm_file::ShmNamespace::Session,
        )
    }

    /// As [`create_shmfs`](Self::create_shmfs), naming every region in
    /// `namespace`.
    ///
    /// [`ShmNamespace::Machine`](crate::shm_file::ShmNamespace::Machine)
    /// is what a ring shared between Windows sessions needs, such as a
    /// service in session 0 and its interactive clients. The peer that
    /// attaches must pass the same namespace to
    /// [`open_shmfs_in`](Self::open_shmfs_in): a machine-scoped create
    /// and a session-scoped open both succeed and resolve different
    /// regions, so the two never meet.
    ///
    /// The namespace is retained, so the ordering and payload regions
    /// this ring creates later land beside its backings.
    pub fn create_shmfs_in(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
        namespace: crate::shm_file::ShmNamespace,
    ) -> Result<Self, RingError> {
        Self::create_shmfs_secured(
            name_prefix, max_producers, max_consumers, capacity, namespace, None,
        )
    }

    /// As [`create_shmfs_in`](Self::create_shmfs_in), with `sddl` as the
    /// security descriptor every region this ring creates carries.
    ///
    /// A section created with no descriptor takes the creator's default,
    /// which admits the creating account and administrators. A service
    /// running as LocalSystem therefore creates regions whose names an
    /// interactive client resolves in
    /// [`ShmNamespace::Machine`](crate::shm_file::ShmNamespace::Machine)
    /// and whose contents it is refused, so a ring shared across Windows
    /// sessions needs both. The mapping asks for `FILE_MAP_ALL_ACCESS`,
    /// so a descriptor granting only read is refused at the map.
    ///
    /// The descriptor is retained for the ordering and payload regions
    /// this ring creates later.
    pub fn create_shmfs_secured(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        capacity: usize,
        namespace: crate::shm_file::ShmNamespace,
        sddl: Option<&str>,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1, "max_producers must be >= 1");
        assert!(max_consumers >= 1, "max_consumers must be >= 1");

        let spsc_size = crate::spsc_ring::spsc_ring_file_size(capacity);
        let vyukov_size = crate::shared_ring::ring_file_size(capacity);
        remove_grown_pairs(name_prefix, max_producers, namespace)?;

        // SPSC backing.
        let spsc_shm = ring_region(&format!("{name_prefix}_spsc"), spsc_size, namespace, sddl)?;
        let spsc = Arc::new(SpscRingCore::create_from_shm(spsc_shm, capacity)?);

        // MPSC backings.
        let mut mpsc_rings = Vec::with_capacity(max_producers);
        for i in 0..max_producers {
            let shm = ring_region(&format!("{name_prefix}_mpsc_{i}"), spsc_size, namespace, sddl)?;
            mpsc_rings.push(Arc::new(SpscRingCore::create_from_shm(shm, capacity)?));
        }
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });

        // MPMC backings (one ring per producer; consumers partition).
        let mut mpmc_rings = Vec::with_capacity(max_producers);
        for i in 0..max_producers {
            let shm = ring_region(&format!("{name_prefix}_mpmc_{i}"), spsc_size, namespace, sddl)?;
            mpmc_rings.push(Arc::new(SpscRingCore::create_from_shm(shm, capacity)?));
        }
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        // Vyukov backing.
        let vyukov_shm = ring_region(&format!("{name_prefix}_vyukov"), vyukov_size, namespace, sddl)?;
        let vyukov = Arc::new(SharedRing::create_from_shm(vyukov_shm, capacity)?);

        let mut directory = PeerDirectory::create_shm_secured(
            &format!("{name_prefix}_peers"), namespace, sddl,
        )?;
        directory.keep_name();
        let directory = Arc::new(directory);
        directory.publish_rings(max_producers);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc, mpsc, mpmc, vyukov,
            max_producers, max_consumers,
            capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            backing_id: BackingId::Shm {
                prefix: name_prefix.to_owned(),
                ns: namespace,
                sddl: sddl.map(str::to_owned),
                created: true,
            },
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// Attach to an AdaptiveRing whose four backings already live in the
    /// named shared-memory regions a *different* process created with
    /// [`create_shmfs`](Self::create_shmfs).
    ///
    /// The critical difference from `create_shmfs`: this validates each
    /// backing's magic and attaches without re-initializing the layout,
    /// so a snapshot the creator already enqueued survives the attach.
    /// (`create_shmfs` unconditionally re-lays-out every backing, which
    /// zeroes any data already in the region - correct for the creator,
    /// data-loss for a late attacher.) Use `create_shmfs` in the process
    /// that owns the region's lifetime and `open_shmfs` in every process
    /// that joins it afterward.
    ///
    /// The peer directory is the source of truth for how many
    /// per-producer backings exist right now; `max_producers` /
    /// `max_consumers` are pre-attach floor hints only. The attach
    /// creates nothing: a ring or backing that is not there is
    /// `RingError::IoError(NotFound)` (the creator has not run yet, or ran
    /// under another name or namespace), and one of another shape is
    /// refused, with [`RingError::LayoutMismatch`] when its header magic
    /// or capacity disagrees and an I/O error when it is smaller than
    /// `expected_capacity` needs.
    pub fn open_shmfs(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        expected_capacity: usize,
    ) -> Result<Self, RingError> {
        Self::open_shmfs_in(
            name_prefix,
            max_producers,
            max_consumers,
            expected_capacity,
            crate::shm_file::ShmNamespace::Session,
        )
    }

    /// As [`open_shmfs`](Self::open_shmfs), resolving every region in
    /// `namespace`.
    ///
    /// This must name the directory the creator's regions are in. A
    /// mismatch resolves names the creator never made, and the attach
    /// reports the ring not found.
    ///
    /// A process inside an AppContainer attaches with
    /// [`ShmNamespace::Session`](crate::shm_file::ShmNamespace::Session)
    /// to a ring an outside process created with
    /// [`ShmNamespace::AppContainer`](crate::shm_file::ShmNamespace::AppContainer)
    /// naming that container, since inside it `Local\` is the container's
    /// directory.
    pub fn open_shmfs_in(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        expected_capacity: usize,
        namespace: crate::shm_file::ShmNamespace,
    ) -> Result<Self, RingError> {
        Self::open_shmfs_secured(
            name_prefix, max_producers, max_consumers, expected_capacity, namespace, None,
        )
    }

    /// As [`open_shmfs_in`](Self::open_shmfs_in), with `sddl` as the
    /// security descriptor for what this handle makes later: a backing it
    /// grows by registering a producer past the published count, the
    /// payload region when its own oversized frame is the first, and the
    /// park events of its waits. The creator's regions keep the
    /// descriptors they were made with. The attach itself makes nothing,
    /// but for one case on Windows: a published per-producer pair whose
    /// every handle closed before another opened it is gone, and the
    /// attach lays it out again empty and says so on stderr.
    pub fn open_shmfs_secured(
        name_prefix: &str,
        max_producers: usize,
        max_consumers: usize,
        expected_capacity: usize,
        namespace: crate::shm_file::ShmNamespace,
        sddl: Option<&str>,
    ) -> Result<Self, RingError> {
        assert!(max_producers >= 1, "max_producers must be >= 1");
        assert!(max_consumers >= 1, "max_consumers must be >= 1");

        let spsc_size = crate::spsc_ring::spsc_ring_file_size(expected_capacity);
        let vyukov_size = crate::shared_ring::ring_file_size(expected_capacity);

        // Directory first: its published count is how many per-producer
        // rings really exist (the creator's hint may have grown since),
        // and a ring that is not there stops the attach here.
        let directory = Arc::new(PeerDirectory::open_shm_secured(
            &format!("{name_prefix}_peers"), namespace, sddl,
        )?);
        let n_rings = directory.published().max(1);

        // SPSC backing - attach, validate magic, no re-init.
        let spsc_shm = crate::shm_file::ShmFile::open_named_secured(
            &format!("{name_prefix}_spsc"), spsc_size, namespace, sddl,
        ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        let spsc = Arc::new(SpscRingCore::open_from_shm(spsc_shm, expected_capacity)?);

        // Per-producer pairs: MPSC backings, and MPMC backings with one
        // ring per producer that consumers partition.
        let mut mpsc_rings = Vec::with_capacity(n_rings);
        let mut mpmc_rings = Vec::with_capacity(n_rings);
        for i in 0..n_rings {
            let (a, b) = open_published_pair(
                name_prefix, i, expected_capacity, namespace, sddl, &directory,
            )?;
            mpsc_rings.push(a);
            mpmc_rings.push(b);
        }
        let mpsc = Arc::new(MpscBacking {
            rings: SwapCell::new(mpsc_rings),
            next_drain: AtomicUsize::new(0),
        });
        let mpmc = Arc::new(MpmcBacking {
            rings: SwapCell::new(mpmc_rings),
            consumer_cursors: consumer_cursor_table(),
        });

        // Vyukov backing.
        let vyukov_shm = crate::shm_file::ShmFile::open_named_secured(
            &format!("{name_prefix}_vyukov"), vyukov_size, namespace, sddl,
        ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        let vyukov = Arc::new(SharedRing::open_from_shm(vyukov_shm, expected_capacity)?);

        // A dump asks about one ring, so its span starts here rather
        // than wherever the process last cleared the buffer.
        #[cfg(debug_assertions)]
        crate::ring_trace::restart();
        Ok(Self {
            shape_tag: AtomicU8::new(RingShape::Spsc as u8),
            used_shapes: AtomicU8::new(1 << RingShape::Spsc as u8),
            pin_generation: AtomicU64::new(0),
            frame_region: OnceLock::new(),
            spsc, mpsc, mpmc, vyukov,
            max_producers, max_consumers,
            capacity: expected_capacity,
            directory,
            synced_epoch: AtomicU64::new(u64::MAX),
            single_reader: AtomicU64::new(SINGLE_READER_DEFAULT),
            holders: None,
            also_remove_on_last: Vec::new(),
            remove_names_on_drop: false,
            moves: Arc::default(),
            lane_shape: lane_table(),
            morph_refusals: AtomicU64::new(0),
            mode_refusals: AtomicU64::new(0),
            contract: None,
            shape_auto: AtomicBool::new(true),
            ordering: None,
            backing_id: BackingId::Shm {
                prefix: name_prefix.to_owned(),
                ns: namespace,
                sddl: sddl.map(str::to_owned),
                created: false,
            },
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    /// Attach the ordering substrate: every subsequent push carries
    /// an 8-byte stamp in slot bytes `[0..8)` and the payload cap
    /// drops to [`STAMPED_PAYLOAD_BYTES`] (56 - the same 8 bytes
    /// Vyukov spends on its per-slot sequence atom). Pops through
    /// [`try_recv`](Self::try_recv) (and the pinned
    /// [`ordered_try_pop`](PinnedRing::ordered_try_pop)) strip the
    /// stamp and hand back payload bytes only.
    ///
    /// Stamping is fixed at construction - call this before any
    /// traffic. The merge flag inside the ordering region stays
    /// runtime-dynamic via
    /// [`set_ordering_mode`](Self::set_ordering_mode).
    ///
    /// Stamp-kind selection: invariant-TSC `rdtsc` when the CPUID
    /// probe passes, the shared counter on x86 without an invariant
    /// TSC, the monotonic clock on non-x86 hosts. Rings opened with
    /// [`AdaptiveRing::open`] or [`AdaptiveRing::open_shmfs`] adopt the
    /// creator's stamp kind from the region header (validated, never
    /// re-initialized).
    ///
    /// A stamped ring never morphs to [`RingShape::Vyukov`]: the
    /// stamped 64-byte slot layout does not fit Vyukov's 56-byte
    /// slots, and the `GlobalFifo` declaration on a stamped ring is
    /// served by the merge flag instead of the Vyukov morph.
    pub fn with_ordering_stamps(self) -> Result<Self, RingError> {
        self.with_ordering_stamps_impl(None)
    }

    /// As [`with_ordering_stamps`](Self::with_ordering_stamps) with
    /// an explicit stamp kind. `StampKind::SharedCounter` is the
    /// exactness opt-in: stamps form a total order at the price of
    /// one contended `fetch_add` per push. Opening an existing
    /// region with a kind that does not match the creator's returns
    /// [`RingError::LayoutMismatch`].
    pub fn with_ordering_stamps_kind(self, kind: StampKind) -> Result<Self, RingError> {
        self.with_ordering_stamps_impl(Some(kind))
    }

    fn with_ordering_stamps_impl(
        mut self,
        kind: Option<StampKind>,
    ) -> Result<Self, RingError> {
        if self.ordering.is_some() {
            return Ok(self);
        }
        if self.current_shape() == RingShape::Vyukov {
            return Err(RingError::Stamped);
        }
        // Stamp lines are sized to the substrate producer-slot
        // ceiling, not the construction hint, so producer growth
        // never needs an ordering-region resize. Untouched lines
        // stay as never-faulted pages; every hot operation indexes
        // by producer id and the merge gates scan only the
        // published slot count.
        let lines = crate::peer_directory::PRODUCER_SLOT_CEILING;
        let region = match &self.backing_id {
            BackingId::Anon => OrderingRegion::create_anon(
                lines,
                kind.unwrap_or_else(default_stamp_kind),
            )?,
            BackingId::File { prefix, created } => {
                let path = with_suffix(prefix, ".ordering.bin");
                if *created {
                    OrderingRegion::create(
                        &path,
                        lines,
                        kind.unwrap_or_else(default_stamp_kind),
                    )?
                } else {
                    let region = OrderingRegion::open(&path, lines)?;
                    if let Some(k) = kind
                        && region.stamp_kind() != k
                    {
                        return Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                            "stamp kind",
                            region.stamp_kind() as u64,
                            k as u64,
                        )));
                    }
                    region
                }
            }
            BackingId::Shm { prefix, ns, sddl, created } => {
                let size = ordering_region_size(lines);
                let name = format!("{prefix}_ordering");
                if *created {
                    let shm = ring_region(&name, size, *ns, sddl.as_deref())?;
                    OrderingRegion::create_shm(
                        shm,
                        lines,
                        kind.unwrap_or_else(default_stamp_kind),
                    )?
                } else {
                    let shm = crate::shm_file::ShmFile::open_named_secured(
                        &name, size, *ns, sddl.as_deref(),
                    ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
                    let region = OrderingRegion::open_shm(shm, lines)?;
                    if let Some(k) = kind
                        && region.stamp_kind() != k
                    {
                        return Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                            "stamp kind",
                            region.stamp_kind() as u64,
                            k as u64,
                        )));
                    }
                    region
                }
            }
        };
        let seen = (0..CONSUMER_SLOT_CEILING).map(|_| SeenLine::new()).collect();
        self.ordering = Some(Arc::new(OrderingState { region, seen }));
        Ok(self)
    }

    /// Current shape.
    pub fn current_shape(&self) -> RingShape {
        RingShape::from_u8(self.shape_tag.load(Ordering::Acquire))
    }

    /// Peek the next slot of the internal SPSC backing without
    /// copying or releasing. Returns `None` when the active shape
    /// is not SPSC or when the ring is empty. Used by zero-copy
    /// egress paths (e.g. the bridge primitives' `write_all` flow)
    /// when the active shape supports peek-direct.
    ///
    /// The returned [`PeekedSpscSlot`] derefs to `&[u8]` pointing
    /// into the SPSC backing's mmap region. Caller passes that
    /// slice straight to downstream consumers, then calls
    /// [`PeekedSpscSlot::confirm`] to release the slot.
    pub fn peek_spsc_slot(&self) -> Option<PeekedSpscSlot<'_>> {
        if self.current_shape() != RingShape::Spsc {
            return None;
        }
        self.spsc.peek_slot().map(|inner| PeekedSpscSlot { inner })
    }

    /// Shape-aware emptiness check across every backing this ring
    /// currently uses.
    ///
    /// - SPSC: the single SPSC backing's head==tail.
    /// - MPSC: every per-producer SPSC sub-ring is empty.
    /// - MPMC: every per-producer SPSC sub-ring in the grid is
    ///   empty (cross-consumer claims are committed by sub-ring
    ///   pops, so an empty grid means every slot has been
    ///   consumed).
    /// - Vyukov: producer_seq == consumer_seq.
    ///
    /// Used by capacity-morph wrappers to decide whether a stale
    /// backing can be dropped. Conservative: a value returning
    /// `true` is guaranteed empty at the moment of observation
    /// across all sub-rings; concurrent producers writing into the
    /// active shape during the check cannot affect a stale-only
    /// caller because producers only target whichever Arc the
    /// wrapper's SwapCell currently holds.
    pub fn is_empty(&self) -> bool {
        if self
            .other_used_shapes(self.current_shape())
            .any(|used| !self.backing_is_empty(used))
        {
            return false;
        }
        self.backing_is_empty(self.current_shape())
    }

    /// Shape-aware approximate item count across every backing
    /// currently in use (sum for composed shapes; single ring for
    /// SPSC / Vyukov). Used by sidecar policies to compute fill
    /// ratio and decide whether to grow / shrink capacity.
    pub fn approx_len(&self) -> usize {
        let current = self.current_shape();
        let carried: usize = self
            .other_used_shapes(current)
            .map(|used| self.backing_approx_len(used))
            .sum();
        carried + self.backing_approx_len(current)
    }

    fn backing_approx_len(&self, shape: RingShape) -> usize {
        match shape {
            RingShape::Spsc => self.spsc.approx_len(),
            RingShape::Mpsc => self.mpsc.rings.load().iter().map(|r| r.approx_len()).sum(),
            RingShape::Mpmc => self.mpmc.rings.load().iter().map(|r| r.approx_len()).sum(),
            RingShape::Vyukov => self.vyukov.approx_len(),
        }
    }

    /// Capacity of a single underlying sub-ring (per-producer slot
    /// count). Composed shapes have N or N*M such sub-rings; the
    /// total slot inventory is `sub_ring_capacity() * n_sub_rings`.
    /// For SPSC / Vyukov this is the ring's full capacity.
    pub fn sub_ring_capacity(&self) -> usize {
        match self.current_shape() {
            RingShape::Spsc => self.spsc.capacity(),
            RingShape::Mpsc => self.mpsc.rings.load().first().map(|r| r.capacity()).unwrap_or(0),
            RingShape::Mpmc => self.mpmc.rings.load().first().map(|r| r.capacity()).unwrap_or(0),
            RingShape::Vyukov => self.vyukov.capacity(),
        }
    }

    /// Total slot inventory across every sub-ring this AdaptiveRing
    /// currently owns. For SPSC / Vyukov this is the same as
    /// `sub_ring_capacity()`. For MPSC / MPMC it is
    /// `sub_ring_capacity() * n_sub_rings`.
    pub fn total_slot_capacity(&self) -> usize {
        match self.current_shape() {
            RingShape::Spsc => self.spsc.capacity(),
            RingShape::Mpsc => self.mpsc.rings.load().iter().map(|r| r.capacity()).sum(),
            RingShape::Mpmc => self.mpmc.rings.load().iter().map(|r| r.capacity()).sum(),
            RingShape::Vyukov => self.vyukov.capacity(),
        }
    }

    /// Current pin generation. Pinned handles capture this at pin
    /// time; a non-equal current value means the pin is stale.
    pub fn pin_generation(&self) -> u64 {
        self.pin_generation.load(Ordering::Acquire)
    }

    /// Number of per-producer backings this ring pre-allocated at
    /// construction. A hint, not a ceiling: registration past it
    /// grows the backings on demand.
    pub fn max_producers(&self) -> usize { self.max_producers }

    /// Consumer-count hint captured at construction. Consumer slots
    /// are claimed dynamically up to the substrate ceiling.
    pub fn max_consumers(&self) -> usize { self.max_consumers }

    /// Per-producer backings currently published (pre-allocated +
    /// grown), shared across every attached process.
    pub fn published_producers(&self) -> usize {
        self.directory.published()
    }

    /// The ring's effective contract. Unbounded unless the caller
    /// declared one via [`with_contract`](Self::with_contract) - a
    /// declared contract is the only thing that makes registration
    /// fallible; the default grows on demand.
    pub fn contract(&self) -> crate::ring_contract::RingContract {
        self.contract.unwrap_or_else(crate::ring_contract::RingContract::unbounded)
    }

    /// Declare an explicit ring contract (builder; consumes self,
    /// like [`with_ordering_stamps`](Self::with_ordering_stamps)).
    /// The contract's count bounds become the attach-time admission
    /// check and its ordering / capacity constraints become the
    /// feasible-region filter a policy consults.
    pub fn with_contract(mut self, contract: crate::ring_contract::RingContract) -> Self {
        self.contract = Some(contract);
        self
    }

    /// Take a hold on this ring's backings, so the last live process to
    /// let go removes them: a file-backed ring's files, or a shm-backed
    /// ring's shared-memory names, whichever handle made each one.
    ///
    /// Off by default: a ring normally outlives the process that made
    /// it, which is the point of a cross-process ring. This is for the
    /// caller whose ring is scoped to a set of processes and who would
    /// otherwise leave files, or on Unix shared-memory names, behind when
    /// they all exit. A shm-backed ring's holders region is named in the
    /// ring's namespace beside its other regions.
    ///
    /// "Last" means the last live process, not the last handle within
    /// one. A holder whose process died without releasing is reaped by
    /// the same pid probe the peer slots use, so a crash cannot keep the
    /// files for ever and a slow holder cannot have them removed under
    /// it. `max_holders` is the caller's to choose because the substrate
    /// has no limit on processes holding a ring.
    ///
    /// Every process sharing the ring calls this, or the count is wrong:
    /// one that attaches without taking a hold is invisible to the last
    /// holder and its files can go while it is still using them.
    ///
    /// The holders error is returned whole rather than folded into
    /// [`RingError`]: a region built for a different holder count, a
    /// table whose every slot is held, and a disk that refused the
    /// region are three different things for the caller to do, and one
    /// error for all three would let none of them be acted on.
    /// `also_remove` names suffixes a layer above this one keeps beside
    /// the ring - the C ABI's two wakers and its notifier record - which
    /// the last holder removes along with the ring's own. Without them
    /// the removal is partial in a way only that layer can see: the ring
    /// takes its backings and leaves the files it never created, so a
    /// caller who asked for the prefix to be cleaned finds three of them
    /// still there. Suffixes rather than paths, because the prefix is
    /// the ring's to know: each is appended to the path prefix of a
    /// file-backed ring and to the name prefix of a shm-backed one.
    pub fn with_last_holder(
        mut self,
        max_holders: usize,
        on_last: crate::ring_holders::LastHolder,
        also_remove: &[&str],
    ) -> Result<Self, LastHolderError> {
        use crate::ring_holders::RingHolders;
        let holders = match &self.backing_id {
            BackingId::File { prefix, .. } => RingHolders::create_or_attach(
                with_suffix(prefix, ".holders.bin"),
                max_holders,
                on_last,
            ),
            BackingId::Shm { prefix, ns, sddl, .. } => RingHolders::create_or_attach_shm(
                &format!("{prefix}_holders"),
                *ns,
                sddl.as_deref(),
                max_holders,
                on_last,
            ),
            BackingId::Anon => return Err(LastHolderError::NoBackingFiles),
        }
        .map_err(LastHolderError::Region)?;
        self.also_remove_on_last =
            also_remove.iter().map(|s| (*s).to_string()).collect();
        self.holders = Some(holders);
        Ok(self)
    }

    /// Processes holding this ring, this one included, or `None` when
    /// the caller did not ask for holds.
    pub fn holders(&self) -> Option<usize> {
        self.holders.as_ref().map(|h| h.live())
    }

    /// Map a policy's proposed shape to the nearest contract-legal one,
    /// so an auto-morph cannot violate the declared ordering contract
    /// by construction. A `Fifo` contract forbids the partitioned
    /// per-producer-lane shapes ([`Mpsc`](RingShape::Mpsc),
    /// [`Mpmc`](RingShape::Mpmc), which interleave producers); the
    /// order-preserving substitute is [`Vyukov`](RingShape::Vyukov) on
    /// an unstamped ring. A stamped ring keeps the proposed shape - its
    /// global order is served by the `MergeStrict` flag, not a Vyukov
    /// morph (whose 56-byte slots do not fit the stamped 64-byte
    /// layout). Under the default (unbounded) contract this is the
    /// identity, so non-declaring rings are unaffected.
    pub fn contract_filtered_shape(&self, target: RingShape) -> RingShape {
        if self.contract().permits_shape(target) {
            return target;
        }
        if self.ordering.is_none() {
            RingShape::Vyukov
        } else {
            target
        }
    }

    /// Re-morph the composed shape to the current active peer counts
    /// (read from the shared directory, so registrations in other
    /// processes drive this process's shape too). Called from every
    /// register / unregister and from the topology sync slow path -
    /// no background thread required. Suppressed when the caller
    /// pinned the shape ([`pin_shape`](Self::pin_shape) or an
    /// explicit [`morph_to`](Self::morph_to)), and never disturbs a
    /// `Vyukov` shape - that is an ordering decision, not a count
    /// decision. Returns `false` when a needed morph was refused, as
    /// a stamped ring refuses the `Vyukov` shape, and the caller then
    /// leaves the epoch unsynced so the next op retries.
    fn reshape_for_counts(&self) -> bool {
        if !self.shape_auto.load(Ordering::Relaxed)
            || self.current_shape() == RingShape::Vyukov
        {
            return true;
        }
        // The bitmaps are read before the counts, never after. A claim
        // raises the count and then takes the bit, so a bit seen at some
        // instant was counted before it and a count read afterward
        // includes it. Reading the count first lets a claim land between
        // the two and print a disagreement that says nothing about what
        // the decision was taken on.
        #[cfg(debug_assertions)]
        let claimed = self.directory.claimed_populations();
        let p = self.directory.active_producers();
        let c = self.directory.active_consumers();
        if let Some(target) = DefaultRingShapePolicy::target_shape(p, c)
            && target != self.current_shape()
        {
            // The counts this morph was decided on, recorded beside the
            // morph itself, and beside them what the bitmaps held when
            // they were read - which was before the counts, so the pair
            // means something. A dump showing a single-producer shape
            // taken while several producers are registered otherwise
            // leaves no way to tell a wrong policy from a wrong count.
            #[cfg(debug_assertions)]
            {
                crate::ring_trace::note(crate::ring_trace::What::Counts, usize::MAX, p, c);
                crate::ring_trace::note(
                    crate::ring_trace::What::Claimed,
                    usize::MAX,
                    claimed.0,
                    claimed.1,
                );
            }
            return self.morph_shape(self.contract_filtered_shape(target)).is_ok();
        }
        true
    }

    /// Pin the composed shape: stop the automatic reshape-on-register so
    /// the ring holds whatever shape it currently has. The user override
    /// for callers that want a fixed shape. An explicit
    /// [`morph_to`](Self::morph_to) pins implicitly.
    pub fn pin_shape(&self) {
        self.shape_auto.store(false, Ordering::Relaxed);
    }

    /// Resume the automatic shape (undo [`pin_shape`](Self::pin_shape)
    /// / an explicit morph) and re-track the live peer counts. Unlike
    /// the automatic reshape - which never disturbs a Vyukov shape -
    /// this explicit resume does morph a Vyukov ring back to the
    /// counts-based composed shape (that is what resuming means).
    pub fn resume_auto_shape(&self) {
        self.shape_auto.store(true, Ordering::Relaxed);
        let p = self.directory.active_producers();
        let c = self.directory.active_consumers();
        if let Some(target) = DefaultRingShapePolicy::target_shape(p, c)
            && self.morph_shape(self.contract_filtered_shape(target)).is_err()
        {
            // The resume has no result to return; the refused morph is
            // counted in morph_refusals().
            self.note_morph_refusal();
        }
    }

    /// Whether the composed shape auto-morphs to the active peer counts
    /// (the default). `false` after [`pin_shape`](Self::pin_shape) or an
    /// explicit [`morph_to`](Self::morph_to).
    pub fn shape_is_auto(&self) -> bool {
        self.shape_auto.load(Ordering::Relaxed)
    }

    /// One relaxed load on the shared topology epoch; on change, run
    /// the sync slow path (grow local arrays, reshape). Called at the
    /// top of every adaptive-path op so cross-process registrations
    /// propagate with no background thread, and by a sidecar's scan so a
    /// handle whose caller is making no calls still holds what other
    /// handles publish.
    #[inline]
    pub(crate) fn ensure_synced(&self) {
        let e = self.directory.epoch();
        if e != self.synced_epoch.load(Ordering::Relaxed) {
            self.sync_topology(e);
        }
    }

    #[cold]
    fn sync_topology(&self, epoch: u64) {
        self.directory.reap_dead_peers();
        self.designate_single_reader();
        self.adopt_frame_region();
        // A pair is published only once its maker has laid it out, so one
        // this handle cannot open now does not open by asking again on
        // every op: the failure is named once for this topology, and the
        // pairs are looked for again when the topology next changes.
        if let Err(e) = self.refresh_local_arrays() {
            eprintln!(
                "subetha: {} could not open every per-producer pair other handles published, \
                 so what their producers send is not received through this handle: {e:?}",
                self.backing_id.label(),
            );
        }
        let shape_ok = self.reshape_for_counts();
        if shape_ok {
            // Reaping / a racing registrant may have advanced the
            // epoch since `epoch` was read; store the older value so
            // the next op re-syncs to the newer state.
            self.synced_epoch.store(epoch, Ordering::Relaxed);
        }
    }

    /// Open (or, for the grower, create) local handles for every
    /// published per-producer backing this process has not mapped
    /// yet. Growth bumps the pin generation so outstanding pins
    /// re-acquire and see the new backings. A pair that fails to open
    /// stops the walk, and the pairs before it are kept: held, a Windows
    /// section outlives the handle that made it.
    fn refresh_local_arrays(&self) -> Result<(), RingError> {
        let published = self.directory.published();
        let from = self.held_pair_count();
        if from >= published {
            return Ok(());
        }
        let mut pairs = Vec::with_capacity(published - from);
        let mut failed = None;
        for i in from..published {
            match self.open_ring_backing(i) {
                Ok(pair) => pairs.push(pair),
                Err(e) => {
                    failed = Some(e);
                    break;
                }
            }
        }
        self.append_pairs(from, pairs);
        match failed {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// How many per-producer pairs this handle holds open.
    #[cfg(test)]
    pub(crate) fn held_pairs(&self) -> usize {
        self.mpsc.rings.load().len()
    }

    /// The per-producer pairs both local arrays hold. The arrays grow one
    /// after the other, so while a thread is between its two appends the
    /// shorter one is what this handle holds in full.
    fn held_pair_count(&self) -> usize {
        self.mpsc.rings.load().len().min(self.mpmc.rings.load().len())
    }

    /// Append `pairs`, the backings of producer slots `from` upward, to
    /// the local arrays. Each array takes only the slots it does not
    /// hold yet: a slot another thread appended first keeps that
    /// thread's backing, and the one opened here for it drops. Bumps the
    /// pin generation when either array grew.
    fn append_pairs(&self, from: usize, pairs: Vec<(Arc<SpscRingCore>, Arc<SpscRingCore>)>) {
        let (mpsc, mpmc): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let grew_mpsc = append_missing(&self.mpsc.rings, from, &mpsc);
        let grew_mpmc = append_missing(&self.mpmc.rings, from, &mpmc);
        if grew_mpsc || grew_mpmc {
            self.pin_generation.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Open the published backing pair for producer slot `i` created
    /// by another process (file / shm locales; anonymous backings are
    /// single-instance so their published set is always local).
    fn open_ring_backing(
        &self,
        i: usize,
    ) -> Result<(Arc<SpscRingCore>, Arc<SpscRingCore>), RingError> {
        match &self.backing_id {
            BackingId::File { prefix, .. } => {
                let a = SpscRingCore::open(
                    with_suffix(prefix, &format!(".mpsc.{i}.bin")), self.capacity)?;
                let b = SpscRingCore::open(
                    with_suffix(prefix, &format!(".mpmc.{i}.bin")), self.capacity)?;
                Ok((Arc::new(a), Arc::new(b)))
            }
            BackingId::Shm { prefix, ns, sddl, .. } => open_published_pair(
                prefix, i, self.capacity, *ns, sddl.as_deref(), &self.directory,
            ),
            // Anonymous backings cannot be published by a peer: any
            // growth on this instance created them locally already.
            BackingId::Anon => Err(RingError::IoError(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "an anonymous ring publishes no backing for a peer to open",
            ))),
        }
    }

    /// Make the backing pair for producer slot `i`, or attach the pair
    /// another grower, in this process or another, made first. A file
    /// pair is created or attached; a shared-memory pair goes through the
    /// layout handshake, so of two growers laying one region out, one
    /// lays it out and the other attaches it. An anonymous pair is this
    /// handle's alone, and one built for a slot another thread appended
    /// first drops unused.
    fn create_ring_backing(
        &self,
        i: usize,
    ) -> Result<(Arc<SpscRingCore>, Arc<SpscRingCore>), RingError> {
        match &self.backing_id {
            BackingId::Anon => {
                let a = SpscRingCore::create_anon(self.capacity)?;
                let b = SpscRingCore::create_anon(self.capacity)?;
                Ok((Arc::new(a), Arc::new(b)))
            }
            BackingId::File { prefix, .. } => {
                let a = SpscRingCore::create(
                    with_suffix(prefix, &format!(".mpsc.{i}.bin")), self.capacity)?;
                let b = SpscRingCore::create(
                    with_suffix(prefix, &format!(".mpmc.{i}.bin")), self.capacity)?;
                Ok((Arc::new(a), Arc::new(b)))
            }
            BackingId::Shm { prefix, ns, sddl, .. } => {
                let size = crate::spsc_ring::spsc_ring_file_size(self.capacity);
                let shm_a = ring_region(&format!("{prefix}_mpsc_{i}"), size, *ns, sddl.as_deref())?;
                let shm_b = ring_region(&format!("{prefix}_mpmc_{i}"), size, *ns, sddl.as_deref())?;
                let a = SpscRingCore::create_or_open_from_shm(shm_a, self.capacity)?;
                let b = SpscRingCore::create_or_open_from_shm(shm_b, self.capacity)?;
                Ok((Arc::new(a), Arc::new(b)))
            }
        }
    }

    /// Grow the per-producer backings so slots `< want` all exist:
    /// open the pairs other growers published, make the rest, append
    /// them to the local arrays, then publish the new count (Release) so
    /// other processes open them on their next epoch sync. Growers run
    /// side by side, in this process and in others: each slot keeps one
    /// layout, and each local array keeps the first backing appended for
    /// it.
    fn grow_rings_to(&self, want: usize) -> Result<(), RingError> {
        let published = self.directory.published();
        let from = self.held_pair_count();
        let mut pairs = Vec::with_capacity(want.saturating_sub(from));
        for i in from..want {
            pairs.push(if i < published {
                self.open_ring_backing(i)?
            } else {
                self.create_ring_backing(i)?
            });
        }
        self.append_pairs(from, pairs);
        if want > published {
            self.directory.publish_rings(want);
        }
        Ok(())
    }

    /// Register a new producer. Returns its `producer_id` - a shared
    /// slot claim visible to every attached process. Registration
    /// grows the ring on demand (new per-producer backings past the
    /// construction hint) and auto-morphs the composed shape to the
    /// new peer counts; it fails only under a caller-declared
    /// contract ceiling ([`with_contract`](Self::with_contract)) or at
    /// the substrate slot ceiling
    /// ([`PRODUCER_SLOT_CEILING`](crate::peer_directory::PRODUCER_SLOT_CEILING)
    /// concurrent producers). The id stays valid until
    /// [`unregister_producer`](Self::unregister_producer).
    pub fn register_producer(&self) -> Result<usize, AdaptiveError> {
        let slot = self.directory.claim_producer_slot()
            .ok_or(AdaptiveError::TooManyProducers)?;
        if let Some(g) = self.contract
            && !g.permits_producer(self.directory.active_producers() - 1)
        {
            self.directory.release_producer_slot(slot);
            return Err(AdaptiveError::TooManyProducers);
        }
        if slot >= self.directory.published()
            && let Err(e) = self.grow_rings_to(slot + 1)
        {
            self.directory.release_producer_slot(slot);
            return Err(AdaptiveError::GrowthFailed(e));
        }
        #[cfg(debug_assertions)]
        crate::ring_trace::note(crate::ring_trace::What::RegisteredProducer, usize::MAX, slot, 0);
        self.producer_admitted();
        Ok(slot)
    }

    /// Carry the producer `producer_id`, registered on another ring, onto
    /// this one under the same id, for a wrapper that moves its producers
    /// from backing to backing. The id was admitted where it was
    /// registered, so no contract ceiling applies here. Answers whether
    /// this call claimed it: an id already held here is left as it is.
    /// When the ring the id needs cannot be made the claim stays, so the
    /// shape still counts the producer, and this answers `GrowthFailed`.
    pub(crate) fn carry_producer(&self, producer_id: usize) -> Result<bool, AdaptiveError> {
        if producer_id >= crate::peer_directory::PRODUCER_SLOT_CEILING {
            return Err(AdaptiveError::TooManyProducers);
        }
        if !self.directory.claim_producer_slot_at(producer_id) {
            return Ok(false);
        }
        let grown = if producer_id < self.directory.published() {
            Ok(())
        } else {
            self.grow_rings_to(producer_id + 1)
        };
        #[cfg(debug_assertions)]
        crate::ring_trace::note(crate::ring_trace::What::RegisteredProducer, usize::MAX, producer_id, 0);
        self.producer_admitted();
        grown.map(|()| true).map_err(AdaptiveError::GrowthFailed)
    }

    /// The producer ids registered right now, across every process.
    pub(crate) fn producer_ids(&self) -> Vec<usize> {
        self.directory.claimed_producer_slots()
    }

    /// What follows a producer's claim once it is admitted: the topology
    /// sync and the shape its count calls for.
    fn producer_admitted(&self) {
        self.ensure_synced();
        self.reshape_for_counts();
    }

    /// Unregister a producer slot. Caller passes the id returned
    /// from [`register_producer`](Self::register_producer). The slot
    /// recycles; its backing (and any undrained backlog) stays until
    /// the consumer drains it.
    pub fn unregister_producer(&self, producer_id: usize) {
        // Noted before the release, so a dump reads the departure ahead
        // of the morph it goes on to cause rather than beside it.
        #[cfg(debug_assertions)]
        crate::ring_trace::note(
            crate::ring_trace::What::UnregisteredProducer,
            usize::MAX,
            producer_id,
            0,
        );
        self.directory.release_producer_slot(producer_id);
        self.reshape_for_counts();
    }

    /// Register a new consumer. Returns its `consumer_id` - a shared
    /// slot claim visible to every attached process. Rebalances MPMC
    /// ring ownership toward the new consumer set and auto-morphs
    /// the shape. Fails only under a caller-declared contract ceiling
    /// or at the substrate consumer-slot ceiling
    /// ([`CONSUMER_SLOT_CEILING`]).
    pub fn register_consumer(&self) -> Result<usize, AdaptiveError> {
        let slot = self.directory.claim_consumer_slot()
            .ok_or(AdaptiveError::TooManyConsumers)?;
        if let Some(g) = self.contract
            && !g.permits_consumer(self.directory.active_consumers() - 1)
        {
            self.directory.release_consumer_slot(slot);
            return Err(AdaptiveError::TooManyConsumers);
        }
        #[cfg(debug_assertions)]
        crate::ring_trace::note(crate::ring_trace::What::Registered, usize::MAX, slot, 0);
        self.consumer_admitted();
        Ok(slot)
    }

    /// Carry the consumer `consumer_id`, registered on another ring, onto
    /// this one under the same id, as
    /// [`carry_producer`](Self::carry_producer) carries a producer.
    /// Answers whether this call claimed it.
    pub(crate) fn carry_consumer(&self, consumer_id: usize) -> Result<bool, AdaptiveError> {
        if consumer_id >= CONSUMER_SLOT_CEILING {
            return Err(AdaptiveError::TooManyConsumers);
        }
        if !self.directory.claim_consumer_slot_at(consumer_id) {
            return Ok(false);
        }
        #[cfg(debug_assertions)]
        crate::ring_trace::note(crate::ring_trace::What::Registered, usize::MAX, consumer_id, 0);
        self.consumer_admitted();
        Ok(true)
    }

    /// The consumer ids registered right now, across every process.
    pub(crate) fn consumer_ids(&self) -> Vec<usize> {
        self.directory.claimed_consumer_slots().into_iter().map(usize::from).collect()
    }

    /// What follows a consumer's claim once it is admitted: the reader
    /// designation, the topology sync and the shape the counts call for.
    fn consumer_admitted(&self) {
        self.designate_single_reader();
        self.ensure_synced();
        self.reshape_for_counts();
    }

    /// Unregister a consumer slot. Any consumer takes any MPMC item, so
    /// nothing the leaving consumer would have taken waits on it. An id at
    /// or past [`CONSUMER_SLOT_CEILING`] names no consumer and is ignored.
    pub fn unregister_consumer(&self, consumer_id: usize) {
        if consumer_id >= CONSUMER_SLOT_CEILING {
            return;
        }
        #[cfg(debug_assertions)]
        crate::ring_trace::note(
            crate::ring_trace::What::Unregistered,
            usize::MAX,
            consumer_id,
            0,
        );
        self.directory.release_consumer_slot(consumer_id);
        self.designate_single_reader();
        self.reshape_for_counts();
    }

    /// Current active producer count (shared across processes).
    pub fn active_producers(&self) -> usize {
        self.directory.active_producers()
    }

    /// Current active consumer count (shared across processes).
    pub fn active_consumers(&self) -> usize {
        self.directory.active_consumers()
    }

    /// How many producer and consumer slots the directory's bitmaps say
    /// are claimed, which is the count
    /// [`active_producers`](Self::active_producers) and
    /// [`active_consumers`](Self::active_consumers) are maintained
    /// alongside rather than derived from. Reading both at one instant
    /// is what separates a counter that disagrees with the slots from
    /// slots that were genuinely not claimed yet.
    ///
    /// Carried only where the assertions that read it are, since both
    /// of its callers stand behind the same gate.
    #[cfg(debug_assertions)]
    pub(crate) fn claimed_populations(&self) -> (usize, usize) {
        self.directory.claimed_populations()
    }

    /// Whether this ring carries ordering stamps.
    pub fn is_stamped(&self) -> bool {
        self.ordering.is_some()
    }

    /// Stamp kind, when stamped.
    pub fn stamp_kind(&self) -> Option<StampKind> {
        self.ordering.as_ref().map(|o| o.region.stamp_kind())
    }

    /// Current ordering mode, when stamped. The mode atom lives in
    /// the MMF-resident ordering region, so every process attached
    /// to the ring reads the same value - deliberately unlike the
    /// process-local shape tag.
    pub fn ordering_mode(&self) -> Option<OrderingMode> {
        self.ordering.as_ref().map(|o| o.region.mode())
    }

    /// Flip the ordering mode. The ordered switch is one `Release`
    /// store: Off->On retroactively orders the in-flight backlog
    /// (stamps were already in the slots), On->Off is immediate. No
    /// drain, no data movement, and outstanding pins stay valid -
    /// the pinned pop consults the mode atom on every call.
    pub fn set_ordering_mode(&self, mode: OrderingMode) -> Result<(), RingError> {
        let ord = self.ordering.as_ref().ok_or(RingError::NotStamped)?;
        ord.region.set_mode(mode);
        Ok(())
    }

    /// Shape morphs the ring refused on a path that had no result to
    /// hand back - a resumed auto-shape, a deferred morph landing, a
    /// sidecar's policy - so the ring stayed in a shape the caller did
    /// not ask for.
    pub fn morph_refusals(&self) -> u64 {
        self.morph_refusals.load(Ordering::Relaxed)
    }

    /// Ordering-mode flips the ring refused on the same kind of path, so
    /// the ring stayed in a mode the caller did not ask for.
    pub fn mode_refusals(&self) -> u64 {
        self.mode_refusals.load(Ordering::Relaxed)
    }

    /// Record a refused morph on a path with nowhere to return it.
    pub(crate) fn note_morph_refusal(&self) {
        self.morph_refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a refused ordering-mode flip on a path with nowhere to
    /// return it.
    pub(crate) fn note_mode_refusal(&self) {
        self.mode_refusals.fetch_add(1, Ordering::Relaxed);
    }

    /// Cross-producer inversions observed at pop since the ordering
    /// region was created. Shared across processes.
    pub fn inversions(&self) -> u64 {
        self.ordering.as_ref().map(|o| o.region.inversions()).unwrap_or(0)
    }

    /// Watermark heartbeat for an idle producer (MergeStrict
    /// liveness). See [`OrderingRegion::refresh_watermark`].
    pub fn refresh_watermark(&self, producer_id: usize) -> Result<(), RingError> {
        let ord = self.ordering.as_ref().ok_or(RingError::NotStamped)?;
        if producer_id >= ord.region.max_producers() {
            return Err(RingError::PayloadTooLarge);
        }
        ord.region.refresh_watermark(producer_id);
        Ok(())
    }

    /// Terminal producer retirement: MergeStrict consumers stop
    /// waiting on this producer slot's silence permanently. Call on
    /// clean producer exit; the slot must not push afterward. See
    /// [`OrderingRegion::retire_producer`].
    pub fn retire_producer(&self, producer_id: usize) -> Result<(), RingError> {
        let ord = self.ordering.as_ref().ok_or(RingError::NotStamped)?;
        if producer_id >= ord.region.max_producers() {
            return Err(RingError::PayloadTooLarge);
        }
        ord.region.retire_producer(producer_id);
        Ok(())
    }

    /// Direct access to the ordering region for composing wrappers:
    /// capacity morphs seed the fresh backing's region from the old
    /// one so counter stamps stay monotone across the swap, and
    /// E2E harnesses read watermarks / the drainer token directly.
    pub fn ordering_region(&self) -> Option<&OrderingRegion> {
        self.ordering.as_ref().map(|o| &o.region)
    }

    /// Adaptive-path push. One Acquire load on the shape tag, one
    /// branch, then the native push on the matching backend.
    ///
    /// `producer_id` selects the producer ring for MPSC / MPMC
    /// shapes. For SPSC and Vyukov shapes the id is ignored (except
    /// on stamped rings, where it selects the producer's stamp line
    /// and must stay below `max_producers`).
    ///
    /// On stamped rings the payload cap is
    /// [`STAMPED_PAYLOAD_BYTES`] and the stamp is prepended
    /// transparently; the matching `try_recv` strips it.
    pub fn try_send(&self, producer_id: usize, payload: &[u8]) -> Result<(), RingError> {
        self.ensure_synced();
        let current = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        let shape = self.spsc_or_own(producer_id, self.lane_for(producer_id, current));
        if let Some(ord) = &self.ordering {
            let pushed = self.stamped_send_inner(ord, shape, producer_id, payload);
            if pushed.is_ok() {
                self.note_lane(producer_id, shape);
            }
            return pushed;
        }
        if shape != RingShape::Vyukov {
            plain_fits(payload)?;
        }
        let pushed = match shape {
            RingShape::Spsc => self.spsc.try_push(payload),
            RingShape::Mpsc => {
                let rings = self.mpsc.rings.load();
                let ring = rings.get(producer_id)
                    .ok_or(RingError::PayloadTooLarge)?; // misuse: producer_id out of range
                ring.try_push(payload)
            }
            RingShape::Mpmc => {
                let rings = self.mpmc.rings.load();
                let ring = rings.get(producer_id)
                    .ok_or(RingError::PayloadTooLarge)?;
                ring.try_push_image(&slot_image(payload))
            }
            RingShape::Vyukov => self.vyukov.try_push(payload),
        };
        if pushed.is_ok() {
            self.note_lane(producer_id, shape);
        }
        // Noted after the push lands, so the order against a morph in
        // the same dump is the order that decides whether the backing
        // this chose is still walked.
        #[cfg(debug_assertions)]
        if pushed.is_ok() {
            // The consumer column would otherwise repeat the producer id
            // the ring column already carries, so it holds the payload's
            // first two bytes instead. That is what lets a dump say which
            // item went into which backing: without it a lost item can be
            // placed in a morph window but never named.
            let tag = if payload.len() >= 2 {
                u16::from_le_bytes([payload[0], payload[1]]) as usize
            } else {
                0
            };
            crate::ring_trace::note(
                crate::ring_trace::What::Sent,
                producer_id,
                tag,
                shape as usize,
            );
        }
        pushed
    }

    /// The shape `producer_id`'s next push goes to: the shape of its last
    /// push while that lane still holds items, and `current` once the
    /// consumer has emptied it. Only this producer pushes into its lane, so
    /// an empty lane means the consumer has taken all it sent there.
    fn lane_for(&self, producer_id: usize, current: RingShape) -> RingShape {
        let Some(last) = self.lane_shape.get(producer_id) else {
            return current;
        };
        match last.load(Ordering::Relaxed) {
            0 => current,
            tag => {
                let last = RingShape::from_u8(tag - 1);
                if last == current || self.lane_is_empty(last, producer_id) {
                    current
                } else {
                    last
                }
            }
        }
    }

    /// Whether `producer_id`'s next push finds room in the lane it goes to,
    /// which can be a full lane of the shape the ring left while another
    /// shape has room.
    pub(crate) fn has_room_for(&self, producer_id: usize) -> bool {
        let current = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        match self.lane_for(producer_id, current) {
            RingShape::Spsc => self.spsc.approx_len() < self.spsc.capacity(),
            RingShape::Mpsc => self.mpsc.rings.load().get(producer_id).is_some_and(|r| r.approx_len() < r.capacity()),
            RingShape::Mpmc => self.mpmc.rings.load().get(producer_id).is_some_and(|r| r.approx_len() < r.capacity()),
            RingShape::Vyukov => self.vyukov.approx_len() < self.vyukov.capacity(),
        }
    }

    /// Whether a frame of `len` bytes sent under `hint` travels inline in
    /// its slot rather than in a block of the frame region.
    fn frame_inline(len: usize, hint: LayoutHint) -> bool {
        match hint {
            LayoutHint::ForceInline => true,
            LayoutHint::ForceOffset => false,
            LayoutHint::Auto => len <= Self::FRAME_INLINE_BUDGET,
        }
    }

    /// Whether `producer_id`'s next frame send of `len` bytes under `hint`
    /// can land now: its lane has room and, for a frame that travels in a
    /// block of the frame region, a block is free.
    pub(crate) fn has_frame_room_for(&self, producer_id: usize, len: usize, hint: LayoutHint) -> bool {
        self.has_room_for(producer_id) && (Self::frame_inline(len, hint) || self.frame_region().has_free_block())
    }

    /// `shape`, the backing `producer_id`'s push goes to, with the SPSC core
    /// held by one producer: a producer whose push would land in SPSC while
    /// another holds the core pushes its own MPSC ring, which is marked
    /// walked first so a consumer drains it.
    #[inline]
    fn spsc_or_own(&self, producer_id: usize, shape: RingShape) -> RingShape {
        if shape != RingShape::Spsc || self.directory.claim_spsc(producer_id) {
            return shape;
        }
        if self.used_shapes.load(Ordering::Acquire) & (1 << RingShape::Mpsc as u8) == 0 {
            self.mark_shape_used(RingShape::Mpsc);
        }
        RingShape::Mpsc
    }

    /// Record that `producer_id`'s last push went to `shape`.
    fn note_lane(&self, producer_id: usize, shape: RingShape) {
        if let Some(last) = self.lane_shape.get(producer_id) {
            last.store(shape as u8 + 1, Ordering::Relaxed);
        }
    }

    /// Whether `producer_id`'s lane in `shape` holds nothing: the one SPSC
    /// ring, its own MPSC or MPMC ring, or the shared Vyukov ring, which
    /// holds every producer's items.
    fn lane_is_empty(&self, shape: RingShape, producer_id: usize) -> bool {
        match shape {
            RingShape::Spsc => self.spsc.approx_len() == 0,
            RingShape::Mpsc => self.mpsc.rings.load().get(producer_id).is_none_or(|r| r.approx_len() == 0),
            RingShape::Mpmc => self.mpmc.rings.load().get(producer_id).is_none_or(|r| r.approx_len() == 0),
            RingShape::Vyukov => self.vyukov.approx_len() == 0,
        }
    }

    /// Adaptive-path pop. `consumer_id` selects the consumer's
    /// round-robin partition for the MPMC shape. For SPSC, MPSC,
    /// and Vyukov shapes the id is ignored (one consumer).
    ///
    /// On stamped rings this is the ordering-aware pop: the stamp
    /// is stripped (callers see payload bytes only, `Ok(56)`), the
    /// inversion counter runs, and when the ordering mode is
    /// `MergeByStamp` / `MergeStrict` the pop k-way-merges ring
    /// heads by stamp, claiming the head it takes by compare-and-swap.
    pub fn try_recv(&self, consumer_id: usize, out: &mut [u8]) -> Result<usize, RingError> {
        self.ensure_synced();
        let shape = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        if let Some(ord) = &self.ordering {
            return self.ordered_recv_inner(ord, shape, consumer_id, out)
                .map(|(n, _stamp)| n);
        }
        // Every shape the ring has left drains before the current one, so
        // a morph strands nothing. A producer moves to a new shape only
        // once its lane in the old one is empty, so its items keep their
        // order; items of different producers have none to keep.
        for used in self.other_used_shapes(shape) {
            if !self.may_walk_stale(used, consumer_id) {
                continue;
            }
            match self.shape_pop(used, consumer_id, out) {
                Ok(n) => return Ok(n),
                // Nothing carried in that one; the walk moves on.
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
        }
        self.shape_pop(shape, consumer_id, out)
    }

    /// Largest record stored inline in a ring slot by the frame path.
    /// Conservative across shapes: the smallest slot payload (Vyukov's
    /// [`PAYLOAD_BYTES`] = 56) minus the 5-byte frame header (a class
    /// byte plus a `u32` length), so an inlined record fits any shape's
    /// slot no matter how the ring morphs.
    pub const FRAME_INLINE_BUDGET: usize = PAYLOAD_BYTES - 5;

    /// Block size of the lazily-created payload region. A frame larger
    /// than both the inline budget and this is rejected with
    /// [`RingError::PayloadTooLarge`]; size the region explicitly with
    /// [`with_frames`](Self::with_frames) for larger records.
    pub const FRAME_DEFAULT_BLOCK_SIZE: usize = 8192;

    /// Pre-create and size the frame payload region. Optional: the
    /// region is otherwise created lazily at
    /// [`FRAME_DEFAULT_BLOCK_SIZE`](Self::FRAME_DEFAULT_BLOCK_SIZE)
    /// the first time a record is too large to inline. No-op if this
    /// handle already holds the region, as it does once it has sent an
    /// oversized frame, received one, or opened at a sync the region
    /// another handle made. Returns the ring for chaining.
    pub fn with_frames(self, block_size: usize, block_count: usize) -> Self {
        self.frame_region
            .get_or_init(|| self.build_frame_region(block_size, block_count));
        self
    }

    fn frame_region(&self) -> &FrameRegion {
        self.frame_region.get_or_init(|| {
            let blocks = self.spsc.capacity().max(16);
            self.build_frame_region(Self::FRAME_DEFAULT_BLOCK_SIZE, blocks)
        })
    }

    /// Build the payload region on the same locale as the ring's own
    /// backings, so offset frames cross a process boundary. An Anon ring
    /// gets a private in-process region; a file- or shm-backed ring gets
    /// a shared region named off the backing prefix (`<prefix>.frames.bin`
    /// / `<prefix>_frames`) that every process attached to the ring maps.
    ///
    /// The region's locale must match the ring's: a payload above the
    /// inline budget spills there, so a private anon region under a file-
    /// or shm-backed ring would put the bytes somewhere the peer process
    /// cannot map, and no offset frame would cross the boundary.
    ///
    /// The region is created lazily on the first offset frame - the
    /// producer create-or-opens it before pushing the descriptor. A shm
    /// ring's maker then bumps the topology epoch, so every other handle
    /// opens the region at its next sync, the sidecar's scan included,
    /// and holds it from then on; a receiver only ever opens it (see
    /// [`frame_region_to_read`](Self::frame_region_to_read)).
    fn build_frame_region(&self, block_size: usize, block_count: usize) -> Arc<FrameRegion> {
        let region = match &self.backing_id {
            BackingId::Anon => FrameRegion::create_anon(block_size, block_count),
            // Whichever handle sends the first oversized frame makes this
            // region, a peer that attached included, and its name is kept
            // with the ring's others rather than going when that handle
            // drops.
            BackingId::Shm { prefix, ns, sddl, .. } => FrameRegion::create_or_open_shm_secured(
                &format!("{prefix}_frames"),
                block_size,
                block_count,
                *ns,
                sddl.as_deref(),
            )
            .map(|mut region| {
                region.keep_name();
                self.directory.bump_epoch();
                region
            }),
            BackingId::File { prefix, .. } => FrameRegion::create_or_open_file(
                with_suffix(prefix, ".frames.bin"),
                block_size,
                block_count,
            ),
        };
        Arc::new(region.expect("frame region create-or-open"))
    }

    /// The payload region an offset frame's descriptor points into, for a
    /// receiver: the one this handle holds, or the ring's own opened as it
    /// stands. A receiver never makes one, so a region that is gone is an
    /// error rather than an empty region of its own read as the payload.
    fn frame_region_to_read(&self) -> Result<&FrameRegion, RingError> {
        if let Some(region) = self.frame_region.get() {
            return Ok(region);
        }
        let region = match &self.backing_id {
            BackingId::Anon => return Ok(self.frame_region()),
            BackingId::Shm { prefix, ns, sddl, .. } => {
                FrameRegion::open_shm_as_found(&format!("{prefix}_frames"), *ns, sddl.as_deref())?
            }
            BackingId::File { prefix, .. } => {
                FrameRegion::open_file_as_found(with_suffix(prefix, ".frames.bin"))?
            }
        };
        Ok(self.frame_region.get_or_init(|| Arc::new(region)))
    }

    /// Open the ring's shm payload region once another handle has made
    /// it, so this handle holds every region of the ring and not only the
    /// ones it has used. On Windows a section lasts only while some handle
    /// maps it, and the handle that made it may leave first.
    fn adopt_frame_region(&self) {
        if self.frame_region.get().is_some() {
            return;
        }
        let BackingId::Shm { prefix, ns, sddl, .. } = &self.backing_id else {
            return;
        };
        match FrameRegion::open_shm_as_found(&format!("{prefix}_frames"), *ns, sddl.as_deref()) {
            Ok(region) => {
                // Another thread of this handle set it first; that one stands.
                if let Err(extra) = self.frame_region.set(Arc::new(region)) {
                    drop(extra);
                }
            }
            // Not made yet, or its maker is still laying it out: the sync
            // after the maker's epoch bump looks again.
            Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(RingError::LayoutMismatch(_)) => {}
            Err(e) => eprintln!("subetha: the payload region of {prefix} could not be opened: {e:?}"),
        }
    }

    /// Frame-path send: carries any payload size on whatever shape the
    /// ring is in. Records up to
    /// [`FRAME_INLINE_BUDGET`](Self::FRAME_INLINE_BUDGET) go inline in
    /// the ring slot; larger ones spill to the shared payload region
    /// and the slot carries the block index. Returns which path the
    /// record took. `producer_id` selects the backing ring for MPSC /
    /// MPMC exactly as [`try_send`](Self::try_send). The same call
    /// works at every shape because the descriptor rides the slot and
    /// the region is multi-producer / multi-consumer safe.
    ///
    /// Not available on stamped (ordering) rings - frames and stamps
    /// both claim the slot head, so they are mutually exclusive;
    /// returns [`RingError::Stamped`] there.
    pub fn send_frame(&self, producer_id: usize, payload: &[u8])
        -> Result<FrameClass, RingError>
    {
        self.send_frame_as(producer_id, payload, LayoutHint::Auto)
    }

    /// [`send_frame`](Self::send_frame) with an explicit layout
    /// override ([`LayoutHint::ForceInline`] / [`LayoutHint::ForceOffset`]).
    pub fn send_frame_as(&self, producer_id: usize, payload: &[u8], hint: LayoutHint)
        -> Result<FrameClass, RingError>
    {
        if self.ordering.is_some() {
            return Err(RingError::Stamped);
        }
        if matches!(hint, LayoutHint::ForceInline) && payload.len() > Self::FRAME_INLINE_BUDGET {
            return Err(RingError::PayloadTooLarge);
        }
        let inline = Self::frame_inline(payload.len(), hint);
        let len = payload.len() as u32;
        if inline {
            // [class:u8][len:u32][payload bytes]; fits the 56-byte
            // Vyukov slot, so it fits every shape's slot.
            let mut buf = [0u8; PAYLOAD_BYTES];
            buf[0] = FrameClass::Inline as u8;
            buf[1..5].copy_from_slice(&len.to_le_bytes());
            buf[5..5 + payload.len()].copy_from_slice(payload);
            self.send_kind(producer_id, &buf[..5 + payload.len()], KIND_INLINE_FRAME)?;
            Ok(FrameClass::Inline)
        } else {
            let region = self.frame_region();
            if payload.len() > region.block_size() {
                return Err(RingError::PayloadTooLarge);
            }
            let (idx, held) = region.alloc_tagged().ok_or(RingError::Full)?;
            // Refused only for an index past the region or a payload past the
            // block, both ruled out above; the block goes back either way.
            if !region.write_block(idx, payload) {
                region.free_tagged(idx, held);
                return Err(RingError::PayloadTooLarge);
            }
            // [class:u8][len:u32][block_idx:u32][region instance:u64][allocation tag:u64]
            let mut buf = [0u8; 25];
            buf[0] = FrameClass::Offset as u8;
            buf[1..5].copy_from_slice(&len.to_le_bytes());
            buf[5..9].copy_from_slice(&idx.to_le_bytes());
            buf[9..17].copy_from_slice(&region.instance().to_le_bytes());
            buf[17..25].copy_from_slice(&held.to_le_bytes());
            match self.send_kind(producer_id, &buf, KIND_OFFSET_FRAME) {
                Ok(()) => Ok(FrameClass::Offset),
                Err(e) => {
                    // Descriptor push failed (ring full): return the
                    // block so it is not leaked.
                    region.free_tagged(idx, held);
                    Err(e)
                }
            }
        }
    }

    /// Frame-path recv: counterpart to [`send_frame`](Self::send_frame).
    /// Clears `out` and
    /// fills it with the record's payload, transparently reading the
    /// payload region and freeing its block for offset records. Returns
    /// which path the record took. `consumer_id` selects the consumer
    /// partition for MPMC as [`try_recv`](Self::try_recv). Not available
    /// on stamped rings.
    ///
    /// An offset record whose payload region has gone is taken off the
    /// ring and returns `IoError(NotFound)`, because its payload went with
    /// the region. On Windows that is a region the handle that made it
    /// took with it, leaving before any other handle opened it, whether
    /// the name is now absent or a later sender has made a new region
    /// under it; on Unix, a region whose name was removed while the ring
    /// was in use and made again.
    ///
    /// A plain item next on the ring stays there, for
    /// [`recv_any`](Self::recv_any) or [`try_recv`](Self::try_recv), and the
    /// call returns [`RingError::NotAFrame`]. A frame that fails its checks
    /// is taken off and refused with `IoError(InvalidData)`, reading and
    /// freeing nothing: a kind and class that disagree, an inline length
    /// past [`FRAME_INLINE_BUDGET`](Self::FRAME_INLINE_BUDGET), or an offset
    /// descriptor naming no region, a block past the region, a length past
    /// the block, or a block that does not carry the descriptor's
    /// allocation tag.
    pub fn recv_frame(&self, consumer_id: usize, out: &mut Vec<u8>)
        -> Result<FrameClass, RingError>
    {
        if self.ordering.is_some() {
            return Err(RingError::Stamped);
        }
        // SPSC_PAYLOAD_BYTES (64) holds any shape's slot.
        let mut slot = [0u8; SPSC_PAYLOAD_BYTES];
        let (_, kind) = self.recv_kind(consumer_id, &mut slot, &|kind| kind != KIND_PLAIN)?;
        self.decode_frame(kind, &slot, out)
    }

    /// Take the next item, a plain item or a frame, and say which. A plain
    /// item's bytes are its slot's payload: [`PLAIN_ITEM_BYTES`] on a shape
    /// built of Lamport cores, [`PAYLOAD_BYTES`] on the Vyukov shape. A
    /// frame's are its payload, read from the payload region and its block
    /// freed for an offset frame. `consumer_id` selects the consumer as for
    /// [`try_recv`](Self::try_recv). A frame that fails its checks is taken
    /// off and refused as [`recv_frame`](Self::recv_frame) refuses it. Not
    /// available on stamped rings.
    pub fn recv_any(&self, consumer_id: usize, out: &mut Vec<u8>) -> Result<RingItem, RingError> {
        if self.ordering.is_some() {
            return Err(RingError::Stamped);
        }
        let mut slot = [0u8; SPSC_PAYLOAD_BYTES];
        let (n, kind) = self.recv_kind(consumer_id, &mut slot, &|_| true)?;
        if kind == KIND_PLAIN {
            out.clear();
            out.extend_from_slice(&slot[..n.min(PLAIN_ITEM_BYTES)]);
            return Ok(RingItem::Plain);
        }
        self.decode_frame(kind, &slot, out).map(RingItem::Frame)
    }

    /// One slot of a kind `accept` takes, by the walk
    /// [`try_recv`](Self::try_recv) makes: every shape the ring has left,
    /// then the current one. Its bytes and kind; an item of a kind `accept`
    /// refuses stays on the ring and the call returns
    /// [`RingError::NotAFrame`].
    fn recv_kind(
        &self,
        consumer_id: usize,
        out: &mut [u8],
        accept: &impl Fn(u8) -> bool,
    ) -> Result<(usize, u8), RingError> {
        self.ensure_synced();
        let shape = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        for used in self.other_used_shapes(shape) {
            if !self.may_walk_stale(used, consumer_id) {
                continue;
            }
            match self.shape_pop_if(used, consumer_id, out, accept) {
                Ok(took) => return Ok(took),
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
        }
        self.shape_pop_if(shape, consumer_id, out, accept)
    }

    /// The next slot, of any kind, as another ring takes it back through
    /// [`send_kind`](Self::send_kind): the bytes of `out` that carry its
    /// item and its kind. Unstamped rings only.
    pub(crate) fn take_slot(&self, consumer_id: usize, out: &mut [u8]) -> Result<(usize, u8), RingError> {
        let (n, kind) = self.recv_kind(consumer_id, out, &|_| true)?;
        let room = if kind == KIND_PLAIN { PLAIN_ITEM_BYTES } else { PAYLOAD_BYTES };
        Ok((n.min(room), kind))
    }

    /// Push `payload` as an item of `kind`, which the slot carries where its
    /// backing has room: a Lamport slot's last byte, a Vyukov slot's
    /// sequence word. `producer_id` selects the backing as for
    /// [`try_send`](Self::try_send). `payload` is at most
    /// [`PLAIN_ITEM_BYTES`] on a Lamport shape and [`PAYLOAD_BYTES`] on the
    /// Vyukov shape.
    pub(crate) fn send_kind(&self, producer_id: usize, payload: &[u8], kind: u8) -> Result<(), RingError> {
        plain_fits(payload)?;
        self.ensure_synced();
        let current = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        let shape = self.spsc_or_own(producer_id, self.lane_for(producer_id, current));
        let mut image = [0u8; SPSC_PAYLOAD_BYTES];
        image[..payload.len()].copy_from_slice(payload);
        image[PLAIN_ITEM_BYTES] = kind;
        let pushed = match shape {
            RingShape::Spsc => self.spsc.try_push(&image),
            RingShape::Mpsc => {
                let rings = self.mpsc.rings.load();
                rings.get(producer_id).ok_or(RingError::PayloadTooLarge)?.try_push(&image)
            }
            RingShape::Mpmc => {
                let rings = self.mpmc.rings.load();
                rings.get(producer_id).ok_or(RingError::PayloadTooLarge)?.try_push_image(&image)
            }
            RingShape::Vyukov => self.vyukov.try_push_kind(payload, kind),
        };
        if pushed.is_ok() {
            self.note_lane(producer_id, shape);
        }
        pushed
    }

    /// The next item as the bridges ship it to a ring on another host. A
    /// plain item or an inline frame fills `record`: its bytes, zero to
    /// [`PLAIN_ITEM_BYTES`], then its kind in the last byte. An offset frame
    /// is taken as [`recv_frame`](Self::recv_frame) takes it, its payload
    /// into `frame` and its block freed, because the block is this host's.
    /// A stamped ring's items go as plain items without their stamps.
    #[cfg(any(feature = "tcp-bridge", feature = "quic-bridge"))]
    pub(crate) fn take_record(
        &self,
        consumer_id: usize,
        record: &mut [u8; SPSC_PAYLOAD_BYTES],
        frame: &mut Vec<u8>,
    ) -> Result<Took, RingError> {
        let (n, kind) = if self.ordering.is_some() {
            (self.try_recv(consumer_id, record)?, KIND_PLAIN)
        } else {
            self.recv_kind(consumer_id, record, &|_| true)?
        };
        if kind == KIND_OFFSET_FRAME {
            self.decode_frame(kind, record, frame)?;
            return Ok(Took::Frame);
        }
        let room = if kind == KIND_PLAIN { PLAIN_ITEM_BYTES } else { PAYLOAD_BYTES };
        record[n.min(room)..PLAIN_ITEM_BYTES].fill(0);
        record[PLAIN_ITEM_BYTES] = kind;
        Ok(Took::Record)
    }

    /// The largest frame a send carries: the payload region's block size,
    /// the region made now if a send has not made it yet, as the next
    /// oversized send would make it.
    #[cfg(any(feature = "tcp-bridge", feature = "quic-bridge"))]
    pub(crate) fn frame_capacity(&self) -> usize {
        self.frame_region().block_size()
    }

    /// Push a record [`take_record`](Self::take_record) made, as an item of
    /// the kind its last byte names: a plain item or an inline frame. A
    /// record naming any other kind is refused with
    /// [`RingError::InvalidArgument`], as is an inline frame on a stamped
    /// ring.
    #[cfg(any(feature = "tcp-bridge", feature = "quic-bridge"))]
    pub(crate) fn send_record(
        &self,
        producer_id: usize,
        record: &[u8; SPSC_PAYLOAD_BYTES],
    ) -> Result<(), RingError> {
        let kind = record[PLAIN_ITEM_BYTES];
        match kind {
            KIND_PLAIN if self.ordering.is_some() => self.try_send(producer_id, &record[..PLAIN_ITEM_BYTES]),
            KIND_PLAIN => self.send_kind(producer_id, &record[..PLAIN_ITEM_BYTES], kind),
            KIND_INLINE_FRAME if self.ordering.is_none() => self.send_kind(producer_id, &record[..PAYLOAD_BYTES], kind),
            KIND_INLINE_FRAME => Err(RingError::InvalidArgument("a stamped ring carries no frames")),
            _ => Err(RingError::InvalidArgument("a record names a kind a bridge does not carry")),
        }
    }

    /// The frame a slot of `kind` holds, onto `out` (cleared first): inline
    /// bytes, or an offset frame's payload, its block freed. A slot that
    /// fails a check is refused with `IoError(InvalidData)`, reading and
    /// freeing nothing.
    fn decode_frame(&self, kind: u8, slot: &[u8], out: &mut Vec<u8>) -> Result<FrameClass, RingError> {
        let len = u32::from_le_bytes([slot[1], slot[2], slot[3], slot[4]]) as usize;
        out.clear();
        if kind == KIND_INLINE_FRAME && slot[0] == FrameClass::Inline as u8 {
            if len > Self::FRAME_INLINE_BUDGET {
                return Err(crate::frame_region::not_a_frame("an inline frame's length is past the inline budget"));
            }
            out.extend_from_slice(&slot[5..5 + len]);
            return Ok(FrameClass::Inline);
        }
        if kind != KIND_OFFSET_FRAME || slot[0] != FrameClass::Offset as u8 {
            return Err(crate::frame_region::not_a_frame("the slot's kind and class name no frame"));
        }
        let idx = u32::from_le_bytes([slot[5], slot[6], slot[7], slot[8]]);
        let word = |at: usize| {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&slot[at..at + 8]);
            u64::from_le_bytes(bytes)
        };
        let (named, held) = (word(9), word(17));
        // Every region this build lays out draws a nonzero instance.
        if named == 0 {
            return Err(crate::frame_region::not_a_frame("the descriptor names no region"));
        }
        let region = self.frame_region_to_read()?;
        // Naming another laying-out, the frame was sent into a region that
        // has since gone and been replaced under the same name: the payload
        // went with the old region, and the block it names is the new
        // region's, so it is neither read nor freed.
        if named != region.instance() {
            return Err(RingError::IoError(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "the frame's payload went with a region since replaced under the same name",
            )));
        }
        region.take_tagged(idx, held, len, out)?;
        Ok(FrameClass::Offset)
    }

    /// As [`try_recv`](Self::try_recv) on a stamped ring, also
    /// returning the popped item's stamp. This is how consumers
    /// assert the ordering guarantee they paid for (monotone stamps
    /// under the merge modes) instead of trusting it. Returns
    /// [`RingError::NotStamped`] on unstamped rings.
    pub fn try_recv_with_stamp(
        &self,
        consumer_id: usize,
        out: &mut [u8],
    ) -> Result<(usize, u64), RingError> {
        let ord = self.ordering.as_ref().ok_or(RingError::NotStamped)?;
        let shape = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        self.ordered_recv_inner(ord, shape, consumer_id, out)
    }

    /// Stamped push: issue the producer's next stamp, lay out
    /// `[stamp; 8][payload; <=56]` and push to the active Lamport
    /// backing. The watermark advances whether the push lands or
    /// returns `Full` - a stamp that failed to publish will never
    /// appear, so advancing keeps the MergeStrict in-flight gate
    /// live.
    fn stamped_send_inner(
        &self,
        ord: &OrderingState,
        shape: RingShape,
        producer_id: usize,
        payload: &[u8],
    ) -> Result<(), RingError> {
        if payload.len() > STAMPED_PAYLOAD_BYTES {
            return Err(RingError::PayloadTooLarge);
        }
        if producer_id >= ord.region.max_producers() {
            return Err(RingError::PayloadTooLarge);
        }
        let mpsc_guard;
        let mpmc_guard;
        let ring: &SpscRingCore = match shape {
            RingShape::Spsc => &self.spsc,
            RingShape::Mpsc => {
                mpsc_guard = self.mpsc.rings.load();
                mpsc_guard.get(producer_id).ok_or(RingError::PayloadTooLarge)?
            }
            RingShape::Mpmc => {
                mpmc_guard = self.mpmc.rings.load();
                mpmc_guard.get(producer_id).ok_or(RingError::PayloadTooLarge)?
            }
            // Stamped rings never run the Vyukov backing: the
            // stamped 64-byte slot layout does not fit its 56-byte
            // slots. morph_to rejects the transition, so this arm is
            // a defensive layout error, not a reachable path.
            RingShape::Vyukov => return Err(RingError::Stamped),
        };
        let stamp = ord.region.next_stamp(producer_id);
        let mut buf = [0u8; SPSC_PAYLOAD_BYTES];
        buf[..STAMP_BYTES].copy_from_slice(&stamp.to_le_bytes());
        buf[STAMP_BYTES..STAMP_BYTES + payload.len()].copy_from_slice(payload);
        // A merge claims on every shape, so a stamped slot is always stored
        // for claiming consumers.
        let result = ring.try_push_image(&buf);
        ord.region.publish_watermark(producer_id, stamp);
        result
    }

    /// Stamped pop: strip the stamp, run the inversion counter, and
    /// dispatch per the live ordering mode. Returns the payload
    /// length and the popped stamp.
    fn ordered_recv_inner(
        &self,
        ord: &OrderingState,
        shape: RingShape,
        consumer_id: usize,
        out: &mut [u8],
    ) -> Result<(usize, u64), RingError> {
        if consumer_id >= CONSUMER_SLOT_CEILING {
            return Err(RingError::PayloadTooLarge);
        }
        if out.len() < STAMPED_PAYLOAD_BYTES {
            return Err(RingError::PayloadTooLarge);
        }
        let mode = ord.region.mode();
        match mode {
            OrderingMode::Unordered => {
                let mut buf = [0u8; SPSC_PAYLOAD_BYTES];
                // The shapes the ring has left drain first (a stamped
                // ring's backings are all Lamport shapes, so their pop
                // is the same stamped slot layout).
                let mut carried = false;
                for used in self.other_used_shapes(shape) {
                    if !self.may_walk_stale(used, consumer_id) {
                        continue;
                    }
                    match self.shape_pop(used, consumer_id, &mut buf) {
                        Ok(_) => {
                            carried = true;
                            break;
                        }
                        Err(RingError::Empty) => {}
                        Err(e) => return Err(e),
                    }
                }
                if !carried {
                    match shape {
                        RingShape::Spsc => self.spsc.try_pop(&mut buf),
                        RingShape::Mpsc => self.mpsc_pop(&mut buf),
                        RingShape::Mpmc => self.mpmc_pop(consumer_id, &mut buf),
                        RingShape::Vyukov => Err(RingError::Stamped),
                    }?;
                }
                let stamp = u64::from_le_bytes(
                    buf[..STAMP_BYTES].try_into().unwrap(),
                );
                self.note_stamp(ord, consumer_id, mode, stamp);
                out[..STAMPED_PAYLOAD_BYTES]
                    .copy_from_slice(&buf[STAMP_BYTES..]);
                Ok((STAMPED_PAYLOAD_BYTES, stamp))
            }
            OrderingMode::MergeByStamp | OrderingMode::MergeStrict => {
                // Any consumer merges: each pop claims the lowest-stamped
                // head by one compare-and-swap of that ring's tail.
                // Merge within the shapes the ring has left until they
                // drain, then the active shape. Their items predate the
                // active ones (producers switched at the tag flip), so
                // taking them first keeps global stamp order across the
                // morph boundary.
                for used in self.other_used_shapes(shape) {
                    match self.merge_pop(ord, used, consumer_id, mode, out) {
                        Ok(result) => return Ok(result),
                        Err(RingError::Empty) => {}
                        Err(e) => return Err(e),
                    }
                }
                self.merge_pop(ord, shape, consumer_id, mode, out)
            }
        }
    }


    /// K-way min-stamp merge over the active shape's ring heads:
    /// peek every non-empty ring, pick the minimum stamp, confirm
    /// exactly that slot, leave every other head unconsumed.
    ///
    /// Three release gates sit between the scan and the confirm:
    ///
    /// - **In-flight gate** (both merge modes): a producer whose
    ///   `issued` stamp (or reservation floor) is ahead of its
    ///   `watermark` holds exactly one stamp in its
    ///   reserve-stamp-push window; if it undercuts the candidate,
    ///   the pop returns `Empty` until the publish lands (or the
    ///   push's `Full` failure advances the watermark). This is the
    ///   only bound that survives producer descheduling - the
    ///   window stretches to scheduler quanta under preemption or
    ///   virtualization, far past any fixed time guard.
    /// - **Freshness guard** (time-based stamps, both merge modes,
    ///   only when at least one ring is empty): a candidate younger
    ///   than the guard window may be raced by a stamp a producer
    ///   has not even reserved yet (cross-core clock skew); the
    ///   merge re-peeks until the candidate ages out (bounded by
    ///   the guard, ~2us).
    /// - **Watermark gate** (`MergeStrict` only): every empty
    ///   in-use ring's watermark must have reached the candidate,
    ///   closing the not-yet-reserved case with zero time-semantics
    ///   assumptions. This couples release latency to the slowest
    ///   producer: idle producers heartbeat via
    ///   [`refresh_watermark`](OrderingRegion::refresh_watermark)
    ///   and exiting producers call
    ///   [`retire_producer`](OrderingRegion::retire_producer), or
    ///   the strict consumer stalls on their silence by design.
    fn merge_pop(
        &self,
        ord: &OrderingState,
        shape: RingShape,
        consumer_id: usize,
        mode: OrderingMode,
        out: &mut [u8],
    ) -> Result<(usize, u64), RingError> {
        // Snapshot the composed arrays (they live behind a SwapCell
        // for producer growth); the SPSC arm borrows directly.
        let mpsc_guard;
        let mpmc_guard;
        let rings: &[Arc<SpscRingCore>] = match shape {
            RingShape::Spsc => std::slice::from_ref(&self.spsc),
            RingShape::Mpsc => {
                mpsc_guard = self.mpsc.rings.load();
                mpsc_guard.as_slice()
            }
            RingShape::Mpmc => {
                mpmc_guard = self.mpmc.rings.load();
                mpmc_guard.as_slice()
            }
            RingShape::Vyukov => &[],
        };
        if rings.is_empty() {
            return Err(RingError::Stamped);
        }
        // The release gates cover every producer slot that has ever
        // stamped: the published slot count, not the region's
        // ceiling-sized line array (whose untouched tail would cost
        // thousands of loads per pop).
        let gate_lines = self.directory.published()
            .min(ord.region.max_producers());
        let kind = ord.region.stamp_kind();
        loop {
            // Scalar min scan: the per-ring peek atomics dominate
            // the cost of each pass, so the comparison work is not
            // the bottleneck at realistic producer counts.
            let mut best: Option<(usize, u64, u64)> = None;
            let mut any_empty = false;
            for (i, ring) in rings.iter().enumerate() {
                match ring.peek_head_word() {
                    Some((tail, word)) => {
                        let s = u64::from_le(word);
                        if best.is_none_or(|(_, bs, _)| s < bs) {
                            best = Some((i, s, tail));
                        }
                    }
                    None => any_empty = true,
                }
            }
            let Some((idx, stamp, tail)) = best else {
                return Err(RingError::Empty);
            };

            for line in 0..gate_lines {
                if ord.region.in_flight_below(line, stamp) {
                    return Err(RingError::Empty);
                }
            }
            if mode == OrderingMode::MergeStrict {
                for line in 0..gate_lines {
                    // In-use slot (has ever stamped; retirement
                    // saturates the watermark so retired slots
                    // always pass) whose ring is empty: its
                    // watermark must have reached the candidate.
                    if ord.region.issued(line) != 0
                        && rings[line.min(rings.len() - 1)].approx_len() == 0
                        && ord.region.watermark(line) < stamp
                    {
                        return Err(RingError::Empty);
                    }
                }
            }
            if any_empty
                && let Some(guard) = kind.freshness_guard()
                && stamp_now(kind).wrapping_sub(stamp) < guard
            {
                std::hint::spin_loop();
                continue;
            }

            if !rings[idx].try_claim_at(tail, STAMP_BYTES, &mut out[..STAMPED_PAYLOAD_BYTES]) {
                // Another consumer took this head first: merge again.
                continue;
            }
            self.note_stamp(ord, consumer_id, mode, stamp);
            return Ok((STAMPED_PAYLOAD_BYTES, stamp));
        }
    }

    /// Per-consumer inversion accounting. A pop whose stamp
    /// undercuts the previous pop's stamp is one cross-producer
    /// inversion: the counter bumps in the shared header and an
    /// observation rides the sidecar ring. Mode transitions reset
    /// the baseline so the retroactive reordering of the backlog at
    /// an Off->On flip is not miscounted.
    fn note_stamp(
        &self,
        ord: &OrderingState,
        consumer_id: usize,
        mode: OrderingMode,
        stamp: u64,
    ) {
        let line = &ord.seen[consumer_id];
        if line.mode_tag.swap(mode as u32, Ordering::Relaxed) != mode as u32 {
            line.stamp.store(0, Ordering::Relaxed);
        }
        let last = line.stamp.load(Ordering::Relaxed);
        if stamp < last {
            ord.region.record_inversion();
            self.ring_sidecar
                .push_op(crate::sidecar_ops::ordering::OP_ORDER_INVERSION, 0);
        }
        line.stamp.store(stamp, Ordering::Relaxed);
    }

    fn mpsc_pop(&self, out: &mut [u8]) -> Result<usize, RingError> {
        let rings = self.mpsc.rings.load();
        self.mpsc_pop_in(&rings, out, &|_| true).map(|(n, _)| n)
    }

    /// The next item of a kind `accept` takes from the producer rings, in
    /// drain order: its bytes and kind. A ring whose next item is of a kind
    /// `accept` refuses ends the scan with that ring's
    /// [`RingError::NotAFrame`], the item left in place.
    fn mpsc_pop_in(
        &self,
        rings: &[Arc<SpscRingCore>],
        out: &mut [u8],
        accept: &impl Fn(u8) -> bool,
    ) -> Result<(usize, u8), RingError> {
        let n = rings.len();
        if n == 0 {
            return Err(RingError::Empty);
        }
        let start = self.mpsc.next_drain.load(Ordering::Relaxed);
        for i in 0..n {
            let idx = (start + i) % n;
            match rings[idx].try_pop_if(out, accept) {
                Ok(took) => {
                    self.mpsc.next_drain.store((idx + 1) % n, Ordering::Relaxed);
                    return Ok(took);
                }
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
        }
        Err(RingError::Empty)
    }

    /// MPMC pop: any consumer takes any item, each by one compare-and-swap
    /// of its ring's tail. A consumer takes from its own ring (its slot
    /// modulo the rings) first, so consumers' swaps rarely meet; one call
    /// in FOREIGN_EVERY looks at another ring first, and a pop whose own
    /// rings are empty tries every other ring before it answers Empty.
    fn mpmc_pop(&self, consumer_id: usize, out: &mut [u8]) -> Result<usize, RingError> {
        let rings = self.mpmc.rings.load();
        self.mpmc_pop_in(&rings, consumer_id, out, &|_| true).map(|(n, _)| n)
    }

    /// [`mpmc_pop`](Self::mpmc_pop) of an item of a kind `accept` takes:
    /// its bytes and kind. A drained ring whose next item is of a kind
    /// `accept` refuses ends the scan with [`RingError::NotAFrame`], the
    /// item left in place.
    fn mpmc_pop_in(
        &self,
        rings: &[Arc<SpscRingCore>],
        consumer_id: usize,
        out: &mut [u8],
        accept: &impl Fn(u8) -> bool,
    ) -> Result<(usize, u8), RingError> {
        let cursor = self.mpmc.consumer_cursors.get(consumer_id)
            .ok_or(RingError::PayloadTooLarge)?;
        let n = rings.len();
        if n == 0 {
            return Err(RingError::Empty);
        }
        // Ring r is the own ring of the consumer whose slot is r modulo the
        // consumer count, so a lone consumer owns every ring. The compares
        // spare a dense slot numbering both divisions.
        let consumers = self.directory.active_consumers().max(1);
        let slot = if consumer_id < consumers { consumer_id } else { consumer_id % consumers };
        let home = if slot < n { slot } else { slot % n };
        let calls = cursor.calls.load(Ordering::Relaxed);
        cursor.calls.store(calls.wrapping_add(1), Ordering::Relaxed);
        // Every FOREIGN_EVERY-th call looks at one other ring first, in turn,
        // so a ring whose own consumer is gone or slow is served while this
        // consumer's own rings stay busy.
        if n > 1 && calls % FOREIGN_EVERY == FOREIGN_EVERY - 1 {
            let other = (home + 1 + (calls / FOREIGN_EVERY) % (n - 1)) % n;
            match rings[other].try_claim_pop_if(out, accept) {
                Ok(took) => return Ok(took),
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
        }
        let mut own = home;
        while own < n {
            match rings[own].try_claim_pop_if(out, accept) {
                Ok(took) => return Ok(took),
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
            own += consumers;
        }
        // The own rings are empty: every other ring, so Empty means every
        // ring was empty when it was looked at.
        for i in 1..n {
            match rings[(home + i) % n].try_claim_pop_if(out, accept) {
                Ok(took) => return Ok(took),
                Err(RingError::Empty) => {}
                Err(e) => return Err(e),
            }
        }
        Err(RingError::Empty)
    }

    /// Pin the current shape and return a [`PinnedRing`] that
    /// exposes the matching backend at native speed. The composed
    /// arrays are captured at pin time (zero per-op indirection);
    /// producer growth bumps the pin generation, so pin holders see
    /// [`PinnedRing::is_still_valid`] `== false` and re-pin to pick
    /// up new backings.
    pub fn pin_current_shape(&self) -> PinnedRing<'_> {
        self.ensure_synced();
        let captured_gen = self.pin_generation.load(Ordering::Acquire);
        let shape = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        PinnedRing {
            parent: self,
            pinned_generation: captured_gen,
            shape,
            mpsc_rings: self.mpsc.rings.load_full(),
            mpmc_rings: self.mpmc.rings.load_full(),
            _not_sync: PhantomData,
        }
    }

    /// Trigger a shape morph. No data moves: the shape being left
    /// joins the walked set, producers follow the new `shape_tag`
    /// immediately, and the consumer's pop path drains every other
    /// walked shape before reading the current one. This is what
    /// makes morphing safe under saturating traffic - there is no
    /// transfer to overflow the target's capacity and no second
    /// drainer racing the live consumer (each backing keeps exactly
    /// one reader).
    ///
    /// A shape stays in the walked set for the life of the ring, so
    /// a producer whose push straddles this tag flip lands in a
    /// backing the consumer still walks however many morphs follow.
    /// The set cannot shrink: the push that would be stranded has
    /// not happened yet at the moment anything could ask whether
    /// the backing is finished with.
    ///
    /// Bumps `pin_generation` so outstanding pins see
    /// `is_still_valid() == false` and re-acquire. Pinned native
    /// pops (`spsc_try_pop` etc.) are shape-direct and do not walk
    /// the stale backing; consumers that pop through pins across
    /// morphs use [`AdaptiveRing::try_recv`] or
    /// [`PinnedRing::ordered_try_pop`], which do.
    ///
    /// An explicit `morph_to` is the caller's shape decision, so it pins
    /// the shape (suppresses the automatic count-driven reshape)
    /// until [`resume_auto_shape`](Self::resume_auto_shape).
    pub fn morph_to(&self, new_shape: RingShape) -> Result<(), RingError> {
        self.shape_auto.store(false, Ordering::Relaxed);
        self.morph_shape(new_shape)
    }

    /// The morph mechanism, shared by the public (pinning)
    /// [`morph_to`](Self::morph_to), the automatic count-driven
    /// reshape, and policy sidecars.
    pub(crate) fn morph_shape(&self, new_shape: RingShape) -> Result<(), RingError> {
        let old_shape = RingShape::from_u8(self.shape_tag.load(Ordering::Acquire));
        if old_shape == new_shape {
            return Ok(());
        }

        // A stamped ring never runs the Vyukov backing: the stamped
        // 64-byte slot layout ([stamp; 8][payload; 56]) does not fit
        // Vyukov's 56-byte slots. The GlobalFifo declaration on a
        // stamped ring is served by the merge flag
        // (set_ordering_mode) instead of this morph.
        if self.ordering.is_some() && new_shape == RingShape::Vyukov {
            return Err(RingError::Stamped);
        }

        // Bump the pin generation so existing pins see
        // is_still_valid() == false on their next check; then record the
        // shape being left as still-walked before publishing the new
        // tag, so a pop that observes the new shape also sees it.
        self.pin_generation.fetch_add(1, Ordering::AcqRel);
        #[cfg(debug_assertions)]
        crate::ring_trace::note(
            crate::ring_trace::What::Morphed,
            usize::MAX,
            old_shape as usize,
            new_shape as usize,
        );
        self.mark_shape_used(old_shape);
        self.mark_shape_used(new_shape);
        self.shape_tag.store(new_shape as u8, Ordering::Release);
        if ring_debug() {
            ring_note(format_args!(
                "morph {old_shape:?} -> {new_shape:?}; walked shapes now \
                 {:#06b}, spsc {} mpsc {:?} mpmc {:?} vyukov {}",
                self.used_shapes.load(Ordering::Acquire),
                self.spsc.approx_len(),
                self.mpsc.rings.load().iter().map(|r| r.approx_len()).collect::<Vec<_>>(),
                self.mpmc.rings.load().iter().map(|r| r.approx_len()).collect::<Vec<_>>(),
                self.vyukov.approx_len(),
            ));
        }
        // Producers follow the new tag at once, into a backing that can
        // have room the old one lacked.
        self.moves.moved();
        Ok(())
    }

    /// Wake every waiter on `consumer` and `producer` after each shape
    /// morph of this ring, whatever makes it. A blocking type registers
    /// its wakers here; the ring holds them weakly.
    pub(crate) fn watch_moves(&self, consumer: &Arc<CrossProcessWaker>, producer: &Arc<CrossProcessWaker>) {
        self.moves.watch(consumer, producer);
    }

    /// Wake the waker pairs registered with `moves` after each shape
    /// morph, in place of this ring's own. A capacity or locale ring calls
    /// this on each backing it builds, before anything else can reach it,
    /// so the waiters on the outer ring wake when a backing reshapes.
    pub(crate) fn share_moves(&mut self, moves: &Arc<MoveWatch>) {
        self.moves = Arc::clone(moves);
    }

    /// Whether one shape's backing holds no items right now.
    fn backing_is_empty(&self, shape: RingShape) -> bool {
        match shape {
            RingShape::Spsc => self.spsc.approx_len() == 0,
            RingShape::Mpsc => self.mpsc.rings.load().iter().all(|r| r.approx_len() == 0),
            RingShape::Mpmc => self.mpmc.rings.load().iter().all(|r| r.approx_len() == 0),
            RingShape::Vyukov => self.vyukov.approx_len() == 0,
        }
    }

    /// Every shape this ring has been in apart from `current`, in this
    /// handle or any other on the ring, each of which may still hold items
    /// a producer pushed after it stopped being current. Another handle's
    /// shape counts because its producers push there whatever this handle's
    /// own shape is.
    fn other_used_shapes(&self, current: RingShape) -> impl Iterator<Item = RingShape> {
        let set = self.used_shapes.load(Ordering::Acquire) | self.directory.walked();
        [RingShape::Spsc, RingShape::Mpsc, RingShape::Mpmc, RingShape::Vyukov]
            .into_iter()
            .filter(move |s| *s != current && set & (1 << *s as u8) != 0)
    }

    /// Note that `shape` has been in use, here and in the directory every
    /// handle reads, so every handle's pop path keeps draining it for the
    /// life of the ring.
    fn mark_shape_used(&self, shape: RingShape) {
        self.used_shapes.fetch_or(1 << shape as u8, Ordering::AcqRel);
        self.directory.mark_walked(1 << shape as u8);
    }

    /// Whether `consumer_id` may drain a backing of `shape`.
    /// Single-reader backings (SPSC, MPSC) are walked by the designated
    /// reader alone; MPMC lanes and Vyukov slots are claimed by
    /// compare-and-swap, so any consumer may.
    fn may_walk_stale(&self, shape: RingShape, consumer_id: usize) -> bool {
        match shape {
            RingShape::Spsc | RingShape::Mpsc => {
                self.single_reader.load(Ordering::Acquire) == consumer_id as u64
            }
            RingShape::Mpmc | RingShape::Vyukov => true,
        }
    }

    /// Re-derive which consumer a single-reader shape is served to.
    ///
    /// An incumbent that still holds its slot keeps the role, and only a
    /// designation naming a slot nobody holds moves, to the lowest
    /// claimed one. The role exists to make exactly one consumer walk a
    /// Lamport backing; which one it is carries no meaning, so there is
    /// nothing to gain by preferring a lower slot and something to lose.
    ///
    /// Moving it under an arriving peer is what there is to lose.
    /// [`may_walk_stale`](Self::may_walk_stale) is checked before a pop
    /// and the pop is not atomic with it, so a consumer that entered
    /// `try_pop` as the reader is still copying when a lower slot is
    /// claimed and takes the role. Both then read one core and both take
    /// the same item. Leaving the incumbent alone removes that window:
    /// an arrival never displaces a walk in flight, and a departure
    /// cannot, because the consumer that leaves is the one that would
    /// have been walking.
    ///
    /// Runs on every topology sync, because a designation that outlives
    /// the consumer it names blinds its successor.
    fn designate_single_reader(&self) {
        let claimed = self.directory.claimed_consumer_slots();
        let current = self.single_reader.load(Ordering::Acquire);
        if claimed.iter().any(|slot| u64::from(*slot) == current) {
            return;
        }
        let who = claimed
            .first()
            .map_or(SINGLE_READER_DEFAULT, |slot| u64::from(*slot));
        self.single_reader.store(who, Ordering::Release);
    }

    /// Unstamped pop from one shape's backing.
    fn shape_pop(
        &self,
        shape: RingShape,
        consumer_id: usize,
        out: &mut [u8],
    ) -> Result<usize, RingError> {
        self.shape_pop_if(shape, consumer_id, out, &|_| true).map(|(n, _)| n)
    }

    /// [`shape_pop`](Self::shape_pop) of an item of a kind `accept` takes:
    /// its bytes and kind. An item of a kind `accept` refuses stays on the
    /// ring and the call returns [`RingError::NotAFrame`].
    fn shape_pop_if(
        &self,
        shape: RingShape,
        consumer_id: usize,
        out: &mut [u8],
        accept: &impl Fn(u8) -> bool,
    ) -> Result<(usize, u8), RingError> {
        // A single-reader shape is served to the designated reader
        // alone, whether it is the current backing or a stale one -
        // `may_walk_stale` is the one rule for both. A consumer the
        // shape cannot serve reads empty and waits: the shape it needs
        // arrives when the morph lands, and until then two of them
        // draining one Lamport core would take the same items twice.
        if !self.may_walk_stale(shape, consumer_id) {
            return Err(RingError::Empty);
        }
        crate::spsc_ring::set_pop_context(consumer_id, shape as u8);
        let took = match shape {
            RingShape::Spsc => self.spsc.try_pop_if(out, accept),
            RingShape::Mpsc => self.mpsc_pop_in(&self.mpsc.rings.load(), out, accept),
            RingShape::Mpmc => self.mpmc_pop_in(&self.mpmc.rings.load(), consumer_id, out, accept),
            RingShape::Vyukov => self.vyukov.try_pop_if(out, accept),
        };
        // The MPMC grid notes its pop against the ring it drained. The
        // single-reader backings have no ring index, so they are noted
        // against every dump, which is where a pop from one of them has
        // to appear for a lost item to be accounted for.
        #[cfg(debug_assertions)]
        if took.is_ok() && shape != RingShape::Mpmc {
            crate::ring_trace::note(
                crate::ring_trace::What::Popped,
                usize::MAX,
                consumer_id,
                shape as usize,
            );
        }
        if took.is_ok() {
            LAST_POP_SHAPE.with(|c| c.set(shape as u8));
        }
        took
    }
}

thread_local! {
    /// The backing the last successful pop on this thread came from.
    /// A plain cell rather than an atomic: naming the backing with a
    /// shared load costs enough to hide the window a two-reader race
    /// opens, and this write costs nothing another thread can see.
    static LAST_POP_SHAPE: std::cell::Cell<u8> = const { std::cell::Cell::new(u8::MAX) };
}

/// The backing this thread's last successful pop came from, or `None`
/// before it has taken anything. See `LAST_POP_SHAPE`.
pub fn last_pop_shape() -> Option<RingShape> {
    LAST_POP_SHAPE.with(|c| {
        let v = c.get();
        if v == u8::MAX {
            None
        } else {
            Some(RingShape::from_u8(v))
        }
    })
}

fn with_suffix(base: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    let mut s = base.as_os_str().to_owned();
    s.push(suffix);
    std::path::PathBuf::from(s)
}

/// Create one of a shm ring's regions as its creator, with the name kept
/// past this handle: a ring's names go together, through
/// [`AdaptiveRing::unlink_shmfs`] or the last holder, never with whichever
/// handle happens to drop.
fn ring_region(
    name: &str,
    size: usize,
    namespace: crate::shm_file::ShmNamespace,
    sddl: Option<&str>,
) -> Result<crate::shm_file::ShmFile, RingError> {
    let mut shm = crate::shm_file::ShmFile::create_named_secured(name, size, namespace, sddl)
        .map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
    shm.keep_name();
    Ok(shm)
}

/// Append to `rings` the entries of `built`, the backings of slots
/// `from..from + built.len()`, that it does not hold yet; whether it
/// grew. A slot another thread appended first keeps that thread's entry.
fn append_missing(
    rings: &SwapCell<Vec<Arc<SpscRingCore>>>,
    from: usize,
    built: &[Arc<SpscRingCore>],
) -> bool {
    let end = from + built.len();
    loop {
        let current = rings.load_full();
        if current.len() >= end {
            return false;
        }
        let mut next = Vec::clone(&current);
        next.extend(built[current.len() - from..].iter().cloned());
        if rings.compare_and_set(&current, Arc::new(next)).is_ok() {
            return true;
        }
    }
}

/// Remove the per-producer pairs an earlier ring grew under `prefix`,
/// slot `from` upward to the first slot with neither half left, so this
/// ring's growth, which attaches a pair already laid out, never attaches
/// an earlier ring's items. A Windows section goes with its last handle,
/// so there none is left to remove.
fn remove_grown_pairs(
    prefix: &str,
    from: usize,
    namespace: crate::shm_file::ShmNamespace,
) -> Result<(), RingError> {
    if !cfg!(unix) {
        return Ok(());
    }
    for i in from..crate::peer_directory::PRODUCER_SLOT_CEILING {
        let mut report = UnlinkReport::default();
        report.remove_shm(&format!("{prefix}_mpsc_{i}"), namespace);
        report.remove_shm(&format!("{prefix}_mpmc_{i}"), namespace);
        if let Some((path, kind, text)) = &report.first_failure {
            name_first_refusal(&report, "a ring created over an earlier one", prefix);
            return Err(RingError::IoError(std::io::Error::new(
                *kind,
                format!("an earlier ring's {} could not be removed: {text}", path.display()),
            )));
        }
        if report.missing == 2 {
            break;
        }
    }
    Ok(())
}

/// Open per-producer pair `i` of the shm ring at `prefix`. The peer
/// directory publishes a pair only once its maker has laid both halves
/// out, so each half is there unless every handle that held it has gone.
///
/// On Windows a section lasts only while some handle holds it, so a pair
/// whose maker left before any other handle opened it is gone while the
/// directory still counts it, and what was sent into it went with it. The
/// pair is laid out again empty, so the producer slot it serves keeps
/// working; the loss is named on stderr, and the topology epoch moves so
/// every handle that looked for the pair meanwhile opens this one. Handles
/// that find it gone at once lay out one pair between them.
///
/// On Unix a published name that is not there was removed while the ring
/// is in use, by `unlink_shmfs`, a last holder or a locale ring's drop.
/// The handles that mapped the old region still do, so a new one would
/// split them from the handles that map it; that is `IoError(NotFound)`.
fn open_published_pair(
    prefix: &str,
    i: usize,
    capacity: usize,
    namespace: crate::shm_file::ShmNamespace,
    sddl: Option<&str>,
    directory: &PeerDirectory,
) -> Result<(Arc<SpscRingCore>, Arc<SpscRingCore>), RingError> {
    let (a, a_remade) = open_published_half(&format!("{prefix}_mpsc_{i}"), capacity, namespace, sddl)?;
    let (b, b_remade) = open_published_half(&format!("{prefix}_mpmc_{i}"), capacity, namespace, sddl)?;
    if a_remade || b_remade {
        eprintln!(
            "subetha: per-producer pair {i} of {prefix} was gone, every handle to it closed \
             before another opened it; it is laid out again empty, what was sent into it is \
             lost, and any payload-region blocks its offset frames took stay taken"
        );
        directory.bump_epoch();
    }
    Ok((Arc::new(a), Arc::new(b)))
}

/// One half of a published pair: the region as it stands, or on Windows,
/// where every handle to it has closed, laid out again. The flag says
/// which.
fn open_published_half(
    name: &str,
    capacity: usize,
    namespace: crate::shm_file::ShmNamespace,
    sddl: Option<&str>,
) -> Result<(SpscRingCore, bool), RingError> {
    let size = crate::spsc_ring::spsc_ring_file_size(capacity);
    let (shm, remade) = match crate::shm_file::ShmFile::open_named_secured(name, size, namespace, sddl) {
        Ok(shm) => (shm, false),
        Err(e) if cfg!(windows) && e.kind() == std::io::ErrorKind::NotFound => {
            (ring_region(name, size, namespace, sddl)?, true)
        }
        Err(e) => return Err(crate::mmf_attach::attach_error(e, RingError::LayoutMismatch)),
    };
    Ok((SpscRingCore::create_or_open_from_shm(shm, capacity)?, remade))
}

/// What [`AdaptiveRing::unlink`] or [`AdaptiveRing::unlink_shmfs`] found
/// under a prefix.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnlinkReport {
    /// Files or shared-memory names removed.
    pub removed: usize,
    /// Files or names the prefix names that were not present.
    pub missing: usize,
    /// Files or names whose removal the OS refused.
    pub failed: usize,
    /// The first refusal: its path or shared-memory name, the error's
    /// kind, and its text.
    pub first_failure: Option<(std::path::PathBuf, std::io::ErrorKind, String)>,
}

impl UnlinkReport {
    /// Remove one file into this report's counts: removed, missing, or
    /// failed with the first refusal named.
    pub fn remove(&mut self, path: std::path::PathBuf) {
        match crate::region_file::remove(&path) {
            Ok(()) => self.removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => self.missing += 1,
            Err(e) => {
                self.failed += 1;
                if self.first_failure.is_none() {
                    self.first_failure = Some((path, e.kind(), e.to_string()));
                }
            }
        }
    }

    /// Remove one shared-memory name, `logical_name` in `namespace`, into
    /// this report's counts, as [`remove`](Self::remove) does a file.
    /// Handles that map the region keep their mappings.
    ///
    /// On Windows a section has no name apart from its handles and goes
    /// with the last one, so there is nothing to remove and nothing is
    /// counted.
    #[cfg_attr(windows, allow(unused_variables))]
    pub fn remove_shm(&mut self, logical_name: &str, namespace: crate::shm_file::ShmNamespace) {
        #[cfg(unix)]
        match crate::shm_file::unlink_named(logical_name, namespace) {
            Ok(()) => self.removed += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => self.missing += 1,
            Err(e) => {
                self.failed += 1;
                if self.first_failure.is_none() {
                    self.first_failure = Some((logical_name.into(), e.kind(), e.to_string()));
                }
            }
        }
    }
}

impl AdaptiveRing {
    /// Remove every file a file-backed ring at `path_prefix` names, so no
    /// later process attaches to it. Handles that are still open keep their
    /// mappings until they drop, on Windows too.
    ///
    /// The peer directory is read first for the number of per-producer
    /// backings, which registration may have grown past the creation hint;
    /// `max_producers` is the floor for that scan, and the bound when the
    /// directory is absent. A missing file is counted, not an error; a
    /// refusal is counted and the first one is named.
    pub fn unlink(path_prefix: impl AsRef<Path>, max_producers: usize) -> UnlinkReport {
        let base = path_prefix.as_ref();
        let mut report = UnlinkReport::default();
        let peers = with_suffix(base, ".peers.bin");
        let published = match PeerDirectory::open(&peers) {
            Ok(directory) => directory.published().max(max_producers),
            Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => max_producers,
            Err(e) => {
                report.failed += 1;
                report.first_failure = Some((
                    peers,
                    std::io::ErrorKind::Other,
                    format!("the peer directory could not be read: {e:?}"),
                ));
                max_producers
            }
        };
        Self::remove_file_regions(&mut report, base, published);
        // The holders region goes last, as on shared memory: it is what a
        // process arriving mid-teardown reads to decide whether the ring is
        // still held, so it outlives every region it guards. It is created
        // only for a ring that opted into last-holder-unlinks, so on any
        // other ring it counts as missing rather than failing.
        #[cfg(test)]
        crate::test_races::pause_point();
        report.remove(with_suffix(base, ".holders.bin"));
        report
    }

    /// Remove the files of a file-backed ring's own regions, `published`
    /// per-producer pairs among them, with the peer directory last. The
    /// holders region is the caller's to remove after these, since it is
    /// what a process arriving mid-teardown reads to decide whether the
    /// ring is still held.
    fn remove_file_regions(report: &mut UnlinkReport, base: &Path, published: usize) {
        for suffix in [".spsc.bin", ".vyukov.bin", ".frames.bin", ".ordering.bin"] {
            report.remove(with_suffix(base, suffix));
        }
        for i in 0..published {
            report.remove(with_suffix(base, &format!(".mpsc.{i}.bin")));
            report.remove(with_suffix(base, &format!(".mpmc.{i}.bin")));
        }
        report.remove(with_suffix(base, ".peers.bin"));
    }

    /// Remove every shared-memory name a ring made with
    /// [`create_shmfs`](Self::create_shmfs) under `name_prefix` holds, so
    /// no later process attaches to it: the shm counterpart of
    /// [`unlink`](Self::unlink). Handles that are still open keep their
    /// mappings until they drop.
    ///
    /// A shm ring's names outlive every handle, as a file-backed ring's
    /// files do, whichever handle made them: the creator, or a peer that
    /// grew the ring or sent its first oversized frame. This removes them,
    /// as does the last holder of a ring that took holds with
    /// [`with_last_holder`](Self::with_last_holder).
    ///
    /// The peer directory is read first for the number of per-producer
    /// backings, which registration may have grown past the creation hint;
    /// `max_producers` is the floor for that scan, and the bound when the
    /// directory is absent. A missing name is counted, not an error; a
    /// refusal is counted and the first one is named.
    ///
    /// On Windows a section's name goes with the last handle to it, so
    /// there is nothing to remove and the report counts nothing.
    pub fn unlink_shmfs(name_prefix: &str, max_producers: usize) -> UnlinkReport {
        Self::unlink_shmfs_in(name_prefix, crate::shm_file::ShmNamespace::Session, max_producers)
    }

    /// As [`unlink_shmfs`](Self::unlink_shmfs), for a ring made in
    /// `namespace`.
    pub fn unlink_shmfs_in(
        name_prefix: &str,
        namespace: crate::shm_file::ShmNamespace,
        max_producers: usize,
    ) -> UnlinkReport {
        let mut report = UnlinkReport::default();
        if cfg!(windows) {
            return report;
        }
        let peers = format!("{name_prefix}_peers");
        let published = match PeerDirectory::open_shm_secured(&peers, namespace, None) {
            Ok(directory) => directory.published().max(max_producers),
            Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound => max_producers,
            Err(e) => {
                report.failed += 1;
                report.first_failure = Some((
                    peers.into(),
                    std::io::ErrorKind::Other,
                    format!("the peer directory could not be read: {e:?}"),
                ));
                max_producers
            }
        };
        Self::remove_shm_regions(&mut report, name_prefix, namespace, published);
        report.remove_shm(&format!("{name_prefix}_holders"), namespace);
        report
    }

    /// Remove the names of a shm ring's own regions, `published`
    /// per-producer pairs among them, with the peer directory last. The
    /// holders region is the caller's to remove after these, since it is
    /// what a process arriving mid-teardown reads to decide whether the
    /// ring is still held.
    fn remove_shm_regions(
        report: &mut UnlinkReport,
        prefix: &str,
        namespace: crate::shm_file::ShmNamespace,
        published: usize,
    ) {
        for suffix in ["_spsc", "_vyukov", "_frames", "_ordering"] {
            report.remove_shm(&format!("{prefix}{suffix}"), namespace);
        }
        for i in 0..published {
            report.remove_shm(&format!("{prefix}_mpsc_{i}"), namespace);
            report.remove_shm(&format!("{prefix}_mpmc_{i}"), namespace);
        }
        report.remove_shm(&format!("{prefix}_peers"), namespace);
    }

    /// Have this handle remove the ring's shared-memory names when it
    /// drops, for a ring no other handle ever reaches: a capacity ring's
    /// generation. A ring any other handle may attach to keeps its names
    /// past every handle.
    pub(crate) fn removing_names_on_drop(mut self) -> Self {
        self.remove_names_on_drop = true;
        self
    }
}

/// Why [`AdaptiveRing::with_last_holder`] refused.
#[derive(Debug)]
pub enum LastHolderError {
    /// An anonymous ring has no files or names, so there is nothing for a
    /// last holder to remove and asking for the behavior is a mistake
    /// worth reporting rather than a no-op worth hiding.
    NoBackingFiles,
    /// The holders region itself refused: see
    /// [`HoldersError`](crate::ring_holders::HoldersError).
    Region(crate::ring_holders::HoldersError),
}

impl std::fmt::Display for LastHolderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LastHolderError::NoBackingFiles => {
                write!(f, "an anonymous ring has no backing files or names to unlink")
            }
            LastHolderError::Region(e) => write!(f, "the holders region refused: {e}"),
        }
    }
}

impl std::error::Error for LastHolderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            LastHolderError::NoBackingFiles => None,
            LastHolderError::Region(e) => Some(e),
        }
    }
}

/// Error type for AdaptiveRing registration / morph operations.
#[derive(Debug)]
pub enum AdaptiveError {
    /// `register_producer` refused: a caller-declared contract
    /// ceiling ([`AdaptiveRing::with_contract`]) or the substrate
    /// slot ceiling. Never returned by the unpinned default below
    /// the substrate ceiling - registration grows the ring instead.
    TooManyProducers,
    /// `register_consumer` refused: same two cases on the consumer
    /// axis.
    TooManyConsumers,
    /// Creating or opening the grown backing a producer needs failed, for
    /// the reason the ring error carries: the operating system's refusal,
    /// or a backing of another shape under the name. `register_producer`
    /// releases the slot it claimed; `carry_producer` keeps its claim.
    GrowthFailed(RingError),
}

impl std::fmt::Display for AdaptiveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooManyProducers => write!(f, "the ring is at its producer ceiling"),
            Self::TooManyConsumers => write!(f, "the ring is at its consumer ceiling"),
            Self::GrowthFailed(e) => {
                write!(f, "the grown producer backing could not be created or opened: {e}")
            }
        }
    }
}

impl std::error::Error for AdaptiveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::GrowthFailed(e) => Some(e),
            Self::TooManyProducers | Self::TooManyConsumers => None,
        }
    }
}

/// Handle pinned to one shape of the parent [`AdaptiveRing`].
/// Hot-path ops bypass the adaptive dispatch and call the native
/// backend directly. The pin holder periodically calls
/// [`is_still_valid`](Self::is_still_valid) to check whether a
/// morph has invalidated this pin; on `false` the caller releases
/// and re-acquires via [`AdaptiveRing::pin_current_shape`].
pub struct PinnedRing<'a> {
    parent: &'a AdaptiveRing,
    pinned_generation: u64,
    shape: RingShape,
    /// Composed arrays captured at pin time: pinned ops index these
    /// directly (native speed, no SwapCell load per op). Producer
    /// growth invalidates the pin, so a re-pin picks up new rings.
    mpsc_rings: Arc<Vec<Arc<SpscRingCore>>>,
    mpmc_rings: Arc<Vec<Arc<SpscRingCore>>>,
    _not_sync: PhantomData<Cell<()>>,
}

impl<'a> PinnedRing<'a> {
    /// Shape this pin was captured at.
    pub fn shape(&self) -> RingShape { self.shape }

    /// Monitor-wait hint for the consumer side of `shape`: an atom
    /// whose Release-store accompanies (or is) the next publish a
    /// pop is waiting for. Arm `crate::monitor_wait::monitor_wait_u64`
    /// on it instead of burning a raw spin loop - on Windows the
    /// scheduler deschedules and migrates pure spinners (measured
    /// 1.7-2.7 us one-way for a cross-process spin ping-pong that
    /// runs in ~100-300 ns under Linux/FreeBSD on comparable
    /// silicon), while a monitor-armed waiter wakes on the store
    /// itself.
    ///
    /// Contract: this is a hint, not a wake guarantee - on the
    /// multi-line shapes (MPSC/MPMC) it covers producer line 0
    /// only, and on Vyukov it covers the slot at the current
    /// consumer position (recompute after each pop). Callers must
    /// keep their waits budget-bounded and re-poll, which
    /// `monitor_wait_u64`'s budget enforces.
    pub fn recv_signal(&self, shape: RingShape) -> &AtomicU64 {
        match shape {
            RingShape::Spsc => self.parent.spsc.head_signal(),
            RingShape::Mpsc => self.mpsc_rings[0].head_signal(),
            RingShape::Mpmc => self.mpmc_rings[0].head_signal(),
            RingShape::Vyukov => self.parent.vyukov.next_pop_signal(),
        }
    }

    /// One Acquire load on the parent's `pin_generation`. Returns
    /// `true` while the pin is current; `false` if a morph has
    /// happened and the caller should release + re-acquire.
    pub fn is_still_valid(&self) -> bool {
        self.parent.pin_generation.load(Ordering::Acquire) == self.pinned_generation
    }

    /// Native SPSC push. Caller assumes single-producer ownership
    /// and ensures pin validity is checked at meaningful intervals.
    pub fn spsc_try_push(&self, payload: &[u8]) -> Result<(), RingError> {
        plain_fits(payload)?;
        self.parent.spsc.try_push(payload)
    }

    /// Native SPSC pop.
    pub fn spsc_try_pop(&self, out: &mut [u8]) -> Result<usize, RingError> {
        self.parent.spsc.try_pop(out)
    }

    /// MPSC push to a specific producer ring (captured at pin time).
    pub fn mpsc_try_push(&self, producer_id: usize, payload: &[u8]) -> Result<(), RingError> {
        let ring = self.mpsc_rings.get(producer_id)
            .ok_or(RingError::PayloadTooLarge)?;
        plain_fits(payload)?;
        ring.try_push(payload)
    }

    /// MPSC pop (round-robin across the producer rings captured at
    /// pin time; a grown producer set invalidates the pin).
    pub fn mpsc_try_pop(&self, out: &mut [u8]) -> Result<usize, RingError> {
        self.parent.mpsc_pop_in(&self.mpsc_rings, out, &|_| true).map(|(n, _)| n)
    }

    /// MPMC push to a specific producer ring (captured at pin time).
    pub fn mpmc_try_push(&self, producer_id: usize, payload: &[u8]) -> Result<(), RingError> {
        let ring = self.mpmc_rings.get(producer_id)
            .ok_or(RingError::PayloadTooLarge)?;
        plain_fits(payload)?;
        ring.try_push_image(&slot_image(payload))
    }

    /// MPMC pop for a specific consumer: any consumer takes any item, each
    /// by one compare-and-swap of its ring's tail. The ring array is the
    /// pin-time capture.
    pub fn mpmc_try_pop(&self, consumer_id: usize, out: &mut [u8]) -> Result<usize, RingError> {
        self.parent.mpmc_pop_in(&self.mpmc_rings, consumer_id, out, &|_| true).map(|(n, _)| n)
    }

    /// Vyukov MPMC push.
    pub fn vyukov_try_push(&self, payload: &[u8]) -> Result<(), RingError> {
        self.parent.vyukov.try_push(payload)
    }

    /// Vyukov MPMC pop.
    pub fn vyukov_try_pop(&self, out: &mut [u8]) -> Result<usize, RingError> {
        self.parent.vyukov.try_pop(out)
    }

    /// Stamped push through the pinned shape: the producer's next
    /// stamp is prepended and the payload cap is
    /// [`STAMPED_PAYLOAD_BYTES`]. Requires a ring constructed with
    /// [`AdaptiveRing::with_ordering_stamps`]; returns
    /// [`RingError::NotStamped`] otherwise.
    pub fn stamped_try_push(
        &self,
        producer_id: usize,
        payload: &[u8],
    ) -> Result<(), RingError> {
        let ord = self.parent.ordering.as_ref().ok_or(RingError::NotStamped)?;
        self.parent.stamped_send_inner(ord, self.shape, producer_id, payload)
    }

    /// Ordering-aware pop through the pinned shape. The pin stays
    /// valid across ordering-mode flips - this call reads the
    /// MMF-resident mode atom every time (one Acquire load, a plain
    /// MOV on x86 TSO) and dispatches accordingly: partition pop +
    /// inversion counter under `Unordered`, k-way min-stamp merge
    /// under `MergeByStamp` / `MergeStrict`. Returns payload bytes
    /// only (`Ok(56)`).
    pub fn ordered_try_pop(
        &self,
        consumer_id: usize,
        out: &mut [u8],
    ) -> Result<usize, RingError> {
        let ord = self.parent.ordering.as_ref().ok_or(RingError::NotStamped)?;
        self.parent
            .ordered_recv_inner(ord, self.shape, consumer_id, out)
            .map(|(n, _stamp)| n)
    }

    /// As [`ordered_try_pop`](Self::ordered_try_pop), also returning
    /// the popped stamp so hot-loop consumers can assert the
    /// ordering guarantee they paid for.
    pub fn ordered_try_pop_with_stamp(
        &self,
        consumer_id: usize,
        out: &mut [u8],
    ) -> Result<(usize, u64), RingError> {
        let ord = self.parent.ordering.as_ref().ok_or(RingError::NotStamped)?;
        self.parent.ordered_recv_inner(ord, self.shape, consumer_id, out)
    }
}

/// Zero-copy peek into AdaptiveRing's SPSC backing. Wraps the
/// underlying [`PeekedSlot`](crate::spsc_ring::PeekedSlot) so the
/// AdaptiveRing crate boundary owns the type. Same semantics:
/// derefs to `&[u8]`, call `confirm` to release the slot.
pub struct PeekedSpscSlot<'a> {
    inner: crate::spsc_ring::PeekedSlot<'a>,
}

impl<'a> PeekedSpscSlot<'a> {
    pub fn as_slice(&self) -> &[u8] { self.inner.as_slice() }
    pub fn len(&self) -> usize { self.inner.len() }
    pub fn is_empty(&self) -> bool { self.inner.is_empty() }
    pub fn confirm(self) { self.inner.confirm() }
}

impl<'a> std::ops::Deref for PeekedSpscSlot<'a> {
    type Target = [u8];
    fn deref(&self) -> &[u8] { &self.inner }
}

/// SPSC payload size for the SPSC / MPSC / MPMC backings (Lamport
/// slot is 64B payload-only).
pub const ADAPTIVE_SPSC_PAYLOAD_BYTES: usize = SPSC_PAYLOAD_BYTES;

/// Vyukov payload size for the Vyukov backing (56B; 8B is the
/// per-slot sequence atomic).
pub const ADAPTIVE_VYUKOV_PAYLOAD_BYTES: usize = PAYLOAD_BYTES;

// ===================================================================
// Sidecar shape policy: automatic morphing based on peer-count
// observations.
// ===================================================================

/// A snapshot of the ring's observable state passed to a policy
/// on every sidecar scan.
#[derive(Debug, Clone, Copy)]
pub struct PolicyObservation {
    pub active_producers: usize,
    pub active_consumers: usize,
    pub current_shape: RingShape,
    pub since_last_morph: std::time::Duration,
    /// Whether the ring carries ordering stamps. Shape policies
    /// consult this because the GlobalFifo declaration routes
    /// differently: unstamped rings morph to Vyukov, stamped rings
    /// flip the merge flag (the ordering policy's job) and must
    /// stay on the composed shapes.
    pub stamped: bool,
}

/// Policy that decides when (and to what shape) the sidecar
/// should morph the ring.
///
/// The sidecar scanner calls `decide` on every scan tick with the
/// current peer counts + shape + cooldown since the last morph.
/// Returning `Some(new_shape)` triggers a `morph_to(new_shape)`.
/// Returning `None` leaves the shape alone.
pub trait RingShapePolicy: Send + Sync + 'static {
    fn decide(&self, observation: &PolicyObservation) -> Option<RingShape>;
}

/// Default policy: pick the cheapest shape that fits the current
/// peer counts, with a fixed hysteresis interval after each morph
/// to prevent thrashing under rapid peer-count oscillation.
///
/// Mapping (when `since_last_morph >= hysteresis`):
///
/// | producers | consumers | shape  |
/// |-----------|-----------|--------|
/// |     1     |     1     | `Spsc` |
/// |    >=2    |     1     | `Mpsc` |
/// |     *     |    >=2    | `Mpmc` |
///
/// While `since_last_morph < hysteresis`, returns `None` even if
/// the target shape differs. While either peer count is 0 the
/// policy also returns `None` (no point morphing an empty ring).
pub struct DefaultRingShapePolicy {
    pub hysteresis: std::time::Duration,
}

impl Default for DefaultRingShapePolicy {
    fn default() -> Self {
        Self { hysteresis: std::time::Duration::from_millis(100) }
    }
}

impl DefaultRingShapePolicy {
    pub fn target_shape(producers: usize, consumers: usize) -> Option<RingShape> {
        match (producers, consumers) {
            (0, _) | (_, 0) => None,
            (1, 1) => Some(RingShape::Spsc),
            (_, 1) => Some(RingShape::Mpsc),
            (_, _) => Some(RingShape::Mpmc),
        }
    }
}

impl RingShapePolicy for DefaultRingShapePolicy {
    fn decide(&self, obs: &PolicyObservation) -> Option<RingShape> {
        if obs.since_last_morph < self.hysteresis {
            return None;
        }
        let target = Self::target_shape(obs.active_producers, obs.active_consumers)?;
        if target == obs.current_shape {
            None
        } else {
            Some(target)
        }
    }
}

/// QoS-aware shape policy: consumes the
/// [`Ordering`](crate::qos_policy::Ordering) declaration on a
/// [`QosPolicy`](crate::qos_policy::QosPolicy) alongside the peer
/// counts.
///
/// Decision matrix (after the hysteresis cooldown):
///
/// | declaration | ring | decision |
/// |---|---|---|
/// | `GlobalFifo` | unstamped | morph to `Vyukov` (the proven global-FIFO structure) |
/// | `GlobalFifo` | stamped | counts-based composed shape; the ordering axis is served by the merge flag, which the [`OrderingPolicy`] flips |
/// | `PerProducer` | either | counts-based default (which also walks an earlier Vyukov morph back once the declaration is withdrawn) |
pub struct QosRingShapePolicy {
    pub qos: Arc<crate::qos_policy::QosPolicy>,
    pub hysteresis: std::time::Duration,
}

impl QosRingShapePolicy {
    pub fn new(qos: Arc<crate::qos_policy::QosPolicy>) -> Self {
        Self { qos, hysteresis: std::time::Duration::from_millis(100) }
    }
}

impl RingShapePolicy for QosRingShapePolicy {
    fn decide(&self, obs: &PolicyObservation) -> Option<RingShape> {
        if obs.since_last_morph < self.hysteresis {
            return None;
        }
        let target = match self.qos.ordering() {
            QosOrdering::GlobalFifo if !obs.stamped => Some(RingShape::Vyukov),
            _ => DefaultRingShapePolicy::target_shape(
                obs.active_producers,
                obs.active_consumers,
            ),
        }?;
        if target == obs.current_shape {
            None
        } else {
            Some(target)
        }
    }
}

/// A snapshot of a stamped ring's ordering-relevant state passed to
/// an [`OrderingPolicy`] on every sidecar scan.
#[derive(Debug, Clone, Copy)]
pub struct OrderingPolicyObservation {
    /// Inversions per second observed since the previous scan
    /// (delta of the shared inversion counter over the scan
    /// interval).
    pub inversions_per_sec: f64,
    /// Live ordering mode.
    pub current_mode: OrderingMode,
    /// The caller's QoS declaration.
    pub declared: QosOrdering,
    pub active_producers: usize,
    pub active_consumers: usize,
    /// Time since the last mode flip this sidecar issued.
    pub since_last_change: std::time::Duration,
}

/// Policy that decides when (and to which mode) the sidecar flips
/// a stamped ring's ordering flag. Mirrors [`RingShapePolicy`]:
/// `Some(mode)` triggers `set_ordering_mode(mode)`, `None` leaves
/// the flag alone.
pub trait OrderingPolicy: Send + Sync + 'static {
    fn decide(&self, observation: &OrderingPolicyObservation) -> Option<OrderingMode>;
}

/// Default ordering policy.
///
/// - Acts on the QoS declaration always: `GlobalFifo` arms
///   `MergeByStamp`; withdrawing to `PerProducer` disarms back to
///   `Unordered` (only when `auto_order_threshold` is unset - see
///   below).
/// - Acts on the inversion rate only when the caller pre-authorized
///   an automatic response by setting `auto_order_threshold`
///   (inversions/sec): under a `PerProducer` declaration, a rate
///   above the threshold arms `MergeByStamp`. The auto arm is
///   one-way - merged pops read zero inversions by construction, so
///   there is no symmetric signal to disarm on; disarming is the
///   caller's call (QoS declaration or an explicit
///   `set_ordering_mode`).
pub struct DefaultOrderingPolicy {
    pub hysteresis: std::time::Duration,
    pub auto_order_threshold: Option<f64>,
}

impl Default for DefaultOrderingPolicy {
    fn default() -> Self {
        Self {
            hysteresis: std::time::Duration::from_millis(100),
            auto_order_threshold: None,
        }
    }
}

impl OrderingPolicy for DefaultOrderingPolicy {
    fn decide(&self, obs: &OrderingPolicyObservation) -> Option<OrderingMode> {
        if obs.since_last_change < self.hysteresis {
            return None;
        }
        match obs.declared {
            QosOrdering::GlobalFifo => {
                if obs.current_mode == OrderingMode::Unordered {
                    Some(OrderingMode::MergeByStamp)
                } else {
                    None
                }
            }
            QosOrdering::PerProducer => {
                match self.auto_order_threshold {
                    Some(threshold) => {
                        if obs.current_mode == OrderingMode::Unordered
                            && obs.inversions_per_sec > threshold
                        {
                            Some(OrderingMode::MergeByStamp)
                        } else {
                            None
                        }
                    }
                    None => {
                        if obs.current_mode != OrderingMode::Unordered {
                            Some(OrderingMode::Unordered)
                        } else {
                            None
                        }
                    }
                }
            }
        }
    }
}

/// The shape sidecar's scan cadence when a managed ring's caller names
/// none, in microseconds. The C ABI's `SUBETHA_SCAN_INTERVAL_DEFAULT_US`
/// and the Python and PowerShell managed rings take this value.
///
/// The cadence is the added round-trip latency of a managed ring, so
/// this is a latency budget rather than a tuned optimum: measured on
/// Linux and FreeBSD from 250 to 10000 microseconds, a request/response
/// round trip costs exactly one interval and a streaming caller costs
/// nothing, with no knee anywhere in that range. A quarter of a
/// millisecond is small against a network hop and against most
/// process-to-process round trips, and costs a few percent of the
/// scanning CPU that a ten-times shorter cadence would.
pub const SCAN_INTERVAL_DEFAULT_US: u64 = 250;

/// Background scanner thread that drives shape morphs on an
/// [`AdaptiveRing`] from a [`RingShapePolicy`].
///
/// `spawn` starts the thread; `shutdown` stops it. The thread
/// scans every `scan_interval`: it brings its handle's view of the
/// ring up to date, opening what other handles have published since
/// (a grown per-producer pair, the payload region), builds a
/// [`PolicyObservation`], asks the policy, and calls
/// [`AdaptiveRing::morph_to`] on `Some(new_shape)` responses.
pub struct AdaptiveRingSidecar {
    handle: Option<std::thread::JoinHandle<()>>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    morphs_triggered: Arc<std::sync::atomic::AtomicU64>,
    ordering_flips: Arc<std::sync::atomic::AtomicU64>,
}

impl AdaptiveRingSidecar {
    /// Spawn a sidecar thread that morphs `ring` according to
    /// `policy` decisions sampled every `scan_interval`.
    pub fn spawn<P: RingShapePolicy>(
        ring: Arc<AdaptiveRing>,
        policy: P,
        scan_interval: std::time::Duration,
    ) -> Self {
        Self::spawn_gated(
            ring,
            policy,
            scan_interval,
            crate::policy_gate::GateConfig::default(),
        )
    }

    /// As [`spawn`](Self::spawn) with a confidence gate between
    /// the shape policy's recommendation and the morph. Disabled
    /// (the default config) reproduces `spawn` exactly.
    pub fn spawn_gated<P: RingShapePolicy>(
        ring: Arc<AdaptiveRing>,
        policy: P,
        scan_interval: std::time::Duration,
        gate_cfg: crate::policy_gate::GateConfig,
    ) -> Self {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let morphs_triggered = Arc::new(std::sync::atomic::AtomicU64::new(0));

        let stop_c = stop.clone();
        let morphs_c = morphs_triggered.clone();
        let handle = std::thread::spawn(move || {
            let mut last_morph = std::time::Instant::now();
            let mut gate = crate::policy_gate::ConfidenceGate::new(gate_cfg);
            while !stop_c.load(Ordering::Acquire) {
                // Keep this handle's view of the ring current whether or
                // not its caller is making calls: open what other handles
                // have published since the last scan (a grown pair, the
                // payload region), as the hot path does on its next op.
                // Holding them is also what keeps a Windows section alive
                // once the handle that made it has gone.
                ring.ensure_synced();
                // Read before the counts, and beside them rather than at
                // the morph. Before, because a claim raises the count and
                // then takes the bit, so a bit seen here was counted
                // before it and the count read next includes it - the
                // other order lets a claim land between the two and print
                // a disagreement that means nothing. Beside, because the
                // gate holds a decision across scans, so both halves have
                // to name one instant.
                #[cfg(debug_assertions)]
                let claimed = ring.claimed_populations();
                let obs = PolicyObservation {
                    active_producers: ring.active_producers(),
                    active_consumers: ring.active_consumers(),
                    current_shape: ring.current_shape(),
                    since_last_morph: last_morph.elapsed(),
                    stamped: ring.is_stamped(),
                };
                // Policy-driven morphs go through the internal morph:
                // a sidecar is an automatic driver, so it must not
                // pin the shape the way an explicit morph_to does.
                if let Some(new_shape) = gate
                    .observe(policy.decide(&obs).map(|s| ring.contract_filtered_shape(s)))
                {
                    // The counts the sidecar decided on, recorded before
                    // the morph lands. The gate can hold a decision for
                    // several scans, so the counts that produced it are
                    // not necessarily the counts in force now, and a
                    // dump cannot tell the two apart without this.
                    #[cfg(debug_assertions)]
                    {
                        crate::ring_trace::note(
                            crate::ring_trace::What::Counts,
                            usize::MAX,
                            obs.active_producers,
                            obs.active_consumers,
                        );
                        crate::ring_trace::note(
                            crate::ring_trace::What::Claimed,
                            usize::MAX,
                            claimed.0,
                            claimed.1,
                        );
                    }
                    if ring.morph_shape(new_shape).is_ok() {
                        last_morph = std::time::Instant::now();
                        morphs_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
                std::thread::sleep(scan_interval);
            }
        });

        Self {
            handle: Some(handle),
            stop,
            morphs_triggered,
            ordering_flips: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Spawn a sidecar that consults both axes every scan tick: the
    /// shape policy (peer counts + the QoS ordering declaration, via
    /// [`QosRingShapePolicy`] or any custom [`RingShapePolicy`]) and
    /// the ordering policy (declaration + observed inversion rate).
    ///
    /// Per tick, on a stamped ring the sidecar additionally:
    /// - computes inversions/sec from the shared counter's delta,
    /// - applies the ordering policy's decision via
    ///   `set_ordering_mode` (counted in
    ///   [`ordering_flips`](Self::ordering_flips)).
    ///
    /// The shape axis is ungated by default: capacity-class morphs
    /// are cheap to reverse (the warm-backing path makes them
    /// microsecond-scale), so tracking load faithfully beats
    /// deliberating. The ordering auto-arm is gated by default: the
    /// inversion-rate-driven `Unordered -> MergeByStamp` flip is
    /// one-way (merged pops read zero inversions, so there is no
    /// symmetric signal to walk it back), and a one-way decision
    /// taken on a single noisy scan is unrecoverable. The gate
    /// makes the auto-arm demand sustained inversions before it
    /// commits. Explicit caller declarations (`GlobalFifo` arm,
    /// declaration withdrawal) are not noise and fire immediately -
    /// only the auto-detected arm is deliberated.
    ///
    /// `spawn_with_qos_gated` overrides both axes with one explicit
    /// config (disabled reproduces the fully-ungated behavior).
    pub fn spawn_with_qos<P: RingShapePolicy, O: OrderingPolicy>(
        ring: Arc<AdaptiveRing>,
        shape_policy: P,
        ordering_policy: O,
        qos: Arc<crate::qos_policy::QosPolicy>,
        scan_interval: std::time::Duration,
    ) -> Self {
        Self::spawn_with_qos_core(
            ring,
            shape_policy,
            ordering_policy,
            qos,
            scan_interval,
            crate::policy_gate::GateConfig::default(),
            crate::policy_gate::GateConfig::enabled_with_arity(2),
        )
    }

    /// As [`spawn_with_qos`](Self::spawn_with_qos) with confidence
    /// gates on both axes set from one explicit config - a shape
    /// gate and an ordering-auto-arm gate (each accumulates its own
    /// conviction; a peer-count change shocks both). `GateConfig::default()`
    /// (disabled) reproduces the fully-ungated sidecar; an enabled
    /// config gates the shape morph and the ordering auto-arm.
    /// Explicit ordering declarations always fire immediately
    /// regardless of config - the gate governs the auto-detected
    /// arm only.
    pub fn spawn_with_qos_gated<P: RingShapePolicy, O: OrderingPolicy>(
        ring: Arc<AdaptiveRing>,
        shape_policy: P,
        ordering_policy: O,
        qos: Arc<crate::qos_policy::QosPolicy>,
        scan_interval: std::time::Duration,
        gate_cfg: crate::policy_gate::GateConfig,
    ) -> Self {
        Self::spawn_with_qos_core(
            ring,
            shape_policy,
            ordering_policy,
            qos,
            scan_interval,
            gate_cfg,
            gate_cfg,
        )
    }

    fn spawn_with_qos_core<P: RingShapePolicy, O: OrderingPolicy>(
        ring: Arc<AdaptiveRing>,
        shape_policy: P,
        ordering_policy: O,
        qos: Arc<crate::qos_policy::QosPolicy>,
        scan_interval: std::time::Duration,
        shape_gate_cfg: crate::policy_gate::GateConfig,
        order_gate_cfg: crate::policy_gate::GateConfig,
    ) -> Self {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let morphs_triggered = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let ordering_flips = Arc::new(std::sync::atomic::AtomicU64::new(0));

        let stop_c = stop.clone();
        let morphs_c = morphs_triggered.clone();
        let flips_c = ordering_flips.clone();
        let handle = std::thread::spawn(move || {
            let mut last_morph = std::time::Instant::now();
            let mut last_flip = std::time::Instant::now();
            let mut last_inversions = ring.inversions();
            let mut last_scan = std::time::Instant::now();
            let mut shape_gate = crate::policy_gate::ConfidenceGate::new(shape_gate_cfg);
            let mut order_gate = crate::policy_gate::ConfidenceGate::new(order_gate_cfg);
            let mut last_peers = (0usize, 0usize);
            let mut first_scan = true;
            while !stop_c.load(Ordering::Acquire) {
                // Keep this handle's view of the ring current whether or
                // not its caller is making calls: open what other handles
                // have published since the last scan (a grown pair, the
                // payload region), as the hot path does on its next op.
                // Holding them is also what keeps a Windows section alive
                // once the handle that made it has gone.
                ring.ensure_synced();
                // Read before the counts, and beside them rather than at
                // the morph. Before, because a claim raises the count and
                // then takes the bit, so a bit seen here was counted
                // before it and the count read next includes it - the
                // other order lets a claim land between the two and print
                // a disagreement that means nothing. Beside, because the
                // gate holds a decision across scans, so both halves have
                // to name one instant.
                #[cfg(debug_assertions)]
                let claimed = ring.claimed_populations();
                let obs = PolicyObservation {
                    active_producers: ring.active_producers(),
                    active_consumers: ring.active_consumers(),
                    current_shape: ring.current_shape(),
                    since_last_morph: last_morph.elapsed(),
                    stamped: ring.is_stamped(),
                };
                let peers = (obs.active_producers, obs.active_consumers);
                if !first_scan && peers != last_peers {
                    shape_gate.shock();
                    order_gate.shock();
                }
                last_peers = peers;
                first_scan = false;

                if let Some(new_shape) = shape_gate
                    .observe(shape_policy.decide(&obs).map(|s| ring.contract_filtered_shape(s)))
                {
                    // The counts this decision was taken on, beside what
                    // the bitmaps said at the same instant. A morph to a
                    // shape narrower than the peers actually present costs
                    // an item, and the pair says which of the two reads is
                    // the wrong one.
                    #[cfg(debug_assertions)]
                    {
                        crate::ring_trace::note(
                            crate::ring_trace::What::Counts,
                            usize::MAX,
                            obs.active_producers,
                            obs.active_consumers,
                        );
                        crate::ring_trace::note(
                            crate::ring_trace::What::Claimed,
                            usize::MAX,
                            claimed.0,
                            claimed.1,
                        );
                    }
                    if ring.morph_shape(new_shape).is_ok() {
                        last_morph = std::time::Instant::now();
                        morphs_c.fetch_add(1, Ordering::Relaxed);
                    }
                }

                if let Some(current_mode) = ring.ordering_mode() {
                    let now_inversions = ring.inversions();
                    let elapsed = last_scan.elapsed().as_secs_f64().max(1e-9);
                    let rate = now_inversions
                        .saturating_sub(last_inversions) as f64 / elapsed;
                    last_inversions = now_inversions;
                    last_scan = std::time::Instant::now();

                    let declared = qos.ordering();
                    let ord_obs = OrderingPolicyObservation {
                        inversions_per_sec: rate,
                        current_mode,
                        declared,
                        active_producers: obs.active_producers,
                        active_consumers: obs.active_consumers,
                        since_last_change: last_flip.elapsed(),
                    };
                    let decision = ordering_policy
                        .decide(&ord_obs)
                        .filter(|m| *m != current_mode);

                    // The auto-arm is the one-way, noise-prone
                    // decision: a `PerProducer` declaration (no
                    // global-order intent) that the inversion rate
                    // nonetheless pushes to `MergeByStamp`. That is
                    // the only ordering decision the gate governs.
                    // An explicit `GlobalFifo` arm and any disarm
                    // are caller intent, not noise - they bypass the
                    // gate and fire immediately.
                    let is_auto_arm = declared == QosOrdering::PerProducer
                        && decision == Some(OrderingMode::MergeByStamp);
                    let gated = if is_auto_arm {
                        order_gate.observe(decision)
                    } else {
                        decision
                    };
                    if let Some(new_mode) = gated
                        && ring.set_ordering_mode(new_mode).is_ok()
                    {
                        last_flip = std::time::Instant::now();
                        flips_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
                std::thread::sleep(scan_interval);
            }
        });

        Self {
            handle: Some(handle),
            stop,
            morphs_triggered,
            ordering_flips,
        }
    }

    /// Number of successful morph_to calls the sidecar has issued
    /// since spawn.
    pub fn morphs_triggered(&self) -> u64 {
        self.morphs_triggered.load(Ordering::Acquire)
    }

    /// Number of ordering-mode flips this sidecar has issued since
    /// spawn (always 0 for [`spawn`](Self::spawn)).
    pub fn ordering_flips(&self) -> u64 {
        self.ordering_flips.load(Ordering::Acquire)
    }

    /// Stop the scanner thread and join it. A scanner that panicked
    /// panics here, on the thread that asked for the shutdown.
    pub fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take()
            && let Err(payload) = h.join()
        {
            std::panic::resume_unwind(payload);
        }
    }
}

impl Drop for AdaptiveRingSidecar {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take()
            && h.join().is_err()
        {
            // A Drop has no caller to hand the scanner's panic to, and a
            // panic here would abort an unwind already in progress.
            eprintln!("subetha: the adaptive ring sidecar's scanner ended by panic");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_races::{within_lost, LOST};

    /// Every region a shm ring names must land in the namespace the ring
    /// was built in, including the ordering and payload regions it
    /// creates after construction. One region left behind resolves for
    /// only one side: an attacher's open of the ordering region reports
    /// it, but the payload region is made by whichever side reaches it
    /// first, so both would succeed against separate copies.
    #[test]
    fn a_shm_ring_keeps_its_namespace_for_regions_made_later() {
        let name = ShmRing::named("arns");
        let plain_name = ShmRing::named("arns_b");
        let ring =
            AdaptiveRing::create_shmfs_in(&name, 2, 2, 64, crate::shm_file::ShmNamespace::Session)
                .expect("create in the session namespace");

        match &ring.backing_id {
            BackingId::Shm { prefix, ns, sddl, .. } => {
                assert_eq!(prefix.as_str(), &*name);
                assert_eq!(
                    *sddl, None,
                    "a ring built without a descriptor retains none"
                );
                assert_eq!(
                    *ns,
                    crate::shm_file::ShmNamespace::Session,
                    "the namespace must be retained for the regions built later"
                );
            }
            _ => panic!("a shmfs ring must carry a Shm backing id"),
        }

        // The default constructor is the session namespace, so a ring
        // built either way agrees.
        let plain = AdaptiveRing::create_shmfs(&plain_name, 2, 2, 64)
            .expect("create via the defaulting constructor");
        match (&ring.backing_id, &plain.backing_id) {
            (BackingId::Shm { ns: a, .. }, BackingId::Shm { ns: b, .. }) => assert_eq!(a, b),
            _ => panic!("both must carry a Shm backing id"),
        }
    }

    /// The files under a prefix whose names start with `stem`, sorted.
    fn files_named_like(dir: &Path, stem: &str) -> Vec<String> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(dir).expect("the temp directory lists") {
            let entry = entry.expect("a temp directory entry reads");
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(stem) {
                names.push(name);
            }
        }
        names.sort();
        names
    }

    /// A shm ring's name prefix, unique to this run, whose names are
    /// removed when the test ends however it ends, so a run leaves nothing
    /// in the host's shared memory. Bound before the ring's handles, it
    /// drops after them.
    struct ShmRing(String);

    impl ShmRing {
        fn named(tag: &str) -> Self {
            Self(format!(
                "subetha_{tag}_{}_{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("the wall clock is after the epoch")
                    .as_nanos()
            ))
        }
    }

    impl std::ops::Deref for ShmRing {
        type Target = str;
        fn deref(&self) -> &str {
            &self.0
        }
    }

    impl Drop for ShmRing {
        fn drop(&mut self) {
            let report = AdaptiveRing::unlink_shmfs(&self.0, 1);
            if report.failed != 0 {
                eprintln!("the test ring {} kept names it could not remove: {:?}", self.0, report.first_failure);
            }
        }
    }

    /// An arriving consumer never takes the single-reader role off a
    /// consumer that still holds its slot, however low the slot it
    /// claims.
    ///
    /// The role is checked before a pop and the pop is not atomic with
    /// the check, so a reader displaced mid-copy keeps copying while its
    /// replacement starts, and both take the same item off a Lamport
    /// core. Nothing about the role needs the lowest slot, so the way to
    /// close that window is to not move it.
    #[test]
    fn an_arriving_consumer_does_not_take_the_reader_role_from_a_live_one() {
        let ring = AdaptiveRing::create_anon(1, 4, 64).expect("an anonymous ring");
        let c0 = ring.register_consumer().expect("consumer 0");
        let c1 = ring.register_consumer().expect("consumer 1");
        let c2 = ring.register_consumer().expect("consumer 2");
        assert_eq!((c0, c1, c2), (0, 1, 2), "slots come out lowest first");

        // With 0 and 1 gone the role has nowhere to sit but 2, which is
        // the position the hunt caught: a high slot reading a Lamport
        // backing alone.
        ring.unregister_consumer(c0);
        ring.unregister_consumer(c1);
        assert!(
            ring.may_walk_stale(RingShape::Spsc, c2),
            "the only claimed consumer is the reader",
        );

        // A new consumer takes slot 0, the lowest there is.
        let fresh = ring.register_consumer().expect("a consumer arrives");
        assert_eq!(fresh, 0, "and it claims the slot the departed ones freed");
        assert!(
            ring.may_walk_stale(RingShape::Spsc, c2),
            "the incumbent still holds the role while it still holds its slot",
        );
        assert!(
            !ring.may_walk_stale(RingShape::Spsc, fresh),
            "and the arrival does not get it, which is what would have let \
             two readers onto one core",
        );

        // Once the incumbent leaves, the role has to move or the ring
        // goes unread.
        ring.unregister_consumer(c2);
        assert!(
            ring.may_walk_stale(RingShape::Spsc, fresh),
            "a role naming a departed consumer moves to one that is there",
        );
    }

    /// A producer whose items still sit in the shape the ring left keeps
    /// pushing there until the consumer has taken them, so a morph never
    /// lets its later items overtake its earlier ones.
    #[test]
    fn a_producer_stays_on_its_old_lane_until_the_consumer_has_emptied_it() {
        let ring = AdaptiveRing::create_anon(2, 1, 8).expect("an anonymous ring");
        let a = ring.register_producer().expect("the first producer");
        let c = ring.register_consumer().expect("the consumer");
        assert_eq!(ring.current_shape(), RingShape::Spsc);
        ring.try_send(a, &[1]).expect("send 1");
        ring.try_send(a, &[2]).expect("send 2");
        let b = ring.register_producer().expect("a second producer reshapes the ring");
        assert_eq!(ring.current_shape(), RingShape::Mpsc);
        ring.try_send(a, &[3]).expect("send 3");
        assert_eq!(ring.spsc.approx_len(), 3, "the third item follows the first two into the old shape");
        let mut out = [0u8; SPSC_PAYLOAD_BYTES];
        for want in 1..=3u8 {
            ring.try_recv(c, &mut out).expect("receive");
            assert_eq!(out[0], want);
        }
        ring.try_send(a, &[4]).expect("send 4");
        assert_eq!(ring.spsc.approx_len(), 0, "an emptied lane lets the producer move to the new shape");
        ring.try_recv(c, &mut out).expect("receive 4");
        assert_eq!(out[0], 4);
        ring.unregister_producer(b);
    }

    /// A consumer finds what a producer pushed through another handle on
    /// the ring when that handle moved to a shape this one never used.
    #[test]
    fn a_consumer_finds_items_pushed_in_a_shape_only_another_handle_used() {
        use crate::ring_holders::LastHolder;

        let prefix = std::env::temp_dir().join(format!(
            "subetha_walked_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        ));
        let producing = AdaptiveRing::create(&prefix, 2, 1, 8)
            .expect("create a file-backed ring")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("the creator takes a hold");
        let consuming = AdaptiveRing::open(&prefix, 2, 1, 8)
            .expect("open the same ring")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("the opener takes a hold");
        producing.morph_to(RingShape::Mpsc).expect("move the producing handle to MPSC");
        consuming.pin_shape();
        let c = consuming.register_consumer().expect("the consumer");
        let p = producing.register_producer().expect("the producer");
        producing.try_send(p, &[7]).expect("send through the producing handle");
        let mut out = [0u8; SPSC_PAYLOAD_BYTES];
        consuming.try_recv(c, &mut out).expect("the consumer walks the shape the other handle used");
        assert_eq!(out[0], 7);
    }

    /// A held ring outlives every holder but the last, and the last one
    /// out takes the backings with it.
    ///
    /// The middle assertion is the one worth having: after the first
    /// holder drops, the files are still there. A last-holder rule that
    /// removed them on the first release would pass a test that only
    /// checked the end state.
    #[test]
    fn the_last_holder_out_removes_the_backings() {
        use crate::ring_holders::LastHolder;

        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_lastholder_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);

        let creator = AdaptiveRing::create(&prefix, 1, 1, 64)
            .expect("create a file-backed ring")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("the creator takes a hold");
        let opener = AdaptiveRing::open(&prefix, 1, 1, 64)
            .expect("open the same ring")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("the opener takes a hold");
        assert_eq!(creator.holders(), Some(2), "both holds are counted");
        assert_eq!(opener.holders(), Some(2));

        drop(creator);
        let mid = files_named_like(&dir, &stem);
        assert!(
            mid.iter().any(|name| name.ends_with(".peers.bin")),
            "one holder of two leaving must leave the ring alone: {mid:?}",
        );
        assert_eq!(opener.holders(), Some(1), "the survivor sees itself alone");

        drop(opener);
        let after = files_named_like(&dir, &stem);
        assert!(
            after.is_empty(),
            "the last holder out removes every backing, including its own holders \
             region: {after:?}",
        );
    }

    /// A ring nobody asked to be unlinked keeps its backings, which is
    /// the default and the normal cross-process shape.
    #[test]
    fn a_ring_without_a_hold_keeps_its_backings() {
        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_nohold_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);
        {
            let ring = AdaptiveRing::create(&prefix, 1, 1, 64).expect("create a ring");
            assert_eq!(ring.holders(), None, "no hold was asked for");
        }
        let after = files_named_like(&dir, &stem);
        assert!(
            after.iter().any(|name| name.ends_with(".peers.bin")),
            "a ring with no hold outlives its handle: {after:?}",
        );
        AdaptiveRing::unlink(&prefix, 1);
    }

    /// A create over a ring another handle holds attaches to every backing,
    /// the Vyukov ring included, so an item already in it survives and the
    /// second handle receives it.
    #[test]
    fn a_second_create_attaches_to_a_ring_another_handle_holds() {
        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_twocreate_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);
        {
            let first = AdaptiveRing::create(&prefix, 1, 1, 16).expect("the first create");
            let producer = first.register_producer().expect("a producer");
            first.morph_to(RingShape::Vyukov).expect("the first handle moves to the Vyukov ring");
            first.try_send(producer, b"kept").expect("an item into the Vyukov ring");

            let second = AdaptiveRing::create(&prefix, 1, 1, 16).expect("a second create attaches");
            let consumer = second.register_consumer().expect("a consumer");
            second.morph_to(RingShape::Vyukov).expect("the second handle moves to the Vyukov ring");
            let mut slot = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
            second.try_recv(consumer, &mut slot).expect("the item the first handle sent is still there");
            assert_eq!(&slot[..4], b"kept");
        }
        let report = AdaptiveRing::unlink(&prefix, 1);
        assert_eq!(report.failed, 0, "the ring's files were removed: {:?}", report.first_failure);
    }

    /// `unlink` removes a file ring's holders region after every region it
    /// guards, the peer directory included, as the shared-memory path does:
    /// the holders region is what a process arriving mid-teardown reads to
    /// decide whether the ring is still held.
    #[test]
    fn unlink_removes_a_file_rings_holders_region_last() {
        use crate::ring_holders::LastHolder;

        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_unlinkorder_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);
        drop(
            AdaptiveRing::create(&prefix, 1, 1, 64)
                .expect("create a file-backed ring")
                .with_last_holder(4, LastHolder::Keep, &[])
                .expect("take a hold, so the ring has a holders region"),
        );
        let unlinking = prefix.clone();
        let (pause, remover) =
            crate::test_races::stopped(move || AdaptiveRing::unlink(&unlinking, 1));
        let at_the_holders_region = files_named_like(&dir, &stem);
        pause.release();
        let report = remover.join().expect("the unlink completes");
        assert_eq!(
            at_the_holders_region,
            vec![format!("{stem}.holders.bin")],
            "the holders region is the only file of the ring left when it is removed",
        );
        assert_eq!(report.failed, 0, "nothing was refused: {:?}", report.first_failure);
        let after = files_named_like(&dir, &stem);
        assert!(after.is_empty(), "unlink removes every file of the ring: {after:?}");
    }

    /// The last holder out removes the ring's regions, and what the layer
    /// above keeps beside them, before its holders region, for the same
    /// reason `unlink` does.
    #[test]
    fn the_last_holder_removes_its_holders_region_after_everything_else() {
        use crate::ring_holders::LastHolder;

        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_lastorder_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);
        let ring = AdaptiveRing::create(&prefix, 1, 1, 64)
            .expect("create a file-backed ring")
            .with_last_holder(4, LastHolder::Unlink, &[".beside.bin"])
            .expect("take the only hold");
        std::fs::write(with_suffix(&prefix, ".beside.bin"), b"kept by the layer above")
            .expect("write the file the layer above keeps beside the ring");
        let (pause, last_out) = crate::test_races::stopped(move || drop(ring));
        let at_the_holders_region = files_named_like(&dir, &stem);
        pause.release();
        last_out.join().expect("the last holder drops");
        assert_eq!(
            at_the_holders_region,
            vec![format!("{stem}.holders.bin")],
            "the holders region is the only file of the ring left when it is removed",
        );
        let after = files_named_like(&dir, &stem);
        assert!(after.is_empty(), "the last holder removes every file of the ring: {after:?}");
    }

    /// The locales that cannot carry a hold say so by name instead of
    /// accepting the call and doing nothing.
    #[test]
    fn a_locale_that_cannot_carry_a_hold_refuses_by_name() {
        use crate::ring_holders::LastHolder;

        let anon = AdaptiveRing::create_anon(1, 1, 64).expect("an anonymous ring");
        match anon.with_last_holder(2, LastHolder::Unlink, &[]) {
            Err(LastHolderError::NoBackingFiles) => {}
            Err(other) => panic!("an anonymous ring refused for the wrong reason: {other}"),
            Ok(_) => panic!("an anonymous ring has no files for a last holder to remove"),
        }
    }

    /// `unlink` removes every file a prefix names, including a backing
    /// grown past the creation hint, and a second unlink finds nothing.
    #[test]
    fn unlink_removes_every_backing_including_grown_ones() {
        let dir = std::env::temp_dir();
        let stem = format!(
            "subetha_unlink_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let prefix = dir.join(&stem);
        {
            let ring = AdaptiveRing::create(&prefix, 1, 1, 64).expect("create a file-backed ring");
            ring.register_producer().expect("the first producer registers");
            ring.register_producer().expect("registration past the hint grows the ring");
        }
        let before = files_named_like(&dir, &stem);
        assert!(
            before.iter().any(|name| name.ends_with(".mpsc.1.bin")),
            "growth past the hint made a second producer backing: {before:?}"
        );

        let report = AdaptiveRing::unlink(&prefix, 1);
        assert_eq!(report.failed, 0, "{:?}", report.first_failure);
        assert_eq!(report.removed, before.len(), "{before:?}");
        assert_eq!(files_named_like(&dir, &stem), Vec::<String>::new());

        let again = AdaptiveRing::unlink(&prefix, 1);
        assert_eq!(again.removed, 0);
        assert_eq!(again.failed, 0);
        assert!(again.missing > 0);
    }

    /// A handle that attached before another grew a producer backing
    /// opens that backing as it stands when it next syncs: the item the
    /// owner sent into the grown ring is still there to receive. Both
    /// handles pin the per-producer shape, because a shape belongs to
    /// each handle and no registered consumer drives it from the counts.
    #[test]
    fn attaching_to_a_shm_backing_grown_later_keeps_what_its_owner_sent() {
        let name = ShmRing::named("grown_attach");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let attacher = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("attach before any growth");
        owner.morph_to(RingShape::Mpsc).expect("the owner sends into per-producer rings");
        attacher.morph_to(RingShape::Mpsc).expect("the attacher reads the per-producer rings");
        owner.register_producer().expect("the first producer registers");
        let grown = owner.register_producer().expect("registration past the hint grows the ring");
        owner.try_send(grown, b"kept").expect("send into the grown backing");

        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        let n = attacher
            .try_recv(0, &mut out)
            .expect("the attacher's sync opens the grown backing without clearing it");
        assert_eq!(n, ADAPTIVE_SPSC_PAYLOAD_BYTES, "an unstamped pop yields the whole slot");
        assert_eq!(&out[..4], b"kept");
    }

    /// A handle that attaches to a shm-backed ring and turns ordering
    /// stamps on opens the creator's ordering region as it stands: it
    /// takes the creator's stamp kind and mode, and a different stamp
    /// kind is refused rather than written over the creator's.
    #[test]
    fn attaching_with_ordering_stamps_keeps_the_creators_ordering_region() {
        use crate::ordering::{OrderingMode, StampKind};
        let name = ShmRing::named("ordering_attach");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64)
            .and_then(|r| r.with_ordering_stamps_kind(StampKind::SharedCounter))
            .expect("the creator turns stamps on");
        owner.set_ordering_mode(OrderingMode::MergeStrict).expect("the creator sets a mode");

        let attacher = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .and_then(|r| r.with_ordering_stamps())
            .expect("an attacher turns stamps on over the creator's region");
        assert_eq!(attacher.stamp_kind(), Some(StampKind::SharedCounter), "the attacher takes the creator's kind");
        assert_eq!(attacher.ordering_mode(), Some(OrderingMode::MergeStrict), "the attacher reads the creator's mode");

        let refused = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .and_then(|r| r.with_ordering_stamps_kind(StampKind::Monotonic));
        assert!(
            matches!(refused, Err(RingError::LayoutMismatch(_))),
            "an attacher asking for another stamp kind is refused"
        );
        assert_eq!(owner.ordering_mode(), Some(OrderingMode::MergeStrict), "the creator's mode survives the refusal");
    }

    /// An attached handle that leaves takes nothing with it: a process
    /// attaching afterward still finds the creator's ring and receives
    /// what the creator sends. On Unix the region names would otherwise
    /// go with the first handle to drop.
    #[test]
    fn a_later_attacher_joins_after_another_has_left() {
        let name = ShmRing::named("rejoin");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let first = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("the first attach");
        drop(first);
        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .expect("an attach after another attacher has left");
        owner.try_send(0, b"kept").expect("the owner sends");
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        later.try_recv(0, &mut out).expect("the later attacher receives");
        assert_eq!(&out[..4], b"kept");
    }

    /// An attach finds the creator's ring or reports it missing: it never
    /// makes empty regions of its own that a peer would then take for the
    /// ring.
    #[test]
    fn an_attach_to_a_ring_nobody_made_is_not_found() {
        let name = format!(
            "subetha_absent_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos()
        );
        let attach = AdaptiveRing::open_shmfs(&name, 1, 1, 64);
        assert!(
            matches!(&attach, Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound),
            "an attach to a ring nobody made reported {:?}",
            attach.as_ref().err()
        );
    }

    /// A peer that grew the ring and then left takes nothing with it: a
    /// process attaching afterward opens the grown per-producer pair and
    /// receives what the peer sent into it. The owner picks the growth up
    /// before the peer leaves, as a running ring's other handles do; on
    /// Windows that open is what keeps the grown sections.
    #[test]
    fn a_later_attacher_joins_after_the_peer_that_grew_the_ring_has_left() {
        let name = ShmRing::named("grower_left");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let grower = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        grower.morph_to(RingShape::Mpsc).expect("the peer sends into per-producer rings");
        grower.register_producer().expect("the first producer registers");
        let grown = grower.register_producer().expect("registration past the hint grows the ring");
        grower.try_send(grown, b"kept").expect("send into the grown backing");
        let _synced = owner.pin_current_shape();
        drop(grower);

        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .expect("an attach after the peer that grew the ring has left");
        later.morph_to(RingShape::Mpsc).expect("the later attacher reads the per-producer rings");
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        later.try_recv(0, &mut out).expect("the later attacher receives what the peer sent");
        assert_eq!(&out[..4], b"kept");
    }

    /// A sidecar keeps its handle holding what other handles publish while
    /// its caller makes no calls, so a per-producer pair a peer grew
    /// outlives the peer though nothing else had opened it: on Windows the
    /// owner's open is what keeps the grown sections. A process attaching
    /// later receives what the peer sent into the pair.
    #[test]
    fn a_sidecar_holds_a_pair_a_peer_grew_so_the_pair_outlives_the_peer() {
        let name = ShmRing::named("sidecar_pair");
        let owner = Arc::new(AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring"));
        // The cadence managed mode is driven at in the workload the sidecar
        // tests below reproduce.
        let sidecar = AdaptiveRingSidecar::spawn(
            Arc::clone(&owner),
            DefaultRingShapePolicy::default(),
            std::time::Duration::from_micros(1000),
        );
        let grower = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        grower.morph_to(RingShape::Mpsc).expect("the peer sends into per-producer rings");
        grower.register_producer().expect("the first producer registers");
        let grown = grower.register_producer().expect("registration past the hint grows the ring");
        grower.try_send(grown, b"kept").expect("send into the grown backing");
        assert!(
            within_lost(|| owner.held_pairs() == 2),
            "the owner's sidecar did not open the grown pair within {LOST:?}"
        );
        drop(grower);

        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .expect("an attach after the peer that grew the ring has left");
        later.morph_to(RingShape::Mpsc).expect("the later attacher reads the per-producer rings");
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        later.try_recv(0, &mut out).expect("the later attacher receives what the peer sent");
        assert_eq!(&out[..4], b"kept");
        sidecar.shutdown();
    }

    /// A sidecar opens the payload region a peer's oversized frame made, so
    /// the region outlives the peer though nothing else had opened it, and
    /// the owner receives the frame's payload.
    #[test]
    fn a_sidecar_holds_the_payload_region_a_peer_made_so_it_outlives_the_peer() {
        let name = ShmRing::named("sidecar_frames");
        let owner = Arc::new(AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring"));
        let sidecar = AdaptiveRingSidecar::spawn(
            Arc::clone(&owner),
            DefaultRingShapePolicy::default(),
            std::time::Duration::from_micros(1000),
        );
        let maker = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        let sent = vec![5u8; 3000];
        maker.send_frame(0, &sent).expect("the peer's oversized frame makes the payload region");
        assert!(
            within_lost(|| owner.frame_region.get().is_some()),
            "the owner's sidecar did not open the payload region within {LOST:?}"
        );
        drop(maker);

        let mut out = Vec::new();
        owner.recv_frame(0, &mut out).expect("the owner receives the peer's frame");
        assert!(
            out == sent,
            "the owner read {} bytes starting {:?}, not the payload",
            out.len(),
            &out[..out.len().min(8)]
        );
        sidecar.shutdown();
    }

    /// A per-producer pair whose every handle closed before another opened
    /// it keeps serving its producer slot. On Windows its sections went
    /// with that handle, and what was sent into it with them: the next
    /// handle to look lays the pair out again empty, and the producer that
    /// takes the slot next sends through it. On Unix the pair's names
    /// outlive every handle, and a later attach receives what was sent.
    #[test]
    fn a_grown_pair_every_handle_closed_keeps_serving_its_slot() {
        let name = ShmRing::named("pair_closed");
        let _owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let grower = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        grower.morph_to(RingShape::Mpsc).expect("the peer sends into per-producer rings");
        grower.register_producer().expect("the first producer registers");
        let grown = grower.register_producer().expect("registration past the hint grows the ring");
        grower.try_send(grown, b"kept").expect("send into the grown backing");
        drop(grower);

        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .expect("an attach after the peer that grew the ring has left");
        later.morph_to(RingShape::Mpsc).expect("the later attacher reads the per-producer rings");
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        if cfg!(windows) {
            let drained = later.try_recv(0, &mut out);
            assert!(
                matches!(drained, Err(RingError::Empty)),
                "the pair laid out again held something: {drained:?}"
            );
            // The peer's registration goes, as a process that has left has
            // its registrations reaped, and the next producer takes its slot.
            later.unregister_producer(grown);
            let next = later.register_producer().expect("a producer takes the freed slot");
            assert_eq!(next, grown, "the next producer lands on the slot the pair serves");
            later.try_send(next, b"next").expect("send through the pair laid out again");
            later.try_recv(0, &mut out).expect("the later attacher receives through it");
            assert_eq!(&out[..4], b"next");
        } else {
            later.try_recv(0, &mut out).expect("the later attacher receives what the peer sent");
            assert_eq!(&out[..4], b"kept");
        }
    }

    /// A receiver never makes the payload region, so an offset frame whose
    /// region has gone is an error rather than a region of the receiver's
    /// own read as the payload. On Windows the region went with the peer
    /// that made it, which left before any other handle opened it; on Unix
    /// its name outlives every handle and the frame arrives.
    #[test]
    fn an_offset_frame_whose_payload_region_went_with_its_maker_is_an_error() {
        let name = ShmRing::named("frames_gone");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let maker = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        let sent = vec![5u8; 3000];
        maker.send_frame(0, &sent).expect("the peer's oversized frame makes the payload region");
        drop(maker);

        let mut out = Vec::new();
        let received = owner.recv_frame(0, &mut out);
        if cfg!(windows) {
            assert!(
                matches!(&received, Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound),
                "a frame whose payload region is gone reported {received:?} with {} bytes starting {:?}",
                out.len(),
                &out[..out.len().min(8)]
            );
        } else {
            received.expect("the owner receives the peer's frame");
            assert!(
                out == sent,
                "the owner read {} bytes starting {:?}, not the payload",
                out.len(),
                &out[..out.len().min(8)]
            );
        }
    }

    /// An offset frame names the laying-out of the payload region it was
    /// sent into. Once that region has gone and a later sender has made a
    /// new one under the same name, the frame is an error rather than a
    /// read of whatever the new region holds at its block, and the later
    /// sender's frame arrives. On Windows the region goes with the peer
    /// that made it when no other handle opened it; on Unix, when its name
    /// is removed while the ring is in use.
    #[test]
    fn an_offset_frame_sent_into_a_replaced_payload_region_is_not_read_from_the_new_one() {
        let name = ShmRing::named("frames_replaced");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let second_peer = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a second peer attaches");
        let maker = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        maker
            .send_frame(0, &[1u8; 3000])
            .expect("the peer's oversized frame makes the payload region");
        drop(maker);
        if !cfg!(windows) {
            let report = AdaptiveRing::unlink_shmfs(&name, 1);
            assert_eq!(report.failed, 0, "the ring's names are removed: {:?}", report.first_failure);
        }
        let second = vec![2u8; 3000];
        second_peer
            .send_frame(0, &second)
            .expect("the second peer's oversized frame makes a new payload region");

        let mut out = Vec::new();
        let first = owner.recv_frame(0, &mut out);
        assert!(
            matches!(&first, Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound),
            "a frame whose payload region was replaced reported {first:?} with {} bytes starting {:?}",
            out.len(),
            &out[..out.len().min(8)]
        );
        owner.recv_frame(0, &mut out).expect("the owner receives the second peer's frame");
        assert!(
            out == second,
            "the owner read {} bytes starting {:?}, not the second peer's payload",
            out.len(),
            &out[..out.len().min(8)]
        );
    }

    /// The payload region belongs to the ring, not to the handle whose
    /// oversized frame made it. Once that peer has left, a process that
    /// attaches afterward receives an offset frame through the ring's
    /// region; with the region's name gone it would make an empty region
    /// of its own and read zeros where the payload was.
    #[test]
    fn an_offset_frame_reaches_an_attacher_after_the_peer_that_made_the_payload_region_left() {
        let name = ShmRing::named("payload_left");
        let owner = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let maker = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("a peer attaches");
        let first = vec![1u8; 3000];
        maker.send_frame(0, &first).expect("the peer's oversized frame makes the payload region");
        let mut out = Vec::new();
        owner.recv_frame(0, &mut out).expect("the owner receives through the peer's region");
        assert!(out == first, "the owner read {} bytes that were not the payload", out.len());
        drop(maker);

        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64).expect("an attach after the peer has left");
        let second = vec![2u8; 3000];
        owner.send_frame(0, &second).expect("the owner sends an offset frame");
        later.recv_frame(0, &mut out).expect("the later attacher receives it");
        assert!(
            out == second,
            "the later attacher read {} bytes starting {:?}, not the payload",
            out.len(),
            &out[..out.len().min(8)]
        );
    }

    /// A shm ring's names outlive every handle, as a file-backed ring's
    /// files do, and `unlink_shmfs` removes every one of them, the
    /// per-producer pair grown past the hint and the payload region
    /// included. On Windows a name goes with its last handle, so once
    /// every handle is gone there is nothing left to remove.
    #[test]
    fn a_shm_rings_names_outlive_its_handles_until_unlink_shmfs() {
        let name = ShmRing::named("outlive");
        {
            let ring = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
            ring.register_producer().expect("the first producer registers");
            ring.register_producer().expect("registration past the hint grows the ring");
            ring.send_frame(0, &[4u8; 3000]).expect("an oversized frame makes the payload region");
        }
        #[cfg(unix)]
        {
            let again = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
                .expect("the ring's names outlive every handle");
            drop(again);
            let report = AdaptiveRing::unlink_shmfs(&name, 1);
            assert_eq!(report.failed, 0, "{:?}", report.first_failure);
            // The spsc, vyukov and payload regions, two per-producer
            // pairs and the directory; no ordering or holders region was
            // ever made.
            assert_eq!((report.removed, report.missing), (8, 2), "{report:?}");
        }
        #[cfg(windows)]
        assert_eq!(AdaptiveRing::unlink_shmfs(&name, 1), UnlinkReport::default());
        let attach = AdaptiveRing::open_shmfs(&name, 1, 1, 64);
        assert!(
            matches!(&attach, Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound),
            "an attach after unlink_shmfs reported {:?}",
            attach.as_ref().err()
        );
    }

    /// A shm ring that takes holds stays while any holder lives, even
    /// after its creator has left, and the last holder out removes every
    /// name, as a file-backed ring's last holder removes its files.
    #[test]
    fn the_last_holder_out_of_a_shm_ring_removes_every_name() {
        use crate::ring_holders::LastHolder;

        let name = ShmRing::named("shm_last");
        let creator = AdaptiveRing::create_shmfs(&name, 1, 1, 64)
            .expect("create a shm-backed ring")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("a shm-backed ring takes holds");
        let opener = AdaptiveRing::open_shmfs(&name, 1, 1, 64)
            .expect("attach")
            .with_last_holder(4, LastHolder::Unlink, &[])
            .expect("the attacher takes a hold");
        assert_eq!(creator.holders(), Some(2), "both holds are counted");
        drop(creator);
        assert_eq!(opener.holders(), Some(1), "the survivor sees itself alone");

        let later = AdaptiveRing::open_shmfs(&name, 1, 1, 64);
        assert!(later.is_ok(), "the ring stays while a holder lives: {:?}", later.as_ref().err());
        drop(later);
        drop(opener);
        let gone = AdaptiveRing::open_shmfs(&name, 1, 1, 64);
        assert!(
            matches!(&gone, Err(RingError::IoError(e)) if e.kind() == std::io::ErrorKind::NotFound),
            "an attach after the last holder left reported {:?}",
            gone.as_ref().err()
        );
    }

    /// An attach at a larger capacity than a shm ring was made with is
    /// refused at the first backing it reaches, the SPSC region, with that
    /// region's length against the length the attach asked for. Unix holds
    /// the length the region was made with; a Windows section holds it
    /// rounded up to a whole 4096-byte page.
    #[test]
    fn attaching_to_a_shm_ring_at_a_larger_capacity_is_a_length_mismatch() {
        let name = ShmRing::named("shm_larger");
        let _made = AdaptiveRing::create_shmfs(&name, 1, 1, 64).expect("create a shm-backed ring");
        let made = crate::spsc_ring::spsc_ring_file_size(64);
        let held = if cfg!(windows) { made.next_multiple_of(4096) } else { made };
        let asked = crate::spsc_ring::spsc_ring_file_size(1024);
        match AdaptiveRing::open_shmfs(&name, 1, 1, 1024) {
            Err(RingError::LayoutMismatch(m)) => assert_eq!(
                m,
                crate::layout::Mismatch::new("length", held as u64, asked as u64)
            ),
            other => panic!("an attach at a larger capacity reported {:?}", other.err()),
        }
    }

    #[test]
    fn create_starts_in_spsc_shape() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        assert_eq!(ring.current_shape(), RingShape::Spsc);
        assert_eq!(ring.pin_generation(), 0);
    }

    #[test]
    fn adaptive_dispatch_round_trip_each_shape() {
        for shape in [RingShape::Spsc, RingShape::Mpsc, RingShape::Mpmc, RingShape::Vyukov] {
            let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
            ring.shape_tag.store(shape as u8, Ordering::Release);
            // 56 = ADAPTIVE_VYUKOV_PAYLOAD_BYTES, the smaller of the two
            // backings' slot sizes (Vyukov's 8B per-slot sequence eats
            // 8 of the 64B slot; Lamport gets the full 64B).
            let payload = [0xCDu8; 56];
            ring.try_send(0, &payload).unwrap();
            let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
            let n = ring.try_recv(0, &mut out).unwrap();
            assert!(n > 0, "shape {:?} delivered zero bytes", shape);
            assert_eq!(&out[..payload.len()], &payload[..]);
        }
    }

    #[test]
    fn pin_captures_shape_and_generation() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        let pinned = ring.pin_current_shape();
        assert_eq!(pinned.shape(), RingShape::Spsc);
        assert!(pinned.is_still_valid());
        // Re-pin: still valid because no morph happened.
        let pinned = ring.pin_current_shape();
        assert!(pinned.is_still_valid());
    }

    #[test]
    fn morph_invalidates_outstanding_pin() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        let pinned = ring.pin_current_shape();
        assert!(pinned.is_still_valid());

        ring.morph_to(RingShape::Mpsc).unwrap();
        assert!(!pinned.is_still_valid(),
                "pin must invalidate after morph_to");
        assert_eq!(ring.current_shape(), RingShape::Mpsc);
    }

    #[test]
    fn morph_to_same_shape_is_no_op() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        let gen_before = ring.pin_generation();
        ring.morph_to(RingShape::Spsc).unwrap();
        let gen_after = ring.pin_generation();
        assert_eq!(gen_before, gen_after,
                   "morph_to(same shape) must not bump pin_generation");
    }

    /// Two producers registered before any consumer keep the ring in its
    /// first shape, SPSC, whose one core takes one producer: the other one
    /// pushes its own MPSC ring, and every item arrives exactly once.
    #[test]
    fn producers_registered_before_any_consumer_lose_nothing() {
        const PER: u64 = 20_000;
        let ring = Arc::new(AdaptiveRing::create_anon(4, 4, 1024).unwrap());
        let a = ring.register_producer().unwrap();
        let b = ring.register_producer().unwrap();
        assert_eq!(ring.current_shape(), RingShape::Spsc, "with no consumer the first shape stays");
        let senders: Vec<_> = [(a, 0u64), (b, 1)]
            .into_iter()
            .map(|(id, base)| {
                let ring = Arc::clone(&ring);
                std::thread::spawn(move || {
                    for i in 0..PER {
                        let v = base * PER + i;
                        loop {
                            match ring.try_send(id, &v.to_le_bytes()) {
                                Ok(()) => break,
                                Err(RingError::Full) => std::hint::spin_loop(),
                                Err(e) => panic!("send: {e:?}"),
                            }
                        }
                    }
                })
            })
            .collect();
        // Both producers push into the first shape before anyone reads.
        while ring.approx_len() < 256 {
            std::hint::spin_loop();
        }
        let c = ring.register_consumer().unwrap();
        let mut seen = vec![false; (2 * PER) as usize];
        let mut got = 0;
        let mut out = [0u8; 64];
        let mut since = std::time::Instant::now();
        while got < 2 * PER {
            match ring.try_recv(c, &mut out) {
                Ok(n) => {
                    // A plain item comes back at its slot's size, its value first.
                    assert!(n >= 8, "an item of eight bytes came back as {n}");
                    let v = u64::from_le_bytes(out[..8].try_into().unwrap());
                    assert!(!seen[v as usize], "item {v} arrived twice");
                    seen[v as usize] = true;
                    got += 1;
                    since = std::time::Instant::now();
                }
                Err(RingError::Empty) => {
                    assert!(
                        since.elapsed() < std::time::Duration::from_secs(10),
                        "{got} of {} items arrived, then none for 10 s",
                        2 * PER
                    );
                    std::hint::spin_loop();
                }
                Err(e) => panic!("recv: {e:?}"),
            }
        }
        for s in senders {
            s.join().unwrap();
        }
    }

    /// A single-reader shape serves consumer 0 and refuses every other
    /// slot, so the surviving consumer has to be consumer 0. Slot ids
    /// come from the directory's lowest-free-bit claim, so the consumer
    /// that outlives the others holds whatever slot it claimed at the
    /// start - and when the shape then morphs to a single-reader one it
    /// reads empty on a ring that is not empty, for as long as it lives.
    #[test]
    fn the_last_consumer_left_is_served_whatever_slot_it_holds() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        let first = ring.register_consumer().unwrap();
        let survivor = ring.register_consumer().unwrap();
        assert_ne!(survivor, 0, "the survivor must not be consumer 0");

        // The one that held slot 0 leaves; the shape follows the counts
        // down to a single reader.
        ring.unregister_consumer(first);

        let mut buf = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        buf[..4].copy_from_slice(&7u32.to_le_bytes());
        ring.try_send(0, &buf[..PLAIN_ITEM_BYTES]).unwrap();

        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        let took = ring.try_recv(survivor, &mut out);
        assert!(
            took.is_ok(),
            "the only consumer left read empty from shape {:?} while \
             holding slot {survivor}: it is served nothing it publishes \
             and the ring silently stops delivering",
            ring.current_shape(),
        );
        assert_eq!(&out[..4], &7u32.to_le_bytes());
    }

    /// Each worker publishes its own stream and drains whatever it can
    /// reach, then leaves; a last consumer takes what is still in the
    /// ring. Nothing published may go missing across the morphs that the
    /// falling peer counts drive. Mirrors the C race workload.
    ///
    /// A frame names the worker that published it, not the producer slot
    /// it was published from: a slot recycles the moment its holder
    /// leaves, so a worker that finishes before the next one registers
    /// hands its slot on, and two workers then publish from one slot in
    /// turn. The worker index is the one tag that stays distinct for the
    /// whole run.
    #[test]
    fn nothing_published_is_lost_as_the_peers_leave() {
        use std::sync::atomic::AtomicBool;

        const WORKERS: usize = 4;
        const ROUNDS: usize = 500;
        /// The C workload's migrant: eight bytes of round, a step count,
        /// then eight three-byte steps carrying the publisher.
        const MIGRANT_BYTES: usize = 34;

        fn mark(seen: &[AtomicBool], buf: &[u8]) {
            let round = u64::from_le_bytes(buf[..8].try_into().expect("eight bytes"));
            let worker = buf[12] as usize;
            seen[worker * ROUNDS + round as usize].store(true, Ordering::Release);
        }

        let ring = AdaptiveRing::create_anon(WORKERS, WORKERS, 512).unwrap();
        let seen: Vec<AtomicBool> =
            (0..WORKERS * ROUNDS).map(|_| AtomicBool::new(false)).collect();
        // The producer slot each worker published from, so a failure can
        // name the ring its stream went into.
        let slots: Vec<AtomicUsize> =
            (0..WORKERS).map(|_| AtomicUsize::new(usize::MAX)).collect();

        std::thread::scope(|scope| {
            let ring = &ring;
            let seen = &seen[..];
            for (worker, slot) in slots.iter().enumerate() {
                scope.spawn(move || {
                    let pid = ring.register_producer().expect("a producer slot");
                    slot.store(pid, Ordering::Release);
                    let cid = ring.register_consumer().expect("a consumer slot");
                    let mut buf = [0u8; MIGRANT_BYTES];
                    let mut out = Vec::new();
                    for r in 0..ROUNDS as u64 {
                        buf[..8].copy_from_slice(&r.to_le_bytes());
                        buf[12] = worker as u8;
                        loop {
                            match ring.send_frame(pid, &buf) {
                                Ok(_) => break,
                                Err(RingError::Full) => std::hint::spin_loop(),
                                Err(e) => panic!("a worker publish failed: {e:?}"),
                            }
                        }
                        loop {
                            match ring.recv_frame(cid, &mut out) {
                                Ok(_) => mark(seen, &out),
                                Err(RingError::Empty) => break,
                                Err(e) => panic!("a worker adopt failed: {e:?}"),
                            }
                        }
                    }
                    ring.unregister_consumer(cid);
                    ring.unregister_producer(pid);
                });
            }
        });

        let last = ring.register_consumer().expect("a last consumer slot");
        let mut out = Vec::new();
        loop {
            match ring.recv_frame(last, &mut out) {
                Ok(_) => mark(&seen, &out),
                Err(RingError::Empty) => break,
                Err(e) => panic!("the final drain failed: {e:?}"),
            }
        }

        let lost: Vec<usize> = seen
            .iter()
            .enumerate()
            .filter(|(_, got)| !got.load(Ordering::Acquire))
            .map(|(slot, _)| slot)
            .collect();
        if let Some(first) = lost.first() {
            let named: Vec<String> = lost
                .iter()
                .map(|slot| format!("worker {} round {}", slot / ROUNDS, slot % ROUNDS))
                .collect();
            let worker = first / ROUNDS;
            let ring = slots[worker].load(Ordering::Acquire);
            #[cfg(debug_assertions)]
            let history = crate::ring_trace::recent_for(ring, usize::MAX).join("\n  ");
            #[cfg(not(debug_assertions))]
            let history = "not recorded; the ring trace is kept in debug builds only";
            panic!(
                "published and never delivered: {named:?}\n  \
                 worker {worker} published from producer slot {ring}; what happened \
                 to that ring before this, oldest first:\n  {history}"
            );
        }
    }

    #[test]
    fn morph_preserves_in_flight_items_via_stale_walk() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();

        // Push 3 items via the SPSC shape.
        for i in 0..3u32 {
            let mut buf = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
            buf[..4].copy_from_slice(&i.to_le_bytes());
            ring.try_send(0, &buf[..PLAIN_ITEM_BYTES]).unwrap();
        }

        // Morph to MPSC: no data moves; the SPSC backing becomes
        // the stale backing and the pop path drains it first.
        ring.morph_to(RingShape::Mpsc).unwrap();
        assert_eq!(ring.current_shape(), RingShape::Mpsc);
        assert_eq!(ring.approx_len(), 3,
                   "the stale backlog must stay visible through approx_len");

        // New traffic lands in the new shape while the backlog is
        // still pending; the stale walk delivers old-before-new.
        let mut buf = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        buf[..4].copy_from_slice(&99u32.to_le_bytes());
        ring.try_send(0, &buf[..PLAIN_ITEM_BYTES]).unwrap();

        let mut seen = Vec::new();
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        while ring.try_recv(0, &mut out).is_ok() {
            seen.push(u32::from_le_bytes(out[..4].try_into().unwrap()));
        }
        assert_eq!(seen, vec![0u32, 1, 2, 99],
                   "stale backlog must drain before post-morph items");
        assert!(ring.is_empty());
    }

    /// Every item survives consumers coming and going at the same time.
    ///
    /// `unregister_consumer` hands each ring the leaver owns straight to
    /// another consumer, and takes no lock while doing it. Two consumers
    /// leaving together can therefore hand a ring to one that is itself
    /// half-way out: the receiver has already walked past that ring and
    /// releases its slot, leaving the ring owned by a slot nobody holds.
    /// `rebalance_ownership` reclaims a ring only from `OWNER_NONE`, so
    /// one left in that state is never reclaimed and what it holds is
    /// unreachable.
    ///
    /// The workers therefore register, drain and unregister against one
    /// another; a sequential walk never reaches that interleaving.
    #[test]
    fn items_survive_consumers_leaving_at_the_same_time() {
        consumers_leaving_at_the_same_time(false);
    }

    /// The frame path through the same race. Frames carry a descriptor
    /// and, past the inline size, a region block, so they can strand
    /// where a bare slot payload does not; the workloads that lose an
    /// item all send frames.
    #[test]
    fn frames_survive_consumers_leaving_at_the_same_time() {
        consumers_leaving_at_the_same_time(true);
    }

    fn consumers_leaving_at_the_same_time(frames: bool) {
        use std::sync::atomic::{AtomicBool, AtomicU64};

        const WORKERS: usize = 4;
        const CYCLES: usize = 2_000;
        // The scale the unbounded form of this test failed at. At a
        // fraction of it the run finishes in well under a second and the
        // consumers never overlap enough to race. It is a ceiling, not a
        // target: the workers run a fixed number of cycles and then stop
        // the producer, so a run that gets there is bounded either way.
        const TOTAL: u64 = 4_000_000;

        let ring = Arc::new(AdaptiveRing::create_anon(8, 8, 64).unwrap());
        let sent = Arc::new(AtomicU64::new(0));

        // The workers stop after a fixed number of cycles; without this
        // the producer would fill the ring and spin on a yield forever
        // with nobody left to drain it.
        let stop = Arc::new(AtomicBool::new(false));

        // Each item carries its own sequence number, so the tally can
        // name the items that went missing and the ones that arrived
        // twice. A bare count cannot tell a loss from a duplicate that
        // masks one.
        //
        // It also carries the attempt that wrote it, counting every call
        // including the refused ones. Two deliveries of one sequence
        // number with different attempts were written twice, which is a
        // push that published a slot and then reported failure; with the
        // same attempt they were delivered twice from one write. The two
        // are different defects and the tally has to say which.
        let producer_id = ring.register_producer().unwrap();
        let producer = {
            let ring = Arc::clone(&ring);
            let sent = Arc::clone(&sent);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut buf = [7u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
                let mut next = 0u64;
                let mut attempt = 0u64;
                while next < TOTAL && !stop.load(Ordering::Acquire) {
                    attempt += 1;
                    buf[..8].copy_from_slice(&next.to_le_bytes());
                    buf[8..16].copy_from_slice(&attempt.to_le_bytes());
                    let sent_one = if frames {
                        // The size race_bus sends: inline, one slot.
                        ring.send_frame(producer_id, &buf[..34]).map(|_| ())
                    } else {
                        ring.try_send(producer_id, &buf[..PLAIN_ITEM_BYTES])
                    };
                    match sent_one {
                        Ok(()) => {
                            next += 1;
                            sent.fetch_add(1, Ordering::Relaxed);
                        }
                        // Full: let a consumer run rather than burn the
                        // core on a ring nobody is draining.
                        Err(RingError::Full) => std::thread::yield_now(),
                        Err(e) => panic!("the producer could not send item {next}: {e:?}"),
                    }
                }
            })
        };

        let workers: Vec<_> = (0..WORKERS)
            .map(|_| {
                let ring = Arc::clone(&ring);
                std::thread::spawn(move || {
                    let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
                    let mut frame = Vec::new();
                    let mut mine: Vec<Delivery> = Vec::new();
                    for _ in 0..CYCLES {
                        // A producer slot as well, so the peer counts
                        // move on both axes the way an explorer that
                        // publishes and adopts moves them.
                        let p = ring.register_producer().expect("a producer slot");
                        let c = ring.register_consumer().expect("a consumer slot");
                        loop {
                            let taken = if frames {
                                match ring.recv_frame(c, &mut frame) {
                                    Ok(_) => Some(&frame[..16]),
                                    Err(RingError::Empty) => None,
                                    Err(e) => panic!("recv_frame on consumer {c}: {e:?}"),
                                }
                            } else {
                                match ring.try_recv(c, &mut out) {
                                    Ok(_) => Some(&out[..16]),
                                    Err(RingError::Empty) => None,
                                    Err(e) => panic!("try_recv on consumer {c}: {e:?}"),
                                }
                            };
                            match taken {
                                Some(head) => mine.push(stamped(head, c)),
                                None => break,
                            }
                        }
                        // Consumer then producer, the order an explorer
                        // releases them in.
                        ring.unregister_consumer(c);
                        ring.unregister_producer(p);
                    }
                    mine
                })
            })
            .collect();

        let mut seen: Vec<Delivery> = Vec::new();
        for worker in workers {
            seen.extend(worker.join().expect("a worker thread finishes"));
        }
        stop.store(true, Ordering::Release);
        producer.join().expect("the producer thread finishes");

        // The churn is quiesced, so every slot the workers gave up must
        // now name no process: a release writes the sentinel before it
        // clears the bit. The check is built into debug builds only.
        #[cfg(debug_assertions)]
        ring.directory.assert_free_slots_name_no_process();

        // Whatever is still in the ring belongs to the tally too; the
        // claim is that nothing was stranded, not that nothing is left.
        let last = ring.register_consumer().unwrap();
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        let mut frame = Vec::new();
        loop {
            let taken = if frames {
                match ring.recv_frame(last, &mut frame) {
                    Ok(_) => Some(&frame[..16]),
                    Err(RingError::Empty) => None,
                    Err(e) => panic!("the final drain failed: {e:?}"),
                }
            } else {
                match ring.try_recv(last, &mut out) {
                    Ok(_) => Some(&out[..16]),
                    Err(RingError::Empty) => None,
                    Err(e) => panic!("the final drain failed: {e:?}"),
                }
            };
            match taken {
                Some(head) => seen.push(stamped(head, last)),
                None => break,
            }
        }

        let sent = sent.load(Ordering::Relaxed);
        seen.sort_unstable();
        // A sequence number delivered more than once, with the attempts
        // that carried it. Different attempts mean the push wrote it
        // twice; one attempt twice means one write was delivered twice.
        let mut written_twice: Vec<(u64, u64, u64)> = Vec::new();
        type Twice = (u64, u64, usize, usize, &'static str, &'static str);
        let mut delivered_twice: Vec<Twice> = Vec::new();
        for w in seen.windows(2) {
            let (first, second) = (w[0], w[1]);
            if first.seq != second.seq {
                continue;
            }
            if first.attempt == second.attempt {
                delivered_twice.push((
                    first.seq,
                    first.attempt,
                    first.consumer,
                    second.consumer,
                    shape_name(first.shape),
                    shape_name(second.shape),
                ));
            } else {
                written_twice.push((first.seq, first.attempt, second.attempt));
            }
        }
        written_twice.truncate(8);
        delivered_twice.truncate(8);

        let mut numbers: Vec<u64> = seen.iter().map(|d| d.seq).collect();
        numbers.dedup();
        let missing: Vec<u64> = (0..sent)
            .filter(|n| numbers.binary_search(n).is_err())
            .take(8)
            .collect();

        assert!(
            written_twice.is_empty() && delivered_twice.is_empty() && missing.is_empty(),
            "every item sent while consumers came and went arrives exactly \
             once: {} sent, {} delivered, {} of them distinct; written twice \
             (number, attempt, attempt) {:?}; delivered twice (number, \
             attempt, consumer, consumer, shape, shape) {:?}; missing {:?}",
            sent,
            seen.len(),
            numbers.len(),
            written_twice,
            delivered_twice,
            missing,
        );
    }

    /// One delivery: what the item said, and who took it from where. Two
    /// deliveries of one number under different consumers are two readers
    /// on one queue; under one consumer they are one reader twice.
    /// One delivery: what the item said, and who took it. Reading the
    /// shape here too would cost an atomic load on every pop, and the
    /// window this chases is narrow enough that the load closed it: fifty
    /// runs carrying the shape reproduced nothing where six runs without
    /// it had.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    struct Delivery {
        seq: u64,
        attempt: u64,
        consumer: usize,
        /// The backing it came from as its discriminant, read from this
        /// thread's own cell. Kept raw so the record orders by number
        /// first; `shape_name` renders it.
        shape: u8,
    }

    /// The backing a delivery's discriminant names.
    fn shape_name(raw: u8) -> &'static str {
        if raw == u8::MAX {
            return "none";
        }
        match RingShape::from_u8(raw) {
            RingShape::Spsc => "spsc",
            RingShape::Mpsc => "mpsc",
            RingShape::Mpmc => "mpmc",
            RingShape::Vyukov => "vyukov",
        }
    }

    /// The sequence number and the attempt that wrote it, from the head of
    /// a delivered payload, with the consumer that took it and the
    /// backing it came out of.
    fn stamped(head: &[u8], consumer: usize) -> Delivery {
        Delivery {
            seq: u64::from_le_bytes(head[..8].try_into().expect("eight bytes of number")),
            attempt: u64::from_le_bytes(head[8..16].try_into().expect("eight bytes of attempt")),
            consumer,
            shape: last_pop_shape().map_or(u8::MAX, |s| s as u8),
        }
    }

    #[test]
    fn frame_round_trip_all_shapes() {
        use crate::frame_ring::FrameClass;
        for shape in [RingShape::Spsc, RingShape::Mpsc, RingShape::Mpmc, RingShape::Vyukov] {
            let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
            if shape != RingShape::Spsc {
                ring.morph_to(shape).unwrap();
            }
            let small = b"small inline payload".to_vec();
            let large = vec![0xABu8; 4000];
            assert_eq!(ring.send_frame(0, &small).unwrap(), FrameClass::Inline,
                       "{shape:?} small should inline");
            assert_eq!(ring.send_frame(0, &large).unwrap(), FrameClass::Offset,
                       "{shape:?} large should offset");
            let mut out = Vec::new();
            assert_eq!(ring.recv_frame(0, &mut out).unwrap(), FrameClass::Inline);
            assert_eq!(out, small, "{shape:?} small round-trip");
            assert_eq!(ring.recv_frame(0, &mut out).unwrap(), FrameClass::Offset);
            assert_eq!(out, large, "{shape:?} large round-trip");
        }
    }

    #[test]
    fn frame_survives_morph() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        // SPSC: one inline, one offset.
        ring.send_frame(0, b"pre-morph small").unwrap();
        ring.send_frame(0, &vec![1u8; 3000]).unwrap();
        // Morph to MPSC: the SPSC backing becomes stale and drains
        // first; the frame descriptors and region blocks are
        // shape-independent so the records survive the morph intact.
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.send_frame(0, b"post-morph small").unwrap();
        ring.send_frame(0, &vec![2u8; 3000]).unwrap();
        let mut out = Vec::new();
        ring.recv_frame(0, &mut out).unwrap();
        assert_eq!(out, b"pre-morph small");
        ring.recv_frame(0, &mut out).unwrap();
        assert_eq!(out, vec![1u8; 3000]);
        ring.recv_frame(0, &mut out).unwrap();
        assert_eq!(out, b"post-morph small");
        ring.recv_frame(0, &mut out).unwrap();
        assert_eq!(out, vec![2u8; 3000]);
    }

    #[test]
    fn frame_override_and_limits() {
        use crate::frame_ring::{FrameClass, LayoutHint};
        let ring = AdaptiveRing::create_anon(2, 2, 64).unwrap();
        let mut out = Vec::new();
        // ForceOffset spills a small payload to the region.
        assert_eq!(ring.send_frame_as(0, b"tiny", LayoutHint::ForceOffset).unwrap(),
                   FrameClass::Offset);
        assert_eq!(ring.recv_frame(0, &mut out).unwrap(), FrameClass::Offset);
        assert_eq!(out, b"tiny");
        // ForceInline rejects an over-budget payload.
        let big = vec![0u8; AdaptiveRing::FRAME_INLINE_BUDGET + 1];
        assert!(matches!(ring.send_frame_as(0, &big, LayoutHint::ForceInline).unwrap_err(),
                         RingError::PayloadTooLarge));
        // Auto inlines exactly at the budget.
        let at = vec![7u8; AdaptiveRing::FRAME_INLINE_BUDGET];
        assert_eq!(ring.send_frame(0, &at).unwrap(), FrameClass::Inline);
        ring.recv_frame(0, &mut out).unwrap();
        assert_eq!(out, at);
    }

    #[test]
    fn a_slot_that_holds_no_frame_reads_and_frees_no_block() {
        use crate::frame_ring::FrameClass;
        let ring = AdaptiveRing::create_anon(2, 2, 64).unwrap();
        // A block another frame holds.
        let region = ring.frame_region();
        let (idx, held) = region.alloc_tagged().unwrap();
        assert!(region.write_block(idx, b"another frame's"));
        let descriptor = |instance: u64, tag: u64| {
            let mut slot = [0u8; 25];
            slot[0] = FrameClass::Offset as u8;
            slot[1..5].copy_from_slice(&15u32.to_le_bytes());
            slot[5..9].copy_from_slice(&idx.to_le_bytes());
            slot[9..17].copy_from_slice(&instance.to_le_bytes());
            slot[17..25].copy_from_slice(&tag.to_le_bytes());
            slot
        };
        let mut out = Vec::new();
        // The reported case, a plain item of nine bytes shaped like a
        // descriptor: no frame, so it stays on the ring for a plain receive.
        let short = descriptor(0, 0);
        ring.try_send(0, &short[..9]).unwrap();
        assert!(matches!(ring.recv_frame(0, &mut out), Err(RingError::NotAFrame)));
        assert_eq!(ring.recv_any(0, &mut out).unwrap(), RingItem::Plain, "the plain item stayed");
        assert_eq!(&out[..9], &short[..9]);
        // Slots marked as frames whose descriptors fail a check are taken
        // off and refused.
        let other_tag = descriptor(region.instance(), held + 2);
        let even_tag = descriptor(region.instance(), held + 1);
        let no_region = descriptor(0, held);
        let mut inline_too_long = [0u8; 9];
        inline_too_long[1..5].copy_from_slice(&200u32.to_le_bytes());
        for (item, kind) in [
            (&other_tag[..], KIND_OFFSET_FRAME),
            (&even_tag[..], KIND_OFFSET_FRAME),
            (&no_region[..], KIND_OFFSET_FRAME),
            (&inline_too_long[..], KIND_INLINE_FRAME),
            (&other_tag[..], KIND_INLINE_FRAME),
        ] {
            ring.send_kind(0, item, kind).unwrap();
            let refused = ring.recv_frame(0, &mut out).unwrap_err();
            assert!(
                matches!(&refused, RingError::IoError(e) if e.kind() == std::io::ErrorKind::InvalidData),
                "{item:?} as kind {kind} was taken as a frame: {refused:?}",
            );
            assert!(out.is_empty(), "a refused slot reads nothing");
        }
        assert!(matches!(ring.recv_any(0, &mut out), Err(RingError::Empty)), "each refused frame was taken off");
        region.take_tagged(idx, held, 15, &mut out).unwrap();
        assert_eq!(out, b"another frame's", "the held block was neither read nor freed");
    }

    #[test]
    fn recv_any_takes_plain_items_and_frames_in_order_and_says_which() {
        use crate::frame_ring::{FrameClass, LayoutHint};
        for (shape, plain_room) in [(RingShape::Spsc, PLAIN_ITEM_BYTES), (RingShape::Vyukov, PAYLOAD_BYTES)] {
            let ring = AdaptiveRing::create_anon(2, 2, 64).unwrap();
            ring.morph_to(shape).unwrap();
            let big = vec![3u8; 3000];
            ring.try_send(0, b"one").unwrap();
            ring.send_frame(0, b"an inline frame").unwrap();
            if shape == RingShape::Spsc {
                // Kinds travel with their items through a morph.
                ring.morph_to(RingShape::Mpsc).unwrap();
            }
            ring.send_frame_as(0, &big, LayoutHint::Auto).unwrap();
            ring.try_send(0, b"two").unwrap();
            let mut out = Vec::new();
            assert_eq!(ring.recv_any(0, &mut out).unwrap(), RingItem::Plain, "{shape:?}");
            assert_eq!(out.len(), plain_room);
            assert_eq!(&out[..3], b"one");
            assert_eq!(ring.recv_frame(0, &mut out).unwrap(), FrameClass::Inline);
            assert_eq!(out, b"an inline frame");
            assert_eq!(ring.recv_any(0, &mut out).unwrap(), RingItem::Frame(FrameClass::Offset));
            assert_eq!(out, big);
            // A frame receive leaves a plain item where it is.
            assert!(matches!(ring.recv_frame(0, &mut out), Err(RingError::NotAFrame)), "{shape:?}");
            assert_eq!(ring.recv_any(0, &mut out).unwrap(), RingItem::Plain);
            assert_eq!(&out[..3], b"two");
            assert!(matches!(ring.recv_any(0, &mut out), Err(RingError::Empty)));
        }
        // A plain item leaves a Lamport slot's last byte for its kind.
        let ring = AdaptiveRing::create_anon(2, 2, 64).unwrap();
        assert!(matches!(ring.try_send(0, &[1u8; PLAIN_ITEM_BYTES + 1]), Err(RingError::PayloadTooLarge)));
        ring.try_send(0, &[1u8; PLAIN_ITEM_BYTES]).unwrap();
        let mut out = Vec::new();
        assert_eq!(ring.recv_any(0, &mut out).unwrap(), RingItem::Plain);
        assert_eq!(out, [1u8; PLAIN_ITEM_BYTES]);
    }

    #[cfg(any(feature = "tcp-bridge", feature = "quic-bridge"))]
    #[test]
    fn a_record_carries_each_kind_and_an_offset_frame_leaves_as_its_payload() {
        use crate::frame_ring::{FrameClass, LayoutHint};
        let from = AdaptiveRing::create_anon(1, 1, 64).unwrap();
        let to = AdaptiveRing::create_anon(1, 1, 64).unwrap();
        from.try_send(0, &[7u8; PLAIN_ITEM_BYTES]).unwrap();
        from.send_frame_as(0, b"inline", LayoutHint::Auto).unwrap();
        from.send_frame_as(0, &[9u8; 200], LayoutHint::ForceOffset).unwrap();

        let mut record = [0u8; SPSC_PAYLOAD_BYTES];
        let mut frame = Vec::new();
        assert_eq!(from.take_record(0, &mut record, &mut frame).unwrap(), Took::Record);
        assert_eq!(record[PLAIN_ITEM_BYTES], KIND_PLAIN);
        to.send_record(0, &record).unwrap();
        assert_eq!(from.take_record(0, &mut record, &mut frame).unwrap(), Took::Record);
        assert_eq!(record[PLAIN_ITEM_BYTES], KIND_INLINE_FRAME);
        to.send_record(0, &record).unwrap();
        assert_eq!(from.take_record(0, &mut record, &mut frame).unwrap(), Took::Frame);
        assert_eq!(frame, [9u8; 200], "an offset frame leaves as its payload");
        let mut out = Vec::new();
        assert!(matches!(from.recv_any(0, &mut out), Err(RingError::Empty)), "and the frame is off its ring");
        assert!(200 <= to.frame_capacity());

        assert_eq!(to.recv_any(0, &mut out).unwrap(), RingItem::Plain);
        assert_eq!(out, [7u8; PLAIN_ITEM_BYTES]);
        assert_eq!(to.recv_any(0, &mut out).unwrap(), RingItem::Frame(FrameClass::Inline));
        assert_eq!(out, b"inline");

        // A record names only the kinds a bridge carries.
        for kind in [KIND_OFFSET_FRAME, 9] {
            record[PLAIN_ITEM_BYTES] = kind;
            assert!(matches!(to.send_record(0, &record), Err(RingError::InvalidArgument(_))), "kind {kind}");
        }

        // A Vyukov slot's payload is shorter than a record's; the rest is
        // zero, whatever the buffer held.
        let vyukov = AdaptiveRing::create_anon(1, 1, 64).unwrap();
        vyukov.morph_to(RingShape::Vyukov).unwrap();
        vyukov.try_send(0, &[5u8; PAYLOAD_BYTES]).unwrap();
        record.fill(0xEE);
        assert_eq!(vyukov.take_record(0, &mut record, &mut frame).unwrap(), Took::Record);
        assert_eq!(&record[..PAYLOAD_BYTES], &[5u8; PAYLOAD_BYTES][..]);
        assert_eq!(&record[PAYLOAD_BYTES..], &[0u8; SPSC_PAYLOAD_BYTES - PAYLOAD_BYTES][..]);
        to.send_record(0, &record).unwrap();
        assert_eq!(to.recv_any(0, &mut out).unwrap(), RingItem::Plain);
        assert_eq!(&out[..PAYLOAD_BYTES], &[5u8; PAYLOAD_BYTES][..]);
    }

    #[test]
    fn frame_rejected_on_stamped_ring() {
        // Frames and ordering stamps both claim the slot head, so the
        // frame path is refused on a stamped ring.
        let ring = AdaptiveRing::create_anon(2, 2, 64)
            .unwrap()
            .with_ordering_stamps()
            .unwrap();
        assert!(matches!(ring.send_frame(0, b"x").unwrap_err(), RingError::Stamped));
        let mut out = Vec::new();
        assert!(matches!(ring.recv_frame(0, &mut out).unwrap_err(), RingError::Stamped));
    }

    #[test]
    fn frame_vyukov_two_thread_mixed_size() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtOrd};
        use std::thread;

        const PER: u32 = 5_000;
        const PRODUCERS: u32 = 2;
        let total = (PER * PRODUCERS) as usize;

        // Vyukov is the true-MPMC shape (one SharedRing, per-slot
        // sequence CAS), safe for many producers and many consumers
        // with no partitioning. This exercises the shared payload
        // region under concurrent alloc (producers) and free
        // (consumers) at once.
        let ring = Arc::new(AdaptiveRing::create_anon(2, 2, 256).unwrap());
        ring.morph_to(RingShape::Vyukov).unwrap();
        // Each item carries its global id so a consumer can verify the
        // record regardless of which consumer drained it.
        let seen: Arc<Vec<AtomicBool>> =
            Arc::new((0..total).map(|_| AtomicBool::new(false)).collect());
        let received = Arc::new(AtomicUsize::new(0));

        let mut prods = Vec::new();
        for p in 0..PRODUCERS {
            let ring = ring.clone();
            prods.push(thread::spawn(move || {
                for i in 0..PER {
                    let id = p * PER + i;
                    let len = (id as usize % 200) + 4; // 4..203, crosses the budget
                    let mut payload = vec![0u8; len];
                    payload[0..4].copy_from_slice(&id.to_le_bytes());
                    for (k, b) in payload.iter_mut().enumerate().skip(4) {
                        *b = id.wrapping_add(k as u32) as u8;
                    }
                    while ring.send_frame(p as usize, &payload).is_err() {
                        std::hint::spin_loop();
                    }
                }
            }));
        }

        let mut cons = Vec::new();
        for c in 0..2usize {
            let ring = ring.clone();
            let seen = seen.clone();
            let received = received.clone();
            cons.push(thread::spawn(move || {
                let mut out = Vec::new();
                while received.load(AtOrd::Acquire) < total {
                    if ring.recv_frame(c, &mut out).is_ok() {
                        let id = u32::from_le_bytes(out[0..4].try_into().unwrap());
                        let len = (id as usize % 200) + 4;
                        assert_eq!(out.len(), len, "id {id} length");
                        for (k, b) in out.iter().enumerate().skip(4) {
                            assert_eq!(*b, id.wrapping_add(k as u32) as u8,
                                       "id {id} byte {k}");
                        }
                        let already = seen[id as usize].swap(true, AtOrd::AcqRel);
                        assert!(!already, "id {id} delivered twice");
                        received.fetch_add(1, AtOrd::AcqRel);
                    } else {
                        std::hint::spin_loop();
                    }
                }
            }));
        }

        for p in prods { p.join().unwrap(); }
        for c in cons { c.join().unwrap(); }
        assert_eq!(received.load(AtOrd::Acquire), total);
        assert!(seen.iter().all(|b| b.load(AtOrd::Acquire)),
                "every id delivered exactly once");
    }

    /// A morph does not wait on a backlog, so two in a row must leave
    /// the first backing's items reachable: that backing is walked for
    /// the life of the ring, however many shapes come after it.
    #[test]
    fn two_morphs_in_a_row_strand_nothing() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        ring.try_send(0, &[7u8; 8]).unwrap();

        // Both proceed with the item still sitting in the SPSC backing.
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.morph_to(RingShape::Mpmc).unwrap();
        assert_eq!(ring.current_shape(), RingShape::Mpmc);

        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        ring.try_recv(0, &mut out).expect(
            "the item is still reachable two shapes after the one it was \
             pushed into",
        );
        assert_eq!(&out[..8], &[7u8; 8]);
    }

    /// A push that lands in a backing after the ring has moved on twice
    /// is the shape of the loss this walk exists for: the producer read
    /// the tag, the morphs happened, and the push arrives late.
    #[test]
    fn a_push_landing_two_morphs_late_is_still_delivered() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.morph_to(RingShape::Mpmc).unwrap();

        // Straight into the backing the ring left first.
        ring.spsc.try_push(&[9u8; 8]).unwrap();

        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        ring.try_recv(0, &mut out)
            .expect("a late push into a left-behind backing is still walked");
        assert_eq!(&out[..8], &[9u8; 8]);
    }

    #[test]
    fn register_producer_grows_past_hint_and_recycles_slots() {
        let ring = AdaptiveRing::create_anon(3, 1, 64).unwrap();
        let id0 = ring.register_producer().unwrap();
        let id1 = ring.register_producer().unwrap();
        let id2 = ring.register_producer().unwrap();
        assert_eq!((id0, id1, id2), (0, 1, 2));

        // Past the construction hint the ring grows instead of
        // erroring: a 4th producer gets slot 3 and a live backing.
        let id3 = ring.register_producer().unwrap();
        assert_eq!(id3, 3);
        assert_eq!(ring.published_producers(), 4);
        ring.try_send(id3, &7u64.to_le_bytes()).unwrap();
        let mut out = [0u8; 64];
        // 4P/0C: no consumer registered, shape stays wherever the
        // counts left it; the adaptive pop still drains slot 3's
        // backing via the current shape + stale walk.
        let _c = ring.register_consumer().unwrap();
        let n = ring.try_recv(0, &mut out).unwrap();
        assert!(n >= 8, "popped record too short: {n}");
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 7);

        // Unregister frees the slot (bitmap claim): the next register
        // reuses id 1 without colliding with the still-live 2 and 3.
        ring.unregister_producer(id1);
        assert_eq!(ring.register_producer().unwrap(), 1);

        // Errors exist only under a caller-declared contract pin.
        let pinned = AdaptiveRing::create_anon(2, 1, 64)
            .unwrap()
            .with_contract(crate::ring_contract::RingContract::from_counts(2, 1));
        pinned.register_producer().unwrap();
        pinned.register_producer().unwrap();
        let refused = pinned.register_producer().unwrap_err();
        assert!(matches!(refused, AdaptiveError::TooManyProducers), "{refused:?}");
    }

    #[test]
    fn default_policy_target_shape_per_peer_count() {
        // Idle either side -> no target.
        assert_eq!(DefaultRingShapePolicy::target_shape(0, 1), None);
        assert_eq!(DefaultRingShapePolicy::target_shape(1, 0), None);
        assert_eq!(DefaultRingShapePolicy::target_shape(0, 0), None);
        // 1P/1C -> SPSC
        assert_eq!(DefaultRingShapePolicy::target_shape(1, 1), Some(RingShape::Spsc));
        // NP/1C -> MPSC
        assert_eq!(DefaultRingShapePolicy::target_shape(2, 1), Some(RingShape::Mpsc));
        assert_eq!(DefaultRingShapePolicy::target_shape(8, 1), Some(RingShape::Mpsc));
        // */NC (NC >= 2) -> MPMC
        assert_eq!(DefaultRingShapePolicy::target_shape(1, 2), Some(RingShape::Mpmc));
        assert_eq!(DefaultRingShapePolicy::target_shape(4, 4), Some(RingShape::Mpmc));
    }

    #[test]
    fn default_policy_returns_none_during_hysteresis() {
        let policy = DefaultRingShapePolicy {
            hysteresis: std::time::Duration::from_secs(1),
        };
        let obs = PolicyObservation {
            active_producers: 4,
            active_consumers: 4,
            current_shape: RingShape::Spsc,
            since_last_morph: std::time::Duration::from_millis(50),
            stamped: false,
        };
        // Target would be MPMC, but hysteresis says wait.
        assert_eq!(policy.decide(&obs), None);
    }

    #[test]
    fn default_policy_returns_target_after_hysteresis() {
        let policy = DefaultRingShapePolicy {
            hysteresis: std::time::Duration::from_millis(10),
        };
        let obs = PolicyObservation {
            active_producers: 4,
            active_consumers: 4,
            current_shape: RingShape::Spsc,
            since_last_morph: std::time::Duration::from_secs(1),
            stamped: false,
        };
        assert_eq!(policy.decide(&obs), Some(RingShape::Mpmc));
    }

    #[test]
    fn default_policy_returns_none_when_target_equals_current() {
        let policy = DefaultRingShapePolicy::default();
        let obs = PolicyObservation {
            active_producers: 1,
            active_consumers: 1,
            current_shape: RingShape::Spsc,
            since_last_morph: std::time::Duration::from_secs(1),
            stamped: false,
        };
        assert_eq!(policy.decide(&obs), None);
    }

    /// The peer counts never fall while peers are only arriving.
    ///
    /// The shape policy reads these counts and maps (1, 1) to the
    /// single-producer backing, so a count that under-reports puts
    /// several live producers on a core whose push is CAS-free and
    /// documents a sole-producer caller. One of them then loses a write.
    /// Registration only ever adds, so a sampler watching while threads
    /// register must see a non-decreasing sequence; a drop is the
    /// defect, and it belongs here, in a second, rather than in an hour
    /// of soak.
    #[test]
    fn the_peer_counts_never_fall_while_peers_are_only_arriving() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as O};

        const PEERS: usize = 4;
        // Repeated because the window is a registration burst: one pass
        // may simply not race.
        for attempt in 0..64 {
            let ring = Arc::new(AdaptiveRing::create_anon(PEERS, PEERS, 64).unwrap());
            let stop = Arc::new(AtomicBool::new(false));
            let registered = Arc::new(AtomicUsize::new(0));

            let sampler = {
                let ring = Arc::clone(&ring);
                let stop = Arc::clone(&stop);
                let registered = Arc::clone(&registered);
                std::thread::spawn(move || {
                    let (mut peak_p, mut peak_c) = (0usize, 0usize);
                    let mut fell: Option<(usize, usize, usize, usize)> = None;
                    while !stop.load(O::Acquire) {
                        let done = registered.load(O::Acquire);
                        let (p, c) = (ring.active_producers(), ring.active_consumers());
                        if p < peak_p || c < peak_c {
                            fell = Some((peak_p, peak_c, p, c));
                            break;
                        }
                        peak_p = peak_p.max(p);
                        peak_c = peak_c.max(c);
                        if done == PEERS && p == PEERS && c == PEERS {
                            break;
                        }
                    }
                    fell
                })
            };

            std::thread::scope(|scope| {
                for _ in 0..PEERS {
                    let ring = Arc::clone(&ring);
                    let registered = Arc::clone(&registered);
                    scope.spawn(move || {
                        ring.register_producer().expect("a producer slot");
                        ring.register_consumer().expect("a consumer slot");
                        registered.fetch_add(1, O::Release);
                    });
                }
            });
            stop.store(true, O::Release);

            if let Some((was_p, was_c, now_p, now_c)) = sampler.join().expect("the sampler ends") {
                panic!(
                    "attempt {attempt}: the peer counts fell from ({was_p}, {was_c}) to \
                     ({now_p}, {now_c}) while every peer was still arriving and none had \
                     unregistered"
                );
            }
            assert_eq!(
                (ring.active_producers(), ring.active_consumers()),
                (PEERS, PEERS),
                "attempt {attempt}: every peer registered, so the counts must say so",
            );
        }
    }

    /// The same invariant with a sidecar scanning, which is the shape
    /// managed mode actually runs in.
    ///
    /// Without the sidecar the counts hold; the field reproduction is
    /// managed-mode only, so the scanner is the difference worth
    /// reproducing. It reads the counts on its own thread and morphs on
    /// what it reads, so it is both a reader of the value under test and
    /// a source of the concurrent work that might disturb it.
    #[test]
    fn the_peer_counts_never_fall_with_a_sidecar_scanning() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as O};

        const PEERS: usize = 4;
        for attempt in 0..32 {
            let ring = Arc::new(AdaptiveRing::create_anon(PEERS, PEERS, 64).unwrap());
            // The cadence managed mode is driven at in the workload that
            // reproduces the loss.
            let sidecar = AdaptiveRingSidecar::spawn(
                Arc::clone(&ring),
                DefaultRingShapePolicy { hysteresis: std::time::Duration::from_micros(0) },
                std::time::Duration::from_micros(1000),
            );
            let stop = Arc::new(AtomicBool::new(false));
            let registered = Arc::new(AtomicUsize::new(0));

            let sampler = {
                let ring = Arc::clone(&ring);
                let stop = Arc::clone(&stop);
                let registered = Arc::clone(&registered);
                std::thread::spawn(move || {
                    let (mut peak_p, mut peak_c) = (0usize, 0usize);
                    let mut fell: Option<(usize, usize, usize, usize)> = None;
                    while !stop.load(O::Acquire) {
                        let done = registered.load(O::Acquire);
                        let (p, c) = (ring.active_producers(), ring.active_consumers());
                        if p < peak_p || c < peak_c {
                            fell = Some((peak_p, peak_c, p, c));
                            break;
                        }
                        peak_p = peak_p.max(p);
                        peak_c = peak_c.max(c);
                        if done == PEERS && p == PEERS && c == PEERS {
                            break;
                        }
                    }
                    fell
                })
            };

            std::thread::scope(|scope| {
                for _ in 0..PEERS {
                    let ring = Arc::clone(&ring);
                    let registered = Arc::clone(&registered);
                    scope.spawn(move || {
                        let p = ring.register_producer().expect("a producer slot");
                        let c = ring.register_consumer().expect("a consumer slot");
                        registered.fetch_add(1, O::Release);
                        // Traffic while the scanner morphs, as the
                        // workload's explorers make: the send path has to
                        // resolve the shape tag against a moving shape.
                        // A full ring or an empty one is expected here and
                        // is not the thing under test, so the outcomes are
                        // tallied rather than dropped - a peer that moved
                        // nothing never exercised the path at all.
                        let payload = [7u8; 32];
                        let mut moved = 0usize;
                        for _ in 0..64 {
                            if ring.try_send(p, &payload).is_ok() {
                                moved += 1;
                            }
                            let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
                            if ring.try_recv(c, &mut out).is_ok() {
                                moved += 1;
                            }
                        }
                        assert!(moved > 0, "this peer moved nothing, so the send path never ran");
                    });
                }
            });
            stop.store(true, O::Release);
            let fell = sampler.join().expect("the sampler ends");
            sidecar.shutdown();

            if let Some((was_p, was_c, now_p, now_c)) = fell {
                panic!(
                    "attempt {attempt}: with a sidecar scanning, the peer counts fell from \
                     ({was_p}, {was_c}) to ({now_p}, {now_c}) while every peer was still \
                     arriving and none had unregistered"
                );
            }
            assert_eq!(
                (ring.active_producers(), ring.active_consumers()),
                (PEERS, PEERS),
                "attempt {attempt}: every peer registered, so the counts must say so",
            );
        }
    }

    #[test]
    fn shape_tracks_peer_counts_and_sidecar_stays_idle() {
        let ring = Arc::new(AdaptiveRing::create_anon(4, 4, 64).unwrap());
        let policy = DefaultRingShapePolicy {
            hysteresis: std::time::Duration::from_millis(5),
        };
        let sidecar = AdaptiveRingSidecar::spawn(
            ring.clone(),
            policy,
            std::time::Duration::from_millis(10),
        );

        // Register 1P+1C -> SPSC (already the initial shape).
        let _p0 = ring.register_producer().unwrap();
        let _c0 = ring.register_consumer().unwrap();
        assert_eq!(ring.current_shape(), RingShape::Spsc);

        // The register path itself morphs synchronously - no scan
        // interval to wait out, no sidecar required.
        let _p1 = ring.register_producer().unwrap();
        assert_eq!(ring.current_shape(), RingShape::Mpsc,
                   "2nd producer registration must morph to MPSC immediately");

        let _c1 = ring.register_consumer().unwrap();
        assert_eq!(ring.current_shape(), RingShape::Mpmc,
                   "2nd consumer registration must morph to MPMC immediately");

        // The sidecar observed a ring whose shape already tracked its
        // counts at every scan: it never had a correction to make.
        std::thread::sleep(std::time::Duration::from_millis(60));
        assert_eq!(sidecar.morphs_triggered(), 0,
                   "register-path morphs left the sidecar nothing to do");

        // Leaves shrink the shape too: back down to 1P/1C -> SPSC
        // (the stale walk drains the composed backings; empty here).
        ring.unregister_consumer(1);
        ring.unregister_producer(1);
        assert_eq!(ring.current_shape(), RingShape::Spsc,
                   "unregister must morph back down automatically");

        sidecar.shutdown();
    }

    #[test]
    fn pinned_native_paths_match_adaptive_paths() {
        let ring = AdaptiveRing::create_anon(4, 4, 64).unwrap();
        let pinned = ring.pin_current_shape();
        assert_eq!(pinned.shape(), RingShape::Spsc);

        let payload = [0xAAu8; PLAIN_ITEM_BYTES];
        pinned.spsc_try_push(&payload).unwrap();
        let mut out = [0u8; ADAPTIVE_SPSC_PAYLOAD_BYTES];
        let n = pinned.spsc_try_pop(&mut out).unwrap();
        assert_eq!(n, ADAPTIVE_SPSC_PAYLOAD_BYTES);
        assert_eq!(out[..PLAIN_ITEM_BYTES], payload);
        assert_eq!(out[PLAIN_ITEM_BYTES], KIND_PLAIN, "the slot's last byte holds a plain item's kind");
        assert!(pinned.is_still_valid());
    }

    // ===============================================================
    // Ordering-axis tests
    // ===============================================================

    fn stamped_anon(
        max_producers: usize,
        max_consumers: usize,
        kind: StampKind,
    ) -> AdaptiveRing {
        AdaptiveRing::create_anon(max_producers, max_consumers, 64)
            .unwrap()
            .with_ordering_stamps_kind(kind)
            .unwrap()
    }

    #[test]
    fn stamped_round_trip_strips_stamp_and_caps_payload() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        assert!(ring.is_stamped());
        assert_eq!(ring.stamp_kind(), Some(StampKind::SharedCounter));
        assert_eq!(ring.ordering_mode(), Some(OrderingMode::Unordered));

        // 57 bytes exceed the stamped cap.
        let too_big = [0u8; STAMPED_PAYLOAD_BYTES + 1];
        assert!(matches!(ring.try_send(0, &too_big).unwrap_err(),
                         RingError::PayloadTooLarge));

        let payload = [0xC3u8; STAMPED_PAYLOAD_BYTES];
        ring.try_send(0, &payload).unwrap();
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        let n = ring.try_recv(0, &mut out).unwrap();
        assert_eq!(n, STAMPED_PAYLOAD_BYTES,
                   "stamped recv returns payload bytes only");
        assert_eq!(out, payload, "the stamp must be stripped, not leak into the payload");
    }

    #[test]
    fn unstamped_ring_rejects_ordering_calls() {
        let ring = AdaptiveRing::create_anon(2, 1, 64).unwrap();
        assert!(!ring.is_stamped());
        assert_eq!(ring.inversions(), 0);
        assert!(matches!(ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap_err(),
                         RingError::NotStamped));
        assert!(matches!(ring.refresh_watermark(0).unwrap_err(), RingError::NotStamped));
        let pinned = ring.pin_current_shape();
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        assert!(matches!(pinned.ordered_try_pop(0, &mut out).unwrap_err(),
                         RingError::NotStamped));
        assert!(matches!(pinned.stamped_try_push(0, &[1u8; 8]).unwrap_err(),
                         RingError::NotStamped));
    }

    #[test]
    fn stamped_ring_rejects_vyukov_morph_and_vyukov_ring_rejects_stamps() {
        let ring = stamped_anon(2, 1, StampKind::Monotonic);
        assert!(matches!(ring.morph_to(RingShape::Vyukov).unwrap_err(),
                         RingError::Stamped));

        let vyukov_first = AdaptiveRing::create_anon(2, 1, 64).unwrap();
        vyukov_first.morph_to(RingShape::Vyukov).unwrap();
        assert!(matches!(
            vyukov_first.with_ordering_stamps(),
            Err(RingError::Stamped)
        ));
    }

    #[test]
    fn synthetic_interleave_fires_inversion_counter() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();

        // Producer 1 pushes first (older stamp lands in ring 1),
        // then producer 0 (newer stamp in ring 0). The round-robin
        // drain starts at ring 0, so the consumer pops newer-then-
        // older: exactly one cross-producer inversion.
        ring.try_send(1, &1u64.to_le_bytes()).unwrap();
        ring.try_send(0, &2u64.to_le_bytes()).unwrap();

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        ring.try_recv(0, &mut out).unwrap();
        assert_eq!(ring.inversions(), 0, "first pop has no predecessor");
        ring.try_recv(0, &mut out).unwrap();
        assert_eq!(ring.inversions(), 1,
                   "older-after-newer must count as one inversion");
    }

    #[test]
    fn merge_mode_delivers_global_stamp_order() {
        let ring = stamped_anon(4, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();

        // Interleave 32 items across 4 producers in a single thread:
        // counter stamps make the push order the global order.
        for i in 0..32u64 {
            let producer = (i % 4) as usize;
            ring.try_send(producer, &i.to_le_bytes()).unwrap();
        }

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        for expected in 0..32u64 {
            let n = ring.try_recv(0, &mut out).unwrap();
            assert_eq!(n, STAMPED_PAYLOAD_BYTES);
            let got = u64::from_le_bytes(out[..8].try_into().unwrap());
            assert_eq!(got, expected,
                       "merge pop must deliver global push order");
        }
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty));
        assert_eq!(ring.inversions(), 0,
                   "merged pops must observe zero inversions");
    }

    #[test]
    fn flag_flip_orders_backlog_retroactively_without_loss() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();

        // Backlog pushed under Unordered, interleaved so the
        // round-robin drain would invert.
        for i in 0..16u64 {
            let producer = ((i + 1) % 2) as usize;
            ring.try_send(producer, &i.to_le_bytes()).unwrap();
        }

        // Pop two items unordered; the second is an inversion on
        // this interleave (ring 0 holds the odd/newer stamps).
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        let mut popped = Vec::new();
        for _ in 0..2 {
            ring.try_recv(0, &mut out).unwrap();
            popped.push(u64::from_le_bytes(out[..8].try_into().unwrap()));
        }
        let inversions_before_flip = ring.inversions();
        assert!(inversions_before_flip > 0,
                "unordered interleave must show inversions before the flip");

        // The ordered switch: one store, no drain, retroactive over
        // the 14-item backlog because the stamps were already there.
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();
        let mut merged = Vec::new();
        while let Ok(_n) = ring.try_recv(0, &mut out) {
            merged.push(u64::from_le_bytes(out[..8].try_into().unwrap()));
        }

        // Zero loss across the transition...
        let mut all = popped.clone();
        all.extend(&merged);
        all.sort_unstable();
        assert_eq!(all, (0..16u64).collect::<Vec<_>>(),
                   "no item may be lost across the mode flip");
        // ...and the post-flip stream is globally ordered (strictly
        // increasing payload sequence = strictly increasing stamps).
        for pair in merged.windows(2) {
            assert!(pair[0] < pair[1],
                    "post-flip pops must be globally ordered: {merged:?}");
        }
        assert_eq!(ring.inversions(), inversions_before_flip,
                   "the flip itself and merged pops must add zero inversions");
    }

    #[test]
    fn merge_strict_blocks_on_in_flight_stamp_then_releases() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeStrict).unwrap();
        let region = ring.ordering_region().unwrap();

        // Producer 1 stamps but stalls before pushing (the
        // stamp-to-publish window): issued advances, watermark
        // does not.
        let stalled_stamp = region.next_stamp(1);
        // Producer 0 stamps later and publishes.
        ring.try_send(0, &42u64.to_le_bytes()).unwrap();

        // In-flight gate: producer 0's visible item must not
        // release while producer 1 holds a smaller in-flight stamp.
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty),
                "strict merge must hold the candidate while a smaller stamp is in flight");

        // The stalled push resolves as Full-equivalent: the
        // watermark advances to the issued stamp ("this will never
        // publish"), clearing the in-flight gate. The strict
        // watermark gate still holds the candidate (producer 1's
        // empty ring has not vouched past the candidate's stamp)...
        region.publish_watermark(1, stalled_stamp);
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty),
                "strict watermark gate must hold until the silent producer vouches");
        // ...until the idle producer heartbeats its watermark past
        // the candidate.
        ring.refresh_watermark(1).unwrap();
        let n = ring.try_recv(0, &mut out).unwrap();
        assert_eq!(n, STAMPED_PAYLOAD_BYTES);
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 42);
    }

    #[test]
    fn merge_by_stamp_in_flight_gate_blocks_descheduled_producer() {
        // The WSL-discovered case: a producer reserves/stamps, then
        // stalls (preemption) before publishing. MergeByStamp must
        // hold any larger candidate until the publish lands - a
        // fixed freshness window cannot bound a deschedule.
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();
        let region = ring.ordering_region().unwrap();

        let stalled = region.next_stamp(1); // stamped, never pushed
        ring.try_send(0, &9u64.to_le_bytes()).unwrap();

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty),
                "MergeByStamp must gate on in-flight stamps too");
        region.publish_watermark(1, stalled); // the stall resolves
        let n = ring.try_recv(0, &mut out).unwrap();
        assert_eq!(n, STAMPED_PAYLOAD_BYTES);
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 9);
    }

    #[test]
    fn merge_strict_retired_producer_stops_gating() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeStrict).unwrap();

        // Producer 1 pushes once (its slot is in-use), the item is
        // consumed, and the producer goes silent with an old
        // watermark.
        ring.try_send(1, &1u64.to_le_bytes()).unwrap();
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        ring.try_recv(0, &mut out).unwrap();

        // Producer 0's newer item is gated on producer 1's silence.
        ring.try_send(0, &2u64.to_le_bytes()).unwrap();
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty),
                "strict couples release to the slowest in-use producer");

        // Clean exit: retirement saturates the slot's watermark and
        // the candidate releases - permanently, no heartbeat needed.
        ring.retire_producer(1).unwrap();
        let n = ring.try_recv(0, &mut out).unwrap();
        assert_eq!(n, STAMPED_PAYLOAD_BYTES);
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 2);
    }

    /// Every consumer merges: consumers taking turns are none of them
    /// refused, and each pop takes the lowest stamp left.
    #[test]
    fn multi_consumer_merge_lets_any_consumer_drain_in_stamp_order() {
        let ring = stamped_anon(2, 2, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpmc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();

        for i in 0..4u64 {
            ring.try_send((i % 2) as usize, &i.to_le_bytes()).unwrap();
        }

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        for (consumer, want) in [(0, 0u64), (1, 1), (0, 2), (1, 3)] {
            let n = ring.try_recv(consumer, &mut out).unwrap();
            assert_eq!(n, STAMPED_PAYLOAD_BYTES);
            assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), want,
                       "consumer {consumer} takes the lowest stamp left");
        }
        assert!(matches!(ring.try_recv(0, &mut out).unwrap_err(), RingError::Empty));
    }

    /// Consumers popping a small MPMC ring at once take every item exactly
    /// once and whole, while producers refill slots that consumers who lost
    /// a claim can still be copying. An item is known by the id repeated
    /// through its payload.
    #[test]
    fn concurrent_consumers_take_each_item_once_and_whole() {
        use std::sync::atomic::AtomicBool;
        const PRODUCERS: usize = 2;
        const CONSUMERS: usize = 4;
        const PER_PRODUCER: u64 = 20_000;
        const WORDS: usize = PLAIN_ITEM_BYTES / 8;
        let total = PRODUCERS as u64 * PER_PRODUCER;
        let ring = AdaptiveRing::create_anon(PRODUCERS, CONSUMERS, 16).unwrap();
        let producers: Vec<usize> = (0..PRODUCERS).map(|_| ring.register_producer().unwrap()).collect();
        let consumers: Vec<usize> = (0..CONSUMERS).map(|_| ring.register_consumer().unwrap()).collect();
        ring.morph_to(RingShape::Mpmc).unwrap();
        let taken: Vec<AtomicBool> = (0..total).map(|_| AtomicBool::new(false)).collect();
        let received = AtomicU64::new(0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        std::thread::scope(|s| {
            for (index, &producer) in producers.iter().enumerate() {
                let ring = &ring;
                s.spawn(move || {
                    let mut payload = [0u8; WORDS * 8];
                    for i in 0..PER_PRODUCER {
                        let id = index as u64 * PER_PRODUCER + i;
                        for word in payload.as_chunks_mut::<8>().0 {
                            *word = id.to_le_bytes();
                        }
                        while ring.try_send(producer, &payload).is_err() {
                            assert!(std::time::Instant::now() < deadline, "producer {index} could not send item {id}");
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            for &consumer in &consumers {
                let (ring, taken, received) = (&ring, &taken, &received);
                s.spawn(move || {
                    let mut out = [0u8; SPSC_PAYLOAD_BYTES];
                    while received.load(Ordering::Acquire) < total {
                        assert!(std::time::Instant::now() < deadline, "consumers stopped short of {total} items");
                        if ring.try_recv(consumer, &mut out).is_ok() {
                            let id = u64::from_le_bytes(out[..8].try_into().unwrap());
                            for word in out[..WORDS * 8].as_chunks::<8>().0 {
                                assert_eq!(u64::from_le_bytes(*word), id, "item {id} came apart");
                            }
                            assert!(!taken[id as usize].swap(true, Ordering::AcqRel), "item {id} taken twice");
                            received.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                });
            }
        });
        assert!(taken.iter().all(|t| t.load(Ordering::Acquire)), "every item taken");
    }

    /// A consumer that stops popping and never unregisters holds nothing up:
    /// the item on its own ring goes to the next pop of a consumer still
    /// popping.
    #[test]
    fn a_stopped_consumers_ring_is_served_by_the_others() {
        let ring = AdaptiveRing::create_anon(2, 2, 64).unwrap();
        let _first_producer = ring.register_producer().unwrap();
        let second_producer = ring.register_producer().unwrap();
        let popping = ring.register_consumer().unwrap();
        let _stopped = ring.register_consumer().unwrap();
        ring.morph_to(RingShape::Mpmc).unwrap();
        ring.try_send(second_producer, &7u64.to_le_bytes()).unwrap();
        let mut out = [0u8; SPSC_PAYLOAD_BYTES];
        ring.try_recv(popping, &mut out).expect("the first pop takes the item on the stopped consumer's ring");
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 7);
    }

    /// Consumers merging at once take every item exactly once, each item
    /// known by the id it carries rather than by a slot a ring reuses.
    #[test]
    fn concurrent_merging_consumers_take_each_item_once() {
        use std::sync::atomic::AtomicBool;
        const PRODUCERS: usize = 2;
        const CONSUMERS: usize = 3;
        const PER_PRODUCER: u64 = 2_000;
        let total = PRODUCERS as u64 * PER_PRODUCER;
        let ring = stamped_anon(PRODUCERS, CONSUMERS, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpmc).unwrap();
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();
        let taken: Vec<AtomicBool> = (0..total).map(|_| AtomicBool::new(false)).collect();
        let received = AtomicU64::new(0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        std::thread::scope(|s| {
            for p in 0..PRODUCERS {
                let ring = &ring;
                s.spawn(move || {
                    for i in 0..PER_PRODUCER {
                        let id = p as u64 * PER_PRODUCER + i;
                        while ring.try_send(p, &id.to_le_bytes()).is_err() {
                            assert!(std::time::Instant::now() < deadline, "producer {p} could not send item {id}");
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            for c in 0..CONSUMERS {
                let (ring, taken, received) = (&ring, &taken, &received);
                s.spawn(move || {
                    let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
                    while received.load(Ordering::Acquire) < total {
                        assert!(std::time::Instant::now() < deadline, "consumers stopped short of {total} items");
                        if ring.try_recv(c, &mut out).is_ok() {
                            let id = u64::from_le_bytes(out[..8].try_into().unwrap());
                            assert!(!taken[id as usize].swap(true, Ordering::AcqRel), "item {id} taken twice");
                            received.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                });
            }
        });
        assert!(taken.iter().all(|t| t.load(Ordering::Acquire)), "every item taken");
    }

    #[test]
    fn mode_flip_does_not_invalidate_pins() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        ring.morph_to(RingShape::Mpsc).unwrap();
        let pinned = ring.pin_current_shape();
        assert!(pinned.is_still_valid());

        // Interleaved stamped pushes through the pin.
        pinned.stamped_try_push(1, &1u64.to_le_bytes()).unwrap();
        pinned.stamped_try_push(0, &2u64.to_le_bytes()).unwrap();

        // Flip the merge flag under the live pin: the pin survives
        // (no generation bump) and the pinned pop consults the mode
        // atom, so the next pops come out merged.
        ring.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();
        assert!(pinned.is_still_valid(),
                "ordering-mode flips must not invalidate pins");

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        pinned.ordered_try_pop(0, &mut out).unwrap();
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 1,
                   "pinned merge pop must deliver stamp order");
        pinned.ordered_try_pop(0, &mut out).unwrap();
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 2);
    }

    #[test]
    fn stamped_items_survive_shape_morphs() {
        let ring = stamped_anon(2, 1, StampKind::SharedCounter);
        for i in 0..3u64 {
            ring.try_send(0, &i.to_le_bytes()).unwrap();
        }
        ring.morph_to(RingShape::Mpsc).unwrap();
        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        let mut got = Vec::new();
        while ring.try_recv(0, &mut out).is_ok() {
            got.push(u64::from_le_bytes(out[..8].try_into().unwrap()));
        }
        got.sort_unstable();
        assert_eq!(got, vec![0, 1, 2],
                   "stamped slots must transfer intact across shape morphs");
    }

    #[test]
    fn stamped_file_ring_open_adopts_creator_kind_and_shares_mode() {
        let mut prefix = std::env::temp_dir();
        prefix.push(format!(
            "subetha_stamped_open_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos(),
        ));

        let creator = AdaptiveRing::create(&prefix, 2, 1, 64)
            .unwrap()
            .with_ordering_stamps_kind(StampKind::SharedCounter)
            .unwrap();
        creator.set_ordering_mode(OrderingMode::MergeByStamp).unwrap();
        creator.try_send(0, &7u64.to_le_bytes()).unwrap();

        let opener = AdaptiveRing::open(&prefix, 2, 1, 64)
            .unwrap()
            .with_ordering_stamps()
            .unwrap();
        assert_eq!(opener.stamp_kind(), Some(StampKind::SharedCounter),
                   "opener must adopt the creator's stamp kind");
        assert_eq!(opener.ordering_mode(), Some(OrderingMode::MergeByStamp),
                   "the mode flag must be cross-process (region-resident)");
        // Explicit mismatched kind on open is a layout error.
        assert!(matches!(
            AdaptiveRing::open(&prefix, 2, 1, 64)
                .unwrap()
                .with_ordering_stamps_kind(StampKind::Monotonic),
            Err(RingError::LayoutMismatch(_))
        ));

        let mut out = [0u8; STAMPED_PAYLOAD_BYTES];
        let n = opener.try_recv(0, &mut out).unwrap();
        assert_eq!(n, STAMPED_PAYLOAD_BYTES);
        assert_eq!(u64::from_le_bytes(out[..8].try_into().unwrap()), 7);

        drop(creator);
        drop(opener);
        for suffix in [".spsc.bin", ".mpsc.0.bin", ".mpsc.1.bin",
                       ".mpmc.0.bin", ".mpmc.1.bin", ".vyukov.bin",
                       ".ordering.bin"] {
            let mut p = prefix.as_os_str().to_owned();
            p.push(suffix);
            std::fs::remove_file(std::path::PathBuf::from(p)).ok();
        }
    }

    #[test]
    fn offset_frame_crosses_a_shared_file_backing() {
        // The frame payload region must live on the ring's own locale, not
        // a private anon mmap: a large (offset-class) frame sent through a
        // creator handle must be recoverable byte-exact through an opener
        // handle to the same file set. A private region would keep inline
        // frames working and silently drop offset ones, so this is the
        // case that distinguishes them.
        let mut prefix = std::env::temp_dir();
        prefix.push(format!(
            "subetha_offset_frame_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the wall clock is after the epoch")
                .as_nanos(),
        ));

        let creator = AdaptiveRing::create(&prefix, 1, 1, 64).unwrap();
        let opener = AdaptiveRing::open(&prefix, 1, 1, 64).unwrap();

        let small = vec![0xABu8; 20];    // inline (under the budget)
        let large = vec![0xCDu8; 5000];  // offset (spills to the region)
        assert_eq!(creator.send_frame(0, &small).unwrap(), FrameClass::Inline);
        assert_eq!(creator.send_frame(0, &large).unwrap(), FrameClass::Offset);

        let mut out = Vec::new();
        assert_eq!(opener.recv_frame(0, &mut out).unwrap(), FrameClass::Inline);
        assert_eq!(out, small, "inline frame must cross the boundary");
        assert_eq!(opener.recv_frame(0, &mut out).unwrap(), FrameClass::Offset,
                   "offset frame must cross via the shared payload region");
        assert_eq!(out, large,
                   "offset payload must be byte-exact across the boundary");

        drop(creator);
        drop(opener);
        for suffix in [".spsc.bin", ".mpsc.0.bin", ".mpmc.0.bin",
                       ".vyukov.bin", ".peers.bin", ".frames.bin"] {
            let mut p = prefix.as_os_str().to_owned();
            p.push(suffix);
            std::fs::remove_file(std::path::PathBuf::from(p)).ok();
        }
    }

    #[test]
    fn qos_shape_policy_decision_matrix() {
        let qos = Arc::new(crate::qos_policy::QosPolicy::default());
        let policy = QosRingShapePolicy {
            qos: qos.clone(),
            hysteresis: std::time::Duration::from_millis(0),
        };
        let obs = |shape, stamped| PolicyObservation {
            active_producers: 2,
            active_consumers: 1,
            current_shape: shape,
            since_last_morph: std::time::Duration::from_secs(1),
            stamped,
        };

        // PerProducer: counts-based default (2P/1C -> MPSC).
        assert_eq!(policy.decide(&obs(RingShape::Spsc, false)),
                   Some(RingShape::Mpsc));
        assert_eq!(policy.decide(&obs(RingShape::Mpsc, false)), None);

        // GlobalFifo + unstamped: Vyukov morph.
        qos.set_ordering(crate::qos_policy::Ordering::GlobalFifo);
        assert_eq!(policy.decide(&obs(RingShape::Mpsc, false)),
                   Some(RingShape::Vyukov));
        assert_eq!(policy.decide(&obs(RingShape::Vyukov, false)), None);

        // GlobalFifo + stamped: shape stays counts-based composed
        // (the merge flag serves the declaration).
        assert_eq!(policy.decide(&obs(RingShape::Spsc, true)),
                   Some(RingShape::Mpsc));
        assert_eq!(policy.decide(&obs(RingShape::Mpsc, true)), None);

        // Withdrawing the declaration walks Vyukov back.
        qos.set_ordering(crate::qos_policy::Ordering::PerProducer);
        assert_eq!(policy.decide(&obs(RingShape::Vyukov, false)),
                   Some(RingShape::Mpsc));

        // Hysteresis suppresses everything.
        let cold = QosRingShapePolicy {
            qos: qos.clone(),
            hysteresis: std::time::Duration::from_secs(10),
        };
        let mut o = obs(RingShape::Spsc, false);
        o.since_last_morph = std::time::Duration::from_millis(1);
        assert_eq!(cold.decide(&o), None);
    }

    #[test]
    fn default_ordering_policy_decision_matrix() {
        let obs = |mode, declared, rate, since_ms| OrderingPolicyObservation {
            inversions_per_sec: rate,
            current_mode: mode,
            declared,
            active_producers: 2,
            active_consumers: 1,
            since_last_change: std::time::Duration::from_millis(since_ms),
        };
        let declarative = DefaultOrderingPolicy {
            hysteresis: std::time::Duration::from_millis(0),
            auto_order_threshold: None,
        };
        // GlobalFifo declaration arms the merge.
        assert_eq!(
            declarative.decide(&obs(
                OrderingMode::Unordered, QosOrdering::GlobalFifo, 0.0, 500)),
            Some(OrderingMode::MergeByStamp),
        );
        assert_eq!(
            declarative.decide(&obs(
                OrderingMode::MergeByStamp, QosOrdering::GlobalFifo, 0.0, 500)),
            None,
        );
        // Withdrawal disarms (no auto threshold).
        assert_eq!(
            declarative.decide(&obs(
                OrderingMode::MergeByStamp, QosOrdering::PerProducer, 0.0, 500)),
            Some(OrderingMode::Unordered),
        );

        let auto = DefaultOrderingPolicy {
            hysteresis: std::time::Duration::from_millis(0),
            auto_order_threshold: Some(100.0),
        };
        // Below threshold: report-only.
        assert_eq!(
            auto.decide(&obs(
                OrderingMode::Unordered, QosOrdering::PerProducer, 50.0, 500)),
            None,
        );
        // Above threshold: pre-authorized arm.
        assert_eq!(
            auto.decide(&obs(
                OrderingMode::Unordered, QosOrdering::PerProducer, 250.0, 500)),
            Some(OrderingMode::MergeByStamp),
        );
        // Auto arm is one-way: PerProducer + armed + auto -> stay.
        assert_eq!(
            auto.decide(&obs(
                OrderingMode::MergeByStamp, QosOrdering::PerProducer, 0.0, 500)),
            None,
        );

        // Hysteresis suppresses both paths.
        let cold = DefaultOrderingPolicy {
            hysteresis: std::time::Duration::from_secs(10),
            auto_order_threshold: Some(1.0),
        };
        assert_eq!(
            cold.decide(&obs(
                OrderingMode::Unordered, QosOrdering::GlobalFifo, 1e6, 1)),
            None,
        );
    }

    #[test]
    fn sidecar_spawn_with_qos_flips_merge_flag_on_declaration() {
        let ring = Arc::new(stamped_anon(2, 1, StampKind::SharedCounter));
        ring.morph_to(RingShape::Mpsc).unwrap();
        let _p0 = ring.register_producer().unwrap();
        let _p1 = ring.register_producer().unwrap();
        let _c0 = ring.register_consumer().unwrap();

        let qos = Arc::new(crate::qos_policy::QosPolicy::default());
        let sidecar = AdaptiveRingSidecar::spawn_with_qos(
            ring.clone(),
            QosRingShapePolicy {
                qos: qos.clone(),
                hysteresis: std::time::Duration::from_millis(5),
            },
            DefaultOrderingPolicy {
                hysteresis: std::time::Duration::from_millis(5),
                auto_order_threshold: None,
            },
            qos.clone(),
            std::time::Duration::from_millis(10),
        );

        // Declare GlobalFifo: on this stamped ring the sidecar must
        // flip the merge flag, never morph to Vyukov.
        qos.set_ordering(crate::qos_policy::Ordering::GlobalFifo);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while std::time::Instant::now() < deadline
            && ring.ordering_mode() != Some(OrderingMode::MergeByStamp)
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(ring.ordering_mode(), Some(OrderingMode::MergeByStamp),
                   "sidecar must arm the merge flag on the GlobalFifo declaration");
        assert_eq!(ring.current_shape(), RingShape::Mpsc,
                   "stamped ring must stay composed (no Vyukov morph)");
        assert!(sidecar.ordering_flips() >= 1);

        // Withdraw the declaration: the sidecar disarms.
        qos.set_ordering(crate::qos_policy::Ordering::PerProducer);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while std::time::Instant::now() < deadline
            && ring.ordering_mode() != Some(OrderingMode::Unordered)
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(ring.ordering_mode(), Some(OrderingMode::Unordered),
                   "sidecar must disarm when the declaration is withdrawn");
        sidecar.shutdown();
    }

    #[test]
    fn default_sidecar_gates_auto_arm_but_still_opens_on_sustained_inversions() {
        // The default `spawn_with_qos` now enables the ordering
        // auto-arm gate. This proves the gate opens under genuinely
        // sustained inversions (a one-way arm that never opened
        // would be useless): two producers race in Unordered mode,
        // the consumer observes cross-producer inversions, the
        // auto threshold pre-authorizes, and the gate commits the
        // single MergeByStamp flip once conviction accrues.
        let ring = Arc::new(stamped_anon(2, 1, StampKind::SharedCounter));
        ring.morph_to(RingShape::Mpsc).unwrap();
        ring.register_producer().unwrap();
        ring.register_producer().unwrap();
        ring.register_consumer().unwrap();
        ring.set_ordering_mode(OrderingMode::Unordered).unwrap();

        let qos = Arc::new(crate::qos_policy::QosPolicy::default());
        qos.set_ordering(crate::qos_policy::Ordering::PerProducer);
        let sidecar = AdaptiveRingSidecar::spawn_with_qos(
            ring.clone(),
            DefaultRingShapePolicy::default(),
            DefaultOrderingPolicy {
                hysteresis: std::time::Duration::from_millis(0),
                auto_order_threshold: Some(50.0),
            },
            qos.clone(),
            std::time::Duration::from_millis(5),
        );

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_c = stop.clone();
        let r = ring.clone();
        let consumer = std::thread::spawn(move || {
            let mut out = [0u8; 64];
            while !stop_c.load(Ordering::Acquire) {
                r.try_recv(0, &mut out).ok();
            }
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(6);
        let mut seq = 0u64;
        while std::time::Instant::now() < deadline
            && ring.ordering_mode() != Some(OrderingMode::MergeByStamp)
        {
            ring.try_send(0, &seq.to_le_bytes()).ok();
            ring.try_send(1, &seq.to_le_bytes()).ok();
            seq += 1;
        }
        stop.store(true, Ordering::Release);
        consumer.join().unwrap();

        assert_eq!(ring.ordering_mode(), Some(OrderingMode::MergeByStamp),
                   "the gated auto-arm must still commit under sustained inversions");
        assert_eq!(sidecar.ordering_flips(), 1,
                   "the one-way auto-arm fires exactly once");
        sidecar.shutdown();
    }
}
