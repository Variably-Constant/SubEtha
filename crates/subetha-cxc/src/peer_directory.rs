//! `PeerDirectory` - the shared topology substrate behind the
//! automatic [`AdaptiveRing`](crate::AdaptiveRing).
//!
//! One small MMF region (file / named-shm / anonymous, mirroring the
//! ring backings' three locales) that every process attached to the
//! same ring maps. It carries the facts the automatic behavior needs
//! to be cross-process instead of per-process:
//!
//! - **Peer slot claims.** Producers and consumers claim / release
//!   slot ids in shared bitmaps, so ids are unique across processes
//!   and slots recycle on release. Registration in any process is
//!   visible to every process.
//! - **Ring publication.** `published()` is the count of per-producer
//!   ring backings whose files exist and are fully initialized.
//!   A grower creates the backing files first, then advances the
//!   count (Release); openers that observe the count (Acquire) can
//!   open the files without racing initialization.
//! - **Topology epoch.** One shared counter bumped on every peer /
//!   publication change. Hot paths compare it against a process-local
//!   cache - one relaxed load per op while the topology is stable -
//!   and run the sync slow path only on change.
//!
//! The region is fixed-size: [`PRODUCER_SLOT_CEILING`] and
//! [`CONSUMER_SLOT_CEILING`] are substrate-wide architectural
//! ceilings (like the Vyukov 56-byte slot) rather than per-ring tunables -
//! per-ring limits come from the caller's declared
//! [`RingContract`](crate::ring_contract::RingContract), and only a declared
//! contract makes registration fallible. Slots recycle on release, so
//! the ceilings bound concurrent peers, not lifetime attachments.

use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering as AtomOrd};

use memmap2::{MmapMut, MmapOptions};

use crate::shared_ring::RingError;

/// Substrate-wide ceiling on concurrently-claimed producer slots per
/// ring. Backing files are created on demand, so the ceiling costs
/// only directory bytes (one reserved word + one bitmap bit per slot),
/// not ring storage.
pub const PRODUCER_SLOT_CEILING: usize = 4096;

/// Substrate-wide ceiling on concurrently-claimed consumer slots per
/// ring. Sized past the ring contract's expressible `u8` bound.
pub const CONSUMER_SLOT_CEILING: usize = 256;

/// Pid word of a consumer slot that held a claim and gave it up. Distinct
/// from the zero a slot carries before it is ever claimed: a claim that
/// was released names a consumer that has finished with its rings, while
/// zero names one that never registered and may still be draining.
const SLOT_RELEASED: u64 = u64::MAX;

const DIR_MAGIC: u32 = 0x5045_4552; // `PEER` in ASCII

const P_WORDS: usize = PRODUCER_SLOT_CEILING / 64;
const C_WORDS: usize = CONSUMER_SLOT_CEILING / 64;

#[repr(C)]
struct DirHeader {
    magic: AtomicU32,
    /// The producer that may push the ring's SPSC core, as its slot plus
    /// one; zero for none. A version before it laid out zero here.
    spsc_owner: AtomicU32,
    /// Topology epoch: bumped on every claim / release / publish.
    epoch: AtomicU64,
    /// Per-producer ring backings that exist and are initialized.
    published: AtomicU32,
    active_producers: AtomicU32,
    active_consumers: AtomicU32,
    /// One bit per ring shape any handle has moved to or pushed into, so
    /// every handle's consumer walks a backing another handle filled. Zero
    /// in a directory a version without it laid out, which never sets it.
    walked: AtomicU32,
}

const OFF_P_BITMAP: usize = std::mem::size_of::<DirHeader>();
const OFF_C_BITMAP: usize = OFF_P_BITMAP + P_WORDS * 8;
const OFF_C_PIDS: usize = OFF_C_BITMAP + C_WORDS * 8;
const OFF_P_PIDS: usize = OFF_C_PIDS + CONSUMER_SLOT_CEILING * 8;
/// One word per producer slot, zero and unused, so the region keeps its
/// size and every field its offset.
const OFF_RESERVED: usize = OFF_P_PIDS + PRODUCER_SLOT_CEILING * 8;

/// Total mapped size of a peer directory region.
pub const fn peer_directory_size() -> usize {
    OFF_RESERVED + PRODUCER_SLOT_CEILING * 8
}

/// Backing-store owner; mirrors the ordering region's pattern.
#[allow(dead_code)]
enum DirBacking {
    Anon(MmapMut),
    File(crate::region_file::MappedFile, MmapMut),
    Shm(crate::shm_file::ShmFile),
}

/// The mapped peer directory in any of the three locales.
pub struct PeerDirectory {
    _backing: DirBacking,
    raw_ptr: *mut u8,
}

unsafe impl Send for PeerDirectory {}
unsafe impl Sync for PeerDirectory {}

/// Zero the claims / counters and stamp the magic. Called exactly
/// once per region lifetime (creator side); attachers never re-init.
unsafe fn init_dir_layout(ptr: *mut u8) {
    unsafe {
        std::ptr::write_bytes(ptr, 0, peer_directory_size());
        let header = &*(ptr as *const DirHeader);
        header.magic.store(DIR_MAGIC, AtomOrd::Release);
    }
}

impl PeerDirectory {
    /// Anonymous in-process directory (the Anon ring locale).
    pub fn create_anon() -> Result<Self, RingError> {
        let mut mmap = MmapOptions::new().len(peer_directory_size()).map_anon()?;
        unsafe { init_dir_layout(mmap.as_mut_ptr()) };
        let raw_ptr = mmap.as_mut_ptr();
        Ok(Self { _backing: DirBacking::Anon(mmap), raw_ptr })
    }

    /// File-backed directory at `path`, initialized by the creator.
    /// Obtain the file-backed directory at `path`, initializing it only if it
    /// does not yet exist. Attaching leaves live claims in place; use
    /// [`reset`](Self::reset) to deliberately wipe them.
    pub fn create(path: impl AsRef<Path>) -> Result<Self, RingError> {
        let total = peer_directory_size();
        let (file, mut mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            total,
            |ptr| unsafe { init_dir_layout(ptr) },
            |ptr| {
                let header = unsafe { &*(ptr as *const DirHeader) };
                u64::from(header.magic.load(AtomOrd::Acquire))
            },
            u64::from(DIR_MAGIC),
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        let raw_ptr = mmap.as_mut_ptr();
        Ok(Self { _backing: DirBacking::File(crate::region_file::MappedFile::kept(file), mmap), raw_ptr })
    }

    /// Reinitialize the directory at `path`, discarding every claim a live peer
    /// holds. For a caller that knows it owns the path.
    pub fn reset(path: impl AsRef<Path>) -> Result<Self, RingError> {
        let total = peer_directory_size();
        let (file, mut mmap) =
            crate::mmf_attach::reset(path.as_ref(), total, |ptr| unsafe { init_dir_layout(ptr) })
                .map_err(RingError::IoError)?;
        let raw_ptr = mmap.as_mut_ptr();
        Ok(Self { _backing: DirBacking::File(crate::region_file::MappedFile::kept(file), mmap), raw_ptr })
    }

    /// Open an existing file-backed directory; validates the magic
    /// and never re-initializes (live claims survive the attach).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RingError> {
        let total = peer_directory_size();
        let file = crate::region_file::open_existing(path.as_ref())?;
        let len = file.metadata()?.len();
        if len < total as u64 {
            return Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                len,
                total as u64,
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        let header = unsafe { &*(mmap.as_ptr() as *const DirHeader) };
        let magic = header.magic.load(AtomOrd::Acquire);
        if magic != DIR_MAGIC {
            return Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                "magic",
                u64::from(magic),
                u64::from(DIR_MAGIC),
            )));
        }
        let raw_ptr = mmap.as_ptr() as *mut u8;
        Ok(Self { _backing: DirBacking::File(crate::region_file::MappedFile::kept(file), mmap), raw_ptr })
    }

    /// Named-shm directory. `create_or_open` semantics: the region is
    /// initialized only when its magic is absent, so racing attachers
    /// never wipe live claims.
    pub fn create_or_open_shm(name: &str) -> Result<Self, RingError> {
        Self::create_or_open_shm_in(name, crate::shm_file::ShmNamespace::Session)
    }

    /// As [`create_or_open_shm`](Self::create_or_open_shm), naming the
    /// region in `namespace`.
    ///
    /// A directory carries the slot claims and the published ring count,
    /// so it belongs in the same namespace as the ring backings it
    /// describes. Backings named machine-wide with a session-scoped
    /// directory leave each side reading its own copy: both creates
    /// succeed, neither sees the other's claims, and the published count
    /// stays zero.
    pub fn create_or_open_shm_in(
        name: &str,
        namespace: crate::shm_file::ShmNamespace,
    ) -> Result<Self, RingError> {
        Self::create_or_open_shm_secured(name, namespace, None)
    }

    /// As [`create_or_open_shm_in`](Self::create_or_open_shm_in), with
    /// `sddl` as the security descriptor a create applies. A directory
    /// reached across Windows sessions needs the same descriptor as the
    /// backings it describes, or the peer resolves its name and is
    /// refused its contents.
    pub fn create_or_open_shm_secured(
        name: &str,
        namespace: crate::shm_file::ShmNamespace,
        sddl: Option<&str>,
    ) -> Result<Self, RingError> {
        let shm = crate::shm_file::ShmFile::create_or_open_named_secured(
            name, peer_directory_size(), namespace, sddl,
        ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        Self::from_shm(shm)
    }

    /// As [`create_or_open_shm_secured`](Self::create_or_open_shm_secured)
    /// for the directory's creator, whose handle owns the region's name
    /// even when a leftover of that name was there: on Unix it is the one
    /// that removes the name when it drops.
    pub fn create_shm_secured(
        name: &str,
        namespace: crate::shm_file::ShmNamespace,
        sddl: Option<&str>,
    ) -> Result<Self, RingError> {
        let shm = crate::shm_file::ShmFile::create_named_secured(
            name, peer_directory_size(), namespace, sddl,
        ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        Self::from_shm(shm)
    }

    /// Attach to a named-shm directory that must already exist: one that
    /// is not there is `IoError(NotFound)` rather than a fresh empty
    /// directory. `sddl` is kept for objects made beside the region, as
    /// [`ShmFile::open_named_secured`](crate::shm_file::ShmFile::open_named_secured)
    /// describes.
    pub fn open_shm_secured(
        name: &str,
        namespace: crate::shm_file::ShmNamespace,
        sddl: Option<&str>,
    ) -> Result<Self, RingError> {
        let shm = crate::shm_file::ShmFile::open_named_secured(
            name, peer_directory_size(), namespace, sddl,
        ).map_err(|e| crate::mmf_attach::attach_error(e, RingError::LayoutMismatch))?;
        Self::from_shm(shm)
    }

    /// Lay the directory out, or finish a layout another handle began, so
    /// it is published either way. Every handle swaps each ring's owner
    /// word from zero to unowned and then the magic from zero, and none
    /// waits on another: the rest of a fresh region already reads as an
    /// empty directory, and the first swap of the magic publishes it. An
    /// owner word never reads zero once laid out, since its pending half
    /// is unowned or a consumer other than its owner, so a late swap from
    /// zero changes no claim made since. A magic other than this layout's
    /// is another layout's, refused as a mismatch before anything is
    /// written.
    fn from_shm(mut shm: crate::shm_file::ShmFile) -> Result<Self, RingError> {
        if shm.len() < peer_directory_size() {
            return Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                shm.len() as u64,
                peer_directory_size() as u64,
            )));
        }
        let raw_ptr = shm.as_mut_slice().as_mut_ptr();
        let dir = Self { _backing: DirBacking::Shm(shm), raw_ptr };
        let magic = &dir.header().magic;
        let mismatch = |found: u32| {
            Err(RingError::LayoutMismatch(crate::layout::Mismatch::new(
                "magic",
                u64::from(found),
                u64::from(DIR_MAGIC),
            )))
        };
        match magic.load(AtomOrd::Acquire) {
            DIR_MAGIC => {}
            0 => {
                match magic.compare_exchange(0, DIR_MAGIC, AtomOrd::AcqRel, AtomOrd::Acquire) {
                    Ok(_) | Err(DIR_MAGIC) => {}
                    Err(found) => return mismatch(found),
                }
            }
            found => return mismatch(found),
        }
        Ok(dir)
    }

    /// Give up a shared-memory directory's name, so it outlives this
    /// handle: see [`ShmFile::keep_name`](crate::shm_file::ShmFile::keep_name).
    pub(crate) fn keep_name(&mut self) {
        if let DirBacking::Shm(shm) = &mut self._backing {
            shm.keep_name();
        }
    }

    #[inline]
    fn header(&self) -> &DirHeader {
        unsafe { &*(self.raw_ptr as *const DirHeader) }
    }

    #[inline]
    fn bitmap_word(&self, base: usize, i: usize) -> &AtomicU64 {
        unsafe { &*(self.raw_ptr.add(base + i * 8) as *const AtomicU64) }
    }

    #[inline]
    fn pid_word(&self, slot: usize) -> &AtomicU64 {
        debug_assert!(slot < CONSUMER_SLOT_CEILING);
        unsafe { &*(self.raw_ptr.add(OFF_C_PIDS + slot * 8) as *const AtomicU64) }
    }

    #[inline]
    fn producer_pid_word(&self, slot: usize) -> &AtomicU64 {
        debug_assert!(slot < PRODUCER_SLOT_CEILING);
        unsafe { &*(self.raw_ptr.add(OFF_P_PIDS + slot * 8) as *const AtomicU64) }
    }

    /// Current topology epoch. Hot paths compare this against a
    /// process-local cache; equality means nothing changed.
    #[inline]
    pub fn epoch(&self) -> u64 {
        self.header().epoch.load(AtomOrd::Acquire)
    }

    /// Bump the topology epoch (any peer / publication change).
    pub fn bump_epoch(&self) -> u64 {
        self.header().epoch.fetch_add(1, AtomOrd::AcqRel) + 1
    }

    /// Ring backings published (files exist + initialized).
    #[inline]
    pub fn published(&self) -> usize {
        self.header().published.load(AtomOrd::Acquire) as usize
    }

    /// Record that a handle has moved to or pushed into each ring shape
    /// whose bit is set in `shapes`.
    pub(crate) fn mark_walked(&self, shapes: u8) {
        self.header().walked.fetch_or(u32::from(shapes), AtomOrd::AcqRel);
    }

    /// The ring shapes any handle has marked with
    /// [`mark_walked`](Self::mark_walked), one bit each.
    pub(crate) fn walked(&self) -> u8 {
        self.header().walked.load(AtomOrd::Acquire) as u8
    }

    /// Advance the published-ring count to `to` after creating the
    /// backing files for every slot below it. Monotone max, so
    /// concurrent growers publishing different highs converge.
    pub fn publish_rings(&self, to: usize) {
        self.header().published.fetch_max(to as u32, AtomOrd::AcqRel);
        self.bump_epoch();
    }

    /// Live producer count across all attached processes.
    #[inline]
    pub fn active_producers(&self) -> usize {
        self.header().active_producers.load(AtomOrd::Acquire) as usize
    }

    /// Live consumer count across all attached processes.
    #[inline]
    pub fn active_consumers(&self) -> usize {
        self.header().active_consumers.load(AtomOrd::Acquire) as usize
    }

    /// Claim the lowest free producer slot. `None` only at the
    /// substrate ceiling ([`PRODUCER_SLOT_CEILING`] concurrent
    /// producers).
    /// The count rises before the bit is taken, and a claim that finds
    /// no free slot puts it back. Counting after the bit would let a
    /// peer publish its claim to the bitmap and not yet to the count,
    /// and a shape chosen from the count in that window is narrower
    /// than the set of peers it then has to carry - which costs an
    /// item. This order can only overstate, and a shape too wide for
    /// its peers carries them correctly.
    pub fn claim_producer_slot(&self) -> Option<usize> {
        self.header().active_producers.fetch_add(1, AtomOrd::AcqRel);
        let Some(slot) = self.claim_bit(OFF_P_BITMAP, P_WORDS) else {
            self.header().active_producers.fetch_sub(1, AtomOrd::AcqRel);
            return None;
        };
        self.producer_pid_word(slot).store(crate::process_identity::current(), AtomOrd::Release);
        self.bump_epoch();
        Some(slot)
    }

    /// Claim the producer slot `slot` in particular, for a caller that
    /// carries a producer's id from one ring to another. Returns whether
    /// this call claimed it: a slot already held stays with its holder.
    /// Counted before the bit for the reason
    /// [`claim_producer_slot`](Self::claim_producer_slot) gives.
    pub(crate) fn claim_producer_slot_at(&self, slot: usize) -> bool {
        if slot >= PRODUCER_SLOT_CEILING {
            return false;
        }
        self.header().active_producers.fetch_add(1, AtomOrd::AcqRel);
        if !self.claim_bit_at(OFF_P_BITMAP, slot) {
            self.header().active_producers.fetch_sub(1, AtomOrd::AcqRel);
            return false;
        }
        self.producer_pid_word(slot).store(crate::process_identity::current(), AtomOrd::Release);
        self.bump_epoch();
        true
    }

    /// The producer slots claimed right now.
    pub(crate) fn claimed_producer_slots(&self) -> Vec<usize> {
        self.claimed_slots(OFF_P_BITMAP, P_WORDS)
    }

    /// Whether producer `slot` may push the ring's SPSC core: it holds the
    /// claim, or takes it now from nobody. The core takes one producer, so
    /// every other producer pushes its own MPSC ring while one holds it.
    #[inline]
    pub(crate) fn claim_spsc(&self, slot: usize) -> bool {
        let me = slot as u32 + 1;
        let owner = &self.header().spsc_owner;
        match owner.load(AtomOrd::Acquire) {
            0 => match owner.compare_exchange(0, me, AtomOrd::AcqRel, AtomOrd::Acquire) {
                Ok(_) => true,
                Err(holder) => holder == me,
            },
            holder => holder == me,
        }
    }

    /// Give up producer `slot`'s claim on the SPSC core, when it holds it.
    /// Only the holder moves the claim off itself, and others claim only
    /// from zero, so the store meets no other write.
    fn release_spsc(&self, slot: usize) {
        let owner = &self.header().spsc_owner;
        if owner.load(AtomOrd::Acquire) == slot as u32 + 1 {
            owner.store(0, AtomOrd::Release);
        }
    }

    /// Release a producer slot claimed by
    /// [`claim_producer_slot`](Self::claim_producer_slot).
    pub fn release_producer_slot(&self, slot: usize) {
        if slot < PRODUCER_SLOT_CEILING {
            self.release_spsc(slot);
            self.producer_pid_word(slot).store(0, AtomOrd::Release);
        }
        if self.release_bit(OFF_P_BITMAP, P_WORDS, slot) {
            self.header().active_producers.fetch_sub(1, AtomOrd::AcqRel);
            self.bump_epoch();
        }
    }

    /// Release every peer slot whose recorded process is gone
    /// (crashed / exited without unregistering), judged by its pid and the
    /// start its slot recorded, so a pid the system has handed to another
    /// process reads as gone. Called from the topology sync slow path only,
    /// as it probes at most one pid per claimed slot. Rings owned by reaped
    /// consumer slots become claimable via the normal takeover / claim
    /// paths.
    pub fn reap_dead_peers(&self) {
        let me = crate::process_identity::current();
        for slot in self.claimed_slots(OFF_P_BITMAP, P_WORDS) {
            let pid = self.producer_pid_word(slot).load(AtomOrd::Acquire);
            if names_a_process(pid) && pid != me && crate::process_identity::holder_gone(pid) {
                #[cfg(debug_assertions)]
                crate::ring_trace::note(
                    crate::ring_trace::What::ReapedProducer,
                    usize::MAX,
                    slot,
                    (pid & 0xFFFF) as usize,
                );
                self.release_producer_slot(slot);
            }
        }
        for slot in self.claimed_slots(OFF_C_BITMAP, C_WORDS) {
            let pid = self.pid_word(slot).load(AtomOrd::Acquire);
            if names_a_process(pid) && pid != me && crate::process_identity::holder_gone(pid) {
                #[cfg(debug_assertions)]
                crate::ring_trace::note(
                    crate::ring_trace::What::Reaped,
                    usize::MAX,
                    slot,
                    (pid & 0xFFFF) as usize,
                );
                self.release_consumer_slot(slot);
            }
        }
    }

    /// How many producer and consumer slots the bitmaps say are claimed.
    ///
    /// The counters [`active_producers`](Self::active_producers) and
    /// [`active_consumers`](Self::active_consumers) are what the shape
    /// policy reads, and they are maintained separately from the bitmaps
    /// a claim actually sets. A trace that records both says whether a
    /// surprising count is a counter that disagrees with the slots, or
    /// slots that genuinely were not claimed yet.
    /// Counted by popcount rather than by collecting the slots: this
    /// runs beside every shape decision in a debug build, and it is
    /// read against the count by an observer that needs its two reads
    /// close together to see the window between them at all.
    pub fn claimed_populations(&self) -> (usize, usize) {
        (
            self.bitmap_population(OFF_P_BITMAP, P_WORDS),
            self.bitmap_population(OFF_C_BITMAP, C_WORDS),
        )
    }

    fn bitmap_population(&self, base: usize, words: usize) -> usize {
        (0..words)
            .map(|w| self.bitmap_word(base, w).load(AtomOrd::Acquire).count_ones() as usize)
            .sum()
    }

    fn claimed_slots(&self, base: usize, words: usize) -> Vec<usize> {
        let mut slots = Vec::new();
        for w in 0..words {
            let mut word = self.bitmap_word(base, w).load(AtomOrd::Acquire);
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                slots.push(w * 64 + bit);
                word &= word - 1;
            }
        }
        slots
    }

    /// Claim the lowest free consumer slot, recording the claiming
    /// process id for the crash-takeover liveness probe. Counted before
    /// the bit for the reason
    /// [`claim_producer_slot`](Self::claim_producer_slot) gives.
    pub fn claim_consumer_slot(&self) -> Option<usize> {
        self.header().active_consumers.fetch_add(1, AtomOrd::AcqRel);
        let Some(slot) = self.claim_bit(OFF_C_BITMAP, C_WORDS) else {
            self.header().active_consumers.fetch_sub(1, AtomOrd::AcqRel);
            return None;
        };
        self.pid_word(slot).store(crate::process_identity::current(), AtomOrd::Release);
        self.bump_epoch();
        Some(slot)
    }

    /// Claim the consumer slot `slot` in particular, as
    /// [`claim_producer_slot_at`](Self::claim_producer_slot_at) claims a
    /// producer slot. Returns whether this call claimed it.
    pub(crate) fn claim_consumer_slot_at(&self, slot: usize) -> bool {
        if slot >= CONSUMER_SLOT_CEILING {
            return false;
        }
        self.header().active_consumers.fetch_add(1, AtomOrd::AcqRel);
        if !self.claim_bit_at(OFF_C_BITMAP, slot) {
            self.header().active_consumers.fetch_sub(1, AtomOrd::AcqRel);
            return false;
        }
        self.pid_word(slot).store(crate::process_identity::current(), AtomOrd::Release);
        self.bump_epoch();
        true
    }

    /// Release a consumer slot. The caller transfers its ring
    /// ownership out first (it is the single owner, so direct owner
    /// writes are safe), then releases.
    pub fn release_consumer_slot(&self, slot: usize) {
        if slot >= CONSUMER_SLOT_CEILING {
            return;
        }
        self.pid_word(slot).store(SLOT_RELEASED, AtomOrd::Release);
        if self.release_bit(OFF_C_BITMAP, C_WORDS, slot) {
            self.header().active_consumers.fetch_sub(1, AtomOrd::AcqRel);
            self.bump_epoch();
        }
    }

    /// Assert the rule the reaper rests on: a consumer slot whose bit is
    /// clear names no process, because a release writes the sentinel
    /// while the bit is still set. A slot that breaks it is one some
    /// release wrote in the other order, and the reaper would then be
    /// free to reclaim a slot whose holder is still running.
    ///
    /// Call it with the churn quiesced - every thread that claims or
    /// releases joined. Under live churn a slot legitimately passes
    /// through states this rejects.
    #[cfg(debug_assertions)]
    pub fn assert_free_slots_name_no_process(&self) {
        for slot in 0..CONSUMER_SLOT_CEILING {
            if self.consumer_slot_claimed(slot) {
                continue;
            }
            let pid = self.pid_word(slot).load(AtomOrd::Acquire);
            assert!(
                !names_a_process(pid),
                "consumer slot {slot} is free but still names process \
                 {pid}: some release cleared the bit before writing the \
                 sentinel, which lets the reaper free a live claim",
            );
        }
    }

    /// Whether `slot` currently holds a consumer claim.
    pub fn consumer_slot_claimed(&self, slot: usize) -> bool {
        if slot >= CONSUMER_SLOT_CEILING {
            return false;
        }
        let word = self.bitmap_word(OFF_C_BITMAP, slot / 64).load(AtomOrd::Acquire);
        word & (1u64 << (slot % 64)) != 0
    }

    /// Dense list of currently-claimed consumer slots (rebalance
    /// input). Snapshot semantics: claims racing the scan are picked
    /// up by the next epoch-triggered rebalance.
    pub fn claimed_consumer_slots(&self) -> Vec<u16> {
        let mut slots = Vec::new();
        for w in 0..C_WORDS {
            let mut word = self.bitmap_word(OFF_C_BITMAP, w).load(AtomOrd::Acquire);
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                slots.push((w * 64 + bit) as u16);
                word &= word - 1;
            }
        }
        slots
    }

    /// Set the first clear bit of the bitmap at `base` and return its slot.
    /// The bit is or-ed in, so another bit changing in the same word cannot
    /// fail the claim; a bit another claimant set first moves this one on.
    fn claim_bit(&self, base: usize, words: usize) -> Option<usize> {
        for w in 0..words {
            let word = self.bitmap_word(base, w);
            let mut cur = word.load(AtomOrd::Acquire);
            while cur != u64::MAX {
                let mask = 1u64 << (!cur).trailing_zeros();
                let prev = word.fetch_or(mask, AtomOrd::AcqRel);
                if prev & mask == 0 {
                    return Some(w * 64 + mask.trailing_zeros() as usize);
                }
                cur = prev | mask;
            }
        }
        None
    }

    /// Set the bit for `slot`, which the caller has bounded to its
    /// bitmap; whether it was clear before.
    fn claim_bit_at(&self, base: usize, slot: usize) -> bool {
        let mask = 1u64 << (slot % 64);
        self.bitmap_word(base, slot / 64).fetch_or(mask, AtomOrd::AcqRel) & mask == 0
    }

    fn release_bit(&self, base: usize, words: usize, slot: usize) -> bool {
        if slot >= words * 64 {
            return false;
        }
        let word = self.bitmap_word(base, slot / 64);
        let mask = 1u64 << (slot % 64);
        word.fetch_and(!mask, AtomOrd::AcqRel) & mask != 0
    }
}

/// Whether a slot's pid word names a process at all.
///
/// Zero is a slot never claimed, `SLOT_RELEASED` one that was given up.
/// A slot reads one of those two for as long as its claimer sits between
/// taking the bitmap bit and storing its own pid, because the claim
/// writes the bit first. Nothing but a release writes either value, and
/// a release writes it while the bit is still set, so a slot whose bit
/// is clear always carries one of them and a slot abandoned by a crash
/// always carries a real pid. Acting on a slot that names no process
/// therefore frees a claim whose holder is still running, and the next
/// claim hands that same slot to a second thread.
fn names_a_process(pid: u64) -> bool {
    pid != 0 && pid != SLOT_RELEASED
}

/// Whether the OS process `pid` is alive. Used only by the crash
/// takeover; a false alive reading (pid reuse) is the benign direction (the
/// ring stays with the stale owner until an explicit release).
#[cfg(unix)]
pub(crate) fn process_alive(pid: u32) -> bool {
    // A value that does not fit a positive pid names no process. Passed
    // to kill as it stands, u32::MAX is -1, which names every process the
    // caller may signal and so reads as alive, and a zero names the
    // caller's own group; either would keep a corrupt slot forever.
    let pid = match libc::pid_t::try_from(pid) {
        Ok(p) if p > 0 => p,
        Ok(_not_positive) => return false,
        Err(_past_pid_t) => return false,
    };
    let rc = unsafe { libc::kill(pid, 0) };
    rc == 0
        || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(windows)]
pub(crate) fn process_alive(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            // Access denied still proves existence; a missing pid
            // yields ERROR_INVALID_PARAMETER instead.
            return std::io::Error::last_os_error().raw_os_error()
                == Some(5 /* ERROR_ACCESS_DENIED */);
        }
        let mut code: u32 = 0;
        let ok = GetExitCodeProcess(handle, &mut code);
        CloseHandle(handle);
        ok != 0 && code == STILL_ACTIVE as u32
    }
}

/// This process's id once [`current_pid`] has cached it, zero until then.
static CURRENT_PID: AtomicU32 = AtomicU32::new(0);

/// Where registering the fork handler that clears [`CURRENT_PID`] stands:
/// not started, under way, done, or refused by the system.
#[cfg(unix)]
static PID_HANDLER: AtomicU32 = AtomicU32::new(PID_HANDLER_NONE);
#[cfg(unix)]
const PID_HANDLER_NONE: u32 = 0;
#[cfg(unix)]
const PID_HANDLER_PENDING: u32 = 1;
#[cfg(unix)]
const PID_HANDLER_READY: u32 = 2;
#[cfg(unix)]
const PID_HANDLER_REFUSED: u32 = 3;

/// This process's id, from the operating system the first time and from a
/// cache after that, so a path that stamps its pid on every operation
/// makes no system call for it (Linux's `getpid` is one). A forked child
/// starts with the cache cleared by a fork handler, and nothing is cached
/// until that handler is in place, so a child never returns its parent's
/// id.
#[inline]
pub(crate) fn current_pid() -> u32 {
    let cached = CURRENT_PID.load(AtomOrd::Relaxed);
    if cached != 0 {
        return cached;
    }
    current_pid_uncached()
}

/// [`current_pid`] while nothing is cached: the id from the operating
/// system, cached once the fork handler is in place.
#[cold]
#[inline(never)]
fn current_pid_uncached() -> u32 {
    let pid = std::process::id();
    if pid_handler_ready() {
        CURRENT_PID.store(pid, AtomOrd::Relaxed);
    }
    pid
}

/// The pid [`current_pid`] has cached, or zero, which no process has, while
/// nothing is cached: before the first call, and in a forked child until
/// its first. One load, for a check that matches a stored pid and sends
/// any miss to a path that asks [`current_pid`].
#[inline(always)]
pub(crate) fn cached_pid() -> u32 {
    CURRENT_PID.load(AtomOrd::Relaxed)
}

/// Whether forked children clear the cached pid, registering the handler
/// that does so on the first call. Callers racing the first call do not
/// wait on it: each is told no, and caches nothing, until it is done.
#[cfg(unix)]
fn pid_handler_ready() -> bool {
    unsafe extern "C" fn clear_in_child() {
        CURRENT_PID.store(0, AtomOrd::Relaxed);
        crate::process_identity::clear_cached();
        crate::list_core::forget_this_run();
        crate::adaptive_ipc::forget_this_ipc();
    }
    match PID_HANDLER.compare_exchange(PID_HANDLER_NONE, PID_HANDLER_PENDING, AtomOrd::AcqRel, AtomOrd::Acquire) {
        Ok(_) => {
            // SAFETY: the handler only stores to atomics and to a thread-local
            // cell with no destructor, which is safe in a child between fork
            // and exec.
            let rc = unsafe { libc::pthread_atfork(None, None, Some(clear_in_child)) };
            let stood = if rc == 0 { PID_HANDLER_READY } else { PID_HANDLER_REFUSED };
            PID_HANDLER.store(stood, AtomOrd::Release);
            stood == PID_HANDLER_READY
        }
        Err(stood) => stood == PID_HANDLER_READY,
    }
}

/// Whether the cached pid is safe to keep: always, where no process forks.
#[cfg(not(unix))]
fn pid_handler_ready() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn producer_slots_claim_release_recycle() {
        let dir = PeerDirectory::create_anon().unwrap();
        assert_eq!(dir.claim_producer_slot(), Some(0));
        assert_eq!(dir.claim_producer_slot(), Some(1));
        assert_eq!(dir.claim_producer_slot(), Some(2));
        assert_eq!(dir.active_producers(), 3);
        dir.release_producer_slot(1);
        assert_eq!(dir.active_producers(), 2);
        // Lowest free slot recycles.
        assert_eq!(dir.claim_producer_slot(), Some(1));
        assert_eq!(dir.active_producers(), 3);
    }

    /// While peers are arriving, the count a shape decision reads is
    /// never below the number of slots the bitmaps say are claimed.
    /// Reading it lower picks a shape too narrow for the peers already
    /// registered, and a single-producer shape under several producers
    /// costs an item.
    ///
    /// The observer reads the bitmaps first and the count second, which
    /// is the order that makes the claim ordering observable: a claim
    /// raises the count and then takes the bit, so a bit seen at some
    /// instant was counted before it, and a count read after that
    /// instant must include it. Reading the count first would let a
    /// claim land between the two halves and fail a sound
    /// implementation.
    ///
    /// Departures are left out on purpose. A release clears the bit and
    /// then lowers the count, so the pair legitimately reads the other
    /// way round for that window, and the arrival path is where the
    /// shape is chosen too narrow.
    ///
    /// Correct code cannot fail this: the invariant holds at every
    /// instant, so there is no sample that breaks it. Catching a
    /// reintroduction is the part that depends on landing in the
    /// window - measured on the Linux gate host, the counted-second
    /// order failed 11 of 16 runs while this order passed 11 of 11.
    #[test]
    fn an_arriving_peer_is_counted_before_it_is_visible_in_the_bitmap() {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering as O};

        // Sized to the producer ceiling: no releases, so every claim has
        // to have a slot to take. The window an observer is trying to
        // land in is two instructions wide, so the run needs thousands
        // of arrivals rather than a handful to be worth running at all.
        const THREADS: usize = 4;
        const PER_THREAD: usize = PRODUCER_SLOT_CEILING / (THREADS * 2);

        let dir = std::sync::Arc::new(PeerDirectory::create_anon().unwrap());
        let worst = std::sync::Arc::new(AtomicI64::new(i64::MAX));
        let done = std::sync::Arc::new(AtomicBool::new(false));
        let start = std::sync::Arc::new(std::sync::Barrier::new(THREADS + 1));

        let mut arriving = Vec::new();
        for _ in 0..THREADS {
            let dir = dir.clone();
            let start = start.clone();
            arriving.push(std::thread::spawn(move || {
                let mut mine = Vec::new();
                start.wait();
                for _ in 0..PER_THREAD {
                    if let Some(p) = dir.claim_producer_slot() {
                        mine.push(p);
                    }
                }
                mine
            }));
        }

        // Sampling runs for as long as peers are arriving, rather than
        // for a fixed number of reads that may all fall before or after
        // the arrivals.
        let dir_o = dir.clone();
        let worst_o = worst.clone();
        let done_o = done.clone();
        let start_o = start.clone();
        let observer = std::thread::spawn(move || {
            start_o.wait();
            while !done_o.load(O::Relaxed) {
                for _ in 0..64 {
                    let (claimed, _) = dir_o.claimed_populations();
                    let counted = dir_o.active_producers() as i64;
                    worst_o.fetch_min(counted - claimed as i64, O::Relaxed);
                }
            }
        });

        let mut claimed_slots = Vec::new();
        for t in arriving {
            claimed_slots.extend(t.join().unwrap());
        }
        done.store(true, O::Relaxed);
        observer.join().unwrap();

        let worst = worst.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            worst >= 0,
            "the producer count read {worst} below the claimed slots; a shape \
             chosen from that count is narrower than the peers registered",
        );
        assert_eq!(
            dir.active_producers(),
            claimed_slots.len(),
            "every claim that returned a slot is counted once",
        );
        for slot in claimed_slots {
            dir.release_producer_slot(slot);
        }
        assert_eq!(dir.active_producers(), 0, "and every release gives it back");
    }

    #[test]
    fn epoch_bumps_on_every_topology_change() {
        let dir = PeerDirectory::create_anon().unwrap();
        let e0 = dir.epoch();
        let p = dir.claim_producer_slot().unwrap();
        assert!(dir.epoch() > e0);
        let e1 = dir.epoch();
        dir.release_producer_slot(p);
        assert!(dir.epoch() > e1);
        let e2 = dir.epoch();
        dir.publish_rings(4);
        assert!(dir.epoch() > e2);
        assert_eq!(dir.published(), 4);
        // publish is monotone max.
        dir.publish_rings(2);
        assert_eq!(dir.published(), 4);
    }

    /// A claim takes the bitmap bit first and stores its pid second, so
    /// a slot that has been claimed and released once spends the gap
    /// between those two writes claimed with the released sentinel still
    /// in its pid word. The reaper walks claimed slots, and that
    /// sentinel is neither zero nor this process, so a reaper that acts
    /// on it frees a slot whose holder is still running - and the next
    /// claim then hands the same slot to a second thread, putting two
    /// readers on a core whose pop is single-reader by contract.
    #[test]
    fn reaper_spares_a_slot_claimed_but_not_yet_identified() {
        let dir = PeerDirectory::create_anon().unwrap();
        let slot = dir.claim_consumer_slot().unwrap();
        dir.release_consumer_slot(slot);
        assert_eq!(dir.pid_word(slot).load(AtomOrd::Acquire), SLOT_RELEASED);

        // Exactly the state a claimer is in between its two writes.
        assert_eq!(dir.claim_bit(OFF_C_BITMAP, C_WORDS), Some(slot));
        dir.reap_dead_peers();
        assert!(
            dir.consumer_slot_claimed(slot),
            "reaper freed a slot whose claimer had not yet stored its pid",
        );

        // A slot abandoned by a crash still carries a real pid, so the
        // reaper must keep reclaiming those.
        dir.pid_word(slot).store(u32::MAX as u64, AtomOrd::Release);
        dir.reap_dead_peers();
        assert!(
            !dir.consumer_slot_claimed(slot),
            "reaper left a slot held by a process that is gone",
        );
    }

    /// A slot whose word names this live process's pid under another start,
    /// as one left by a dead process whose pid the system then handed to
    /// this one, is reaped; this process's own slot is not.
    #[test]
    fn reaper_frees_a_slot_whose_pid_now_names_another_start() {
        let dir = PeerDirectory::create_anon().unwrap();
        let mine = dir.claim_consumer_slot().unwrap();
        let stale = dir.claim_consumer_slot().unwrap();
        let me = crate::process_identity::current();
        let other_start = crate::process_identity::holder_stamp(me).wrapping_add(1).max(1);
        dir.pid_word(stale).store(
            crate::process_identity::holder(crate::process_identity::holder_pid(me), other_start),
            AtomOrd::Release,
        );
        dir.reap_dead_peers();
        assert!(dir.consumer_slot_claimed(mine), "the reaper freed this process's own slot");
        assert!(!dir.consumer_slot_claimed(stale), "the reaper left a slot of a pid's earlier process");
    }

    #[test]
    fn consumer_slots_record_pid_and_enumerate_densely() {
        let dir = PeerDirectory::create_anon().unwrap();
        let a = dir.claim_consumer_slot().unwrap();
        let b = dir.claim_consumer_slot().unwrap();
        let c = dir.claim_consumer_slot().unwrap();
        assert_eq!((a, b, c), (0, 1, 2));
        dir.release_consumer_slot(b);
        assert_eq!(dir.claimed_consumer_slots(), vec![0u16, 2]);
        assert_eq!(dir.active_consumers(), 2);
    }

    #[test]
    fn file_backed_directory_shares_claims_across_handles() {
        let base = std::env::temp_dir()
            .join(format!("subetha_peerdir_{}", std::process::id()));
        let path = base.with_extension("peers.bin");
        let dir_a = PeerDirectory::create(&path).unwrap();
        let p = dir_a.claim_producer_slot().unwrap();
        dir_a.publish_rings(p + 1);

        let dir_b = PeerDirectory::open(&path).unwrap();
        assert_eq!(dir_b.active_producers(), 1);
        assert_eq!(dir_b.published(), p + 1);
        assert_eq!(dir_b.claim_producer_slot(), Some(p + 1));
        assert_eq!(dir_a.active_producers(), 2, "claim visible both ways");

        drop(dir_a);
        drop(dir_b);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("could not clear {}: {e}", path.display()),
        }
    }

    /// A shared-memory directory name unique to this run and `tag`.
    fn shm_name(tag: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the wall clock is after the epoch")
            .as_nanos();
        format!("subetha_peerdir_{tag}_{}_{nanos}", std::process::id())
    }

    /// A shared-memory directory a handle left half laid out, its magic not
    /// written, is finished by the next handle at once rather than waited
    /// on, and takes claims; one an earlier SubEtha left in progress is
    /// refused at once as another layout's magic.
    #[test]
    fn a_shm_layout_left_unfinished_is_finished_and_an_earlier_one_refused_at_once() {
        for (tag, magic) in [("unfinished", 0u32), ("earlier", 1u32)] {
            let name = shm_name(tag);
            let mut left = crate::shm_file::ShmFile::create_or_open_named(&name, peer_directory_size())
                .expect("the region left behind");
            let base = left.as_mut_slice().as_mut_ptr();
            unsafe { (*(base as *const DirHeader)).magic.store(magic, AtomOrd::Release) };
            let (found, wall, cpu) = crate::mmf_attach::timed(|| PeerDirectory::create_or_open_shm(&name));
            assert!(
                crate::mmf_attach::returned_at_once(wall, cpu),
                "{tag}: returned only after {wall:?} ({cpu:?} of processor time)"
            );
            if magic == 0 {
                let dir = found.expect("the next handle finishes the layout");
                let slot = dir.claim_consumer_slot().expect("the finished directory takes a claim");
                assert!(dir.consumer_slot_claimed(slot), "slot {slot} is claimed");
            } else {
                match found {
                    Ok(_) => panic!("a directory another layout was building was attached"),
                    Err(e) => assert!(
                        matches!(&e, RingError::LayoutMismatch(m)
                            if *m == crate::layout::Mismatch::new("magic", 1, u64::from(DIR_MAGIC))),
                        "{e:?}"
                    ),
                }
            }
            drop(left);
        }
    }

    /// Handles that open one shared-memory directory together each finish
    /// its layout, none waiting on another, and a consumer slot one of them
    /// claims while the others are still opening stays claimed.
    #[test]
    fn handles_racing_to_lay_out_a_shm_directory_keep_every_claim() {
        let name = shm_name("race");
        let gate = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let (name, gate) = (name.clone(), std::sync::Arc::clone(&gate));
                std::thread::spawn(move || {
                    gate.wait();
                    let dir = PeerDirectory::create_or_open_shm(&name).expect("each handle lays out or attaches");
                    let slot = dir.claim_consumer_slot().expect("each handle claims a consumer slot");
                    (dir, slot)
                })
            })
            .collect();
        let opened: Vec<(PeerDirectory, usize)> =
            handles.into_iter().map(|h| h.join().expect("the handle's thread")).collect();
        for (_, slot) in &opened {
            assert!(
                opened.iter().all(|(d, _)| d.consumer_slot_claimed(*slot)),
                "a handle lost the claim of slot {slot}"
            );
        }
    }

    #[test]
    fn the_cached_pid_is_the_system_s() {
        assert_eq!(current_pid(), std::process::id());
        assert_eq!(current_pid(), std::process::id(), "the second read comes from the cache");
    }

    #[cfg(unix)]
    #[test]
    fn a_forked_child_gets_its_own_pid_not_its_parent_s() {
        let parent = current_pid();
        assert_eq!(parent, std::process::id());
        // SAFETY: the child calls only async-signal-safe operations (atomic
        // loads and stores, getpid) before _exit.
        let child = unsafe { libc::fork() };
        assert!(child >= 0, "fork failed: {}", std::io::Error::last_os_error());
        if child == 0 {
            let own = unsafe { libc::getpid() } as u32;
            let got = current_pid();
            let code = if got == own && got != parent { 0 } else { 1 };
            // SAFETY: ends the child without running the parent's handlers.
            unsafe { libc::_exit(code) };
        }
        let mut status = 0;
        // SAFETY: waits for the child forked above.
        let waited = unsafe { libc::waitpid(child, &mut status, 0) };
        assert_eq!(waited, child);
        assert!(libc::WIFEXITED(status), "the child did not exit: status {status}");
        assert_eq!(libc::WEXITSTATUS(status), 0, "the child got its parent's pid or another");
    }
}
