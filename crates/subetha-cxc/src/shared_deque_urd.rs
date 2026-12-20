//! `SharedDequeUrd` - UMWAIT Rendezvous Deque, MMF-backed.
//!
//! Per-thief mailbox cache lines instead of a shared deque. Each
//! mailbox is one 64-byte line carrying state (8 B) +
//! `MAILBOX_ITEMS = 3` line items (48 B) + 8 B trailing padding.
//! The owner picks a mailbox by round-robin (or by an explicit
//! target index) and writes the items in; the addressed thief
//! observes the cache-line transition and reads its items. There is
//! **no shared head/tail counter on the steal path** - each thief
//! has its own state byte and never CASes a contended atomic.
//!
//! # Wait strategy: runtime dispatch on WAITPKG
//!
//! Thieves idle on their mailbox's state byte. The wait primitive
//! is chosen at runtime by [`subetha_core::has_waitpkg`]:
//!
//! - **WAITPKG available** (Intel's Elkhart Lake and Jasper Lake
//!   Atoms, Alder Lake and later client parts, and Sapphire Rapids
//!   and later Xeons): thief uses `UMONITOR` + `UMWAIT` to halt until
//!   the cache line transitions or a TSC deadline fires, or where
//!   `UMWAIT` does not hold, `TPAUSE` slices each as long as the wait
//!   has run. Power-efficient; the thief does not burn pipeline slots
//!   polling.
//! - **WAITPKG not available** (AMD parts through Zen 5, and Intel
//!   cores before those above, Tiger Lake included): thief uses
//!   [`std::hint::spin_loop`] (`PAUSE` on x86) in a tight
//!   Acquire-load loop on the state byte.
//!
//! Both branches end the wait when `state` carries the ready bit
//! for the expected epoch.
//!
//! # Why this shape vs `SharedDeque` / `SharedDequeKhpd`
//!
//! `SharedDeque` (Chase-Lev) and `SharedDequeKhpd` are *pull-based*:
//! thieves CAS the deque to discover work. URD is *push-based*: the
//! owner picks the target thief by writing its mailbox. Two
//! architectural consequences:
//!
//! 1. **No CAS contention at the steal site.** N thieves on a
//!    shared deque CAS the same head; under contention each push
//!    racing N thieves can take O(N) failed CASes. URD's per-thief
//!    mailbox has zero contention because the owner is the only
//!    writer and the thief is the only reader.
//! 2. **Owner-controlled distribution.** Round-robin /
//!    locality-aware / variance-driven targeting is the owner's
//!    choice, not a thief's victim-pick. The orchestrator gets
//!    explicit say in which thief does what.
//!
//! Trade-offs: the thief is bound to one mailbox (no work-stealing
//! between mailboxes), the owner pays one mailbox-spin per publish
//! if the previous batch has not been consumed yet, and the
//! per-mailbox slot count is fixed at [`MAILBOX_ITEMS`].

#![allow(clippy::missing_errors_doc)]

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use memmap2::{MmapMut, MmapOptions};

use crate::shared_deque_khpd::LineItem;
use crate::wait_instr::{UserWait, Waitpkg};
use subetha_core::has_movdir64b;

/// Magic byte sequence marking a valid URD file. ASCII 'WURD' + ver.
pub const URD_MAGIC: u64 = 0x5755_5244_0000_0001;

/// Cache-line size; one mailbox per cache line.
pub const URD_MAILBOX_SIZE: usize = 64;

/// Items per mailbox: state (8 B) + 3 * 16 = 56 B; 8 B trailing pad.
pub const MAILBOX_ITEMS: usize = 3;

/// Wait strategy chosen at runtime per CPUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitStrategy {
    /// `std::hint::spin_loop` (`PAUSE` on x86). Universally
    /// available fallback.
    PauseSpin,
    /// `UMONITOR` + `UMWAIT`. Available on Intel's Elkhart Lake and
    /// Jasper Lake Atoms, Alder Lake and later client parts, and
    /// Sapphire Rapids and later Xeons; detected via CPUID leaf 7 ECX
    /// bit 5.
    Waitpkg,
}

impl WaitStrategy {
    /// Returns the best wait strategy for this host: `Waitpkg` where CPUID
    /// reports WAITPKG and its instructions ran in a one-time trial.
    pub fn pick() -> Self {
        if Waitpkg::on_this_host().is_some() {
            Self::Waitpkg
        } else {
            Self::PauseSpin
        }
    }
}

/// Publish strategy chosen at runtime per CPUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishStrategy {
    /// Byte-by-byte store path: the publisher writes items into the
    /// mailbox slots through normal cached stores, then Release-
    /// stores the state word's claim to `CLAIM_READY`. Universally available.
    Scalar,
    /// `MOVDIR64B` path: the publisher builds a 64-byte source line
    /// containing the new state plus all items, then issues one
    /// `MOVDIR64B` instruction that atomically writes the entire
    /// 64-byte mailbox cache line as a Write-Combining store. On
    /// cross-CCX delivery the line is written directly to LLC,
    /// eliminating the M-state coherence transfer the byte-by-byte
    /// path pays. Available on Intel Tremont (2019) / Tiger Lake
    /// (2020) and later Intel cores and AMD Zen 5 (2024) and later
    /// AMD cores; detected via CPUID leaf 7 ECX bit 28.
    Movdir64b,
}

impl PublishStrategy {
    /// Returns the best publish strategy for this host.
    pub fn pick() -> Self {
        if has_movdir64b() {
            Self::Movdir64b
        } else {
            Self::Scalar
        }
    }
}

/// State word packed-bit layout: top 32 bits = epoch, bits 16..32 =
/// `n_items`, bits 0..16 = claim (`STATE_EMPTY` is 0, `CLAIM_READY` is 1).
const STATE_EMPTY: u64 = 0;
const CLAIM_READY: u64 = 1;

/// File header. Cache-line aligned.
#[repr(C, align(64))]
pub struct UrdHeader {
    /// Magic constant.
    pub magic: u64,
    /// Number of mailboxes (one per thief).
    pub n_mailboxes: u64,
    /// Pid of the owner process; informational. Cleared on
    /// `close_owner()`.
    pub owner_pid: AtomicU64,
    /// Shutdown epoch counter.
    pub epoch: AtomicU64,
    /// Padding to push `rr_cursor` to its own cache line.
    pub _pad_meta: [u8; 24],
    /// Round-robin cursor the owner uses to pick the next target
    /// mailbox when no explicit target is supplied.
    pub rr_cursor: AtomicU64,
    /// Padding to round to two cache lines.
    pub _pad_rr: [u8; 56],
}

/// One per-thief mailbox cache line.
#[repr(C, align(64))]
pub struct Mailbox {
    /// State word: `(epoch:32) << 32 | (n_items:16) << 16 | claim:16`.
    pub state: AtomicU64,
    /// Inline items.
    pub items: [LineItem; MAILBOX_ITEMS],
    /// Trailing padding.
    pub _pad: [u8; 8],
}

/// Total file size for a URD with `n_mailboxes` mailboxes.
pub const fn urd_file_size(n_mailboxes: usize) -> usize {
    std::mem::size_of::<UrdHeader>() + n_mailboxes * URD_MAILBOX_SIZE
}

/// Outcome of [`SharedDequeUrd::publish_to`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishError {
    /// Caller-supplied target mailbox index is out of range.
    BadTarget(usize),
    /// More items than [`MAILBOX_ITEMS`] passed in one publish call.
    TooManyItems,
    /// Payload exceeded [`super::shared_deque_khpd::KHPD_ITEM_BYTES`].
    PayloadTooLarge,
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadTarget(index) => write!(f, "mailbox {index} is out of range"),
            Self::TooManyItems => write!(f, "more than {MAILBOX_ITEMS} items in one publish"),
            Self::PayloadTooLarge => write!(
                f,
                "an item exceeds {} bytes",
                super::shared_deque_khpd::KHPD_ITEM_BYTES
            ),
        }
    }
}

impl std::error::Error for PublishError {}

/// Outcome of [`SharedDequeUrd::drain_mailbox`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drain {
    /// Got items.
    Success(DrainResult),
    /// Mailbox empty (no published items past this thief's last
    /// consume).
    Empty,
}

/// Items pulled from a mailbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainResult {
    /// How many of the `items` slots are filled.
    pub n_items: usize,
    /// The items.
    pub items: [LineItem; MAILBOX_ITEMS],
}

/// MMF-backed UMWAIT Rendezvous Deque. Single owner, N
/// pre-configured thieves.
pub struct SharedDequeUrd {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    n_mailboxes: usize,
    wait_strategy: WaitStrategy,
    publish_strategy: PublishStrategy,
}

// SAFETY: all fields are Send. The mmap handle is Send + Sync per
// memmap2. Every mailbox access goes through the per-mailbox
// state-atomic protocol.
unsafe impl Send for SharedDequeUrd {}
// SAFETY: same justification as the Send impl directly above.
unsafe impl Sync for SharedDequeUrd {}

impl SharedDequeUrd {
    /// Create a fresh URD file with `n_mailboxes` mailboxes (one
    /// per intended thief). Minimum 1. The round-robin cursor
    /// reduces modulo `n_mailboxes` (no pow2 requirement so a
    /// single-thief bench can use n = 1).
    pub fn create<P: AsRef<Path>>(path: P, n_mailboxes: usize) -> io::Result<Self> {
        let n_mailboxes = n_mailboxes.max(1);
        let size = urd_file_size(n_mailboxes);

        let file = crate::region_file::create_truncated(path.as_ref())?;
        file.set_len(size as u64)?;

        // SAFETY: `map_mut` is unsafe because the kernel cannot
        // prevent another process from truncating the file. This
        // call site upholds the soundness contract by writing only
        // through the per-mailbox state-atomic protocol.
        let mut mmap = unsafe { MmapOptions::new().len(size).map_mut(&file)? };

        let header_ptr = mmap.as_mut_ptr() as *mut UrdHeader;
        // SAFETY: mmap is page-aligned (>= 64-byte alignment); the
        // map covers `urd_file_size(n_mailboxes)` bytes by
        // construction.
        unsafe {
            (*header_ptr).magic = URD_MAGIC;
            (*header_ptr).n_mailboxes = n_mailboxes as u64;
            (*header_ptr).owner_pid = AtomicU64::new(std::process::id() as u64);
            (*header_ptr).epoch = AtomicU64::new(0);
            std::ptr::write_bytes((*header_ptr)._pad_meta.as_mut_ptr(), 0, 24);
            (*header_ptr).rr_cursor = AtomicU64::new(0);
            std::ptr::write_bytes((*header_ptr)._pad_rr.as_mut_ptr(), 0, 56);
        }

        // Zero all mailboxes (state == STATE_EMPTY).
        let mailboxes_start = std::mem::size_of::<UrdHeader>();
        // SAFETY: `write_bytes` covers the unwritten tail of the
        // map.
        unsafe {
            std::ptr::write_bytes(
                mmap.as_mut_ptr().add(mailboxes_start),
                0,
                n_mailboxes * URD_MAILBOX_SIZE,
            );
        }

        mmap.flush()?;
        let wait_strategy = WaitStrategy::pick();
        let publish_strategy = PublishStrategy::pick();
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file),
            mmap,
            n_mailboxes,
            wait_strategy,
            publish_strategy,
        })
    }

    /// Open an existing URD file.
    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = crate::region_file::open_existing(path.as_ref())?;
        let size = file.metadata()?.len() as usize;
        if size < std::mem::size_of::<UrdHeader>() {
            return Err(crate::layout::Mismatch::new(
                "length",
                size as u64,
                std::mem::size_of::<UrdHeader>() as u64,
            )
            .into());
        }
        // SAFETY: same protocol-only-access justification as
        // `create`.
        let mmap = unsafe { MmapOptions::new().len(size).map_mut(&file)? };
        let header_ptr = mmap.as_ptr() as *const UrdHeader;
        // SAFETY: map size verified to cover header.
        let (magic, n_mailboxes) =
            unsafe { ((*header_ptr).magic, (*header_ptr).n_mailboxes as usize) };
        if magic != URD_MAGIC {
            return Err(crate::layout::Mismatch::new("magic", magic, URD_MAGIC).into());
        }
        if n_mailboxes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "urd n_mailboxes must be >= 1",
            ));
        }
        if size < urd_file_size(n_mailboxes) {
            return Err(crate::layout::Mismatch::new(
                "length",
                size as u64,
                urd_file_size(n_mailboxes) as u64,
            )
            .into());
        }
        let wait_strategy = WaitStrategy::pick();
        let publish_strategy = PublishStrategy::pick();
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file),
            mmap,
            n_mailboxes,
            wait_strategy,
            publish_strategy,
        })
    }

    /// Number of configured mailboxes.
    pub fn n_mailboxes(&self) -> usize {
        self.n_mailboxes
    }

    /// Wait strategy this URD instance picked (per CPUID).
    pub fn wait_strategy(&self) -> WaitStrategy {
        self.wait_strategy
    }

    /// Publish strategy this URD instance picked (per CPUID).
    pub fn publish_strategy(&self) -> PublishStrategy {
        self.publish_strategy
    }

    /// Owner pid at create time, or 0 after `close_owner()`.
    pub fn owner_pid(&self) -> u64 {
        self.header().owner_pid.load(Ordering::Acquire)
    }

    /// Owner shutdown: zero pid + advance epoch.
    pub fn close_owner(&self) {
        self.header().owner_pid.store(0, Ordering::Release);
        self.header().epoch.fetch_add(1, Ordering::Release);
    }

    fn header(&self) -> &UrdHeader {
        // SAFETY: header is at the start of the map.
        unsafe { &*(self.mmap.as_ptr() as *const UrdHeader) }
    }

    fn mailbox_ptr(&self, idx: usize) -> *mut Mailbox {
        let off = std::mem::size_of::<UrdHeader>() + idx * URD_MAILBOX_SIZE;
        // SAFETY: `idx < n_mailboxes` by caller contract; `off` is
        // in-bounds + 64-byte aligned.
        unsafe { self.mmap.as_ptr().add(off) as *mut Mailbox }
    }

    fn mailbox(&self, idx: usize) -> &Mailbox {
        // SAFETY: same as `mailbox_ptr`.
        unsafe { &*self.mailbox_ptr(idx) }
    }

    /// Owner-side: publish `items` to mailbox `target`. Spins until
    /// the mailbox state is `STATE_EMPTY` (the previous batch has been consumed),
    /// then publishes via the per-host
    /// [`PublishStrategy`](Self::publish_strategy):
    ///
    /// - [`PublishStrategy::Movdir64b`]: builds a 64-byte source
    ///   line and atomically writes the whole mailbox cache line
    ///   via the `MOVDIR64B` instruction (one Write-Combining
    ///   store, no RFO).
    /// - [`PublishStrategy::Scalar`]: writes items via cached
    ///   stores, then Release-stores the state word with claim `CLAIM_READY` (two-
    ///   step protocol).
    ///
    /// Returns the number of items published.
    pub fn publish_to(
        &self,
        target: usize,
        items: &[LineItem],
    ) -> Result<usize, PublishError> {
        if target >= self.n_mailboxes {
            return Err(PublishError::BadTarget(target));
        }
        if items.len() > MAILBOX_ITEMS {
            return Err(PublishError::TooManyItems);
        }
        if items.is_empty() {
            return Ok(0);
        }
        let mb = self.mailbox(target);
        // Spin-wait for the mailbox to be STATE_EMPTY (previous batch
        // consumed). The owner is on the write side, so a brief
        // `PAUSE` spin is the primitive here whatever the thief's
        // WAITPKG availability.
        loop {
            let s = mb.state.load(Ordering::Acquire);
            if s == STATE_EMPTY {
                break;
            }
            std::hint::spin_loop();
        }
        let epoch = self.header().epoch.load(Ordering::Relaxed);
        let new_state = (epoch << 32) | ((items.len() as u64) << 16) | CLAIM_READY;

        match self.publish_strategy {
            PublishStrategy::Movdir64b => {
                // SAFETY: target index is bounds-checked above;
                // mailbox_ptr returns an in-bounds aligned pointer.
                // The strategy is `Movdir64b` only when
                // `has_movdir64b()` returned true, so emitting the
                // instruction is safe.
                unsafe {
                    self.publish_movdir64b(target, items, new_state);
                }
            }
            PublishStrategy::Scalar => {
                // SAFETY: mailbox is in-bounds + aligned; we have
                // exclusive access until the Release-store below
                // sets the claim to CLAIM_READY.
                unsafe {
                    let mb_ptr = self.mailbox_ptr(target);
                    for (i, item) in items.iter().enumerate() {
                        (*mb_ptr).items[i] = *item;
                    }
                }
                mb.state.store(new_state, Ordering::Release);
            }
        }
        Ok(items.len())
    }

    /// Build a 64-byte source line on the stack carrying the new
    /// `state` plus the items, then atomically write it to the
    /// destination mailbox via `MOVDIR64B`. `SFENCE` drains the WC
    /// store buffer so the publish is globally observable before the
    /// function returns.
    ///
    /// # Safety
    ///
    /// Caller must have validated that the per-host
    /// [`PublishStrategy`] is `Movdir64b` (i.e. `has_movdir64b()`
    /// returned true), that `target < self.n_mailboxes`, and that
    /// `items.len() <= MAILBOX_ITEMS`.
    #[inline(always)]
    unsafe fn publish_movdir64b(
        &self,
        target: usize,
        items: &[LineItem],
        new_state: u64,
    ) {
        // Source line: layout-compatible with `Mailbox`. Built on
        // the stack so the MOVDIR64B source is L1d-warm.
        #[repr(C, align(64))]
        struct SrcLine {
            state: u64,
            items: [LineItem; MAILBOX_ITEMS],
            _pad: [u8; 8],
        }
        let mut src = SrcLine {
            state: new_state,
            items: [LineItem::default(); MAILBOX_ITEMS],
            _pad: [0u8; 8],
        };
        for (i, item) in items.iter().enumerate() {
            src.items[i] = *item;
        }

        let dst_ptr = self.mailbox_ptr(target) as *mut u8;
        let src_ptr = &src as *const SrcLine as *const u8;

        #[cfg(target_arch = "x86_64")]
        {
            // SAFETY: `MOVDIR64B` writes 64 bytes from `[src_ptr]`
            // to `[dst_ptr]`. Both pointers are 64-byte aligned (the
            // `Mailbox` is `#[repr(C, align(64))]` and `SrcLine` is
            // `#[repr(C, align(64))]`). `nostack` + `preserves_flags`
            // lets the optimizer schedule freely. `SFENCE` drains the
            // WC store buffer.
            unsafe {
                core::arch::asm!(
                    "movdir64b {dst}, [{src}]",
                    "sfence",
                    dst = in(reg) dst_ptr,
                    src = in(reg) src_ptr,
                    options(nostack, preserves_flags),
                );
            }
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            _ = dst_ptr;
            _ = src_ptr;
            unreachable!(
                "publish_movdir64b reached on non-x86_64 host; \
                 PublishStrategy::pick() returns Scalar there"
            );
        }
    }

    /// Owner-side: publish `items` to the next round-robin mailbox.
    /// Returns `(target, n_published)`.
    pub fn publish_round_robin(
        &self,
        items: &[LineItem],
    ) -> Result<(usize, usize), PublishError> {
        let cursor = self.header().rr_cursor.fetch_add(1, Ordering::Relaxed) as usize;
        // Use modulo (not bit-mask) so non-pow2 mailbox counts
        // work; the common case is `n_mailboxes` being a small
        // constant the compiler reduces to a strength-reduced
        // multiply.
        let target = cursor % self.n_mailboxes;
        let n = self.publish_to(target, items)?;
        Ok((target, n))
    }

    /// Thief-side: drain own mailbox if its claim is `CLAIM_READY`.
    /// `mailbox_idx` is the thief's pre-assigned mailbox. Returns
    /// [`Drain::Empty`] when the claim is not `CLAIM_READY` (no work
    /// published yet).
    pub fn drain_mailbox(&self, mailbox_idx: usize) -> Drain {
        if mailbox_idx >= self.n_mailboxes {
            return Drain::Empty;
        }
        let mb = self.mailbox(mailbox_idx);
        let s = mb.state.load(Ordering::Acquire);
        if s & 0xFFFF != CLAIM_READY {
            return Drain::Empty;
        }
        let n_items = ((s >> 16) & 0xFFFF) as usize;
        let n_items = n_items.min(MAILBOX_ITEMS);
        // SAFETY: the claim is CLAIM_READY; the publisher's
        // Release-store synchronizes-with our Acquire-load above so
        // item bytes are visible.
        let result = unsafe {
            DrainResult {
                n_items,
                items: (*self.mailbox_ptr(mailbox_idx)).items,
            }
        };
        // Release the mailbox: state -> STATE_EMPTY. The owner's next
        // `publish_to(target)` spin sees STATE_EMPTY and writes.
        mb.state.store(STATE_EMPTY, Ordering::Release);
        Drain::Success(result)
    }

    /// Thief-side: block (per the host's [`WaitStrategy`]) until
    /// the mailbox claim becomes `CLAIM_READY`, then drain it.
    ///
    /// On WAITPKG-capable hardware the thief uses `UMONITOR` +
    /// `UMWAIT` to halt, or where `UMWAIT` does not hold but `TPAUSE`
    /// does, `TPAUSE` slices each as long as the wait has run, checking
    /// the claim between them; otherwise it uses `PAUSE`-spin. The
    /// deadline is expressed as the absolute TSC value at which a
    /// `UMWAIT` or `TPAUSE` returns even if the line has not
    /// transitioned; `u64::MAX` means "no deadline" (wait indefinitely -
    /// protocol risk if the owner never publishes).
    pub fn wait_and_drain(&self, mailbox_idx: usize, deadline_tsc: u64) -> Drain {
        if mailbox_idx >= self.n_mailboxes {
            return Drain::Empty;
        }
        let mb = self.mailbox(mailbox_idx);
        let unready = || mb.state.load(Ordering::Acquire) & 0xFFFF != CLAIM_READY;
        let token = match self.wait_strategy {
            WaitStrategy::Waitpkg => Waitpkg::on_this_host(),
            WaitStrategy::PauseSpin => None,
        };
        let began = crate::ordering::read_tsc();
        while unready() {
            match token {
                // The token arms the monitor on the state's line, checks
                // the claim again, and only then waits, so a publish that
                // lands after the check above ends the wait.
                Some(token) if crate::monitor_wait::umwait_holds() => {
                    token.wait(&mb.state, unready, UserWait::C01, deadline_tsc);
                }
                // As long as the wait has run, so a publish is seen within
                // the time already waited, and never past the deadline.
                Some(token) if crate::monitor_wait::tpause_holds() => {
                    let now = crate::ordering::read_tsc();
                    let until = now.wrapping_add(now.wrapping_sub(began));
                    token.pause(UserWait::C01, until.min(deadline_tsc));
                }
                _ => std::hint::spin_loop(),
            }
        }
        self.drain_mailbox(mailbox_idx)
    }

    /// Force any dirty pages to disk.
    pub fn flush_to_disk(&self) -> io::Result<()> {
        self.mmap.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as O};
    use std::thread;

    /// A file for one test, removed when the test ends; declared before the
    /// primitive that maps it so it drops after it.
    fn temp_path(name: &str) -> crate::test_paths::TmpFile {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the wall clock is after the epoch")
            .as_nanos();
        crate::test_paths::TmpFile::new(format!("subetha_urd_{}_{nonce}_{name}.bin", std::process::id()))
    }

    fn u32_item(id: u32) -> LineItem {
        LineItem::new(&id.to_le_bytes()).expect("item")
    }

    fn item_id(item: &LineItem) -> u32 {
        u32::from_le_bytes(item.payload[..4].try_into().unwrap())
    }

    #[test]
    fn create_open_round_trips_header() {
        let path = temp_path("create_open");
        let _u = SharedDequeUrd::create(&path, 4).expect("create");
        let o = SharedDequeUrd::open(&path).expect("open");
        assert_eq!(o.n_mailboxes(), 4);
        assert_eq!(o.owner_pid(), std::process::id() as u64);
    }

    #[test]
    fn wait_strategy_matches_host() {
        let path = temp_path("strategy");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let s = u.wait_strategy();
        if Waitpkg::on_this_host().is_some() {
            assert_eq!(s, WaitStrategy::Waitpkg);
        } else {
            assert_eq!(s, WaitStrategy::PauseSpin);
        }
    }

    #[test]
    fn publish_strategy_matches_host() {
        let path = temp_path("publish_strategy");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let s = u.publish_strategy();
        if subetha_core::has_movdir64b() {
            assert_eq!(s, PublishStrategy::Movdir64b);
        } else {
            assert_eq!(s, PublishStrategy::Scalar);
        }
    }

    #[test]
    fn publish_then_drain_works_through_strategy_dispatch() {
        // Round-trip a publish + drain regardless of which strategy
        // pick() chose for this host. Exercises the dispatch site
        // in `publish_to` so the Movdir64b arm is in the binary on
        // capable silicon (which is where it would actually run).
        let path = temp_path("dispatch_round_trip");
        let urd = SharedDequeUrd::create(&path, 1).expect("create");
        let items = [
            LineItem::new(&1u32.to_le_bytes()).expect("item"),
            LineItem::new(&2u32.to_le_bytes()).expect("item"),
            LineItem::new(&3u32.to_le_bytes()).expect("item"),
        ];
        let n = urd.publish_to(0, &items).expect("publish");
        assert_eq!(n, 3);
        match urd.drain_mailbox(0) {
            Drain::Success(r) => {
                assert_eq!(r.n_items, 3);
                for (i, expected) in [1u32, 2, 3].iter().enumerate() {
                    let got = u32::from_le_bytes(
                        r.items[i].payload[..4].try_into().unwrap(),
                    );
                    assert_eq!(got, *expected, "item {i}");
                }
            }
            Drain::Empty => panic!("expected items, got Empty"),
        }
    }

    #[test]
    fn publish_then_drain_round_trips() {
        let path = temp_path("publish_drain");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let items = [u32_item(1), u32_item(2), u32_item(3)];
        let n = u.publish_to(0, &items).expect("publish");
        assert_eq!(n, 3);
        match u.drain_mailbox(0) {
            Drain::Success(r) => {
                assert_eq!(r.n_items, 3);
                assert_eq!(item_id(&r.items[0]), 1);
                assert_eq!(item_id(&r.items[1]), 2);
                assert_eq!(item_id(&r.items[2]), 3);
            }
            Drain::Empty => panic!("expected ready mailbox"),
        }
        // After the drain, the mailbox is empty.
        assert!(matches!(u.drain_mailbox(0), Drain::Empty));
    }

    /// A thief already waiting takes a batch published after it started,
    /// whichever wait this host picked.
    #[test]
    fn a_waiting_thief_takes_a_batch_published_after_it_starts() {
        let path = temp_path("wait_drain");
        let u = Arc::new(SharedDequeUrd::create(&path, 1).expect("create"));
        let thief = {
            let u = Arc::clone(&u);
            thread::spawn(move || u.wait_and_drain(0, u64::MAX))
        };
        thread::sleep(std::time::Duration::from_millis(20));
        u.publish_to(0, &[u32_item(7), u32_item(8)]).expect("publish");
        match thief.join().expect("the thief") {
            Drain::Success(r) => {
                assert_eq!(r.n_items, 2);
                assert_eq!((item_id(&r.items[0]), item_id(&r.items[1])), (7, 8));
            }
            Drain::Empty => panic!("the waiting thief came back empty"),
        }
    }

    #[test]
    fn publish_round_robin_cycles_targets() {
        let path = temp_path("rr");
        let u = SharedDequeUrd::create(&path, 4).expect("create");
        let items = [u32_item(1)];
        let (t0, _) = u.publish_round_robin(&items).expect("rr 0");
        u.drain_mailbox(t0);
        let (t1, _) = u.publish_round_robin(&items).expect("rr 1");
        u.drain_mailbox(t1);
        let (t2, _) = u.publish_round_robin(&items).expect("rr 2");
        u.drain_mailbox(t2);
        let (t3, _) = u.publish_round_robin(&items).expect("rr 3");
        // The four picks must cover all mailboxes (mod
        // `n_mailboxes`).
        let mut targets = [t0, t1, t2, t3];
        targets.sort();
        assert_eq!(targets, [0, 1, 2, 3]);
    }

    #[test]
    fn too_many_items_rejected() {
        let path = temp_path("too_many");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let items: Vec<LineItem> = (0..(MAILBOX_ITEMS + 1) as u32).map(u32_item).collect();
        let err = u.publish_to(0, &items).expect_err("too many");
        assert_eq!(err, PublishError::TooManyItems);
    }

    #[test]
    fn bad_target_rejected() {
        let path = temp_path("bad_target");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let err = u.publish_to(99, &[u32_item(1)]).expect_err("bad target");
        assert_eq!(err, PublishError::BadTarget(99));
    }

    #[test]
    fn empty_publish_is_noop() {
        let path = temp_path("empty");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        assert_eq!(u.publish_to(0, &[]).expect("publish"), 0);
        assert!(matches!(u.drain_mailbox(0), Drain::Empty));
    }

    #[test]
    fn close_owner_zeros_pid_and_advances_epoch() {
        let path = temp_path("close");
        let u = SharedDequeUrd::create(&path, 2).expect("create");
        let before = u.header().epoch.load(O::Acquire);
        u.close_owner();
        assert_eq!(u.owner_pid(), 0);
        assert_eq!(u.header().epoch.load(O::Acquire), before + 1);
    }

    #[test]
    fn four_thieves_no_double_take() {
        // Stress: owner publishes round-robin to 4 mailboxes; 4
        // thieves each drain their own mailbox. Sum invariant.
        let path = temp_path("stress");
        let u = Arc::new(SharedDequeUrd::create(&path, 4).expect("create"));
        let n = 4_000usize;
        let consumed = Arc::new(AtomicUsize::new(0));
        let sum = Arc::new(AtomicUsize::new(0));

        let mut thieves = Vec::new();
        for tid in 0..4 {
            let u = Arc::clone(&u);
            let consumed = Arc::clone(&consumed);
            let sum = Arc::clone(&sum);
            thieves.push(thread::spawn(move || {
                while consumed.load(O::Relaxed) < n {
                    match u.drain_mailbox(tid) {
                        Drain::Success(r) => {
                            for i in 0..r.n_items {
                                consumed.fetch_add(1, O::Relaxed);
                                sum.fetch_add(
                                    item_id(&r.items[i]) as usize,
                                    O::Relaxed,
                                );
                            }
                        }
                        Drain::Empty => std::hint::spin_loop(),
                    }
                }
            }));
        }

        // Publisher: round-robin batches of `MAILBOX_ITEMS` items.
        let mut pushed = 0usize;
        while pushed < n {
            let want = MAILBOX_ITEMS.min(n - pushed);
            let mut batch = [LineItem::default(); MAILBOX_ITEMS];
            for slot in batch.iter_mut().take(want) {
                *slot = u32_item(pushed as u32);
                pushed += 1;
            }
            u.publish_round_robin(&batch[..want]).expect("rr publish");
        }

        for t in thieves {
            t.join().expect("thief");
        }
        let expected: usize = (0..n).sum();
        assert_eq!(
            sum.load(O::Relaxed),
            expected,
            "stress sum mismatch (expected every item consumed exactly once)"
        );
    }
}
