//! `SharedTreiberStack<T>` - cross-process lock-free LIFO stack.
//!
//! Classic Treiber-stack pattern: a packed `(counter, head_index)`
//! atomic head, ABA-safe via the counter wrap. Push and pop are
//! CAS loops bounded only by contention rate (not by logical
//! waiting conditions).
//!
//! # Companion to other queue primitives
//!
//! - [`SharedRing`](crate::SharedRing): MPMC FIFO with fixed slot ordering
//! - [`SharedBroadcastRing`](crate::SharedBroadcastRing): 1P+NC pub/sub
//! - [`SharedTreiberStack`]: MPMC LIFO (this one)
//!
//! # Safety properties
//!
//! - **Bounded capacity** at create time; push returns `Err(Full)`
//!   when capacity is exhausted.
//! - **ABA-safe** via 32-bit counter packed with index in the head
//!   atomic; same proven design as [`SharedRegion`](crate::SharedRegion)'s
//!   free list.
//! - **CAS loops are contention-bounded**, not logical-condition
//!   bounded. Each retry happens because another writer won the
//!   race; eventually contention resolves.
//! - **No RAII guards** with Drop semantics that risk being
//!   aliased or double-released. Push and pop return owned values.
//! - **No underflow**: pop returns `None` on empty rather than
//!   wrapping a counter.
//!
//! # Layout
//!
//! ```text
//! +---------------------------+
//! | StackHeader (64B)         |
//! |   magic, capacity         |
//! |   head: AtomicU64         |  // (counter << 32) | top_index, NIL when empty
//! |   free_head: AtomicU64    |  // free-list of returned slots, STACK_EXHAUSTED at the bottom once a push finds bump_next at capacity
//! |   bump_next: AtomicU32    |
//! +---------------------------+
//! | next[capacity: AtomicU32] |  // chain pointers (overlap usage as free + occupied)
//! +---------------------------+
//! | slots[capacity * size_of<T>] |
//! +---------------------------+
//! ```

use std::fs::File;
use std::marker::PhantomData;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use memmap2::{MmapMut, MmapOptions};

use crate::bump::Refusal;

pub const STACK_MAGIC: u32 = 0x4150_5432;
pub const STACK_NIL: u32 = u32::MAX;

/// The free-list head's index once the list is empty and a push has found
/// the bump cursor spent: a push that finds it refuses with no locked
/// operation. No slot has this index, since a stack holds fewer than
/// [`STACK_NIL`] slots. A slot released onto it carries it as its link, so
/// the list empties back to it.
pub(crate) const STACK_EXHAUSTED: u32 = STACK_NIL - 1;

#[repr(C, align(64))]
pub struct StackHeader {
    pub magic: u32,
    pub capacity: u32,
    pub slot_size: u32,
    _pad1: u32,
    pub head: AtomicU64,       // (counter << 32) | top_index (NIL when empty)
    pub free_head: AtomicU64,  // free-list of returned slots, STACK_EXHAUSTED at the bottom once a push finds bump_next at capacity
    pub bump_next: AtomicU32,
    _pad3: u32,
    /// The element layout the creator declared: a caller-chosen tag and
    /// the element's alignment. A typed stack writes `align_of::<T>()`
    /// and a zero tag; a raw attacher refuses a region whose tag or
    /// alignment differs from its own.
    pub layout_tag: u64,
    pub alignment: u32,
    _pad2: [u8; 12],
}

const _: () = {
    assert!(size_of::<StackHeader>() == 64);
};

pub fn stack_file_size(capacity: usize, slot_size: usize) -> usize {
    size_of::<StackHeader>()
        + capacity * size_of::<AtomicU32>()
        + capacity * slot_size
}

#[derive(Debug)]
pub enum StackError {
    Full,
    LayoutMismatch(crate::layout::Mismatch),
    /// A payload longer than a slot.
    PayloadTooLarge,
    /// The operating system refused to open, size or map the file; the
    /// error carries its code and message.
    IoError(std::io::Error),
}

impl std::fmt::Display for StackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => write!(f, "every slot is in use"),
            Self::LayoutMismatch(m) => write!(f, "a stack of another shape: {m}"),
            Self::PayloadTooLarge => write!(f, "the payload is longer than a slot"),
            Self::IoError(e) => write!(f, "io: {e}"),
        }
    }
}

impl std::error::Error for StackError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::IoError(e) => Some(e),
            Self::Full | Self::LayoutMismatch(_) | Self::PayloadTooLarge => None,
        }
    }
}

impl From<std::io::Error> for StackError {
    fn from(e: std::io::Error) -> Self { Self::IoError(e) }
}

#[inline]
pub(crate) fn pack(counter: u32, index: u32) -> u64 {
    ((counter as u64) << 32) | (index as u64)
}
#[inline]
pub(crate) fn unpack(v: u64) -> (u32, u32) {
    ((v >> 32) as u32, v as u32)
}

/// Put [`STACK_EXHAUSTED`] in the free-list head `free` while the list is
/// empty, after the bump cursor refused a push. A slot released first leaves
/// the mark to the next push that finds the list empty and the cursor spent.
#[cold]
#[inline(never)]
pub(crate) fn mark_exhausted(free: &AtomicU64) {
    let mut head = free.load(Ordering::Acquire);
    loop {
        let (counter, idx) = unpack(head);
        if idx != STACK_NIL {
            return;
        }
        let marked = pack(counter.wrapping_add(1), STACK_EXHAUSTED);
        match free.compare_exchange_weak(head, marked, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return,
            Err(now) => head = now,
        }
    }
}

pub struct SharedTreiberStack<T: Copy + 'static> {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    capacity: usize,
    next_offset: usize,
    slots_offset: usize,
    /// The bump cursor's limit, the capacity, as a take reads it.
    bump: crate::bump::Limit,
    _phantom: PhantomData<T>,
    header_sidecar: subetha_core::HandshakeHeader,
    ring_sidecar: Box<subetha_core::ObservationRing>,
}

unsafe impl<T: Copy + Send + 'static> Send for SharedTreiberStack<T> {}
unsafe impl<T: Copy + Sync + 'static> Sync for SharedTreiberStack<T> {}

impl<T: Copy + Send + Sync + 'static> subetha_sidecar::AdaptiveInstance for SharedTreiberStack<T> {
    fn header(&self) -> &subetha_core::HandshakeHeader { &self.header_sidecar }
    fn ring(&self) -> &subetha_core::ObservationRing { &self.ring_sidecar }
    fn make_policy(&self) -> Box<dyn subetha_sidecar::Policy> {
        Box::new(subetha_sidecar::NoMigrationPolicy)
    }
}

impl<T: Copy + 'static> SharedTreiberStack<T> {
    /// Obtain the stack at `path`, initializing an empty one if the
    /// path does not yet exist and attaching to it if it does.
    /// Attaching leaves pushed entries and the free list in place; a
    /// region built with a different capacity or payload type is a
    /// `LayoutMismatch`. [`reset`](Self::reset) reinitializes.
    pub fn create(
        path: impl AsRef<Path>, capacity: usize,
    ) -> Result<Self, StackError> {
        assert!(capacity >= 1);
        assert!(capacity < STACK_NIL as usize, "capacity must be < u32::MAX");
        let (file, mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            stack_file_size(capacity, size_of::<T>()),
            |ptr| unsafe { Self::init_region(ptr, capacity) },
            |ptr| unsafe { u64::from((*(ptr as *const StackHeader)).magic) },
            u64::from(STACK_MAGIC),
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, StackError::LayoutMismatch))?;
        Self::from_region(file, mmap, capacity)
    }

    /// Truncate the stack at `path` and initialize an empty one,
    /// discarding every entry live peers share. For a caller that
    /// knows it owns the path.
    pub fn reset(
        path: impl AsRef<Path>, capacity: usize,
    ) -> Result<Self, StackError> {
        assert!(capacity >= 1);
        assert!(capacity < STACK_NIL as usize, "capacity must be < u32::MAX");
        let (file, mmap) = crate::mmf_attach::reset(
            path.as_ref(),
            stack_file_size(capacity, size_of::<T>()),
            |ptr| unsafe { Self::init_region(ptr, capacity) },
        )?;
        Self::from_region(file, mmap, capacity)
    }

    /// Lay out an empty stack: config and the NIL head, free head and
    /// bump cursor first, magic last, because attachers spin on it.
    ///
    /// # Safety
    /// `ptr` addresses at least `stack_file_size(capacity,
    /// size_of::<T>())` writable zeroed bytes.
    unsafe fn init_region(ptr: *mut u8, capacity: usize) {
        let hdr = ptr as *mut StackHeader;
        unsafe {
            (*hdr).capacity = capacity as u32;
            (*hdr).slot_size = size_of::<T>() as u32;
            (*hdr).alignment = std::mem::align_of::<T>() as u32;
            (*hdr).layout_tag = 0;
            std::ptr::write(&raw mut (*hdr).head, AtomicU64::new(pack(0, STACK_NIL)));
            std::ptr::write(&raw mut (*hdr).free_head, AtomicU64::new(pack(0, STACK_NIL)));
            std::ptr::write_volatile(&raw mut (*hdr).magic, STACK_MAGIC);
        }
    }

    /// Wrap an initialized region, refusing one built with a different
    /// capacity or payload type.
    fn from_region(
        file: File,
        mmap: MmapMut,
        capacity: usize,
    ) -> Result<Self, StackError> {
        let hdr = unsafe { &*(mmap.as_ptr() as *const StackHeader) };
        crate::layout::Mismatch::first(&[
            ("magic", u64::from(hdr.magic), u64::from(STACK_MAGIC)),
            ("capacity", u64::from(hdr.capacity), capacity as u64),
            ("slot size", u64::from(hdr.slot_size), size_of::<T>() as u64),
        ])
        .map_err(StackError::LayoutMismatch)?;
        let next_offset = size_of::<StackHeader>();
        let slots_offset = next_offset + capacity * size_of::<AtomicU32>();
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file), mmap, capacity, next_offset, slots_offset,
            bump: crate::bump::Limit::new(capacity as u64),
            _phantom: PhantomData,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    pub fn open(
        path: impl AsRef<Path>, expected_capacity: usize,
    ) -> Result<Self, StackError> {
        let total = stack_file_size(expected_capacity, size_of::<T>());
        let file = crate::region_file::open_existing(path.as_ref())?;
        let len = file.metadata()?.len();
        if len < total as u64 {
            return Err(StackError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                len,
                total as u64,
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        Self::from_region(file, mmap, expected_capacity)
    }

    #[inline]
    pub fn capacity(&self) -> usize { self.capacity }

    fn header(&self) -> &StackHeader {
        unsafe { &*(self.mmap.as_ptr() as *const StackHeader) }
    }

    fn next_link(&self, idx: usize) -> &AtomicU32 {
        let base = unsafe { self.mmap.as_ptr().add(self.next_offset) };
        unsafe { &*(base.add(idx * size_of::<AtomicU32>()) as *const AtomicU32) }
    }

    fn slot_ptr(&self, idx: usize) -> *mut T {
        let base = unsafe { self.mmap.as_ptr().add(self.slots_offset) };
        unsafe { base.add(idx * size_of::<T>()) as *mut T }
    }

    /// Acquire a slot index via the free list, falling back to bump
    /// alloc. Refuses when capacity is exhausted: the free-list head holds
    /// [`STACK_EXHAUSTED`], read with no locked operation, or the bump
    /// cursor refused.
    fn acquire_slot(&self) -> Result<u32, Refusal> {
        // Try free-list pop.
        loop {
            let head = self.header().free_head.load(Ordering::Acquire);
            let (counter, idx) = unpack(head);
            // Both tests compare with STACK_EXHAUSTED, so one compare's flags
            // serve them; above it is STACK_NIL, the empty list.
            if idx < STACK_EXHAUSTED {
                let next_idx = self.next_link(idx as usize).load(Ordering::Acquire);
                let new_head = pack(counter.wrapping_add(1), next_idx);
                if self.header().free_head.compare_exchange(
                    head, new_head, Ordering::AcqRel, Ordering::Acquire,
                ).is_ok() {
                    return Ok(idx);
                }
                continue;
            }
            if idx == STACK_EXHAUSTED {
                return Err(Refusal::Recorded);
            }
            break;
        }
        // Bump allocation.
        crate::bump::take32(&self.header().bump_next, &self.bump).ok_or(Refusal::Counter)
    }

    /// A refused push's return: marks the free-list head exhausted when the
    /// bump cursor refused, then records the refusal. Out of line, so a
    /// push holds nothing across a call.
    #[cold]
    #[inline(never)]
    fn refuse_push(&self, why: Refusal) -> Result<(), StackError> {
        if why == Refusal::Counter {
            mark_exhausted(&self.header().free_head);
        }
        self.ring_sidecar
            .push_op(crate::sidecar_ops::ordered::OP_INSERT, 1); // full
        Err(StackError::Full)
    }

    /// Return a slot to the free list (Treiber push onto free_head).
    fn release_slot(&self, idx: u32) {
        loop {
            let head = self.header().free_head.load(Ordering::Acquire);
            let (counter, old_top) = unpack(head);
            self.next_link(idx as usize).store(old_top, Ordering::Release);
            let new_head = pack(counter.wrapping_add(1), idx);
            if self.header().free_head.compare_exchange(
                head, new_head, Ordering::AcqRel, Ordering::Acquire,
            ).is_ok() {
                return;
            }
        }
    }

    /// Push a value onto the stack.
    pub fn push(&self, value: T) -> Result<(), StackError> {
        let idx = match self.acquire_slot() {
            Ok(i) => i,
            Err(why) => return self.refuse_push(why),
        };
        unsafe { std::ptr::write(self.slot_ptr(idx as usize), value); }
        // Treiber push: CAS head from (c, old_top) to (c+1, idx),
        // with next_link[idx] = old_top.
        loop {
            let head = self.header().head.load(Ordering::Acquire);
            let (counter, old_top) = unpack(head);
            self.next_link(idx as usize).store(old_top, Ordering::Release);
            let new_head = pack(counter.wrapping_add(1), idx);
            if self.header().head.compare_exchange(
                head, new_head, Ordering::AcqRel, Ordering::Acquire,
            ).is_ok() {
                self.ring_sidecar
                    .push_op(crate::sidecar_ops::ordered::OP_INSERT, 0);
                return Ok(());
            }
        }
    }

    /// Pop a value off the stack. Returns `None` if empty.
    pub fn pop(&self) -> Option<T> {
        loop {
            let head = self.header().head.load(Ordering::Acquire);
            let (counter, top) = unpack(head);
            if top == STACK_NIL {
                self.ring_sidecar
                    .push_op(crate::sidecar_ops::ordered::OP_POP, 2); // empty
                return None;
            }
            let next_top = self.next_link(top as usize).load(Ordering::Acquire);
            let new_head = pack(counter.wrapping_add(1), next_top);
            if self.header().head.compare_exchange(
                head, new_head, Ordering::AcqRel, Ordering::Acquire,
            ).is_ok() {
                let value = unsafe { std::ptr::read(self.slot_ptr(top as usize)) };
                self.release_slot(top);
                self.ring_sidecar
                    .push_op(crate::sidecar_ops::ordered::OP_POP, 0);
                return Some(value);
            }
        }
    }

    /// Peek at the top without popping. Returns `None` if empty.
    pub fn peek(&self) -> Option<T> {
        let head = self.header().head.load(Ordering::Acquire);
        let (_, top) = unpack(head);
        if top == STACK_NIL {
            self.ring_sidecar
                .push_op(crate::sidecar_ops::ordered::OP_GET, 2); // empty
            return None;
        }
        let v = unsafe { std::ptr::read(self.slot_ptr(top as usize)) };
        self.ring_sidecar
            .push_op(crate::sidecar_ops::ordered::OP_GET, 0);
        Some(v)
    }

    /// True when the stack is empty.
    pub fn is_empty(&self) -> bool {
        let head = self.header().head.load(Ordering::Acquire);
        unpack(head).1 == STACK_NIL
    }

    /// Approximate len: walks the linked list from head. O(N).
    /// Subject to race with concurrent push/pop.
    pub fn approx_len(&self) -> usize {
        let head = self.header().head.load(Ordering::Acquire);
        let (_, mut idx) = unpack(head);
        let mut count = 0usize;
        let mut visited = 0;
        while idx != STACK_NIL && visited < self.capacity {
            count += 1;
            visited += 1;
            idx = self.next_link(idx as usize).load(Ordering::Acquire);
        }
        count
    }

    pub fn flush(&self) -> Result<(), StackError> {
        self.mmap.flush()?;
        Ok(())
    }
    pub fn flush_async(&self) -> Result<(), StackError> {
        self.mmap.flush_async()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    /// A file for one test, removed when the test ends; declared before the
    /// primitive that maps it so it drops after it.
    fn tmp(name: &str) -> crate::test_paths::TmpFile {
        crate::test_paths::TmpFile::new(format!("subetha-stack-{name}-{}.bin", std::process::id()))
    }

    #[test]
    fn create_initial_state_is_empty() {
        let p = tmp("init");
        let s: SharedTreiberStack<u64> = SharedTreiberStack::create(&p, 16).unwrap();
        assert!(s.is_empty());
        assert_eq!(s.pop(), None);
        assert_eq!(s.peek(), None);
    }

    /// A second create attaches with pushed entries in place; reset is
    /// what strips them.
    #[test]
    fn second_create_attaches_and_keeps_entries() {
        let p = tmp("attach");
        let s: SharedTreiberStack<u64> = SharedTreiberStack::create(&p, 16).unwrap();
        s.push(777).unwrap();

        let s2: SharedTreiberStack<u64> = SharedTreiberStack::create(&p, 16).unwrap();
        assert_eq!(s2.peek(), Some(777), "attach lost a pushed entry");
        assert!(matches!(
            SharedTreiberStack::<u64>::create(&p, 8),
            Err(StackError::LayoutMismatch(crate::layout::Mismatch { field: "capacity", found: 16, wanted: 8 })),
        ));

        // Windows refuses to truncate a mapped file, so every handle goes
        // before the reset.
        drop(s);
        drop(s2);
        let fresh: SharedTreiberStack<u64> = SharedTreiberStack::reset(&p, 16).unwrap();
        assert!(fresh.is_empty(), "reset kept an entry");
        drop(fresh);
    }

    #[test]
    fn push_pop_lifo_order() {
        let p = tmp("lifo");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 16).unwrap();
        s.push(10).unwrap();
        s.push(20).unwrap();
        s.push(30).unwrap();
        assert_eq!(s.pop(), Some(30));
        assert_eq!(s.pop(), Some(20));
        assert_eq!(s.pop(), Some(10));
        assert_eq!(s.pop(), None);
    }

    #[test]
    fn peek_does_not_remove() {
        let p = tmp("peek");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 8).unwrap();
        s.push(42).unwrap();
        assert_eq!(s.peek(), Some(42));
        assert_eq!(s.peek(), Some(42));
        assert_eq!(s.pop(), Some(42));
        assert_eq!(s.peek(), None);
    }

    #[test]
    fn full_capacity_returns_error() {
        let p = tmp("full");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 4).unwrap();
        for i in 0..4 { s.push(i).unwrap(); }
        assert!(matches!(s.push(99).err(), Some(StackError::Full)));
        // After popping, can push again.
        s.pop();
        s.push(99).unwrap();
    }

    #[test]
    fn free_list_reuse_after_pop() {
        let p = tmp("reuse");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 4).unwrap();
        for i in 0..4 { s.push(i).unwrap(); }
        for _ in 0..4 { s.pop(); }
        // After full drain, push 4 more should succeed (slots reused).
        for i in 100..104 { s.push(i).unwrap(); }
        assert_eq!(s.pop(), Some(103));
        assert_eq!(s.pop(), Some(102));
    }

    /// The push the bump cursor refuses puts the exhausted mark in the
    /// free-list head: a later push refuses without moving the cursor, a slot
    /// a pop releases onto the mark is taken again, and the list empties back
    /// to the mark.
    #[test]
    fn an_exhausted_stack_refuses_from_its_free_list_head() {
        let p = tmp("exhausted");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 4).unwrap();
        for i in 0..4 { s.push(i).unwrap(); }
        let free = || unpack(s.header().free_head.load(Ordering::Acquire)).1;
        let cursor = || s.header().bump_next.load(Ordering::Acquire);
        assert_eq!(free(), STACK_NIL, "taking the last slot leaves the list empty, unmarked");
        assert_eq!(cursor(), 4, "no take passed the capacity");
        assert!(matches!(s.push(8), Err(StackError::Full)));
        assert_eq!(free(), STACK_EXHAUSTED, "the refused push left the mark");
        assert_eq!(cursor(), 4, "the refused take was given back");
        assert!(matches!(s.push(9), Err(StackError::Full)));
        assert_eq!(cursor(), 4, "a refusal from the mark moves no counter");
        assert_eq!(s.pop(), Some(3));
        s.push(9).unwrap();
        assert_eq!(free(), STACK_EXHAUSTED, "the list empties back to the mark");
        assert!(matches!(s.push(10), Err(StackError::Full)));
        assert_eq!(s.pop(), Some(9));
    }

    /// Pushes racing past the capacity land `capacity` values between them,
    /// each once, and the stack ends marked with its cursor at the capacity.
    #[test]
    fn racing_pushes_fill_the_stack_once_and_leave_the_mark() {
        const CAPACITY: usize = 4096;
        let p = tmp("race-mark");
        let s: Arc<SharedTreiberStack<u64>> = Arc::new(SharedTreiberStack::create(&p, CAPACITY).unwrap());
        let pushers: Vec<_> = (0..8u64)
            .map(|t| {
                let s = s.clone();
                thread::spawn(move || {
                    let mut pushed = 0usize;
                    loop {
                        match s.push((t << 32) | pushed as u64) {
                            Ok(()) => pushed += 1,
                            Err(StackError::Full) => return pushed,
                            Err(e) => panic!("a push failed other than full: {e:?}"),
                        }
                    }
                })
            })
            .collect();
        let landed: usize = pushers.into_iter().map(|h| h.join().unwrap()).sum();
        assert_eq!(landed, CAPACITY);
        assert_eq!(s.header().bump_next.load(Ordering::Acquire), CAPACITY as u32);
        assert_eq!(unpack(s.header().free_head.load(Ordering::Acquire)).1, STACK_EXHAUSTED);
        let mut seen = std::collections::HashSet::new();
        while let Some(v) = s.pop() {
            assert!(seen.insert(v), "value {v:x} popped twice");
        }
        assert_eq!(seen.len(), CAPACITY);
    }

    #[test]
    fn approx_len_tracks_size() {
        let p = tmp("len");
        let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 16).unwrap();
        assert_eq!(s.approx_len(), 0);
        s.push(1).unwrap();
        s.push(2).unwrap();
        s.push(3).unwrap();
        assert_eq!(s.approx_len(), 3);
        s.pop();
        assert_eq!(s.approx_len(), 2);
    }

    #[test]
    fn cross_handle_visibility() {
        let p = tmp("cross-handle");
        let w: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 8).unwrap();
        let r: SharedTreiberStack<u32> = SharedTreiberStack::open(&p, 8).unwrap();
        w.push(42).unwrap();
        w.push(7).unwrap();
        assert_eq!(r.peek(), Some(7));
        assert_eq!(r.pop(), Some(7));
        assert_eq!(w.pop(), Some(42));
        assert!(r.is_empty());
    }

    #[test]
    fn struct_payload_round_trip() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        #[repr(C)]
        struct Frame { pc: u64, sp: u64 }
        let p = tmp("struct");
        let s: SharedTreiberStack<Frame> = SharedTreiberStack::create(&p, 8).unwrap();
        s.push(Frame { pc: 0x1000, sp: 0xFF00 }).unwrap();
        s.push(Frame { pc: 0x2000, sp: 0xFE00 }).unwrap();
        assert_eq!(s.pop(), Some(Frame { pc: 0x2000, sp: 0xFE00 }));
        assert_eq!(s.pop(), Some(Frame { pc: 0x1000, sp: 0xFF00 }));
    }

    #[test]
    fn concurrent_pushers_all_succeed() {
        let p = tmp("concurrent-push");
        let s: Arc<SharedTreiberStack<u32>>
            = Arc::new(SharedTreiberStack::create(&p, 1024).unwrap());
        let n_threads = 4;
        let per_thread = 100;
        let mut handles = vec![];
        for t in 0..n_threads as u32 {
            let s = s.clone();
            handles.push(thread::spawn(move || {
                for i in 0..per_thread as u32 {
                    s.push(t * 1000 + i).unwrap();
                }
            }));
        }
        for h in handles { h.join().unwrap(); }
        assert_eq!(s.approx_len(), n_threads * per_thread);
        // Drain and collect.
        let mut all = Vec::new();
        while let Some(v) = s.pop() { all.push(v); }
        all.sort();
        // Expect 4 threads * 100 values: t=0..4, i=0..100.
        let mut expected: Vec<u32> = (0..n_threads as u32)
            .flat_map(|t| (0..per_thread as u32).map(move |i| t * 1000 + i))
            .collect();
        expected.sort();
        assert_eq!(all, expected);
    }

    #[test]
    fn concurrent_push_pop_no_corruption() {
        // Producers push, consumers pop. After joining, no items
        // lost or duplicated.
        let p = tmp("concurrent-pp");
        let s: Arc<SharedTreiberStack<u32>>
            = Arc::new(SharedTreiberStack::create(&p, 1024).unwrap());
        // Pre-fill with 500 known values.
        for i in 0..500u32 { s.push(i).unwrap(); }
        // 4 consumer threads pop everything they can, collecting locally.
        let mut handles = vec![];
        for _ in 0..4 {
            let s = s.clone();
            handles.push(thread::spawn(move || {
                let mut got = Vec::new();
                while let Some(v) = s.pop() { got.push(v); }
                got
            }));
        }
        let mut total: Vec<u32> = handles.into_iter()
            .flat_map(|h| h.join().unwrap()).collect();
        total.sort();
        let expected: Vec<u32> = (0..500u32).collect();
        assert_eq!(total, expected, "no items should be lost or duplicated");
    }

    #[test]
    fn disk_persistence_survives_reopen() {
        let p = tmp("disk");
        {
            let s: SharedTreiberStack<u32> = SharedTreiberStack::create(&p, 8).unwrap();
            s.push(1).unwrap();
            s.push(2).unwrap();
            s.push(3).unwrap();
            s.flush().unwrap();
        }
        let s2: SharedTreiberStack<u32> = SharedTreiberStack::open(&p, 8).unwrap();
        assert_eq!(s2.pop(), Some(3));
        assert_eq!(s2.pop(), Some(2));
        assert_eq!(s2.pop(), Some(1));
    }
}
