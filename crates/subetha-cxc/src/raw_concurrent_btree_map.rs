//! `RawConcurrentBTreeMap`: the ordered map of
//! [`ConcurrentBTreeMap`](crate::concurrent_btree_map::ConcurrentBTreeMap) at key and
//! value sizes fixed at run time instead of by type parameters, for a
//! caller reaching the map from another language.
//!
//! # What orders the keys
//!
//! Keys compare as unsigned bytes, left to right, for the shorter of the
//! two lengths and then by length, which is `memcmp` order. Every process
//! and every language agrees on it without a comparator crossing the
//! boundary, and it is the same order on every platform. A caller that
//! wants numeric order stores its integers big-endian; little-endian bytes
//! sort by their least significant byte first, which is not what anyone
//! means by a range.
//!
//! # Why it is not the typed map's region
//!
//! The typed map orders by `K: Ord`, which for a multi-byte integer is
//! numeric rather than byte order, so the two would put the same keys in
//! different places in the same tree. They carry different magics and
//! neither will open the other's file.
//!
//! # Shape
//!
//! A B-tree of minimum degree [`T`](crate::concurrent_btree_map::T), so a node
//! holds up to [`B`] keys and [`B`] + 1 children. Insert splits full children on the way down, so one
//! pass never overflows. A write a leaf can take lands in place in it, by
//! one CAS of its control pair, and every other write copies the nodes it
//! changes and publishes the new tree by one CAS on the header's root word,
//! as the typed map's does (see [`btree_cow`](crate::btree_cow)): any number
//! of writers at once, and a search never waits.

use std::fs::File;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};

use memmap2::{MmapMut, MmapOptions};

use crate::atomic_pair::AtomicPair;
use crate::btree_cow::{self, CowNodes};
use crate::concurrent_btree_map::{pairs_supported, BTreeError, BTreeHeader, B, MAX_TREE_DEPTH, NIL};

/// Which end of the map an entry is wanted from.
#[derive(Clone, Copy)]
enum Edge {
    Smallest,
    Largest,
}

/// Format tag: a raw map's file is never opened as a typed one, because
/// the two order their keys differently.
pub const RAW_BTREE_MAGIC: u64 = 0x5241_5742_5449_4C31; // "RAWBTIL1"

/// Where a node's count sits: after its 16-byte control pair.
const COUNT_AT: usize = 16;
/// Where a node's leaf flag sits.
const LEAF_AT: usize = 18;

/// Where a node keeps its parts, for keys and values of the given sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeGeometry {
    /// Where the keys start; the control pair, the count and the leaf flag
    /// sit before it.
    pub keys: usize,
    /// Where the child indices start.
    pub children: usize,
    /// Where the values start.
    pub values: usize,
    /// Bytes from one node to the next, a multiple of 16 so every node's
    /// control pair is 16-byte aligned.
    pub stride: usize,
}

/// The geometry of a node holding `key_size`-byte keys and
/// `value_size`-byte values.
pub fn node_geometry(key_size: usize, value_size: usize) -> NodeGeometry {
    let keys = 24;
    let children = (keys + B * key_size).next_multiple_of(4);
    let values = children + (B + 1) * size_of::<u32>();
    let stride = (values + B * value_size).next_multiple_of(16);
    NodeGeometry { keys, children, values, stride }
}

/// Bytes the file holds for a tree of `capacity` nodes of this geometry:
/// the header, the tree's nodes, and the nodes writes copy into.
pub fn raw_btree_file_size(capacity: usize, key_size: usize, value_size: usize) -> usize {
    size_of::<BTreeHeader>() + btree_cow::pool_nodes(capacity) * node_geometry(key_size, value_size).stride
}

pub struct RawConcurrentBTreeMap {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    capacity: usize,
    key_size: usize,
    value_size: usize,
    geometry: NodeGeometry,
    tag: u64,
    /// Nodes the file holds.
    pool: u32,
    /// Where the bump cursor stops.
    bump_end: u32,
}

unsafe impl Send for RawConcurrentBTreeMap {}
unsafe impl Sync for RawConcurrentBTreeMap {}

impl std::fmt::Debug for RawConcurrentBTreeMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawConcurrentBTreeMap")
            .field("capacity", &self.capacity)
            .field("key_size", &self.key_size)
            .field("value_size", &self.value_size)
            .field("stride", &self.geometry.stride)
            .finish()
    }
}

/// `capacity`'s node counts as `u32` indices, short of [`NIL`].
fn node_limits(capacity: usize) -> (u32, u32) {
    let clamp = |n: usize| n.min(NIL as usize) as u32;
    (clamp(btree_cow::pool_nodes(capacity)), clamp(btree_cow::bump_nodes(capacity)))
}

impl RawConcurrentBTreeMap {
    /// A key and value the region can hold: a non-empty key, and sizes
    /// that fit the header's 32-bit fields.
    fn check_layout(key_size: usize, value_size: usize) -> Result<(), BTreeError> {
        if key_size == 0 || key_size > u32::MAX as usize || value_size > u32::MAX as usize {
            return Err(BTreeError::InvalidConfig);
        }
        pairs_supported()
    }

    /// Obtain the map at `path`, initializing an empty one if the path
    /// does not yet exist and attaching to it if it does. A file built
    /// with another capacity, key size, value size or tag is a
    /// `LayoutMismatch`.
    pub fn create(
        path: impl AsRef<Path>,
        capacity: usize,
        key_size: usize,
        value_size: usize,
        tag: u64,
    ) -> Result<Self, BTreeError> {
        Self::check_layout(key_size, value_size)?;
        if capacity < 1 {
            return Err(BTreeError::InvalidConfig);
        }
        let (file, mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            raw_btree_file_size(capacity, key_size, value_size),
            |ptr| unsafe { Self::init_region(ptr, capacity, key_size, value_size, tag) },
            |ptr| unsafe { (*(ptr as *const BTreeHeader)).magic },
            RAW_BTREE_MAGIC,
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, BTreeError::LayoutMismatch))?;
        Self::from_region(file, mmap, capacity, key_size, value_size, tag)
    }

    /// Truncate the map at `path` and initialize an empty one, discarding
    /// the tree live peers share.
    pub fn reset(
        path: impl AsRef<Path>,
        capacity: usize,
        key_size: usize,
        value_size: usize,
        tag: u64,
    ) -> Result<Self, BTreeError> {
        Self::check_layout(key_size, value_size)?;
        if capacity < 1 {
            return Err(BTreeError::InvalidConfig);
        }
        let (file, mmap) = crate::mmf_attach::reset(
            path.as_ref(),
            raw_btree_file_size(capacity, key_size, value_size),
            |ptr| unsafe { Self::init_region(ptr, capacity, key_size, value_size, tag) },
        )?;
        Self::from_region(file, mmap, capacity, key_size, value_size, tag)
    }

    /// Attach to the map at `path`; the file must exist.
    pub fn open(
        path: impl AsRef<Path>,
        capacity: usize,
        key_size: usize,
        value_size: usize,
        tag: u64,
    ) -> Result<Self, BTreeError> {
        Self::check_layout(key_size, value_size)?;
        let total = raw_btree_file_size(capacity, key_size, value_size);
        let file = crate::region_file::open_existing(path.as_ref())?;
        let len = file.metadata()?.len();
        if len < total as u64 {
            return Err(BTreeError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                len,
                total as u64,
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        Self::from_region(file, mmap, capacity, key_size, value_size, tag)
    }

    /// Lay out an empty map: the sizes, the empty root and free stack, and
    /// the reserve's nodes linked into its stack first, magic last, because
    /// attachers spin on it.
    ///
    /// # Safety
    /// `ptr` addresses at least `raw_btree_file_size(..)` writable zeroed
    /// bytes.
    unsafe fn init_region(ptr: *mut u8, capacity: usize, key_size: usize, value_size: usize, tag: u64) {
        let hdr = ptr as *mut BTreeHeader;
        let geometry = node_geometry(key_size, value_size);
        let (pool, bump) = node_limits(capacity);
        for idx in bump..pool {
            let next = if idx + 1 < pool { idx + 1 } else { NIL };
            let link = size_of::<BTreeHeader>() + idx as usize * geometry.stride + geometry.children;
            unsafe { (ptr.add(link) as *mut u32).write(next) };
        }
        let reserve = if bump < pool { bump } else { NIL };
        unsafe {
            (*hdr).capacity = capacity as u64;
            (*hdr).key_size = key_size as u32;
            (*hdr).value_size = value_size as u32;
            (*hdr).layout_tag = tag;
            std::ptr::write(&raw mut (*hdr).root, AtomicU64::new(u64::from(NIL)));
            std::ptr::write(&raw mut (*hdr).free_head, AtomicU64::new(u64::from(NIL)));
            std::ptr::write(&raw mut (*hdr).reserve_head, AtomicU64::new(u64::from(reserve)));
            std::ptr::write_volatile(&raw mut (*hdr).magic, RAW_BTREE_MAGIC);
        }
    }

    /// Wrap an initialized region, refusing one built to another shape.
    fn from_region(
        file: File,
        mmap: MmapMut,
        capacity: usize,
        key_size: usize,
        value_size: usize,
        tag: u64,
    ) -> Result<Self, BTreeError> {
        let hdr = unsafe { &*(mmap.as_ptr() as *const BTreeHeader) };
        crate::layout::Mismatch::first(&[
            ("magic", hdr.magic, RAW_BTREE_MAGIC),
            ("capacity", hdr.capacity, capacity as u64),
            ("key size", u64::from(hdr.key_size), key_size as u64),
            ("value size", u64::from(hdr.value_size), value_size as u64),
            ("layout tag", hdr.layout_tag, tag),
        ])
        .map_err(BTreeError::LayoutMismatch)?;
        let (pool, bump_end) = node_limits(capacity);
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file),
            mmap,
            capacity,
            key_size,
            value_size,
            geometry: node_geometry(key_size, value_size),
            tag,
            pool,
            bump_end,
        })
    }

    #[inline]
    fn header(&self) -> &BTreeHeader {
        unsafe { &*(self.mmap.as_ptr() as *const BTreeHeader) }
    }

    #[inline]
    fn node(&self, idx: u32) -> *mut u8 {
        let off = size_of::<BTreeHeader>() + idx as usize * self.geometry.stride;
        unsafe { self.mmap.as_ptr().add(off) as *mut u8 }
    }

    /// Keys a node holds, from its control word, clamped to what its arrays
    /// can carry so a node a write reused under a search never indexes past
    /// them.
    #[inline]
    fn count(&self, idx: u32) -> usize {
        btree_cow::order_len(self.ctl(idx).load_lo())
    }

    #[inline]
    fn set_count(&self, idx: u32, count: usize) {
        unsafe { (self.node(idx).add(COUNT_AT) as *mut u16).write(count as u16) };
    }

    #[inline]
    fn is_leaf(&self, idx: u32) -> bool {
        unsafe { self.node(idx).add(LEAF_AT).read() != 0 }
    }

    #[inline]
    fn set_leaf(&self, idx: u32, leaf: bool) {
        unsafe { self.node(idx).add(LEAF_AT).write(leaf as u8) };
    }

    /// The control pair node `idx` starts with.
    #[inline]
    fn ctl(&self, idx: u32) -> &AtomicPair {
        // SAFETY: every node starts at a multiple of 16 past the 128-byte
        // header with its control pair, which is reached only as a pair.
        unsafe { AtomicPair::at(self.node(idx)) }
    }

    #[inline]
    fn key_ptr(&self, idx: u32, i: usize) -> *mut u8 {
        unsafe { self.node(idx).add(self.geometry.keys + i * self.key_size) }
    }

    #[inline]
    fn value_ptr(&self, idx: u32, i: usize) -> *mut u8 {
        unsafe { self.node(idx).add(self.geometry.values + i * self.value_size) }
    }

    #[inline]
    fn child_ptr(&self, idx: u32, i: usize) -> *mut u32 {
        unsafe { self.node(idx).add(self.geometry.children + i * size_of::<u32>()) as *mut u32 }
    }

    #[inline]
    fn key(&self, idx: u32, i: usize) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.key_ptr(idx, i), self.key_size) }
    }

    #[inline]
    fn child(&self, idx: u32, i: usize) -> u32 {
        unsafe { self.child_ptr(idx, i).read() }
    }

    #[inline]
    fn set_child(&self, idx: u32, i: usize, to: u32) {
        unsafe { self.child_ptr(idx, i).write(to) };
    }

    /// Copy entry `from` of node `src` over entry `to` of node `dst`.
    #[inline]
    fn copy_entry(&self, dst: u32, to: usize, src: u32, from: usize) {
        unsafe {
            std::ptr::copy(self.key_ptr(src, from), self.key_ptr(dst, to), self.key_size);
            std::ptr::copy(self.value_ptr(src, from), self.value_ptr(dst, to), self.value_size);
        }
    }

    #[inline]
    fn write_entry(&self, idx: u32, i: usize, key: &[u8], value: &[u8]) {
        unsafe {
            std::ptr::copy_nonoverlapping(key.as_ptr(), self.key_ptr(idx, i), self.key_size);
            std::ptr::copy_nonoverlapping(value.as_ptr(), self.value_ptr(idx, i), self.value_size);
        }
    }

    /// Copy the value at `pos` of node `idx` into the front of `out`.
    #[inline]
    fn copy_value_out(&self, idx: u32, pos: usize, out: &mut [u8]) {
        unsafe { std::ptr::copy_nonoverlapping(self.value_ptr(idx, pos), out.as_mut_ptr(), self.value_size) };
    }

    /// Nodes the map can hold.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn key_size(&self) -> usize {
        self.key_size
    }

    pub fn value_size(&self) -> usize {
        self.value_size
    }

    /// The tag this handle opened the map with.
    pub fn layout_tag(&self) -> u64 {
        self.tag
    }

    /// Where a node keeps its parts.
    pub fn geometry(&self) -> NodeGeometry {
        self.geometry
    }

    /// Entries in the map.
    pub fn len(&self) -> usize {
        self.header().len.load(Ordering::Acquire) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Nodes the bump cursor has handed out, those on the free stack
    /// included.
    pub fn node_count(&self) -> usize {
        self.header().node_count.load(Ordering::Acquire) as usize
    }

    /// A key argument of exactly the key size.
    fn sized_key(&self, key: &[u8]) -> Result<(), BTreeError> {
        if key.len() != self.key_size {
            return Err(BTreeError::InvalidConfig);
        }
        Ok(())
    }

    /// A value argument of exactly the value size.
    fn sized_value(&self, value: &[u8]) -> Result<(), BTreeError> {
        if value.len() != self.value_size {
            return Err(BTreeError::InvalidConfig);
        }
        Ok(())
    }

    /// Where `key` sits among the first `count` keys of node `idx`, and
    /// whether it is there: on a miss the position is the child to descend
    /// into, or where a leaf would take it.
    #[inline]
    fn search_in(&self, idx: u32, key: &[u8], count: usize) -> (usize, bool) {
        let (mut lo, mut hi) = (0usize, count.min(B));
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.key(idx, mid).cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return (mid, true),
            }
        }
        (lo, false)
    }

    /// Copy `key`'s value into `out`, at least the value size:
    /// `Ok(true)` with it copied, `Ok(false)` when the key is absent. A
    /// search never waits: it starts again only when a write published
    /// under it.
    pub fn get(&self, key: &[u8], out: &mut [u8]) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        if out.len() < self.value_size {
            return Err(BTreeError::InvalidConfig);
        }
        Ok(btree_cow::lookup(self, key, |idx, pos| self.copy_value_out(idx, pos, out)))
    }

    /// Whether `key` has an entry.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        Ok(btree_cow::lookup(self, key, |_, _| {}))
    }

    /// Insert or update, from any number of threads and processes at once.
    /// `Ok(true)` when it replaced a value, which it copies into `previous`
    /// when the caller wants it; a caller that does not passes `None` and
    /// reads only whether it replaced.
    pub fn insert(&self, key: &[u8], value: &[u8], mut previous: Option<&mut [u8]>) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        self.sized_value(value)?;
        if previous.as_deref().is_some_and(|p| p.len() < self.value_size) {
            return Err(BTreeError::InvalidConfig);
        }
        btree_cow::insert(self, key, value, |idx, pos| {
            if let Some(buf) = previous.as_deref_mut() {
                self.copy_value_out(idx, pos, buf);
            }
        })
    }

    /// Remove `key`, copying the value it held into `out` when it is long
    /// enough. `Ok(true)` when it was there. Any number of writers at once.
    pub fn remove(&self, key: &[u8], out: &mut [u8]) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        if out.len() < self.value_size {
            return Err(BTreeError::InvalidConfig);
        }
        btree_cow::remove(self, key, |idx, pos| self.copy_value_out(idx, pos, out))
    }

    /// Insert or update `key` only while `accept` takes what it holds:
    /// `None` when the key is absent, else its value's bytes. Returns
    /// whether the write landed; `Ok(false)` leaves the map as it was. No
    /// other write lands on the key between the check and the publish, from
    /// any number of threads and processes at once.
    pub fn insert_if(&self, key: &[u8], value: &[u8], mut accept: impl FnMut(Option<&[u8]>) -> bool) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        self.sized_value(value)?;
        let mut held = vec![0u8; self.value_size];
        btree_cow::insert_if(self, key, value, |_, _| {}, |entry| match entry {
            Some((idx, pos)) => {
                self.copy_value_out(idx, pos, &mut held);
                accept(Some(&held))
            }
            None => accept(None),
        })
        .map(|written| written.is_some())
    }

    /// Remove `key` only while `accept` takes its value's bytes. Returns
    /// whether it was removed; `Ok(false)` when the key is absent or `accept`
    /// turned the removal away, either of which leaves the map as it was.
    pub fn remove_if(&self, key: &[u8], mut accept: impl FnMut(&[u8]) -> bool) -> Result<bool, BTreeError> {
        self.sized_key(key)?;
        let mut held = vec![0u8; self.value_size];
        btree_cow::remove_if(self, key, |_, _| {}, |entry| match entry {
            Some((idx, pos)) => {
                self.copy_value_out(idx, pos, &mut held);
                accept(&held)
            }
            None => false,
        })
    }

    /// Copy the smallest key and its value into `key_out` and `value_out`,
    /// each at least its own size: `Ok(true)` when the map holds anything.
    pub fn first(&self, key_out: &mut [u8], value_out: &mut [u8]) -> Result<bool, BTreeError> {
        self.end_entry(Edge::Smallest, key_out, value_out)
    }

    /// Copy the largest key and its value out, as [`first`](Self::first).
    pub fn last(&self, key_out: &mut [u8], value_out: &mut [u8]) -> Result<bool, BTreeError> {
        self.end_entry(Edge::Largest, key_out, value_out)
    }

    /// The entry at one end of one published tree, copied out.
    fn end_entry(&self, edge: Edge, key_out: &mut [u8], value_out: &mut [u8]) -> Result<bool, BTreeError> {
        if key_out.len() < self.key_size || value_out.len() < self.value_size {
            return Err(BTreeError::InvalidConfig);
        }
        let h = self.header();
        loop {
            let seen = h.root.load(Ordering::Acquire);
            let mut idx = btree_cow::root_of(seen);
            let mut torn = false;
            let mut found = false;
            let mut depth = MAX_TREE_DEPTH;
            while idx != NIL {
                if idx >= self.pool || depth == 0 {
                    torn = true;
                    break;
                }
                depth -= 1;
                if self.is_leaf(idx) {
                    let order = self.ctl(idx).load_lo();
                    fence(Ordering::Acquire);
                    let count = btree_cow::order_len(order);
                    if count == 0 {
                        torn = true;
                        break;
                    }
                    let slot = btree_cow::slot_of(
                        order,
                        match edge {
                            Edge::Smallest => 0,
                            Edge::Largest => count - 1,
                        },
                    );
                    unsafe { std::ptr::copy_nonoverlapping(self.key_ptr(idx, slot), key_out.as_mut_ptr(), self.key_size) };
                    self.copy_value_out(idx, slot, value_out);
                    found = true;
                    break;
                }
                let word = self.ctl(idx).load_lo();
                fence(Ordering::Acquire);
                let count = btree_cow::order_len(word);
                idx = match edge {
                    Edge::Smallest => self.child(idx, 0),
                    Edge::Largest => self.child(idx, count),
                };
            }
            if !torn && btree_cow::unchanged(h, seen) {
                return Ok(found);
            }
            std::hint::spin_loop();
        }
    }

    /// Unpublish every entry: one CAS empties the map for every handle, and
    /// the old tree's nodes go back to the free stack.
    pub fn clear(&self) {
        btree_cow::clear(self);
    }

    /// Whether a key at or past the low bound.
    fn at_or_above_low(k: &[u8], low: std::ops::Bound<&[u8]>) -> bool {
        match low {
            std::ops::Bound::Unbounded => true,
            std::ops::Bound::Included(b) => k >= b,
            std::ops::Bound::Excluded(b) => k > b,
        }
    }

    /// Whether a key past the high bound, which ends the walk.
    fn above_high(k: &[u8], high: std::ops::Bound<&[u8]>) -> bool {
        match high {
            std::ops::Bound::Unbounded => false,
            std::ops::Bound::Included(b) => k > b,
            std::ops::Bound::Excluded(b) => k >= b,
        }
    }

    /// Whether the subtree left of `k` can hold anything in range. It
    /// holds keys below `k`, so only a `k` above the low bound admits it.
    fn low_admits_below(k: &[u8], low: std::ops::Bound<&[u8]>) -> bool {
        match low {
            std::ops::Bound::Unbounded => true,
            std::ops::Bound::Included(b) | std::ops::Bound::Excluded(b) => k > b,
        }
    }

    /// The entries in `low..high` in key order, at most `limit` of them,
    /// each as its own key and value bytes, from one published tree.
    ///
    /// A scan built from several calls is not a snapshot of the range: an
    /// entry can change between calls.
    ///
    /// `limit` bounds the work one call does, and with it the cost of a
    /// walk started again. A walk starts again from the root whenever a
    /// write publishes during it, so over a large range under steady writes
    /// an unbounded walk need never finish.
    pub fn range(
        &self,
        low: std::ops::Bound<&[u8]>,
        high: std::ops::Bound<&[u8]>,
        limit: usize,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        if limit == 0 {
            return Vec::new();
        }
        let h = self.header();
        // A leaf holds at least half of B entries but the root, so this is
        // room for every leaf one walk records, in one allocation.
        let mut leaves = Vec::with_capacity(self.len().min(limit) / (B / 2).max(1) + 2);
        loop {
            let seen = h.root.load(Ordering::Acquire);
            let mut out = Vec::new();
            let mut torn = false;
            let mut stop = false;
            leaves.clear();
            let root = btree_cow::root_of(seen);
            if root != NIL {
                self.walk_range(
                    root, None, low, high, limit, &mut out, &mut leaves, self.pool, MAX_TREE_DEPTH, &mut torn,
                    &mut stop,
                );
            }
            if !torn
                && leaves.iter().all(|&(idx, word)| self.ctl(idx).load() == word)
                && btree_cow::unchanged(h, seen)
            {
                return out;
            }
            out.clear();
            std::hint::spin_loop();
        }
    }

    /// In-order walk restricted to `low..high`, stopping at `limit`, each
    /// leaf read under one control pair, which `leaves` records so the caller
    /// can confirm every leaf still held what was copied from it, and cut to
    /// the bound `under` names, the parent and the position whose key bounds
    /// it.
    ///
    /// Every node index is bounds-guarded and the descent carries a depth
    /// budget, so a node a write freed and reused under the walk cannot send
    /// it out of range or round a cycle; either sets `torn` and the caller's
    /// root-word check discards the partial result.
    #[allow(clippy::too_many_arguments)]
    fn walk_range(
        &self,
        idx: u32,
        under: Option<(u32, usize)>,
        low: std::ops::Bound<&[u8]>,
        high: std::ops::Bound<&[u8]>,
        limit: usize,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
        leaves: &mut Vec<(u32, u128)>,
        cap: u32,
        depth: u32,
        torn: &mut bool,
        stop: &mut bool,
    ) {
        if *torn || *stop {
            return;
        }
        if idx >= cap || depth == 0 {
            *torn = true;
            return;
        }
        if self.is_leaf(idx) {
            let word = self.ctl(idx).load();
            leaves.push((idx, word));
            let order = match under {
                Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
                None => word as u64,
            };
            for i in 0..btree_cow::order_len(order) {
                let slot = btree_cow::slot_of(order, i);
                let k = self.key(idx, slot).to_vec();
                if Self::above_high(&k, high) {
                    *stop = true;
                    return;
                }
                if Self::at_or_above_low(&k, low) {
                    let mut value = vec![0u8; self.value_size];
                    // The node index is bounds-checked above and every slot
                    // an order word names is below `B`, so the slot is
                    // inside the region.
                    self.copy_value_out(idx, slot, &mut value);
                    out.push((k, value));
                    if out.len() >= limit {
                        *stop = true;
                        return;
                    }
                }
            }
            return;
        }
        // A sealed full inner node may be one an append split and its
        // splitter has not yet trimmed: cut to its parent's bound.
        let word = self.ctl(idx).load();
        fence(Ordering::Acquire);
        let count = btree_cow::order_len(match under {
            Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
            None => word as u64,
        });
        for i in 0..count {
            let k = self.key(idx, i).to_vec();
            if Self::low_admits_below(&k, low) {
                let c = self.child(idx, i);
                self.walk_range(c, Some((idx, i)), low, high, limit, out, leaves, cap, depth - 1, torn, stop);
                if *torn || *stop {
                    return;
                }
            }
            if Self::above_high(&k, high) {
                *stop = true;
                return;
            }
            if Self::at_or_above_low(&k, low) {
                let mut value = vec![0u8; self.value_size];
                // The node index is bounds-checked above and `i` is below
                // the clamped count, so the slot is inside the region.
                self.copy_value_out(idx, i, &mut value);
                out.push((k, value));
                if out.len() >= limit {
                    *stop = true;
                    return;
                }
            }
        }
        // The subtree right of the last key.
        let c = self.child(idx, count);
        self.walk_range(c, None, low, high, limit, out, leaves, cap, depth - 1, torn, stop);
    }

    pub fn flush(&self) -> Result<(), BTreeError> {
        self.mmap.flush()?;
        Ok(())
    }
}

impl CowNodes for RawConcurrentBTreeMap {
    type Key = [u8];
    type Value = [u8];
    type OwnedKey = Vec<u8>;

    #[inline]
    fn header(&self) -> &BTreeHeader {
        RawConcurrentBTreeMap::header(self)
    }

    #[inline]
    fn tree_limit(&self) -> u32 {
        self.capacity.min(NIL as usize) as u32
    }

    #[inline]
    fn pool(&self) -> u32 {
        self.pool
    }

    #[inline]
    fn bump_end(&self) -> u32 {
        self.bump_end
    }

    #[inline]
    fn link(&self, idx: u32) -> &AtomicU32 {
        // SAFETY: the first child slot is an aligned u32 inside the mapping.
        unsafe { &*(self.child_ptr(idx, 0) as *const AtomicU32) }
    }

    #[inline]
    fn ctl(&self, idx: u32) -> &AtomicPair {
        RawConcurrentBTreeMap::ctl(self, idx)
    }

    #[inline]
    fn copy_live(&self, from: u32, to: u32) {
        let count = RawConcurrentBTreeMap::count(self, from);
        let leaf = RawConcurrentBTreeMap::is_leaf(self, from);
        RawConcurrentBTreeMap::set_count(self, to, count);
        RawConcurrentBTreeMap::set_leaf(self, to, leaf);
        unsafe {
            std::ptr::copy_nonoverlapping(self.key_ptr(from, 0), self.key_ptr(to, 0), count * self.key_size);
            std::ptr::copy_nonoverlapping(self.value_ptr(from, 0), self.value_ptr(to, 0), count * self.value_size);
            if !leaf {
                std::ptr::copy_nonoverlapping(self.child_ptr(from, 0), self.child_ptr(to, 0), count + 1);
            }
        }
    }

    #[inline]
    fn count(&self, idx: u32) -> usize {
        RawConcurrentBTreeMap::count(self, idx)
    }

    #[inline]
    fn set_count(&self, idx: u32, count: usize) {
        RawConcurrentBTreeMap::set_count(self, idx, count);
    }

    #[inline]
    fn is_leaf(&self, idx: u32) -> bool {
        RawConcurrentBTreeMap::is_leaf(self, idx)
    }

    #[inline]
    fn set_leaf(&self, idx: u32, leaf: bool) {
        RawConcurrentBTreeMap::set_leaf(self, idx, leaf);
    }

    #[inline]
    fn child(&self, idx: u32, i: usize) -> u32 {
        RawConcurrentBTreeMap::child(self, idx, i)
    }

    #[inline]
    fn set_child(&self, idx: u32, i: usize, to: u32) {
        RawConcurrentBTreeMap::set_child(self, idx, i, to);
    }

    #[inline]
    fn search_in(&self, idx: u32, key: &[u8], count: usize) -> (usize, bool) {
        RawConcurrentBTreeMap::search_in(self, idx, key, count)
    }

    #[inline]
    fn order_between(&self, a: u32, i: usize, b: u32, j: usize) -> std::cmp::Ordering {
        self.key(a, i).cmp(self.key(b, j))
    }

    /// Binary search `key` over the slots `order` names in leaf `idx`; the
    /// meta word's live mask is not read for byte keys.
    #[inline]
    fn leaf_search(&self, idx: u32, key: &[u8], order: u64, _meta: u64) -> (usize, bool) {
        let (mut lo, mut hi) = (0usize, btree_cow::order_len(order));
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.key(idx, btree_cow::slot_of(order, mid)).cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return (mid, true),
            }
        }
        (lo, false)
    }

    #[inline]
    fn order_at(&self, idx: u32, i: usize, key: &[u8]) -> std::cmp::Ordering {
        self.key(idx, i).cmp(key)
    }

    #[inline]
    fn copy_entry(&self, dst: u32, to: usize, src: u32, from: usize) {
        RawConcurrentBTreeMap::copy_entry(self, dst, to, src, from);
    }

    #[inline]
    fn copy_entries(&self, dst: u32, to: usize, src: u32, from: usize, n: usize) {
        unsafe {
            std::ptr::copy(self.key_ptr(src, from), self.key_ptr(dst, to), n * self.key_size);
            std::ptr::copy(self.value_ptr(src, from), self.value_ptr(dst, to), n * self.value_size);
        }
    }

    #[inline]
    fn copy_children(&self, dst: u32, to: usize, src: u32, from: usize, n: usize) {
        unsafe { std::ptr::copy(self.child_ptr(src, from), self.child_ptr(dst, to), n) };
    }

    #[inline]
    fn write_entry(&self, idx: u32, i: usize, key: &[u8], value: &[u8]) {
        RawConcurrentBTreeMap::write_entry(self, idx, i, key, value);
    }

    #[inline]
    fn write_value(&self, idx: u32, i: usize, value: &[u8]) {
        unsafe { std::ptr::copy_nonoverlapping(value.as_ptr(), self.value_ptr(idx, i), self.value_size) };
    }

    #[inline]
    fn key_at(&self, idx: u32, i: usize) -> Vec<u8> {
        self.key(idx, i).to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file for one test, removed when the test ends; declared before the
    /// primitive that maps it so it drops after it.
    fn tmp(name: &str) -> crate::test_paths::TmpFile {
        crate::test_paths::TmpFile::new(format!("subetha-raw-concurrent-btree-{name}-{}.bin", std::process::id()))
    }

    /// A conditional write lands only on the bytes it expects, a conditional
    /// removal only on the bytes it expects, and a refusal changes nothing.
    #[test]
    fn raw_conditional_writes_land_only_on_what_they_expect() {
        let path = tmp("cond");
        let map = RawConcurrentBTreeMap::create(&path, 256, 4, 4, 0).unwrap();
        let key = 7u32.to_le_bytes();
        assert!(map.insert_if(&key, &1u32.to_le_bytes(), |held| held.is_none()).unwrap());
        assert!(!map.insert_if(&key, &2u32.to_le_bytes(), |held| held.is_none()).unwrap());
        assert!(!map.insert_if(&key, &2u32.to_le_bytes(), |held| held == Some(&9u32.to_le_bytes()[..])).unwrap());
        assert!(map.insert_if(&key, &2u32.to_le_bytes(), |held| held == Some(&1u32.to_le_bytes()[..])).unwrap());
        assert!(!map.remove_if(&key, |v| v == 1u32.to_le_bytes()).unwrap(), "a removal expecting old bytes is refused");
        assert!(map.remove_if(&key, |v| v == 2u32.to_le_bytes()).unwrap());
        assert!(!map.remove_if(&key, |_| true).unwrap(), "an absent key removes nothing");
    }

    /// A four-byte key in the order the map sorts by: big-endian, so the
    /// bytes rise with the number.
    fn key_of(n: u32) -> [u8; 4] {
        n.to_be_bytes()
    }

    /// A map holding `n` big-endian keys, each valued with the same number
    /// so a walk's order can be read off the values too.
    fn filled(name: &str, n: u32) -> (RawConcurrentBTreeMap, crate::test_paths::TmpFile) {
        let path = tmp(name);
        let map = RawConcurrentBTreeMap::create(&path, 256, 4, 4, 0).expect("the map is created");
        for i in 0..n {
            map.insert(&key_of(i), &key_of(i), None).expect("a key lands");
        }
        (map, path)
    }

    fn numbers(entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u32> {
        entries
            .iter()
            .map(|(k, _)| u32::from_be_bytes(k[..].try_into().expect("a four-byte key")))
            .collect()
    }

    #[test]
    fn a_range_walks_the_whole_map_in_key_order_across_several_nodes() {
        // Past one node's worth, so the walk has to descend rather than
        // read a single leaf.
        let (map, _p) = filled("range-all", 200);
        let all = map.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, 1000);
        assert_eq!(all.len(), 200, "every key is walked");
        assert_eq!(numbers(&all), (0..200).collect::<Vec<_>>(), "in key order");
        assert_eq!(all[7].1, key_of(7), "each key keeps its own value");
    }

    #[test]
    fn a_range_honours_both_bounds_and_the_limit() {
        let (map, _p) = filled("range-bounds", 100);
        let lo = key_of(10);
        let hi = key_of(20);

        let included = map.range(
            std::ops::Bound::Included(&lo[..]),
            std::ops::Bound::Included(&hi[..]),
            1000,
        );
        assert_eq!(numbers(&included), (10..=20).collect::<Vec<_>>());

        let excluded = map.range(
            std::ops::Bound::Excluded(&lo[..]),
            std::ops::Bound::Excluded(&hi[..]),
            1000,
        );
        assert_eq!(numbers(&excluded), (11..20).collect::<Vec<_>>());

        let limited = map.range(
            std::ops::Bound::Included(&lo[..]),
            std::ops::Bound::Unbounded,
            5,
        );
        assert_eq!(numbers(&limited), (10..15).collect::<Vec<_>>(), "the limit stops the walk");

        assert!(
            map.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, 0).is_empty(),
            "a limit of zero walks nothing"
        );
    }

    #[test]
    fn the_geometry_puts_the_parts_where_a_node_can_hold_them() {
        let g = node_geometry(4, 8);
        assert_eq!(g.keys, 24);
        assert_eq!(g.children, 24 + 15 * 4);
        assert_eq!(g.values, g.children + 16 * 4);
        assert_eq!(g.stride, (g.values + 15 * 8).next_multiple_of(16));
        // A key size that leaves the children unaligned is padded up, and
        // every stride keeps the next node's control pair 16-byte aligned.
        let odd = node_geometry(3, 1);
        assert_eq!(odd.children % 4, 0);
        assert!(odd.children >= 24 + 15 * 3);
        assert_eq!(odd.stride % 16, 0);
    }

    #[test]
    fn entries_come_back_and_an_absent_key_says_so() {
        let path = tmp("round-trip");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 8, 1).unwrap();
        assert!(map.is_empty());
        let mut out = [0u8; 8];
        let mut previous = [0u8; 8];
        assert!(!map.get(&key_of(1), &mut out).unwrap());
        assert!(!map.insert(&key_of(1), &[1u8; 8], Some(&mut previous)).unwrap());
        assert_eq!(map.len(), 1);
        assert!(map.get(&key_of(1), &mut out).unwrap());
        assert_eq!(out, [1u8; 8]);
        assert!(map.insert(&key_of(1), &[2u8; 8], Some(&mut previous)).unwrap(), "the second insert replaces");
        assert_eq!(previous, [1u8; 8]);
        assert_eq!(map.len(), 1, "a replacement is not a new entry");
        assert!(map.get(&key_of(1), &mut out).unwrap());
        assert_eq!(out, [2u8; 8]);
        assert!(map.contains_key(&key_of(1)).unwrap());
        assert!(!map.contains_key(&key_of(2)).unwrap());
        assert!(matches!(map.insert(&[0u8; 3], &[0u8; 8], Some(&mut previous)).unwrap_err(), BTreeError::InvalidConfig));
        assert!(matches!(map.insert(&key_of(1), &[0u8; 7], Some(&mut previous)).unwrap_err(), BTreeError::InvalidConfig));
        assert!(matches!(map.get(&key_of(1), &mut [0u8; 7]).unwrap_err(), BTreeError::InvalidConfig));
        // A caller that does not want the value it replaced says so.
        assert!(map.insert(&key_of(1), &[3u8; 8], None).unwrap(), "still a replacement");
        assert!(map.get(&key_of(1), &mut out).unwrap());
        assert_eq!(out, [3u8; 8]);
        assert!(!map.insert(&key_of(2), &[4u8; 8], None).unwrap(), "and a fresh key is still fresh");
    }

    #[test]
    fn a_tree_deeper_than_one_node_keeps_every_key() {
        let path = tmp("deep");
        let map = RawConcurrentBTreeMap::create(&path, 256, 4, 8, 0).unwrap();
        let mut previous = [0u8; 8];
        // Enough to split the root more than once: B is 15.
        for n in 0..500u32 {
            assert!(!map.insert(&key_of(n), &u64::from(n).to_le_bytes(), Some(&mut previous)).unwrap(), "{n} is new");
        }
        assert_eq!(map.len(), 500);
        assert!(map.node_count() > 1, "the tree grew past one node");
        let mut out = [0u8; 8];
        for n in 0..500u32 {
            assert!(map.get(&key_of(n), &mut out).unwrap(), "{n} is present");
            assert_eq!(u64::from_le_bytes(out), u64::from(n));
        }
        assert!(!map.get(&key_of(500), &mut out).unwrap());
    }

    #[test]
    fn keys_are_ordered_as_bytes_so_big_endian_numbers_sort_numerically() {
        let path = tmp("order");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 4, 0).unwrap();
        let mut previous = [0u8; 4];
        // Inserted out of order, including a pair whose little-endian bytes
        // would sort the other way round.
        for n in [300u32, 1, 256, 2, 65536] {
            map.insert(&key_of(n), &n.to_be_bytes(), Some(&mut previous)).unwrap();
        }
        // A walk of the leftmost path reaches the smallest key, first in its
        // leaf's order word.
        let mut idx = btree_cow::root_of(map.header().root.load(Ordering::Acquire));
        while !map.is_leaf(idx) {
            idx = map.child(idx, 0);
        }
        let first = btree_cow::slot_of(map.ctl(idx).load_lo(), 0);
        assert_eq!(map.key(idx, first), key_of(1), "the smallest key sits leftmost");
    }

    #[test]
    fn a_second_handle_reads_what_the_first_wrote_and_another_shape_is_refused() {
        let path = tmp("attach");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 8, 7).unwrap();
        let mut previous = [0u8; 8];
        map.insert(&key_of(42), &[9u8; 8], Some(&mut previous)).unwrap();
        let again = RawConcurrentBTreeMap::open(&path, 64, 4, 8, 7).unwrap();
        let mut out = [0u8; 8];
        assert!(again.get(&key_of(42), &mut out).unwrap());
        assert_eq!(out, [9u8; 8]);
        assert!(matches!(
            RawConcurrentBTreeMap::open(&path, 64, 4, 8, 8).unwrap_err(),
            BTreeError::LayoutMismatch(crate::layout::Mismatch { field: "layout tag", found: 7, wanted: 8 }),
        ));
        assert!(matches!(
            RawConcurrentBTreeMap::open(&path, 64, 8, 8, 7).unwrap_err(),
            BTreeError::LayoutMismatch(m) if m == crate::layout::Mismatch::new(
                "length",
                raw_btree_file_size(64, 4, 8) as u64,
                raw_btree_file_size(64, 8, 8) as u64,
            ),
        ));
        assert!(matches!(
            RawConcurrentBTreeMap::open(&path, 32, 4, 8, 7).unwrap_err(),
            BTreeError::LayoutMismatch(crate::layout::Mismatch { field: "capacity", found: 64, wanted: 32 }),
        ));
        assert!(matches!(RawConcurrentBTreeMap::create(&path, 64, 0, 8, 7).unwrap_err(), BTreeError::InvalidConfig));
    }

    #[test]
    fn a_full_map_refuses_the_insert_that_needs_a_node_it_has_not_got() {
        let path = tmp("full");
        let map = RawConcurrentBTreeMap::create(&path, 1, 4, 4, 0).unwrap();
        let mut previous = [0u8; 4];
        for n in 0..B as u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), Some(&mut previous)).unwrap();
        }
        assert_eq!(map.len(), B);
        assert!(
            matches!(
                map.insert(&key_of(B as u32), &[0u8; 4], Some(&mut previous)).unwrap_err(),
                BTreeError::Full
            ),
            "the root is full and there is no node for the split"
        );
    }

    #[test]
    fn a_removal_takes_the_entry_and_leaves_the_rest_findable() {
        let path = tmp("remove-small");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 8, 0).unwrap();
        let mut previous = [0u8; 8];
        let mut out = [0u8; 8];
        assert!(!map.remove(&key_of(1), &mut out).unwrap(), "an absent key removes nothing");
        for n in 0..10u32 {
            map.insert(&key_of(n), &u64::from(n).to_le_bytes(), Some(&mut previous)).unwrap();
        }
        assert!(map.remove(&key_of(4), &mut out).unwrap());
        assert_eq!(u64::from_le_bytes(out), 4);
        assert_eq!(map.len(), 9);
        assert!(!map.get(&key_of(4), &mut out).unwrap());
        assert!(!map.remove(&key_of(4), &mut out).unwrap(), "the second removal finds nothing");
        for n in (0..10u32).filter(|n| *n != 4) {
            assert!(map.get(&key_of(n), &mut out).unwrap(), "{n} survived");
            assert_eq!(u64::from_le_bytes(out), u64::from(n));
        }
    }

    #[test]
    fn every_key_can_be_removed_from_a_deep_tree_in_any_order() {
        let path = tmp("remove-deep");
        let map = RawConcurrentBTreeMap::create(&path, 512, 4, 8, 0).unwrap();
        let mut previous = [0u8; 8];
        let mut out = [0u8; 8];
        const COUNT: u32 = 400;
        for n in 0..COUNT {
            map.insert(&key_of(n), &u64::from(n).to_le_bytes(), Some(&mut previous)).unwrap();
        }
        assert!(map.node_count() > 3, "the tree has interior nodes to merge and borrow from");

        // Take them out in an order that walks the tree rather than
        // draining one end: every third, then the rest.
        let mut removed = 0u64;
        for n in (0..COUNT).step_by(3) {
            assert!(map.remove(&key_of(n), &mut out).unwrap(), "{n} was there");
            assert_eq!(u64::from_le_bytes(out), u64::from(n));
            removed += 1;
            assert_eq!(map.len() as u64, u64::from(COUNT) - removed);
        }
        for n in 0..COUNT {
            let expected = !n.is_multiple_of(3);
            assert_eq!(map.get(&key_of(n), &mut out).unwrap(), expected, "{n} after the first pass");
        }
        for n in 0..COUNT {
            if n.is_multiple_of(3) {
                continue;
            }
            assert!(map.remove(&key_of(n), &mut out).unwrap(), "{n} was still there");
            assert_eq!(u64::from_le_bytes(out), u64::from(n));
        }
        assert!(map.is_empty(), "every key came out");
        for n in 0..COUNT {
            assert!(!map.get(&key_of(n), &mut out).unwrap(), "{n} is gone");
        }
        // An empty tree takes entries again.
        map.insert(&key_of(7), &7u64.to_le_bytes(), Some(&mut previous)).unwrap();
        assert!(map.get(&key_of(7), &mut out).unwrap());
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn the_ends_of_the_map_are_its_smallest_and_largest_keys() {
        let path = tmp("ends");
        let map = RawConcurrentBTreeMap::create(&path, 128, 4, 8, 0).unwrap();
        let mut previous = [0u8; 8];
        let mut key_out = [0u8; 4];
        let mut value_out = [0u8; 8];
        assert!(!map.first(&mut key_out, &mut value_out).unwrap(), "an empty map has no ends");
        assert!(!map.last(&mut key_out, &mut value_out).unwrap());
        for n in [50u32, 3, 900, 1, 77, 65536] {
            map.insert(&key_of(n), &u64::from(n).to_le_bytes(), Some(&mut previous)).unwrap();
        }
        assert!(map.first(&mut key_out, &mut value_out).unwrap());
        assert_eq!(u32::from_be_bytes(key_out), 1);
        assert_eq!(u64::from_le_bytes(value_out), 1);
        assert!(map.last(&mut key_out, &mut value_out).unwrap());
        assert_eq!(u32::from_be_bytes(key_out), 65536);
        assert_eq!(u64::from_le_bytes(value_out), 65536);
        let mut out = [0u8; 8];
        map.remove(&key_of(1), &mut out).unwrap();
        assert!(map.first(&mut key_out, &mut value_out).unwrap());
        assert_eq!(u32::from_be_bytes(key_out), 3, "the next smallest takes its place");
    }

    #[test]
    fn a_removal_hands_its_nodes_back_for_reuse() {
        let path = tmp("reuse");
        // A node below the root carries at least T - 1 keys, so 300 of them
        // need about 43 nodes at worst; 128 leaves the fill room to spare.
        let map = RawConcurrentBTreeMap::create(&path, 128, 4, 4, 0).unwrap();
        let mut previous = [0u8; 4];
        let mut out = [0u8; 4];
        for n in 0..300u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), Some(&mut previous)).unwrap();
        }
        for n in 0..300u32 {
            map.remove(&key_of(n), &mut out).unwrap();
        }
        assert!(map.is_empty());
        // The removes' merges copy nodes too, so the high water is read once
        // every node has gone back.
        let high_water = map.node_count();
        // Refilling reuses the freed nodes rather than asking for more.
        for n in 0..300u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), Some(&mut previous)).unwrap();
        }
        assert_eq!(map.node_count(), high_water, "the second fill took no node the removes gave back");
        assert_eq!(map.len(), 300);
    }

    /// A splitter that stops after its append publishes and before its trim,
    /// as the typed map's test: the range walk, every get and the last entry
    /// each see every key once.
    #[test]
    fn an_append_split_left_untrimmed_reads_true() {
        use std::ops::Bound::Unbounded;
        let path = tmp("untrimmed");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 4, 0).unwrap();
        // A root over two leaves, the right one full with 8..=22.
        for n in 0..23u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), None).unwrap();
        }
        {
            let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::BeforeTrim);
            assert!(!map.insert(&key_of(23), &23u32.to_be_bytes(), None).unwrap());
        }
        let keys: Vec<Vec<u8>> = map.range(Unbounded, Unbounded, 100).into_iter().map(|(k, _)| k).collect();
        let want: Vec<Vec<u8>> = (0..24u32).map(|n| key_of(n).to_vec()).collect();
        assert_eq!(keys, want, "the range walk saw a key twice, or missed one");
        let mut out = [0u8; 4];
        for n in 0..24u32 {
            assert!(map.get(&key_of(n), &mut out).unwrap(), "get({n})");
            assert_eq!(out, n.to_be_bytes());
        }
        assert!(!map.get(&key_of(24), &mut out).unwrap());
        let mut last = [0u8; 4];
        assert!(map.last(&mut last, &mut out).unwrap());
        assert_eq!(last, key_of(23));
        assert_eq!(map.len(), 24);
    }

    #[test]
    fn a_clear_empties_the_map_for_every_handle() {
        let path = tmp("clear");
        let map = RawConcurrentBTreeMap::create(&path, 64, 4, 4, 0).unwrap();
        let again = RawConcurrentBTreeMap::open(&path, 64, 4, 4, 0).unwrap();
        let mut previous = [0u8; 4];
        for n in 0..40u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), Some(&mut previous)).unwrap();
        }
        assert_eq!(again.len(), 40);
        map.clear();
        assert!(again.is_empty());
        let mut out = [0u8; 4];
        assert!(!again.get(&key_of(1), &mut out).unwrap());
        map.insert(&key_of(7), &7u32.to_be_bytes(), Some(&mut previous)).unwrap();
        assert!(again.get(&key_of(7), &mut out).unwrap());
        assert_eq!(u32::from_be_bytes(out), 7);
    }

    /// Writers on two handles of one file, each inserting and removing its
    /// own keys at once, end with exactly the entries they left.
    #[test]
    fn writers_on_two_handles_at_once_lose_nothing() {
        let path = tmp("two-writers");
        let a = RawConcurrentBTreeMap::create(&path, 4096, 4, 4, 0).unwrap();
        let b = RawConcurrentBTreeMap::open(&path, 4096, 4, 4, 0).unwrap();
        std::thread::scope(|s| {
            for (map, base) in [(&a, 0u32), (&b, 1_000_000u32)] {
                s.spawn(move || {
                    let mut out = [0u8; 4];
                    for n in base..base + 2000 {
                        assert!(!map.insert(&key_of(n), &n.to_be_bytes(), None).unwrap());
                    }
                    for n in (base..base + 2000).step_by(2) {
                        assert!(map.remove(&key_of(n), &mut out).unwrap());
                        assert_eq!(u32::from_be_bytes(out), n);
                    }
                });
            }
        });
        let want: Vec<u32> = (1..2000).step_by(2).chain((1_000_001..1_002_000).step_by(2)).collect();
        assert_eq!(numbers(&a.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, usize::MAX)), want);
        assert_eq!(b.len(), want.len());
    }

    /// A full map still removes every entry, drawing on the reserve.
    #[test]
    fn a_full_map_still_empties() {
        let path = tmp("full-empties");
        let map = RawConcurrentBTreeMap::create(&path, 8, 4, 4, 0).unwrap();
        let mut n = 0u32;
        let refusal = loop {
            match map.insert(&key_of(n), &n.to_be_bytes(), None) {
                Ok(_) => n += 1,
                Err(e) => break e,
            }
        };
        assert!(matches!(refusal, BTreeError::Full), "the fill ended on {refusal:?}, not Full");
        let mut out = [0u8; 4];
        for k in 0..n {
            assert!(map.remove(&key_of(k), &mut out).unwrap(), "remove {k} of a full map");
        }
        assert!(map.is_empty());
    }

    /// A write stopped before its CAS changes nothing anyone sees.
    #[test]
    fn a_write_stopped_before_its_swap_holds_up_nobody() {
        let path = tmp("stopped");
        let map = RawConcurrentBTreeMap::create(&path, 256, 4, 4, 0).unwrap();
        for n in 0..200u32 {
            map.insert(&key_of(n), &n.to_be_bytes(), None).unwrap();
        }
        btree_cow::stop_a_write(&map, &key_of(9)[..], &[0u8; 4][..]);
        let mut out = [0u8; 4];
        assert!(map.get(&key_of(9), &mut out).unwrap());
        assert_eq!(u32::from_be_bytes(out), 9);
        assert!(map.insert(&key_of(9), &[1u8; 4], None).unwrap());
        assert!(map.remove(&key_of(3), &mut out).unwrap());
        assert_eq!(map.len(), 199);
    }

    /// Clears racing writers that insert in place leave a length that counts
    /// exactly the entries the map holds, and a last clear empties it.
    #[test]
    fn clears_racing_writes_in_place_keep_the_length_true() {
        use std::sync::Arc;

        let path = tmp("clear-race");
        let map = Arc::new(RawConcurrentBTreeMap::create(&path, 4096, 4, 4, 0).unwrap());
        let writers: Vec<_> = (0..2u32)
            .map(|w| {
                let map = Arc::clone(&map);
                std::thread::spawn(move || {
                    let base = w * 100_000;
                    for _ in 0..40 {
                        for n in base..base + 300 {
                            map.insert(&key_of(n), &key_of(n), None).unwrap();
                        }
                    }
                })
            })
            .collect();
        let clearer = {
            let map = Arc::clone(&map);
            std::thread::spawn(move || {
                for _ in 0..40 {
                    map.clear();
                    std::thread::yield_now();
                }
            })
        };
        for w in writers {
            w.join().unwrap();
        }
        clearer.join().unwrap();
        let held = map.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, usize::MAX);
        assert_eq!(map.len(), held.len(), "the length counts what the map holds");
        assert!(held.iter().all(|(k, v)| k == v), "every entry holds its own key");
        map.clear();
        assert_eq!(map.len(), 0);
        assert!(map.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, usize::MAX).is_empty());
    }
}
