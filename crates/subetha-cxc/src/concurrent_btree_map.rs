//! `ConcurrentBTreeMap` - cross-process MMF B-tree ordered map.
//!
//! A cross-process MMF ordered key/value map with a cache-friendly layout:
//! each node packs up to `B` sorted keys (fanout `B + 1`), so a lookup
//! touches ~`log_{B+1}(N)` nodes. The per-node binary search reads a
//! contiguous key array (prefetcher-friendly) rather than chasing scattered
//! single-cache-line nodes, which is what wins once the map far exceeds L3
//! and lookups go to RAM. It is the substrate's ordered-map primitive.
//!
//! Minimum degree `T = 8` => up to `B = 2T - 1 = 15` keys per node, `2T = 16`
//! children. Insert uses CLRS proactive top-down splitting (full children
//! are split before descent), so it is single-pass and never overflows.
//!
//! Storage: self-contained MMF `[BTreeHeader | BTreeNode array]`. An insert,
//! replace or remove a leaf can take lands in place in that leaf, published
//! by one CAS of its control pair; every other write copies the nodes it
//! changes and publishes the new tree by one CAS on the header's root word
//! (see [`btree_cow`](crate::btree_cow)). Any number of threads and
//! processes write at once, a search never waits, and a writer that dies
//! before its CAS leaves the tree as it was.

use std::fs::File;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};

use memmap2::{MmapMut, MmapOptions};

use crate::atomic_pair::{self, AtomicPair};
use crate::btree_cow::{self, CowNodes};

/// Minimum degree.
pub const T: usize = 8;
/// Max keys per node.
pub const B: usize = 2 * T - 1; // 15

/// Descent budget for a walk. Every node below the root holds at least
/// `T - 1` keys, so a tree addressed by `u32` node indices is at most about
/// eleven levels deep; a walk that goes further is reading nodes a write
/// freed and reused under it, and the budget stops it following a cycle.
pub(crate) const MAX_TREE_DEPTH: u32 = 64;
/// Sentinel "no node".
pub const NIL: u32 = u32::MAX;

pub const BTREE_MAGIC: u64 = 0x4254_5245_4549_4C31; // "BTREEIL1"

#[repr(C, align(64))]
pub struct BTreeHeader {
    pub magic: u64,
    /// The root node's index in the low 32 bits and a generation in the high
    /// 32; every published write swaps it by one CAS.
    pub root: AtomicU64,
    pub capacity: u64,
    pub len: AtomicU64,
    /// Free-node stack: the top node's index in the low 32 bits and a tag
    /// each push and pop advances in the high 32. A free node names the next
    /// through its first child.
    pub free_head: AtomicU64,
    /// Nodes the bump cursor has handed out.
    pub node_count: AtomicU32,
    /// Nodes the published tree uses; a write that would take it past the
    /// capacity is refused.
    pub live: AtomicU32,
    /// Bytes per key.
    pub key_size: u32,
    /// Bytes per value.
    pub value_size: u32,
    /// A tag the creator chose for the key and value types; an open that
    /// states another is refused.
    pub layout_tag: u64,
    /// The reserve, a stack as `free_head` is, of nodes only removes take.
    pub reserve_head: AtomicU64,
    _pad1: [u64; 7],
}

const _: () = {
    assert!(size_of::<BTreeHeader>() == 128);
};

#[repr(C)]
pub struct BTreeNode<K: Copy + Ord + Default + 'static, V: Copy + Default + 'static> {
    /// A leaf's order word and meta word (see
    /// [`btree_cow`](crate::btree_cow)); the first 16 bytes of every node.
    ctl: AtomicPair,
    pub count: u16,
    pub is_leaf: u8,
    _pad: [u8; 5],
    pub keys: [K; B],
    pub children: [u32; B + 1],
    pub values: [V; B],
}

// A leaf of four-byte keys is searched by loading the 64 bytes from its
// keys, which end inside the node whatever its values.
const _: () = assert!(std::mem::offset_of!(BTreeNode<u32, ()>, keys) + 64 <= size_of::<BTreeNode<u32, ()>>());

/// `key` as a four-byte unsigned integer when `K` is `u32`: the keys a leaf
/// compares sixteen lanes at a time.
#[inline(always)]
fn as_u32<K: 'static>(key: &K) -> Option<u32> {
    (key as &dyn std::any::Any).downcast_ref::<u32>().copied()
}

/// The single-writer tree's error type, shared by this one.
pub use crate::shared_btree_map::BTreeError;

/// Bytes the file holds for a tree of `capacity` nodes: the header, the
/// tree's nodes, and the nodes writes copy into.
pub fn btree_file_size<K, V>(capacity: usize) -> usize
where
    K: Copy + Ord + Default + 'static,
    V: Copy + Default + 'static,
{
    size_of::<BTreeHeader>() + btree_cow::pool_nodes(capacity) * size_of::<BTreeNode<K, V>>()
}

pub struct ConcurrentBTreeMap<K: Copy + Ord + Default + 'static, V: Copy + Default + 'static> {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    raw_ptr: *mut u8,
    capacity: usize,
    /// Nodes the file holds.
    pool: u32,
    /// Where the bump cursor stops.
    bump_end: u32,
    _phantom: std::marker::PhantomData<(K, V)>,
    header_sidecar: subetha_core::HandshakeHeader,
    ring_sidecar: Box<subetha_core::ObservationRing>,
}

unsafe impl<K: Copy + Ord + Default + Send + 'static, V: Copy + Default + Send + 'static> Send
    for ConcurrentBTreeMap<K, V>
{
}
unsafe impl<K: Copy + Ord + Default + Sync + 'static, V: Copy + Default + Sync + 'static> Sync
    for ConcurrentBTreeMap<K, V>
{
}

impl<K: Copy + Ord + Default + Send + Sync + 'static, V: Copy + Default + Send + Sync + 'static>
    subetha_sidecar::AdaptiveInstance for ConcurrentBTreeMap<K, V>
{
    fn header(&self) -> &subetha_core::HandshakeHeader { &self.header_sidecar }
    fn ring(&self) -> &subetha_core::ObservationRing { &self.ring_sidecar }
    fn make_policy(&self) -> Box<dyn subetha_sidecar::Policy> {
        Box::new(subetha_sidecar::NoMigrationPolicy)
    }
}

/// `capacity`'s node counts as `u32` indices, short of [`NIL`].
fn node_limits(capacity: usize) -> (u32, u32) {
    let clamp = |n: usize| n.min(NIL as usize) as u32;
    (clamp(btree_cow::pool_nodes(capacity)), clamp(btree_cow::bump_nodes(capacity)))
}

/// Refuse a processor with no lock-free 16-byte swap, which a leaf's control
/// pair is published by.
pub(crate) fn pairs_supported() -> Result<(), BTreeError> {
    if atomic_pair::supported() {
        Ok(())
    } else {
        Err(BTreeError::IoError(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "this processor has no lock-free 16-byte swap",
        )))
    }
}

impl<K: Copy + Ord + Default + 'static, V: Copy + Default + 'static> ConcurrentBTreeMap<K, V> {
    /// Obtain the map at `path`, initializing an empty one if the path
    /// does not yet exist and attaching to it if it does. Attaching
    /// leaves the live tree in place; a region built with a different
    /// capacity is a `LayoutMismatch`. [`reset`](Self::reset)
    /// reinitializes.
    pub fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, BTreeError> {
        if capacity < 1 {
            return Err(BTreeError::InvalidConfig);
        }
        pairs_supported()?;
        let (file, mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            btree_file_size::<K, V>(capacity),
            |ptr| unsafe { Self::init_region(ptr, capacity) },
            |ptr| unsafe { (*(ptr as *const BTreeHeader)).magic },
            BTREE_MAGIC,
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, BTreeError::LayoutMismatch))?;
        Self::from_region(file, mmap, capacity)
    }

    /// Truncate the map at `path` and initialize an empty one,
    /// discarding the tree live peers share. For a caller that knows it
    /// owns the path.
    pub fn reset(path: impl AsRef<Path>, capacity: usize) -> Result<Self, BTreeError> {
        if capacity < 1 {
            return Err(BTreeError::InvalidConfig);
        }
        pairs_supported()?;
        let (file, mmap) = crate::mmf_attach::reset(
            path.as_ref(),
            btree_file_size::<K, V>(capacity),
            |ptr| unsafe { Self::init_region(ptr, capacity) },
        )?;
        Self::from_region(file, mmap, capacity)
    }

    /// Lay out an empty tree: capacity, the empty root and free stack, and
    /// the reserve's nodes linked into its stack first, magic last, because
    /// attachers spin on it.
    ///
    /// # Safety
    /// `ptr` addresses at least `btree_file_size::<K, V>(capacity)`
    /// writable zeroed bytes.
    unsafe fn init_region(ptr: *mut u8, capacity: usize) {
        let hdr = ptr as *mut BTreeHeader;
        let (pool, bump) = node_limits(capacity);
        let node = |idx: u32| unsafe {
            ptr.add(size_of::<BTreeHeader>() + idx as usize * size_of::<BTreeNode<K, V>>()) as *mut BTreeNode<K, V>
        };
        for idx in bump..pool {
            let next = if idx + 1 < pool { idx + 1 } else { NIL };
            unsafe { (*node(idx)).children[0] = next };
        }
        let reserve = if bump < pool { bump } else { NIL };
        unsafe {
            (*hdr).capacity = capacity as u64;
            (*hdr).key_size = size_of::<K>() as u32;
            (*hdr).value_size = size_of::<V>() as u32;
            (*hdr).layout_tag = 0;
            std::ptr::write(&raw mut (*hdr).root, AtomicU64::new(u64::from(NIL)));
            std::ptr::write(&raw mut (*hdr).free_head, AtomicU64::new(u64::from(NIL)));
            std::ptr::write(&raw mut (*hdr).reserve_head, AtomicU64::new(u64::from(reserve)));
            std::ptr::write_volatile(&raw mut (*hdr).magic, BTREE_MAGIC);
        }
    }

    /// Wrap an initialized region, refusing one built with a different
    /// capacity or payload type. A size field at zero records nothing and
    /// constrains nothing; one that is set must be this type's.
    fn from_region(file: File, mut mmap: MmapMut, capacity: usize) -> Result<Self, BTreeError> {
        let hdr = unsafe { &*(mmap.as_ptr() as *const BTreeHeader) };
        crate::layout::Mismatch::first(&[
            ("magic", hdr.magic, BTREE_MAGIC),
            ("capacity", hdr.capacity, capacity as u64),
            crate::layout::Mismatch::recorded("key size", u64::from(hdr.key_size), size_of::<K>() as u64),
            crate::layout::Mismatch::recorded("value size", u64::from(hdr.value_size), size_of::<V>() as u64),
            ("layout tag", hdr.layout_tag, 0),
        ])
        .map_err(BTreeError::LayoutMismatch)?;
        let raw_ptr = mmap.as_mut_ptr();
        let (pool, bump_end) = node_limits(capacity);
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file), mmap, raw_ptr, capacity, pool, bump_end,
            _phantom: std::marker::PhantomData,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    pub fn open(path: impl AsRef<Path>, expected_capacity: usize) -> Result<Self, BTreeError> {
        pairs_supported()?;
        let total = btree_file_size::<K, V>(expected_capacity);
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
        Self::from_region(file, mmap, expected_capacity)
    }

    #[inline]
    fn header(&self) -> &BTreeHeader {
        unsafe { &*(self.raw_ptr as *const BTreeHeader) }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.header().len.load(Ordering::Acquire) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of nodes bump-allocated so far (resident-memory witness:
    /// `node_count() * size_of::<BTreeNode>()`).
    #[inline]
    pub fn node_count(&self) -> usize {
        self.header().node_count.load(Ordering::Acquire) as usize
    }

    #[inline]
    fn node(&self, idx: u32) -> *mut BTreeNode<K, V> {
        let off = size_of::<BTreeHeader>() + idx as usize * size_of::<BTreeNode<K, V>>();
        unsafe { self.raw_ptr.add(off) as *mut BTreeNode<K, V> }
    }

    /// Look up `key`. A search never waits: it starts again only when a
    /// write published under it.
    pub fn get(&self, key: &K) -> Option<V> {
        let r = self.get_inner(key);
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_GET,
            if r.is_none() { 2 } else { 0 },
        );
        r
    }

    #[inline]
    fn get_inner(&self, key: &K) -> Option<V> {
        let mut value = None;
        let found = btree_cow::lookup(self, key, |idx, pos| value = Some(unsafe { (*self.node(idx)).values[pos] }));
        if found { value } else { None }
    }

    /// True if `key` is present.
    pub fn contains_key(&self, key: &K) -> bool {
        self.get_inner(key).is_some()
    }

    /// Insert or update, from any number of threads and processes at once.
    /// Returns the previous value if `key` was present.
    pub fn insert(&self, key: K, value: V) -> Result<Option<V>, BTreeError> {
        let mut previous = None;
        let r = btree_cow::insert(self, &key, &value, |idx, pos| {
            previous = Some(unsafe { (*self.node(idx)).values[pos] });
        })
        .map(|replaced| if replaced { previous } else { None });
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_INSERT,
            if r.is_err() { 1 } else { 0 },
        );
        r
    }

    /// Remove `key`, returning its previous value if present, from any
    /// number of threads and processes at once.
    pub fn remove(&self, key: &K) -> Result<Option<V>, BTreeError> {
        let mut taken = None;
        let r = btree_cow::remove(self, key, |idx, pos| {
            taken = Some(unsafe { (*self.node(idx)).values[pos] });
        })
        .map(|removed| if removed { taken } else { None });
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_REMOVE,
            if matches!(r, Ok(None)) { 2 } else { 0 },
        );
        r
    }

    /// Insert or overwrite `key` only while `accept` takes what it holds:
    /// `None` when the key is absent, else its value. Returns whether the
    /// write landed; `Ok(false)` leaves the map as it was. No other write
    /// lands on the key between the check and the publish, from any number
    /// of threads and processes at once.
    pub fn insert_if(&self, key: K, value: V, mut accept: impl FnMut(Option<V>) -> bool) -> Result<bool, BTreeError> {
        let r = btree_cow::insert_if(self, &key, &value, |_, _| {}, |entry| {
            // SAFETY: `entry` names a node of the mapping and a slot under `B`.
            accept(entry.map(|(idx, slot)| unsafe { (*self.node(idx)).values[slot] }))
        })
        .map(|written| written.is_some());
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_INSERT,
            if r.is_err() { 1 } else { 0 },
        );
        r
    }

    /// Remove `key` only while `accept` takes the value it holds. Returns
    /// whether it was removed; `Ok(false)` when the key is absent or `accept`
    /// turned the removal away, either of which leaves the map as it was.
    pub fn remove_if(&self, key: &K, mut accept: impl FnMut(V) -> bool) -> Result<bool, BTreeError> {
        let r = btree_cow::remove_if(self, key, |_, _| {}, |entry| match entry {
            // SAFETY: `entry` names a node of the mapping and a slot under `B`.
            Some((idx, slot)) => accept(unsafe { (*self.node(idx)).values[slot] }),
            None => false,
        });
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_REMOVE,
            if matches!(r, Ok(false)) { 2 } else { 0 },
        );
        r
    }

    /// Smallest (key, value) in the map, or `None` if empty.
    pub fn first(&self) -> Option<(K, V)> {
        let h = self.header();
        let r = loop {
            let seen = h.root.load(Ordering::Acquire);
            let mut idx = btree_cow::root_of(seen);
            let mut torn = false;
            let mut pair = None;
            let mut depth = MAX_TREE_DEPTH;
            while idx != NIL {
                if idx >= self.pool || depth == 0 {
                    torn = true;
                    break;
                }
                depth -= 1;
                let n = self.node(idx);
                if unsafe { (*n).is_leaf } != 0 {
                    let order = self.ctl(idx).load_lo();
                    fence(Ordering::Acquire);
                    if btree_cow::order_len(order) == 0 {
                        torn = true;
                    } else {
                        let slot = btree_cow::slot_of(order, 0);
                        pair = Some(unsafe { ((*n).keys[slot], (*n).values[slot]) });
                    }
                    break;
                }
                idx = unsafe { (*n).children[0] };
            }
            if !torn && btree_cow::unchanged(h, seen) {
                break pair;
            }
            std::hint::spin_loop();
        };
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_GET,
            if r.is_none() { 2 } else { 0 },
        );
        r
    }

    /// Entries whose keys fall in `low..high`, ascending, at most `limit`
    /// of them.
    ///
    /// Resume a longer scan by passing `Bound::Excluded` of the last key
    /// returned. Resumption is by key: a node index is not a stable
    /// cursor, because a split moves the upper half of a node's entries
    /// into a new node and promotes the median into the parent, so a
    /// saved position can name a different entry afterward, or sit below
    /// one that has moved above it.
    ///
    /// One call reads one published tree, as [`get`](Self::get) does. A
    /// scan built from several calls is not a snapshot: an entry inserted
    /// behind the cursor is not seen, one inserted ahead of it is.
    ///
    /// `limit` bounds the work one call does, and with it the cost of a
    /// walk started again. A walk starts again from the root whenever a
    /// write publishes during it, so over a large range under steady
    /// writes an unbounded walk need never finish.
    pub fn range(
        &self,
        low: std::ops::Bound<&K>,
        high: std::ops::Bound<&K>,
        limit: usize,
    ) -> Vec<(K, V)> {
        let r = self.range_inner(low, high, limit);
        self.ring_sidecar.push_op(
            crate::sidecar_ops::ordered::OP_GET,
            if r.is_empty() { 2 } else { 0 },
        );
        r
    }

    fn range_inner(
        &self,
        low: std::ops::Bound<&K>,
        high: std::ops::Bound<&K>,
        limit: usize,
    ) -> Vec<(K, V)> {
        if limit == 0 {
            return Vec::new();
        }
        let h = self.header();
        // Room for every leaf one walk records, as in `iter_ascending`.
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
                    root, None, low, high, limit, &mut out, &mut leaves, self.pool, MAX_TREE_DEPTH,
                    &mut torn, &mut stop,
                );
            }
            if !torn && self.leaves_held(&leaves) && btree_cow::unchanged(h, seen) {
                return out;
            }
            out.clear();
            std::hint::spin_loop();
        }
    }

    /// Whether every leaf a walk read still holds the control pair it was
    /// read under: each held what the walk copied from it throughout, so
    /// together they held it at one instant.
    fn leaves_held(&self, leaves: &[(u32, u128)]) -> bool {
        leaves.iter().all(|&(idx, word)| self.ctl(idx).load() == word)
    }

    /// In-order walk restricted to `low..high`, stopping at `limit`, each
    /// leaf read under one control pair, which `leaves` records, and cut to
    /// the bound `under` names, as in [`copy_leaf`](Self::copy_leaf).
    ///
    /// Every node index is bounds-guarded and the descent carries a depth
    /// budget, so a node a write freed and reused under the walk cannot
    /// send it out of range or round a cycle; either sets `torn` and the
    /// caller's root-word check discards the partial result.
    #[allow(clippy::too_many_arguments)]
    fn walk_range(
        &self,
        idx: u32,
        under: Option<(u32, usize)>,
        low: std::ops::Bound<&K>,
        high: std::ops::Bound<&K>,
        limit: usize,
        out: &mut Vec<(K, V)>,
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
        let n = self.node(idx);
        if unsafe { (*n).is_leaf } != 0 {
            let word = CowNodes::ctl(self, idx).load();
            leaves.push((idx, word));
            let order = match under {
                Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
                None => word as u64,
            };
            for i in 0..btree_cow::order_len(order) {
                let slot = btree_cow::slot_of(order, i);
                let k = unsafe { (*n).keys[slot] };
                if Self::above_high(&k, high) {
                    *stop = true;
                    return;
                }
                if Self::at_or_above_low(&k, low) {
                    out.push((k, unsafe { (*n).values[slot] }));
                    if out.len() >= limit {
                        *stop = true;
                        return;
                    }
                }
            }
            return;
        }
        let word = CowNodes::ctl(self, idx).load();
        fence(Ordering::Acquire);
        let count = btree_cow::order_len(match under {
            Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
            None => word as u64,
        });
        for i in 0..count {
            let k = unsafe { (*n).keys[i] };
            // Child i holds keys below k, so it can only hold entries in
            // range when k itself is above the low bound.
            if Self::low_admits_below(&k, low) {
                let c = unsafe { (*n).children[i] };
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
                out.push((k, unsafe { (*n).values[i] }));
                if out.len() >= limit {
                    *stop = true;
                    return;
                }
            }
        }
        let c = unsafe { (*n).children[count] };
        self.walk_range(c, None, low, high, limit, out, leaves, cap, depth - 1, torn, stop);
    }

    /// Whether a subtree holding keys strictly below `k` can hold an
    /// entry at or above the low bound.
    #[inline]
    fn low_admits_below(k: &K, low: std::ops::Bound<&K>) -> bool {
        match low {
            std::ops::Bound::Unbounded => true,
            std::ops::Bound::Included(l) | std::ops::Bound::Excluded(l) => k > l,
        }
    }

    #[inline]
    fn at_or_above_low(k: &K, low: std::ops::Bound<&K>) -> bool {
        match low {
            std::ops::Bound::Unbounded => true,
            std::ops::Bound::Included(l) => k >= l,
            std::ops::Bound::Excluded(l) => k > l,
        }
    }

    #[inline]
    fn above_high(k: &K, high: std::ops::Bound<&K>) -> bool {
        match high {
            std::ops::Bound::Unbounded => false,
            std::ops::Bound::Included(hi) => k > hi,
            std::ops::Bound::Excluded(hi) => k >= hi,
        }
    }

    /// Collect all (K, V) in ascending key order, from one published tree.
    pub fn iter_ascending(&self) -> Vec<(K, V)> {
        match WALK_LEAVES.try_with(|cell| cell.try_borrow_mut().map(|mut leaves| self.iter_ascending_into(&mut leaves))) {
            Ok(Ok(out)) => out,
            // A walk inside a walk, or a thread whose locals are torn down:
            // a record of this call's own.
            _ => self.iter_ascending_into(&mut Vec::new()),
        }
    }

    /// [`iter_ascending`](Self::iter_ascending), recording the leaves each
    /// walk reads in `leaves`.
    fn iter_ascending_into(&self, leaves: &mut Vec<(u32, u128)>) -> Vec<(K, V)> {
        let h = self.header();
        // A leaf holds at least half of B entries but the root, so this is
        // room for every leaf one walk records.
        leaves.clear();
        leaves.reserve(self.len() / (B / 2).max(1) + 2);
        loop {
            let seen = h.root.load(Ordering::Acquire);
            let mut out = Vec::with_capacity(self.len());
            let mut torn = false;
            leaves.clear();
            let root = btree_cow::root_of(seen);
            if root != NIL {
                self.walk(root, None, &mut out, leaves, MAX_TREE_DEPTH, &mut torn);
            }
            if !torn && self.leaves_held(leaves) && btree_cow::unchanged(h, seen) {
                return out;
            }
            std::hint::spin_loop();
        }
    }

    fn walk(&self, idx: u32, under: Option<(u32, usize)>, out: &mut Vec<(K, V)>, leaves: &mut Vec<(u32, u128)>, depth: u32, torn: &mut bool) {
        if *torn {
            return;
        }
        if idx >= self.pool || depth == 0 {
            *torn = true;
            return;
        }
        let n = self.node(idx);
        if unsafe { (*n).is_leaf } != 0 {
            self.copy_leaf(idx, None, out, leaves);
            return;
        }
        // A sealed full inner node may be one an append split and its
        // splitter has not yet trimmed: cut to its parent's bound.
        let word = CowNodes::ctl(self, idx).load();
        fence(Ordering::Acquire);
        let count = btree_cow::order_len(match under {
            Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
            None => word as u64,
        });
        for i in 0..count {
            let c = unsafe { (*n).children[i] };
            self.walk_child(c, Some((idx, i)), out, leaves, depth - 1, torn);
            out.push(unsafe { ((*n).keys[i], (*n).values[i]) });
        }
        let c = unsafe { (*n).children[count] };
        self.walk_child(c, None, out, leaves, depth - 1, torn);
    }

    /// [`walk`](Self::walk) of the child `idx`: a leaf copied in place, any
    /// other node by a call. `under` names the parent and the position whose
    /// key bounds the child, when one does.
    #[inline(always)]
    fn walk_child(
        &self,
        idx: u32,
        under: Option<(u32, usize)>,
        out: &mut Vec<(K, V)>,
        leaves: &mut Vec<(u32, u128)>,
        depth: u32,
        torn: &mut bool,
    ) {
        if idx < self.pool && unsafe { (*self.node(idx)).is_leaf } != 0 {
            self.copy_leaf(idx, under, out, leaves);
            return;
        }
        self.walk(idx, under, out, leaves, depth, torn);
    }

    /// Append the entries of leaf `idx` in key order, read under one control
    /// pair, which `leaves` records, and cut to the bound `under` names.
    #[inline(always)]
    fn copy_leaf(&self, idx: u32, under: Option<(u32, usize)>, out: &mut Vec<(K, V)>, leaves: &mut Vec<(u32, u128)>) {
        let word = CowNodes::ctl(self, idx).load();
        leaves.push((idx, word));
        let order = match under {
            Some((parent, i)) => btree_cow::walk_order(self, parent, i, idx, word),
            None => word as u64,
        };
        let count = btree_cow::order_len(order);
        let n = self.node(idx);
        out.reserve(count);
        let len = out.len();
        // SAFETY: `reserve` left room for `count` pairs past `len`, each
        // written before the length covers it, and every slot an order word
        // names lies inside the node's `B` entries.
        unsafe {
            let to = out.as_mut_ptr().add(len);
            for i in 0..count {
                let slot = btree_cow::slot_of(order, i);
                to.add(i).write(((*n).keys[slot], (*n).values[slot]));
            }
            out.set_len(len + count);
        }
    }

    pub fn flush(&self) -> Result<(), BTreeError> {
        self.mmap.flush()?;
        Ok(())
    }
}

thread_local! {
    /// The leaves a walk of this thread records, kept from one walk to the
    /// next so a walk takes no allocation once it has grown to the tree.
    static WALK_LEAVES: std::cell::RefCell<Vec<(u32, u128)>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl<K: Copy + Ord + Default + 'static, V: Copy + Default + 'static> CowNodes for ConcurrentBTreeMap<K, V> {
    type Key = K;
    type Value = V;
    type OwnedKey = K;

    #[inline]
    fn header(&self) -> &BTreeHeader {
        unsafe { &*(self.raw_ptr as *const BTreeHeader) }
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
        unsafe { &*(&raw mut (*self.node(idx)).children[0]).cast::<AtomicU32>() }
    }

    #[inline]
    fn ctl(&self, idx: u32) -> &AtomicPair {
        // SAFETY: a node starts 16-byte aligned with its control pair, which
        // is reached only as a pair.
        unsafe { &(*self.node(idx)).ctl }
    }

    /// A typed node is one struct of a size fixed at compile time, so all of
    /// it after the control pair is copied in moves the compiler lays out
    /// inline.
    #[inline]
    fn copy_live(&self, from: u32, to: u32) {
        let skip = size_of::<AtomicPair>();
        // SAFETY: two nodes of the mapping, each `size_of::<BTreeNode>()`
        // bytes with the control pair first.
        unsafe {
            std::ptr::copy_nonoverlapping(
                (self.node(from) as *const u8).add(skip),
                (self.node(to) as *mut u8).add(skip),
                size_of::<BTreeNode<K, V>>() - skip,
            )
        };
    }

    #[inline]
    fn count(&self, idx: u32) -> usize {
        btree_cow::order_len(CowNodes::ctl(self, idx).load_lo())
    }

    #[inline]
    fn set_count(&self, idx: u32, count: usize) {
        unsafe { (*self.node(idx)).count = count as u16 };
    }

    #[inline]
    fn is_leaf(&self, idx: u32) -> bool {
        unsafe { (*self.node(idx)).is_leaf != 0 }
    }

    #[inline]
    fn set_leaf(&self, idx: u32, leaf: bool) {
        unsafe { (*self.node(idx)).is_leaf = leaf as u8 };
    }

    #[inline]
    fn child(&self, idx: u32, i: usize) -> u32 {
        unsafe { (*self.node(idx)).children[i] }
    }

    #[inline]
    fn set_child(&self, idx: u32, i: usize, to: u32) {
        unsafe { (*self.node(idx)).children[i] = to };
    }

    /// The first of node `idx`'s first `count` keys not below `key`, found by
    /// halving with one comparison per step, and whether it is `key`. `count`
    /// is clamped to `B` so a node a write reused under the search can never
    /// index past the arrays.
    #[inline]
    fn search_in(&self, idx: u32, key: &K, count: usize) -> (usize, bool) {
        let n = self.node(idx);
        let count = count.min(B);
        // SAFETY: a node of the mapping, and `lower_bound` reads only
        // positions under `count`, which is at most `B`.
        let at = |i: usize| unsafe { *(*n).keys.get_unchecked(i) };
        btree_cow::lower_bound(count, |i| at(i) < *key, |i| at(i) == *key)
    }

    #[inline]
    fn order_between(&self, a: u32, i: usize, b: u32, j: usize) -> std::cmp::Ordering {
        unsafe { (*self.node(a)).keys[i].cmp(&(*self.node(b)).keys[j]) }
    }

    /// The first of the entries `order` names in leaf `idx` whose key is not
    /// below `key`, as for [`search`](CowNodes::search), and whether it is
    /// `key`. Four-byte keys on x86-64 are compared all at once under the
    /// live mask of `meta`, which names the same entries.
    #[inline]
    #[cfg_attr(not(target_arch = "x86_64"), allow(unused_variables))]
    fn leaf_search(&self, idx: u32, key: &K, order: u64, meta: u64) -> (usize, bool) {
        let n = self.node(idx);
        #[cfg(target_arch = "x86_64")]
        if let Some(key) = as_u32(key) {
            let live = btree_cow::live_slots(meta);
            // SAFETY: a node of the mapping, whose keys and the 64 bytes
            // from them lie inside it.
            let (below, equal) = unsafe { btree_cow::key_lanes_u32((*n).keys.as_ptr().cast(), key) };
            return ((below & live).count_ones() as usize, equal & live != 0);
        }
        // SAFETY: a node of the mapping, and `slot_of` names a slot under `B`.
        let at = |i: usize| unsafe { *(*n).keys.get_unchecked(btree_cow::slot_of(order, i)) };
        btree_cow::lower_bound(btree_cow::order_len(order), |i| at(i) < *key, |i| at(i) == *key)
    }

    /// The slot holding `key` in leaf `idx`: for four-byte keys on x86-64 the
    /// lowest slot its meta word names live whose key it is, by one
    /// comparison of every slot, else by a scan of its order word.
    #[inline]
    fn leaf_find(&self, idx: u32, key: &K) -> Option<usize> {
        #[cfg(target_arch = "x86_64")]
        if let Some(key) = as_u32(key) {
            let live = btree_cow::live_slots(CowNodes::ctl(self, idx).load_hi());
            fence(Ordering::Acquire);
            // SAFETY: as for `leaf_search`.
            let (_, equal) = unsafe { btree_cow::key_lanes_u32((*self.node(idx)).keys.as_ptr().cast(), key) };
            let hit = equal & live;
            return (hit != 0).then(|| hit.trailing_zeros() as usize);
        }
        let order = CowNodes::ctl(self, idx).load_lo();
        fence(Ordering::Acquire);
        btree_cow::scan_leaf(self, idx, key, order)
    }

    #[inline]
    fn order_at(&self, idx: u32, i: usize, key: &K) -> std::cmp::Ordering {
        unsafe { (*self.node(idx)).keys[i] }.cmp(key)
    }

    #[inline]
    fn copy_entry(&self, dst: u32, to: usize, src: u32, from: usize) {
        unsafe {
            let (s, d) = (self.node(src), self.node(dst));
            (*d).keys[to] = (*s).keys[from];
            (*d).values[to] = (*s).values[from];
        }
    }

    /// Element by element, which for a key and value fixed at compile time
    /// the compiler keeps inline; a run moving up within one node is
    /// copied from its end.
    #[inline]
    fn copy_entries(&self, dst: u32, to: usize, src: u32, from: usize, n: usize) {
        unsafe {
            let (s, d) = (self.node(src), self.node(dst));
            if src == dst && to > from {
                for j in (0..n).rev() {
                    (*d).keys[to + j] = (*s).keys[from + j];
                    (*d).values[to + j] = (*s).values[from + j];
                }
            } else {
                for j in 0..n {
                    (*d).keys[to + j] = (*s).keys[from + j];
                    (*d).values[to + j] = (*s).values[from + j];
                }
            }
        }
    }

    /// As [`copy_entries`](CowNodes::copy_entries), for child indices.
    #[inline]
    fn copy_children(&self, dst: u32, to: usize, src: u32, from: usize, n: usize) {
        unsafe {
            let (s, d) = (self.node(src), self.node(dst));
            if src == dst && to > from {
                for j in (0..n).rev() {
                    (*d).children[to + j] = (*s).children[from + j];
                }
            } else {
                for j in 0..n {
                    (*d).children[to + j] = (*s).children[from + j];
                }
            }
        }
    }

    /// A four-byte key goes in by a relaxed atomic store: a leaf's search
    /// reads every slot's key, one whose claim is in flight among them.
    #[inline]
    fn write_entry(&self, idx: u32, i: usize, key: &K, value: &V) {
        unsafe {
            let n = self.node(idx);
            match as_u32(key) {
                Some(k) => (*(*n).keys.as_ptr().add(i).cast::<AtomicU32>()).store(k, Ordering::Relaxed),
                None => (*n).keys[i] = *key,
            }
            (*n).values[i] = *value;
        }
    }

    #[inline]
    fn write_value(&self, idx: u32, i: usize, value: &V) {
        unsafe { (*self.node(idx)).values[i] = *value };
    }

    #[inline]
    fn key_at(&self, idx: u32, i: usize) -> K {
        unsafe { (*self.node(idx)).keys[i] }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file for one test, removed when the test ends; declared before the
    /// primitive that maps it so it drops after it.
    fn tmp(name: &str) -> crate::test_paths::TmpFile {
        crate::test_paths::TmpFile::new(format!("concurrent_btree_{name}_{}.bin", std::process::id()))
    }

    /// A conditional write lands only on the value it expects, a
    /// conditional removal only on the value it expects, and a refusal
    /// changes nothing.
    #[test]
    fn conditional_writes_land_only_on_what_they_expect() {
        let p = tmp("cond");
        let m = ConcurrentBTreeMap::<u64, u64>::create(&p, 1024).unwrap();
        assert!(m.insert_if(1, 10, |held| held.is_none()).unwrap(), "an absent key takes a write expecting it absent");
        assert!(!m.insert_if(1, 11, |held| held.is_none()).unwrap(), "a present key refuses a write expecting it absent");
        assert_eq!(m.get(&1), Some(10));
        assert!(!m.insert_if(1, 12, |held| held == Some(99)).unwrap());
        assert!(m.insert_if(1, 12, |held| held == Some(10)).unwrap());
        assert_eq!(m.get(&1), Some(12));
        assert!(!m.remove_if(&1, |v| v == 10).unwrap(), "a removal expecting an old value is refused");
        assert_eq!(m.get(&1), Some(12));
        assert!(m.remove_if(&1, |v| v == 12).unwrap());
        assert_eq!(m.get(&1), None);
        assert!(!m.remove_if(&1, |_| true).unwrap(), "an absent key removes nothing");
    }

    /// Threads raising shared counters by conditional writes lose no raise:
    /// the counters end at the number of raises made, with more keys than
    /// one leaf holds, so leaves split under the writers.
    #[test]
    fn conditional_raises_from_many_threads_lose_none() {
        use std::sync::Arc;
        const KEYS: u64 = 64;
        const RAISES: u64 = 2000;
        const THREADS: u64 = 8;
        let p = tmp("raises");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 16384).unwrap());
        let workers: Vec<_> = (0..THREADS)
            .map(|t| {
                let m = Arc::clone(&m);
                std::thread::spawn(move || {
                    for i in 0..RAISES {
                        let key = (i * 7 + t) % KEYS;
                        loop {
                            let held = m.get(&key);
                            let next = held.map_or(1, |v| v + 1);
                            if m.insert_if(key, next, |now| now == held).unwrap() {
                                break;
                            }
                        }
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
        let total: u64 = (0..KEYS).filter_map(|k| m.get(&k)).sum();
        assert_eq!(total, THREADS * RAISES, "a raise was lost");
    }

    /// A second create attaches with the live tree in place; reset is
    /// what strips it.
    #[test]
    fn second_create_attaches_and_keeps_the_tree() {
        let p = tmp("attach");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        m.insert(7, 777).unwrap();

        let m2: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        assert_eq!(m2.get(&7), Some(777), "attach lost a live entry");
        assert!(matches!(
            ConcurrentBTreeMap::<u64, u64>::create(&p, 32),
            Err(BTreeError::LayoutMismatch(crate::layout::Mismatch { field: "capacity", found: 64, wanted: 32 })),
        ));

        // Windows refuses to truncate a mapped file, so every handle goes
        // before the reset.
        drop(m);
        drop(m2);
        let fresh: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::reset(&p, 64).unwrap();
        assert_eq!(fresh.get(&7), None, "reset kept an entry");
        assert_eq!(fresh.len(), 0);
        drop(fresh);
    }

    /// The node the root word names, which every write published by a copy
    /// of the path replaces.
    fn root_node<K: Copy + Ord + Default + 'static, V: Copy + Default + 'static>(m: &ConcurrentBTreeMap<K, V>) -> u32 {
        btree_cow::root_of(m.header().root.load(Ordering::Acquire))
    }

    /// Every entry `m` holds against `oracle`, by its walk, a range, and a
    /// get of every key below `upto`.
    fn agrees(m: &ConcurrentBTreeMap<u32, u32>, oracle: &std::collections::BTreeMap<u32, u32>, upto: u32) {
        use std::ops::Bound::{Excluded, Included};
        let want: Vec<(u32, u32)> = oracle.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(m.iter_ascending(), want, "the walk saw a key twice, or missed one");
        let ranged: Vec<(u32, u32)> = oracle.range(10..20).map(|(&k, &v)| (k, v)).collect();
        assert_eq!(m.range(Included(&10), Excluded(&20), 100), ranged);
        for k in 0..upto {
            assert_eq!(m.get(&k), oracle.get(&k).copied(), "get({k})");
        }
        assert_eq!(m.len(), oracle.len());
    }

    /// Ascending inserts split their leaves by appends into the last parent,
    /// so a new root node is published only by the splits that copy a path:
    /// a root's, and a full parent's.
    #[test]
    fn ascending_inserts_split_by_appends() {
        let p = tmp("appends");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 256).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        let mut root = root_node(&m);
        let mut copies = 0;
        for k in 0..1000u32 {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
            if root_node(&m) != root {
                copies += 1;
                root = root_node(&m);
            }
        }
        // 1000 ascending keys split about 140 leaves, and a path copy for
        // each would publish a new root as often.
        assert!(copies < 40, "{copies} path copies for 1000 ascending keys");
        agrees(&m, &oracle, 1001);
    }

    /// A splitter that stops after its append publishes and before its trim
    /// leaves the split leaf holding its upper half, which its new right
    /// sibling holds too: every read sees each key once, and writes on
    /// either side of the split and into that half land true.
    #[test]
    fn an_append_split_left_untrimmed_reads_and_writes_true() {
        let p = tmp("untrimmed");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        // A root over two leaves, the right one full with 8..=22.
        for k in 0..23u32 {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
        }
        {
            let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::BeforeTrim);
            assert_eq!(m.insert(23, 23).unwrap(), None);
            oracle.insert(23, 23);
        }
        agrees(&m, &oracle, 40);
        for k in [9u32, 16, 20, 12, 15] {
            assert_eq!(m.remove(&k).unwrap(), oracle.remove(&k), "remove({k})");
            agrees(&m, &oracle, 40);
        }
        for k in [9u32, 20, 30, 31, 14] {
            assert_eq!(m.insert(k, k + 1000).unwrap(), oracle.insert(k, k + 1000), "insert({k})");
            agrees(&m, &oracle, 40);
        }
    }

    /// An appender that stops between its claim and its publish leaves the
    /// parent claimed and the new leaf taken: its insert and the writes after
    /// it go by copies of the path, a copy of the parent drops the claim, and
    /// every key is read once.
    #[test]
    fn an_append_left_claimed_falls_back_to_copies() {
        let p = tmp("claimed");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        for k in 0..23u32 {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
        }
        {
            let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::AfterClaim);
            assert_eq!(m.insert(23, 23).unwrap(), None);
            oracle.insert(23, 23);
        }
        agrees(&m, &oracle, 40);
        for k in 24..200u32 {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
        }
        agrees(&m, &oracle, 201);
    }

    /// An ascending fill whose every append split stops before its trim,
    /// leaf and inner node alike: each untrimmed node holds the upper half
    /// its right sibling holds too, and every read and write still sees each
    /// key once.
    #[test]
    fn a_fill_with_every_trim_skipped_reads_and_writes_true() {
        let p = tmp("untrimmed_all");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 512).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        {
            let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::BeforeTrim);
            for k in 0..1500u32 {
                m.insert(k, k).unwrap();
                oracle.insert(k, k);
            }
        }
        agrees(&m, &oracle, 1501);
        for k in (0..1500u32).step_by(7) {
            assert_eq!(m.remove(&k).unwrap(), oracle.remove(&k), "remove({k})");
        }
        agrees(&m, &oracle, 1501);
        for k in (0..1500u32).step_by(11) {
            assert_eq!(m.insert(k, k + 7).unwrap(), oracle.insert(k, k + 7), "insert({k})");
        }
        agrees(&m, &oracle, 1501);
    }

    /// A removed separator whose successor takes its place, over a split
    /// leaf its splitter left untrimmed: the leaf's bound rises past the
    /// removed key, which the leaf's upper half still holds, and no read
    /// sees that key again.
    #[test]
    fn a_successor_over_an_untrimmed_leaf_hides_the_removed_key() {
        let p = tmp("successor");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        for k in 0..23u32 {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
        }
        {
            let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::BeforeTrim);
            assert_eq!(m.insert(23, 23).unwrap(), None);
            oracle.insert(23, 23);
        }
        // The root's 15 sits over the untrimmed leaf 8..=22 with seven live
        // entries, so the right leaf's 16 replaces it.
        assert_eq!(m.remove(&15).unwrap(), oracle.remove(&15));
        agrees(&m, &oracle, 40);
    }

    /// Inserts and removes in a scrambled order with every append split
    /// stopping before its trim, so splits, rotations, merges and
    /// successors meet untrimmed nodes at every level: every read agrees
    /// with the oracle throughout.
    #[test]
    fn scrambled_writes_with_every_trim_skipped_read_true() {
        let p = tmp("untrimmed_scrambled");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 1024).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        let _stop = btree_cow::StopAppends::at(btree_cow::AppendStop::BeforeTrim);
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        for step in 0..6000u32 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let k = (x % 2048) as u32;
            if x >> 61 < 5 {
                assert_eq!(m.insert(k, step).unwrap(), oracle.insert(k, step), "insert({k}) at step {step}");
            } else {
                assert_eq!(m.remove(&k).unwrap(), oracle.remove(&k), "remove({k}) at step {step}");
            }
            if step % 250 == 249 {
                agrees(&m, &oracle, 2048);
            }
        }
        agrees(&m, &oracle, 2048);
    }

    /// A writer stopped between filling its claimed slot and publishing it,
    /// as one killed there would stop: the slot holds its key, but no read
    /// finds it and the walk passes it, and a later insert of the same key
    /// lands true in another slot.
    #[test]
    fn a_slot_filled_but_never_published_stays_unread() {
        let p = tmp("dead_claim");
        let m: ConcurrentBTreeMap<u32, u32> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        let mut oracle = std::collections::BTreeMap::new();
        for k in (0..20u32).map(|k| k * 2) {
            m.insert(k, k).unwrap();
            oracle.insert(k, k);
        }
        let stopped = {
            let _stop = btree_cow::StopClaims::now();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| m.insert(17, 1700)))
        };
        assert!(stopped.is_err(), "the stopped writer went on to publish");
        agrees(&m, &oracle, 50);
        assert_eq!(m.insert(17, 17).unwrap(), None);
        oracle.insert(17, 17);
        agrees(&m, &oracle, 50);
        for k in [15u32, 19, 21, 23, 25, 27, 29, 31, 33, 35] {
            assert_eq!(m.insert(k, k).unwrap(), oracle.insert(k, k), "insert({k})");
            agrees(&m, &oracle, 50);
        }
    }

    /// Ordered semantics come from `std::collections::BTreeMap::range`,
    /// an implementation with nothing in common with this one, so the
    /// expected values are not a restatement of what this code does.
    #[test]
    fn range_agrees_with_the_std_btreemap() {
        use std::ops::Bound::{Excluded, Included, Unbounded};

        let p = tmp("range_oracle");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 4096).unwrap();
        let mut oracle = std::collections::BTreeMap::new();

        // A spread that is not contiguous, so a bound can fall between
        // stored keys as well as on one.
        for i in 0..400u64 {
            let k = i * 3 + 7;
            m.insert(k, k * 11).unwrap();
            oracle.insert(k, k * 11);
        }

        let probes = [0u64, 6, 7, 8, 100, 101, 102, 613, 1000, 1206, 1207, 5000];
        for &a in &probes {
            for &b in &probes {
                for (lo, hi) in [
                    (Included(&a), Included(&b)),
                    (Included(&a), Excluded(&b)),
                    (Excluded(&a), Included(&b)),
                    (Excluded(&a), Excluded(&b)),
                    (Unbounded, Included(&b)),
                    (Included(&a), Unbounded),
                    (Unbounded, Unbounded),
                ] {
                    // std panics rather than returning empty on a range
                    // it considers malformed - start beyond end, or an
                    // empty exclusive span. This returns empty for both,
                    // so the oracle is only consulted where it answers.
                    let std_panics = match (lo, hi) {
                        (Included(l) | Excluded(l), Included(h)) => l > h,
                        (Included(l), Excluded(h)) => l > h,
                        (Excluded(l), Excluded(h)) => l >= h,
                        _ => false,
                    };
                    let got = m.range(lo, hi, usize::MAX);
                    let want: Vec<(u64, u64)> = if std_panics {
                        Vec::new()
                    } else {
                        oracle.range((lo, hi)).map(|(k, v)| (*k, *v)).collect()
                    };
                    assert_eq!(got, want, "low {lo:?} high {hi:?}");
                }
            }
        }
        drop(m);
    }

    /// A scan longer than one call reassembles the whole ordered range,
    /// with no key dropped between chunks and none returned twice.
    #[test]
    fn a_chunked_scan_resumed_by_key_covers_the_range_exactly_once() {
        use std::ops::Bound::{Excluded, Unbounded};

        let p = tmp("range_chunk");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 4096).unwrap();
        for i in 0..500u64 {
            m.insert(i * 2, i).unwrap();
        }

        for limit in [1usize, 2, 7, 64, 499, 500, 501] {
            let mut seen: Vec<(u64, u64)> = Vec::new();
            let mut low = Unbounded;
            loop {
                let chunk = m.range(low, Unbounded, limit);
                if chunk.is_empty() {
                    break;
                }
                assert!(chunk.len() <= limit, "limit {limit} exceeded");
                let last = chunk[chunk.len() - 1].0;
                seen.extend(chunk);
                low = Excluded(Box::leak(Box::new(last)));
            }
            let want: Vec<(u64, u64)> = (0..500u64).map(|i| (i * 2, i)).collect();
            assert_eq!(seen, want, "chunked scan at limit {limit}");
        }
        drop(m);
    }

    /// A range walked while a writer inserts must never return keys out
    /// of order, outside its bounds, or past its limit. It is not a
    /// snapshot, so which entries appear is not asserted.
    #[test]
    fn range_stays_ordered_and_bounded_under_a_concurrent_writer() {
        use std::ops::Bound::Included;
        use std::sync::atomic::{AtomicBool, Ordering as AtomOrd};
        use std::sync::Arc;

        let p = tmp("range_conc");
        let m: Arc<ConcurrentBTreeMap<u64, u64>> =
            Arc::new(ConcurrentBTreeMap::create(&p, 8192).unwrap());
        for i in 0..200u64 {
            m.insert(i, i).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));

        let w = {
            let m = Arc::clone(&m);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut k = 1000u64;
                while !stop.load(AtomOrd::Acquire) {
                    // A full arena ends the writer; anything else is a
                    // defect the join surfaces.
                    match m.insert(k, k) {
                        Ok(_) => {}
                        Err(BTreeError::Full) => break,
                        Err(e) => panic!("concurrent writer insert: {e:?}"),
                    }
                    k += 1;
                }
            })
        };

        let (lo, hi) = (50u64, 150u64);
        for _ in 0..2000 {
            let got = m.range(Included(&lo), Included(&hi), 32);
            assert!(got.len() <= 32);
            for w in got.windows(2) {
                assert!(w[0].0 < w[1].0, "range returned keys out of order: {got:?}");
            }
            for (k, _) in &got {
                assert!((lo..=hi).contains(k), "range returned {k} outside {lo}..={hi}");
            }
        }
        stop.store(true, AtomOrd::Release);
        w.join().unwrap();
        drop(m);
    }

    #[test]
    fn insert_get_round_trip() {
        let p = tmp("rt");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        for i in 0..100u64 {
            assert_eq!(m.insert(i, i * 10).unwrap(), None);
        }
        for i in 0..100u64 {
            assert_eq!(m.get(&i), Some(i * 10));
        }
        assert_eq!(m.get(&1000), None);
        assert_eq!(m.len(), 100);
    }

    #[test]
    fn duplicate_insert_updates_and_returns_previous() {
        let p = tmp("dup");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        assert_eq!(m.insert(5, 50).unwrap(), None);
        assert_eq!(m.insert(5, 55).unwrap(), Some(50));
        assert_eq!(m.get(&5), Some(55));
        assert_eq!(m.len(), 1);
    }

    #[test]
    fn many_inserts_stay_sorted_and_findable() {
        let p = tmp("many");
        let n = 5000u64;
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 4096).unwrap();
        // Pseudo-random insertion order.
        let mut x = 0x1234_5678u64;
        let mut inserted = Vec::new();
        for _ in 0..n {
            x ^= x << 13; x ^= x >> 7; x ^= x << 17;
            let k = x % 1_000_000;
            if m.insert(k, k.wrapping_mul(3)).unwrap().is_none() {
                inserted.push(k);
            }
        }
        for &k in &inserted {
            assert_eq!(m.get(&k), Some(k.wrapping_mul(3)), "missing {k}");
        }
        // Ascending order holds across all splits.
        let asc = m.iter_ascending();
        for w in asc.windows(2) {
            assert!(w[0].0 < w[1].0, "order broken: {} >= {}", w[0].0, w[1].0);
        }
        assert_eq!(asc.len(), inserted.len());
    }

    #[test]
    fn cross_handle_visibility() {
        let p = tmp("xhandle");
        let a: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 64).unwrap();
        for i in 0..50u64 { a.insert(i, i).unwrap(); }
        let b: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::open(&p, 64).unwrap();
        for i in 0..50u64 { assert_eq!(b.get(&i), Some(i)); }
    }

    #[test]
    fn random_ops_match_std_btreemap() {
        use std::collections::BTreeMap;
        let p = tmp("oracle");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 16384).unwrap();
        let mut oracle: BTreeMap<u64, u64> = BTreeMap::new();
        let mut x = 0xdead_beef_1234_5678u64;
        let mut rng = || {
            x ^= x << 13; x ^= x >> 7; x ^= x << 17; x
        };
        for _ in 0..80_000 {
            let k = rng() % 3000;
            match rng() % 3 {
                0 | 1 => {
                    let v = rng();
                    assert_eq!(m.insert(k, v).unwrap(), oracle.insert(k, v), "insert {k}");
                }
                _ => {
                    assert_eq!(m.remove(&k).unwrap(), oracle.remove(&k), "remove {k}");
                }
            }
            assert_eq!(m.len(), oracle.len(), "len after op on {k}");
        }
        for (k, v) in &oracle {
            assert_eq!(m.get(k), Some(*v), "final get {k}");
        }
        let asc = m.iter_ascending();
        let oref: Vec<(u64, u64)> = oracle.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(asc, oref, "iteration order / contents mismatch");
    }

    #[test]
    fn first_returns_smallest() {
        let p = tmp("first");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 1024).unwrap();
        assert_eq!(m.first(), None);
        for i in (0..500u64).rev() {
            m.insert(i, i * 7).unwrap();
        }
        assert_eq!(m.first(), Some((0, 0)));
        m.remove(&0).unwrap();
        assert_eq!(m.first(), Some((1, 7)));
    }

    #[test]
    fn concurrent_readers_during_inserts() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        let p = tmp("concurrent");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 16384).unwrap());
        for i in 0..1000u64 {
            m.insert(i, i.wrapping_mul(2)).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let m = m.clone();
                let stop = stop.clone();
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        for i in 0..1000u64 {
                            // Keys 0..1000 are never removed; a reader must
                            // see the exact value or (transiently) retry to
                            // it - never a torn / garbage value.
                            if let Some(v) = m.get(&i) {
                                assert_eq!(v, i.wrapping_mul(2), "torn read at {i}");
                            }
                        }
                    }
                })
            })
            .collect();
        for i in 1000..6000u64 {
            m.insert(i, i.wrapping_mul(2)).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
    }

    /// Four writers inserting and removing their own keys at once, with
    /// readers on keys nobody removes, end with exactly the entries the
    /// writers left, in order, and every reader saw only whole values.
    #[test]
    fn racing_writers_and_readers_lose_nothing() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let p = tmp("racing");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 16384).unwrap());
        for k in 0..500u64 {
            m.insert(k, k * 3).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (m, stop) = (Arc::clone(&m), Arc::clone(&stop));
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        for k in 0..500u64 {
                            assert_eq!(m.get(&k), Some(k * 3), "a key nobody removes read {k}");
                        }
                    }
                })
            })
            .collect();
        let writers: Vec<_> = (0..4u64)
            .map(|w| {
                let m = Arc::clone(&m);
                std::thread::spawn(move || {
                    let base = 10_000 + w * 100_000;
                    for k in base..base + 3000 {
                        assert_eq!(m.insert(k, k).unwrap(), None);
                    }
                    for k in (base..base + 3000).step_by(3) {
                        assert_eq!(m.remove(&k).unwrap(), Some(k));
                    }
                    for k in (base..base + 3000).step_by(5) {
                        let had = (k - base) % 3 != 0;
                        assert_eq!(m.insert(k, k + 1).unwrap(), had.then_some(k));
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        let mut want: Vec<(u64, u64)> = (0..500u64).map(|k| (k, k * 3)).collect();
        for w in 0..4u64 {
            let base = 10_000 + w * 100_000;
            for k in base..base + 3000 {
                let i = k - base;
                if i % 5 == 0 {
                    want.push((k, k + 1));
                } else if i % 3 != 0 {
                    want.push((k, k));
                }
            }
        }
        assert_eq!(m.iter_ascending(), want);
        assert_eq!(m.len(), want.len());
    }

    /// A map filled until an insert is refused still removes every entry,
    /// drawing on the reserve, and takes inserts again once emptied.
    #[test]
    fn a_full_map_still_empties_and_fills_again() {
        let p = tmp("full");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 16).unwrap();
        let mut n = 0u64;
        let refusal = loop {
            match m.insert(n, n) {
                Ok(_) => n += 1,
                Err(e) => break e,
            }
        };
        assert!(matches!(refusal, BTreeError::Full), "the fill ended on {refusal:?}, not Full");
        assert!(n > 30, "a 16-node tree took only {n} keys");
        assert!(matches!(m.insert(n, n), Err(BTreeError::Full)));
        for k in 0..n {
            assert_eq!(m.remove(&k).unwrap(), Some(k), "remove {k} of a full map");
        }
        assert!(m.is_empty());
        for k in 0..n {
            m.insert(k, k + 1).unwrap();
        }
        assert_eq!(m.iter_ascending(), (0..n).map(|k| (k, k + 1)).collect::<Vec<_>>());
    }

    /// A writer that copies part of the tree and stops before its CAS, as one
    /// that died would, changes nothing a reader or another writer sees.
    #[test]
    fn a_write_stopped_before_its_swap_holds_up_nobody() {
        let p = tmp("stopped");
        let m: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create(&p, 1024).unwrap();
        for k in 0..300u64 {
            m.insert(k, k).unwrap();
        }
        let root = m.header().root.load(Ordering::Acquire);
        btree_cow::stop_a_write(&m, &77u64, &0u64);
        assert_eq!(m.header().root.load(Ordering::Acquire), root, "a stopped write published");
        assert_eq!(m.get(&77), Some(77));
        assert_eq!(m.insert(77, 78).unwrap(), Some(77));
        assert_eq!(m.remove(&5).unwrap(), Some(5));
        assert_eq!(m.len(), 299);
        assert_eq!(m.get(&77), Some(78));
    }

    /// Two writers inserting interleaved keys, so into the same leaves in
    /// place, lose none of each other's entries.
    #[test]
    fn two_inserters_on_one_leaf_lose_nothing() {
        use std::sync::Arc;

        let p = tmp("two-inserters");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 4096).unwrap());
        let writers: Vec<_> = (0..2u64)
            .map(|w| {
                let m = Arc::clone(&m);
                std::thread::spawn(move || {
                    for k in (w..4000).step_by(2) {
                        assert_eq!(m.insert(k, k * 7).unwrap(), None, "a fresh key {k} read as present");
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        assert_eq!(m.len(), 4000);
        assert_eq!(m.iter_ascending(), (0..4000u64).map(|k| (k, k * 7)).collect::<Vec<_>>());
    }

    /// A key replaced over and over, in place and by copy as its leaf runs
    /// out of slots, reads at every moment as a value written to it, never
    /// absent and never an older one than a read before.
    #[test]
    fn a_replace_beside_a_reader_never_hides_the_key() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let p = tmp("replace-reader");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 1024).unwrap());
        for k in 0..100u64 {
            m.insert(k, 0).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let reader = {
            let (m, stop) = (Arc::clone(&m), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut last = 0;
                while !stop.load(Ordering::Relaxed) {
                    let v = m.get(&50).expect("a replaced key stays present");
                    assert!(v >= last, "the value went back from {last} to {v}");
                    last = v;
                }
            })
        };
        for v in 1..20_000u64 {
            assert_eq!(m.insert(50, v).unwrap(), Some(v - 1));
        }
        stop.store(true, Ordering::Relaxed);
        reader.join().unwrap();
        assert_eq!(m.get(&50), Some(19_999));
        assert_eq!(m.len(), 100);
    }

    /// Entries removed and put back beside readers leave every other entry
    /// of their leaves readable throughout.
    #[test]
    fn removes_beside_readers_leave_the_rest_of_the_leaf_readable() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let p = tmp("remove-reader");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 1024).unwrap());
        for k in 0..200u64 {
            m.insert(k, k + 1).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (m, stop) = (Arc::clone(&m), Arc::clone(&stop));
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        for k in (0..200u64).filter(|k| k % 4 != 0) {
                            assert_eq!(m.get(&k), Some(k + 1), "a key nobody removes read {k}");
                        }
                    }
                })
            })
            .collect();
        for _ in 0..200 {
            for k in (0..200u64).step_by(4) {
                assert_eq!(m.remove(&k).unwrap(), Some(k + 1));
            }
            for k in (0..200u64).step_by(4) {
                assert_eq!(m.insert(k, k + 1).unwrap(), None);
            }
        }
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(m.len(), 200);
        assert_eq!(m.iter_ascending(), (0..200u64).map(|k| (k, k + 1)).collect::<Vec<_>>());
    }

    /// Writers that hold the map at 100 or 101 entries, each insert followed
    /// by the remove of the same key, spread over every leaf: an iteration
    /// and a full range always return 100 or 101 entries in key order, since
    /// one call reads every leaf as it stood at one instant.
    #[test]
    fn an_iteration_beside_writes_in_place_is_one_instant() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let p = tmp("one-instant");
        let m = Arc::new(ConcurrentBTreeMap::<u64, u64>::create(&p, 1024).unwrap());
        for k in 0..100u64 {
            m.insert(k * 10, k).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let reader = {
            let (m, stop) = (Arc::clone(&m), Arc::clone(&stop));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for all in [
                        m.iter_ascending(),
                        m.range(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, 1000),
                    ] {
                        assert!(all.len() == 100 || all.len() == 101, "a walk read {} entries", all.len());
                        assert!(all.windows(2).all(|w| w[0].0 < w[1].0), "a walk out of key order");
                    }
                }
            })
        };
        for i in 0..20_000u64 {
            let k = (i % 100) * 10 + 5;
            assert_eq!(m.insert(k, i).unwrap(), None);
            assert_eq!(m.remove(&k).unwrap(), Some(i));
        }
        stop.store(true, Ordering::Relaxed);
        reader.join().unwrap();
        assert_eq!(m.len(), 100);
    }
}
