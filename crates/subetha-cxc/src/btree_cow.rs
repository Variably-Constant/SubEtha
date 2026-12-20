//! The write path [`ConcurrentBTreeMap`](crate::ConcurrentBTreeMap) and
//! [`RawConcurrentBTreeMap`](crate::RawConcurrentBTreeMap) share: a leaf takes an insert, a
//! replace or a remove in place, and every other write copies on write and
//! publishes by one CAS.
//!
//! # Leaves written in place
//!
//! Every node starts with a 16-byte control pair. A leaf's low half is its
//! order word: its live count in bits 0..4, then the slot of each live
//! entry in key order, four bits each. Its high half is its meta word: the
//! claim mask in bits 0..15, a bit per slot once it was handed to a writer;
//! the sealed bit 15; the live mask in bits 16..31, a bit per slot the order
//! word names, which every compare-and-swap that puts an entry in or takes
//! one out keeps in step with it (a trim of a sealed leaf's upper half
//! leaves those slots' bits, whose keys sort at or above the leaf's bound,
//! until a write that raises the bound makes the mask exact);
//! the retired bit 31; in bits 32..36 the count of claims whose writer
//! has neither published nor given them up; and the node's incarnation in
//! the top 28 bits. A slot is written once per incarnation, so a reader that
//! loaded an order word reads a whole entry at every slot it names.
//!
//! An insert of a new key claims a free slot by one compare-and-swap of the
//! meta word, writes its entry there, and publishes it with one
//! compare-and-swap of the whole pair that puts the slot's nibble at the
//! key's place. A replace does the same and swaps the old slot's nibble for
//! the new one; a remove drops a nibble. No root word moves. A dead slot
//! stays claimed until the leaf is copied.
//!
//! # Copies
//!
//! A write that cannot land in place (the tree empty, the key in an inner
//! node, a leaf full or with no free slot, a remove that would leave a leaf
//! below its minimum) copies each node it changes, from the root down, into
//! nodes taken from the free stack or the bump cursor, and publishes the new
//! tree with one CAS on the header's root word: the root's index in the low
//! half, a generation in the high half. It seals every published leaf before
//! it reads it, so no write lands in place in a leaf after its copy was
//! taken. The nodes the new tree no longer uses go back to the free stack
//! only after that CAS, a retired leaf only once no claim on it is in
//! flight, so a search that finds the root word unchanged after it finishes
//! read no node a write had freed, and no writer writes a slot of a freed
//! node. A writer whose CAS loses gives its copies back and starts again
//! from the new root, so any number of writers run at once and none waits
//! on another.
//!
//! A writer reads nodes that other writers may free and reuse under it.
//! Every node it copies is checked against the root word once copied, and
//! every count it reads from a node it has not copied is checked the same
//! way before it acts on it, so a write acts only on what the tree held at
//! the root word it started from. Every node a write takes gets a new
//! incarnation, so no compare-and-swap built from an older reading of its
//! pair succeeds.
//!
//! The file holds more nodes than the tree's capacity: room for one write's
//! copies past a full tree, and a reserve only removes draw on once the free
//! stack and the bump cursor are spent. A remove puts back what it drew when
//! it publishes, so a full map can always be emptied.

use std::borrow::Borrow;
use std::cmp::Ordering as KeyOrder;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};

use crate::atomic_pair::AtomicPair;
use crate::concurrent_btree_map::{BTreeError, BTreeHeader, B, MAX_TREE_DEPTH, NIL, T};

/// The most nodes one write copies, takes or replaces.
const SHADOW: usize = 64;

/// Bits of a leaf's order word that hold its live count; the slot nibbles
/// follow.
const COUNT_BITS: usize = 4;

/// Every slot's bit in a claim or live mask: a leaf has one slot per key.
const ALL_SLOTS: u64 = (1u64 << B) - 1;

/// A meta word's sealed bit: no write lands in place in the node.
const SEALED: u64 = 1 << 15;

/// Where a leaf's meta word keeps its live mask: the slots its order word
/// names.
const LIVE_SHIFT: usize = 16;

/// A meta word's retired bit: the leaf left the published tree.
const RETIRED: u64 = 1 << 31;

/// Where a meta word's four-bit count of claims in flight starts: a leaf
/// hands out at most `B` claims per incarnation, an inner node one append
/// at a time.
const IN_FLIGHT_SHIFT: u32 = 32;

/// One claim in a meta word's count of claims in flight.
const IN_FLIGHT_ONE: u64 = 1 << IN_FLIGHT_SHIFT;

/// Where a meta word's incarnation starts: its top 28 bits.
const INCARNATION_SHIFT: u32 = 36;

/// An inner node's meta bit: a writer claimed the position past its last
/// key for an append and has not yet published it.
const APPENDING: u64 = 1;

/// Where an inner node's count word keeps the generation each append and
/// trim advances; the count is below it.
const GEN_SHIFT: u32 = 4;

/// Nibble `i` names slot `i`: the slots of a compact leaf, before its count.
const IDENTITY: u64 = 0x0EDC_BA98_7654_3210;

/// Live entries an order word names, at most `B`.
#[inline(always)]
pub(crate) fn order_len(order: u64) -> usize {
    ((order & 0xF) as usize).min(B)
}

/// The slot holding the entry at position `pos` of an order word, kept
/// inside the node for a word read from a node reused under its reader.
#[inline(always)]
pub(crate) fn slot_of(order: u64, pos: usize) -> usize {
    (((order >> (COUNT_BITS + 4 * pos)) & 0xF) as usize).min(B - 1)
}
/// The first of `count` positions whose key is not below the one sought,
/// and whether the key there is it: `below(i)` says whether the key at `i`
/// orders below it and `is(i)` whether it is it, and each is called only
/// with positions under `count`. Each halving step takes one comparison and
/// no branch on its outcome.
#[inline(always)]
pub(crate) fn lower_bound(count: usize, below: impl Fn(usize) -> bool, is: impl Fn(usize) -> bool) -> (usize, bool) {
    let mut base = 0;
    let mut len = count;
    while len > 1 {
        let half = len / 2;
        if below(base + half - 1) {
            base += half;
        }
        len -= half;
    }
    let pos = base + usize::from(len == 1 && below(base));
    (pos, pos < count && is(pos))
}

/// The order word of a compact leaf of `n` entries: entry `i` in slot `i`.
#[inline(always)]
fn identity(n: usize) -> u64 {
    ((IDENTITY & ((1u64 << (4 * n)) - 1)) << COUNT_BITS) | n as u64
}

/// `order` with `slot` named at position `pos` and the entries from `pos`
/// on one place later; `order` names fewer than `B`.
#[inline(always)]
fn with_slot(order: u64, pos: usize, slot: usize) -> u64 {
    let body = order >> COUNT_BITS;
    let below = body & ((1u64 << (4 * pos)) - 1);
    let above = body >> (4 * pos);
    ((below | (slot as u64) << (4 * pos) | above << (4 * (pos + 1))) << COUNT_BITS) | (order_len(order) + 1) as u64
}

/// `order` without the entry at position `pos`.
#[inline(always)]
fn without_slot(order: u64, pos: usize) -> u64 {
    let body = order >> COUNT_BITS;
    let below = body & ((1u64 << (4 * pos)) - 1);
    let above = body >> (4 * (pos + 1));
    ((below | above << (4 * pos)) << COUNT_BITS) | (order_len(order) - 1) as u64
}

/// `order` with position `pos` naming `slot` in place of what it named.
#[inline(always)]
fn swap_slot(order: u64, pos: usize, slot: usize) -> u64 {
    let at = COUNT_BITS + 4 * pos;
    (order & !(0xFu64 << at)) | (slot as u64) << at
}

/// The slots a meta word's claim mask holds.
#[inline(always)]
fn claims(meta: u64) -> u64 {
    meta & ALL_SLOTS
}

/// The claims handed out whose writer has neither published them nor given
/// them up.
#[inline(always)]
fn in_flight(meta: u64) -> u64 {
    (meta >> IN_FLIGHT_SHIFT) & 0xF
}

/// The live bit of `slot`.
#[inline(always)]
fn live_bit(slot: usize) -> u64 {
    1u64 << (LIVE_SHIFT + slot)
}

/// The slots the first `n` positions of `order` name, as a mask.
#[inline]
fn slots_named(order: u64, n: usize) -> u64 {
    (0..n).fold(0, |mask, p| mask | 1 << slot_of(order, p))
}

/// The slots a leaf's meta word names live.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
pub(crate) fn live_slots(meta: u64) -> u64 {
    (meta >> LIVE_SHIFT) & ALL_SLOTS
}

/// For each of the sixteen four-byte lanes from `keys`, a bit when its
/// unsigned value is below `key` and a bit when it is `key`. One `asm!`
/// block loads the lanes, so a lane a writer fills while it runs is no data
/// race; the caller keeps only the bits a live mask names.
///
/// # Safety
///
/// `keys` points at 64 readable bytes.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
pub(crate) unsafe fn key_lanes_u32(keys: *const u32, key: u32) -> (u64, u64) {
    use std::arch::x86_64::{
        __m128i, _mm_cmpeq_epi32, _mm_cmpgt_epi32, _mm_movemask_epi8, _mm_packs_epi16, _mm_packs_epi32, _mm_set1_epi32,
        _mm_xor_si128,
    };
    let (a, b, c, d): (__m128i, __m128i, __m128i, __m128i);
    // SAFETY: the caller's 64 bytes, read by four unaligned 16-byte loads.
    unsafe {
        std::arch::asm!(
            "movdqu {a}, xmmword ptr [{p}]",
            "movdqu {b}, xmmword ptr [{p} + 16]",
            "movdqu {c}, xmmword ptr [{p} + 32]",
            "movdqu {d}, xmmword ptr [{p} + 48]",
            p = in(reg) keys,
            a = out(xmm_reg) a,
            b = out(xmm_reg) b,
            c = out(xmm_reg) c,
            d = out(xmm_reg) d,
            options(nostack, preserves_flags, readonly),
        );
    }
    // SAFETY: SSE2 instructions, which every x86-64 processor has.
    unsafe {
        let bias = _mm_set1_epi32(i32::MIN);
        let k = _mm_set1_epi32(key as i32);
        let k_biased = _mm_xor_si128(k, bias);
        let below = |v: __m128i| _mm_cmpgt_epi32(k_biased, _mm_xor_si128(v, bias));
        let bits = |w: __m128i, x: __m128i, y: __m128i, z: __m128i| {
            u64::from(_mm_movemask_epi8(_mm_packs_epi16(_mm_packs_epi32(w, x), _mm_packs_epi32(y, z))) as u16)
        };
        (
            bits(below(a), below(b), below(c), below(d)),
            bits(_mm_cmpeq_epi32(k, a), _mm_cmpeq_epi32(k, b), _mm_cmpeq_epi32(k, c), _mm_cmpeq_epi32(k, d)),
        )
    }
}

/// The control pair of an order word and a meta word.
#[inline(always)]
fn pair(order: u64, meta: u64) -> u128 {
    u128::from(order) | u128::from(meta) << 64
}

/// The order word and the meta word of a control pair.
#[inline(always)]
fn halves(word: u128) -> (u64, u64) {
    (word as u64, (word >> 64) as u64)
}

/// The node index a root word names.
#[inline]
pub(crate) fn root_of(word: u64) -> u32 {
    word as u32
}

/// The word that publishes `idx` after `word`: the generation advances, so
/// an index published again is a different word.
#[inline]
fn successor(word: u64, idx: u32) -> u64 {
    ((word >> 32).wrapping_add(1) << 32) | u64::from(idx)
}

/// Levels a tree of `capacity` nodes can have, a split's new root included:
/// below the root every node has at least `T` children.
fn height_bound(capacity: usize) -> usize {
    let mut levels = 3;
    let mut reach = T;
    while reach < capacity {
        reach = reach.saturating_mul(T);
        levels += 1;
    }
    levels
}

/// Nodes one write can take before it publishes: at each level a copy and a
/// split's new node or a borrowed sibling's copy, and a new root.
pub(crate) fn write_nodes(capacity: usize) -> usize {
    2 * height_bound(capacity) + 1
}

/// Where the bump cursor stops: the tree's nodes and one write's copies.
pub(crate) fn bump_nodes(capacity: usize) -> usize {
    capacity + write_nodes(capacity)
}

/// Nodes the file holds: the bump range and a reserve of one write's worth
/// that only removes take.
pub(crate) fn pool_nodes(capacity: usize) -> usize {
    bump_nodes(capacity) + write_nodes(capacity)
}

/// What the write path needs from a tree's node layout.
pub(crate) trait CowNodes {
    /// A key as a caller passes it.
    type Key: ?Sized;
    /// A value as a caller passes it.
    type Value: ?Sized;
    /// A key copied out of a node.
    type OwnedKey: Borrow<Self::Key>;

    fn header(&self) -> &BTreeHeader;
    /// Nodes the published tree may use: the map's capacity.
    fn tree_limit(&self) -> u32;
    /// Nodes the file holds.
    fn pool(&self) -> u32;
    /// Where the bump cursor stops.
    fn bump_end(&self) -> u32;
    /// The word a free node names the next one through: its first child.
    fn link(&self, idx: u32) -> &AtomicU32;
    /// The control pair node `idx` starts with: a leaf's order word in the
    /// low half and its meta word in the high half.
    fn ctl(&self, idx: u32) -> &AtomicPair;
    /// Copy inner node `from`'s count, leaf flag, keys, values and children
    /// over node `to`, leaving `to`'s control pair as it is; the slots past
    /// the count need not be copied.
    fn copy_live(&self, from: u32, to: u32);
    /// The count in node `idx`'s control word, clamped to `B`: an inner
    /// node's keys, or the entries of a leaf a write owns. A published
    /// leaf's live count is the same word read as its order word.
    fn count(&self, idx: u32) -> usize;
    fn set_count(&self, idx: u32, count: usize);
    fn is_leaf(&self, idx: u32) -> bool;
    fn set_leaf(&self, idx: u32, leaf: bool);
    fn child(&self, idx: u32, i: usize) -> u32;
    fn set_child(&self, idx: u32, i: usize, to: u32);
    /// Where `key` sits in node `idx` and whether it is there: on a miss the
    /// child to descend into, or where a leaf would take it. It reads the
    /// first `count` entries, so it serves an inner node or a leaf a write
    /// owns; a published leaf is searched by `leaf_search`.
    fn search(&self, idx: u32, key: &Self::Key) -> (usize, bool) {
        self.search_in(idx, key, self.count(idx))
    }
    /// [`search`](Self::search) over the first `count` keys of node `idx`,
    /// a count its caller read; at most `B`.
    fn search_in(&self, idx: u32, key: &Self::Key, count: usize) -> (usize, bool);
    /// How key `i` of node `a` orders against key `j` of node `b`; a leaf's
    /// keys are numbered by slot.
    fn order_between(&self, a: u32, i: usize, b: u32, j: usize) -> KeyOrder;
    /// Where `key` sits among the entries the order word `order` names in
    /// leaf `idx`, and whether it is there; `meta` is the meta word read
    /// with `order`, whose live mask names the same entries.
    fn leaf_search(&self, idx: u32, key: &Self::Key, order: u64, meta: u64) -> (usize, bool);
    /// The slot holding `key` in leaf `idx`, read under the one word of its
    /// control pair loaded here; `None` when `key` is not there.
    fn leaf_find(&self, idx: u32, key: &Self::Key) -> Option<usize> {
        let order = self.ctl(idx).load_lo();
        fence(Ordering::Acquire);
        scan_leaf(self, idx, key, order)
    }
    /// How the key at `i` of node `idx` orders against `key`.
    fn order_at(&self, idx: u32, i: usize, key: &Self::Key) -> KeyOrder;
    /// Copy entry `from` of node `src` over entry `to` of node `dst`; a
    /// leaf's entries are numbered by slot.
    fn copy_entry(&self, dst: u32, to: usize, src: u32, from: usize);
    /// Copy entries `from..from + n` of node `src` over entries
    /// `to..to + n` of node `dst`; the two runs may overlap.
    fn copy_entries(&self, dst: u32, to: usize, src: u32, from: usize, n: usize);
    /// Copy children `from..from + n` of node `src` over children
    /// `to..to + n` of node `dst`; the two runs may overlap.
    fn copy_children(&self, dst: u32, to: usize, src: u32, from: usize, n: usize);
    fn write_entry(&self, idx: u32, i: usize, key: &Self::Key, value: &Self::Value);
    fn write_value(&self, idx: u32, i: usize, value: &Self::Value);
    fn key_at(&self, idx: u32, i: usize) -> Self::OwnedKey;
}

/// The slot holding `key` among the entries `order` names in leaf `idx`,
/// found by testing the entries in key order, no test waiting on the one
/// before; `None` at the first entry past `key`, or past the last entry,
/// when `key` is not there.
pub(crate) fn scan_leaf<S: CowNodes + ?Sized>(t: &S, idx: u32, key: &S::Key, order: u64) -> Option<usize> {
    for i in 0..order_len(order) {
        let slot = slot_of(order, i);
        match t.order_at(idx, slot, key) {
            KeyOrder::Equal => return Some(slot),
            KeyOrder::Greater => return None,
            KeyOrder::Less => {}
        }
    }
    None
}

/// Whether the root word still reads `seen`, after everything read before.
#[inline]
pub(crate) fn unchanged(header: &BTreeHeader, seen: u64) -> bool {
    fence(Ordering::Acquire);
    header.root.load(Ordering::Relaxed) == seen
}

/// Search for `key` from the published root, calling `hit` with the node and
/// slot that hold it, and answer whether it was there. A leaf is read under
/// the one word of its pair [`leaf_find`](CowNodes::leaf_find) loads. The
/// search starts again when a write published under it; it never waits.
#[inline]
pub(crate) fn lookup<S, F>(tree: &S, key: &S::Key, mut hit: F) -> bool
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
{
    let header = tree.header();
    let pool = tree.pool();
    loop {
        let seen = header.root.load(Ordering::Acquire);
        let mut idx = root_of(seen);
        let mut found = false;
        let mut torn = false;
        let mut depth = MAX_TREE_DEPTH;
        while idx != NIL {
            if idx >= pool || depth == 0 {
                torn = true;
                break;
            }
            depth -= 1;
            if tree.is_leaf(idx) {
                if let Some(slot) = tree.leaf_find(idx, key) {
                    hit(idx, slot);
                    found = true;
                }
                break;
            }
            let word = tree.ctl(idx).load_lo();
            // An append writes its key and child before the count that
            // publishes them.
            fence(Ordering::Acquire);
            let (pos, here) = tree.search_in(idx, key, order_len(word));
            if here {
                hit(idx, pos);
                found = true;
                break;
            }
            idx = tree.child(idx, pos);
        }
        if !torn && unchanged(header, seen) {
            return found;
        }
        std::hint::spin_loop();
    }
}

/// Insert or overwrite `key`: in place in its leaf when the leaf can take
/// it, else by a copy of its path. `previous` sees each attempt's
/// overwritten entry; after `Ok(true)` its last call was the entry the
/// published write replaced. `Ok(true)` when the key was there.
pub(crate) fn insert<S, F>(tree: &S, key: &S::Key, value: &S::Value, previous: F) -> Result<bool, BTreeError>
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
{
    insert_if(tree, key, value, previous, |_| true).map(|written| written == Some(true))
}

/// Insert or overwrite `key` as [`insert`] does, only while `accept` takes
/// the entry the key holds: `None` when the key is absent, else the node and
/// slot of its entry. `Ok(None)` when `accept` turned the write away, which
/// leaves the tree as it was; otherwise `Ok(Some(true))` when the key was
/// there.
pub(crate) fn insert_if<S, F, A>(
    tree: &S,
    key: &S::Key,
    value: &S::Value,
    mut previous: F,
    mut accept: A,
) -> Result<Option<bool>, BTreeError>
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
    A: FnMut(Option<(u32, usize)>) -> bool,
{
    let mut lists = Lists::uninit();
    loop {
        let (seen, grow) = match insert_in_place(tree, key, value, &mut previous, &mut accept) {
            InPlace::Done(replaced) => {
                if !replaced {
                    tree.header().len.fetch_add(1, Ordering::AcqRel);
                }
                return Ok(Some(replaced));
            }
            InPlace::Retry => continue,
            InPlace::Refused => return Ok(None),
            InPlace::Copy { seen, grow } => (seen, grow),
        };
        // The descent in place counted the nodes a copy adds at the root word
        // it read, which a write starting from that word decides on.
        let now = tree.header().root.load(Ordering::Acquire);
        if now == seen && overfills(tree, grow) {
            return Err(BTreeError::Full);
        }
        let mut write = Write::begin_at(tree, now, false, &mut lists);
        if now != seen {
            match write.refused(key) {
                Ok(false) => {}
                Ok(true) | Err(Abort::Full) => return Err(BTreeError::Full),
                Err(Abort::Moved) => continue,
            }
        }
        // `accept` judges the entry when the copy finds it, before the copy
        // writes the new value over it; the leaf it came from stays sealed
        // until the publish or the abandon, so that is the entry the publish
        // replaces.
        let mut verdict = None;
        let copied = write.insert(key, value, &mut |idx, slot| {
            verdict = Some(accept(Some((idx, slot))));
            previous(idx, slot)
        });
        let result = match copied {
            Ok((root, replaced)) => {
                let taken = if replaced { verdict == Some(true) } else { accept(None) };
                if !taken {
                    write.abandon();
                    return Ok(None);
                }
                write.publish(root).map(|done| done.then_some(replaced))
            }
            Err(stop) => Err(stop),
        };
        match result {
            Ok(Some(replaced)) => {
                if !replaced {
                    tree.header().len.fetch_add(1, Ordering::AcqRel);
                }
                return Ok(Some(replaced));
            }
            Ok(None) => {}
            Err(stop) => {
                write.abandon();
                if matches!(stop, Abort::Full) && unchanged(tree.header(), write.seen) {
                    return Err(BTreeError::Full);
                }
            }
        }
    }
}

/// Remove `key`: in place in its leaf when the leaf keeps its minimum, else
/// by a copy of its path. `taken` sees each attempt's removed entry; after
/// `Ok(true)` its last call was the entry the published write removed.
/// `Ok(true)` when the key was there. A key that is absent leaves the tree
/// as it is.
pub(crate) fn remove<S, F>(tree: &S, key: &S::Key, taken: F) -> Result<bool, BTreeError>
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
{
    remove_if(tree, key, taken, |_| true)
}

/// Remove `key` as [`remove`] does, only while `accept` takes the node and
/// slot of the entry it would remove. `Ok(false)` when the key is absent or
/// `accept` turned the removal away, either of which leaves the tree as it
/// was.
pub(crate) fn remove_if<S, F, A>(tree: &S, key: &S::Key, mut taken: F, mut accept: A) -> Result<bool, BTreeError>
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
    A: FnMut(Option<(u32, usize)>) -> bool,
{
    let mut lists = Lists::uninit();
    loop {
        match remove_in_place(tree, key, &mut taken, &mut accept) {
            InPlace::Done(removed) => {
                if removed {
                    tree.header().len.fetch_sub(1, Ordering::AcqRel);
                }
                return Ok(removed);
            }
            InPlace::Retry => continue,
            InPlace::Refused => return Ok(false),
            InPlace::Copy { .. } => {}
        }
        let mut write = Write::begin(tree, true, &mut lists);
        // `accept` judges the entry when the copy finds it, before the copy
        // moves entries over it; the leaf it came from stays sealed until the
        // publish or the abandon, so that is the entry removed.
        let mut verdict = None;
        let result = match write.holds(key) {
            Ok(false) => return Ok(false),
            Ok(true) => {
                let copied = write.remove(key, &mut |idx, slot| {
                    verdict = Some(accept(Some((idx, slot))));
                    taken(idx, slot)
                });
                match copied {
                    Ok(root) => {
                        if verdict != Some(true) {
                            write.abandon();
                            return Ok(false);
                        }
                        write.publish(root)
                    }
                    Err(stop) => Err(stop),
                }
            }
            Err(stop) => Err(stop),
        };
        match result {
            Ok(true) => {
                tree.header().len.fetch_sub(1, Ordering::AcqRel);
                return Ok(true);
            }
            Ok(false) => {}
            Err(stop) => {
                write.abandon();
                if matches!(stop, Abort::Full) && unchanged(tree.header(), write.seen) {
                    return Err(BTreeError::Full);
                }
            }
        }
    }
}

/// A write that copies its path for inserting `key` and stops before its
/// CAS, as a writer that died there would: the nodes it took stay taken.
#[cfg(test)]
pub(crate) fn stop_a_write<S: CowNodes + ?Sized>(tree: &S, key: &S::Key, value: &S::Value) {
    let mut lists = Lists::uninit();
    let mut write = Write::begin(tree, false, &mut lists);
    assert!(write.insert(key, value, &mut |_, _| {}).is_ok(), "the stopped write could not copy its path");
}

/// Unpublish the whole tree by one CAS, its leaves sealed first so no write
/// lands in place in them after, and give its nodes and its entry count
/// back; a leaf with a claim in flight goes back when the claim settles.
pub(crate) fn clear<S: CowNodes + ?Sized>(tree: &S) {
    let header = tree.header();
    let mut seen = header.root.load(Ordering::Acquire);
    loop {
        seal_nodes(tree, root_of(seen), MAX_TREE_DEPTH);
        match header.root.compare_exchange_weak(seen, successor(seen, NIL), Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(now) => seen = now,
        }
    }
    let mut nodes = Vec::new();
    let mut entries = 0u64;
    gather(tree, root_of(seen), None, &mut nodes, &mut entries, MAX_TREE_DEPTH);
    header.live.fetch_sub(nodes.len() as u32, Ordering::AcqRel);
    header.len.fetch_sub(entries, Ordering::AcqRel);
    nodes.retain(|&idx| retire_leaf(tree, idx));
    push_all(tree, &header.free_head, &nodes, &[]);
}

/// Every node and the entry count of an unpublished subtree, a leaf's count
/// read from its sealed order word cut to the bound its parent's key sets:
/// `under` names that parent and the leaf's position in it.
fn gather<S: CowNodes + ?Sized>(tree: &S, idx: u32, under: Option<(u32, usize)>, nodes: &mut Vec<u32>, entries: &mut u64, depth: u32) {
    if idx == NIL || idx >= tree.pool() || depth == 0 {
        return;
    }
    nodes.push(idx);
    if tree.is_leaf(idx) {
        let order = tree.ctl(idx).load_lo();
        let order = match under {
            Some((parent, i)) => bounded(tree, parent, i, idx, order),
            None => order,
        };
        *entries += order_len(order) as u64;
        return;
    }
    let count = match under {
        Some((parent, i)) => order_len(bounded(tree, parent, i, idx, tree.ctl(idx).load_lo())),
        None => tree.count(idx),
    };
    *entries += count as u64;
    for i in 0..=count {
        gather(tree, tree.child(idx, i), Some((idx, i)), nodes, entries, depth - 1);
    }
}

/// Seal every node of the subtree under `idx`, so no write lands in place
/// in a leaf and no append in an inner node from here on.
fn seal_nodes<S: CowNodes + ?Sized>(tree: &S, idx: u32, depth: u32) {
    if idx == NIL || idx >= tree.pool() || depth == 0 {
        return;
    }
    let word = seal(tree, idx);
    if tree.is_leaf(idx) {
        return;
    }
    for i in 0..=order_len(word) {
        seal_nodes(tree, tree.child(idx, i), depth - 1);
    }
}

/// Take the top node of the stack at `head`.
fn pop<S: CowNodes + ?Sized>(tree: &S, head: &AtomicU64) -> Option<u32> {
    let pool = tree.pool();
    let mut word = head.load(Ordering::Acquire);
    loop {
        let top = word as u32;
        if top == NIL || top >= pool {
            return None;
        }
        let next = tree.link(top).load(Ordering::Relaxed);
        match head.compare_exchange_weak(word, successor(word, next), Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Some(top),
            Err(now) => word = now,
        }
    }
}

/// Put the nodes of `a` and then those of `b` on the stack at `head` in one
/// CAS, the first of them on top.
fn push_all<S: CowNodes + ?Sized>(tree: &S, head: &AtomicU64, a: &[u32], b: &[u32]) {
    let mut nodes = a.iter().chain(b).copied();
    let Some(first) = nodes.next() else {
        return;
    };
    let mut last = first;
    for idx in nodes {
        tree.link(last).store(idx, Ordering::Relaxed);
        last = idx;
    }
    let mut word = head.load(Ordering::Relaxed);
    loop {
        tree.link(last).store(word as u32, Ordering::Relaxed);
        match head.compare_exchange_weak(word, successor(word, first), Ordering::Release, Ordering::Relaxed) {
            Ok(_) => return,
            Err(now) => word = now,
        }
    }
}

/// The live entries of node `idx`, from the low half of its control pair:
/// a leaf's order word and an inner node's count word both keep the count
/// in their low bits.
#[inline(always)]
fn len_of<S: CowNodes + ?Sized>(t: &S, idx: u32) -> usize {
    order_len(t.ctl(idx).load_lo())
}

/// Give node `idx`, which a write owns, `n` entries in its first `n` slots:
/// its count, and for a leaf an order word naming those slots and a meta
/// word with them claimed and live, open to writes in place once the
/// leaf is published; an inner node's count word holds `n` at generation
/// zero, the node open to appends once it is published.
#[inline]
fn set_len<S: CowNodes + ?Sized>(t: &S, idx: u32, n: usize) {
    t.set_count(idx, n);
    let ctl = t.ctl(idx);
    let incarnation = ctl.load_hi() >> INCARNATION_SHIFT << INCARNATION_SHIFT;
    if t.is_leaf(idx) {
        let held = (1u64 << n) - 1;
        ctl.store_hi(incarnation | held | held << LIVE_SHIFT);
        ctl.store_lo(identity(n));
    } else {
        ctl.store_hi(incarnation);
        ctl.store_lo(n as u64);
    }
}

/// `order` naming only its first `n` entries.
#[inline(always)]
fn first_of(order: u64, n: usize) -> u64 {
    (order & !0xF) | n as u64
}

/// The order word a walk reads leaf `leaf`, child `i` of `parent`, under,
/// from the leaf's pair `word`. A sealed full leaf may be one an append
/// split and its splitter has not yet trimmed, so it is cut to the bound
/// `parent`'s key `i` sets.
#[inline(always)]
pub(crate) fn walk_order<S: CowNodes + ?Sized>(t: &S, parent: u32, i: usize, leaf: u32, word: u128) -> u64 {
    let (order, meta) = halves(word);
    if meta & SEALED == 0 || order_len(order) < B { order } else { bounded(t, parent, i, leaf, order) }
}

/// The low half `order` of node `node`'s pair, `node` being child `i` of
/// `parent`, cut to the entries below `parent`'s key `i`. A node an append
/// split keeps its upper half, which its right sibling now holds, until its
/// splitter trims it. A leaf's entries are found through its order word's
/// slots, an inner node's in place.
fn bounded<S: CowNodes + ?Sized>(t: &S, parent: u32, i: usize, node: u32, order: u64) -> u64 {
    let n = order_len(order);
    if n < B || i >= t.count(parent) {
        return order;
    }
    let leaf = t.is_leaf(node);
    let at = |p: usize| if leaf { slot_of(order, p) } else { p };
    if t.order_between(node, at(n - 1), parent, i) == KeyOrder::Less {
        return order;
    }
    let below = |p: usize| t.order_between(node, at(p), parent, i) == KeyOrder::Less;
    first_of(order, lower_bound(n, below, |_| false).0)
}

/// Give node `idx`, just taken for a write, a new incarnation, sealed and
/// empty, so no compare-and-swap built from a reading of its pair before it
/// was freed matches it.
#[inline]
fn renew<S: CowNodes + ?Sized>(t: &S, idx: u32) {
    let ctl = t.ctl(idx);
    let incarnation = (ctl.load_hi() >> INCARNATION_SHIFT).wrapping_add(1);
    ctl.store_hi(incarnation << INCARNATION_SHIFT | SEALED);
    ctl.store_lo(0);
}

/// Seal node `idx`, so no write lands in place in a leaf and no append in
/// an inner node from here on, and return the low half of its pair as
/// sealed: an inner node's count word, which nothing changes after, or a
/// leaf's order word, which only an append split's trim changes after.
#[inline]
fn seal<S: CowNodes + ?Sized>(t: &S, idx: u32) -> u64 {
    let ctl = t.ctl(idx);
    let mut meta = ctl.load_hi();
    while meta & SEALED == 0 {
        match ctl.compare_exchange_hi(meta, meta | SEALED) {
            Ok(_) => break,
            Err(found) => meta = found,
        }
    }
    fence(Ordering::Acquire);
    ctl.load_lo()
}

/// Copy the live entries of leaf `from`, sealed with order word `order`,
/// into node `to` in key order, and lay `to` out as a compact leaf of them.
#[inline]
fn copy_leaf<S: CowNodes + ?Sized>(t: &S, from: u32, to: u32, order: u64) {
    let n = order_len(order);
    t.set_leaf(to, true);
    for i in 0..n {
        t.copy_entry(to, i, from, slot_of(order, i));
    }
    set_len(t, to, n);
}

/// Give up a claim on node `idx` whose publish a seal turned away (an inner
/// node's one claim is its append's), and give the node back when it has
/// left the tree and this was the last claim on it in flight. A leaf's slot
/// stays claimed and dead.
fn settle<S: CowNodes + ?Sized>(t: &S, idx: u32) {
    let ctl = t.ctl(idx);
    let mut meta = ctl.load_hi();
    loop {
        debug_assert!(in_flight(meta) > 0, "a claim settles that was never counted");
        let next = meta - IN_FLIGHT_ONE;
        match ctl.compare_exchange_hi(meta, next) {
            Ok(_) => {
                if next & RETIRED != 0 && in_flight(next) == 0 {
                    push_all(t, &t.header().free_head, &[idx], &[]);
                }
                return;
            }
            Err(found) => meta = found,
        }
    }
}

/// Mark node `idx`, which a published write took out of the tree, retired,
/// and answer whether it may go back now, which it may once no claim on it
/// is in flight (an inner node's is an append's); otherwise the last claim
/// to settle gives it back.
fn retire_leaf<S: CowNodes + ?Sized>(t: &S, idx: u32) -> bool {
    let ctl = t.ctl(idx);
    let mut meta = ctl.load_hi();
    loop {
        match ctl.compare_exchange_hi(meta, meta | RETIRED) {
            Ok(_) => return in_flight(meta) == 0,
            Err(found) => meta = found,
        }
    }
}

/// Whether an insert that adds `grow` nodes to the published tree takes it
/// past its capacity.
#[inline]
fn overfills<S: CowNodes + ?Sized>(tree: &S, grow: u32) -> bool {
    let live = tree.header().live.load(Ordering::Acquire);
    grow > 0 && live.saturating_add(grow) > tree.tree_limit()
}

/// What a write tried in place came to.
enum InPlace {
    /// Published in place: whether the key was there.
    Done(bool),
    /// The write takes the copy path. `seen` is the root word the descent
    /// started from and `grow` the nodes an insert by copy adds there, as
    /// [`Write::growth`] counts them.
    Copy { seen: u64, grow: u32 },
    /// A write published under the descent: start again.
    Retry,
    /// The caller's condition turned the write away: the key does not hold
    /// the entry it expected.
    Refused,
}

/// Insert or overwrite `key` in the leaf its place lies in, copying
/// nothing: claim a free slot, write the entry there, and publish it by one
/// compare-and-swap of the leaf's control pair.
fn insert_in_place<S, F, A>(tree: &S, key: &S::Key, value: &S::Value, previous: &mut F, accept: &mut A) -> InPlace
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
    A: FnMut(Option<(u32, usize)>) -> bool,
{
    let header = tree.header();
    let pool = tree.pool();
    let seen = header.root.load(Ordering::Acquire);
    let mut idx = root_of(seen);
    if idx == NIL {
        return InPlace::Copy { seen, grow: 1 };
    }
    if idx >= pool {
        return InPlace::Retry;
    }
    let mut grow = if len_of(tree, idx) == B { 2 } else { 0 };
    let mut depth = MAX_TREE_DEPTH;
    // The leaf's parent, the count word its search used, and the leaf's
    // position in it; and the same for the parent's parent.
    let mut parent = (NIL, 0u64, 0usize);
    let mut grand = (NIL, 0u64, 0usize);
    while !tree.is_leaf(idx) {
        if depth == 0 {
            return InPlace::Retry;
        }
        depth -= 1;
        let count_word = tree.ctl(idx).load_lo();
        fence(Ordering::Acquire);
        let (pos, here) = tree.search_in(idx, key, order_len(count_word));
        if here {
            return InPlace::Copy { seen, grow };
        }
        let child = tree.child(idx, pos);
        if child >= pool {
            return InPlace::Retry;
        }
        if len_of(tree, child) == B {
            grow += 1;
        }
        grand = parent;
        parent = (idx, count_word, pos);
        idx = child;
    }
    let ctl = tree.ctl(idx);
    let mut word = ctl.load();
    if !unchanged(header, seen) {
        return InPlace::Retry;
    }
    // `idx` is the leaf the key's place lies in and `word` its pair: while
    // its pair keeps this incarnation unsealed, no copy has taken it, so
    // it keeps the bounds its parents gave it.
    let incarnation = halves(word).1 >> INCARNATION_SHIFT;
    let mut claimed = None;
    loop {
        let (order, mut meta) = halves(word);
        if meta >> INCARNATION_SHIFT != incarnation {
            return InPlace::Retry;
        }
        if meta & SEALED != 0 {
            if claimed.is_some() {
                settle(tree, idx);
            }
            return InPlace::Copy { seen, grow };
        }
        let slot = match claimed {
            Some(slot) => slot,
            None => {
                // The condition is judged on the entry the key holds now,
                // before a slot is spent on the write.
                let (pos, here) = tree.leaf_search(idx, key, order, meta);
                if !accept(here.then(|| (idx, slot_of(order, pos)))) {
                    return InPlace::Refused;
                }
                let free = !claims(meta) & ALL_SLOTS;
                if free == 0 {
                    // A full leaf, the last child of a parent with room, takes
                    // a new key past its median by an append split, when the
                    // tree has room for one more node.
                    let (p, count_word, at) = parent;
                    if p != NIL
                        && order_len(order) == B
                        && at == order_len(count_word)
                        && at < B
                        && !overfills(tree, 1)
                        && let Some(done) = append_split(tree, (p, count_word), idx, word, key, value)
                    {
                        return done;
                    }
                    // A full parent that is the last child of one with room
                    // first splits by an append there; the leaf's own append
                    // follows on the next attempt.
                    let (g, g_word, g_at) = grand;
                    if p != NIL
                        && g != NIL
                        && order_len(order) == B
                        && at == B
                        && order_len(count_word) == B
                        && g_at == order_len(g_word)
                        && g_at < B
                        && !overfills(tree, 1)
                        && let Some(done) = inner_append_split(tree, (g, g_word), p, count_word)
                    {
                        return done;
                    }
                    return InPlace::Copy { seen, grow };
                }
                let slot = free.trailing_zeros() as usize;
                let with_claim = (meta | 1 << slot) + IN_FLIGHT_ONE;
                if ctl.compare_exchange_hi(meta, with_claim).is_err() {
                    word = ctl.load();
                    continue;
                }
                meta = with_claim;
                tree.write_entry(idx, slot, key, value);
                #[cfg(test)]
                if CLAIM_STOP.get() {
                    panic!("a writer stopped after filling its claimed slot");
                }
                claimed = Some(slot);
                slot
            }
        };
        // The order word names claimed slots only, so the entry just written
        // to a free one is outside what this search reads.
        let (pos, here) = tree.leaf_search(idx, key, order, meta);
        // A slot of ours not yet in the order word keeps it below `B`.
        debug_assert!(here || order_len(order) < B);
        if !accept(here.then(|| (idx, slot_of(order, pos)))) {
            settle(tree, idx);
            return InPlace::Refused;
        }
        let settled = meta - IN_FLIGHT_ONE;
        let (next, live) = if here {
            let old = slot_of(order, pos);
            previous(idx, old);
            (swap_slot(order, pos, slot), (settled & !live_bit(old)) | live_bit(slot))
        } else {
            (with_slot(order, pos, slot), settled | live_bit(slot))
        };
        debug_assert_eq!(slots_named(next, order_len(next)), (live >> LIVE_SHIFT) & ALL_SLOTS, "a live mask apart from its order word");
        match ctl.compare_exchange(pair(order, meta), pair(next, live)) {
            Ok(_) => return InPlace::Done(here),
            Err(found) => word = found,
        }
    }
}

/// Insert `key`, new to full leaf `leaf`, the last child of `parent.0`, by
/// splitting the leaf with an append: the leaf is sealed, its entries above
/// the median and `key` go to a new leaf, the median and the new leaf go to
/// the parent's next position, which one compare-and-swap of the parent's
/// control pair publishes, and the leaf is then trimmed to its entries below
/// the median. `parent.1` is the count word the descent read and `word` the
/// leaf's pair; the caller found room in the tree for one more node. `None`
/// when `key` sorts at or below the median or is there, when the free
/// stack and the bump cursor are spent, or when a seal or another write
/// turns the append away, so the copy path takes the insert.
fn append_split<S: CowNodes + ?Sized>(
    tree: &S,
    parent: (u32, u64),
    leaf: u32,
    word: u128,
    key: &S::Key,
    value: &S::Value,
) -> Option<InPlace> {
    let (p, count_word) = parent;
    let pctl = tree.ctl(p);
    let pmeta = pctl.load_hi();
    if pmeta & (SEALED | APPENDING) != 0 || pctl.load_lo() != count_word {
        return None;
    }
    let (order, meta) = halves(word);
    let (pos, here) = tree.leaf_search(leaf, key, order, meta);
    if here || pos < T {
        return None;
    }
    let lctl = tree.ctl(leaf);
    if lctl.compare_exchange_hi(meta, meta | SEALED).is_err() {
        return Some(InPlace::Retry);
    }
    fence(Ordering::Acquire);
    // A remove between the pair's read and the seal leaves no full leaf.
    if lctl.load_lo() != order {
        return None;
    }
    let right = take_node(tree)?;
    renew(tree, right);
    tree.set_leaf(right, true);
    let mut at = 0;
    for j in T..pos {
        tree.copy_entry(right, at, leaf, slot_of(order, j));
        at += 1;
    }
    tree.write_entry(right, at, key, value);
    at += 1;
    for j in pos..B {
        tree.copy_entry(right, at, leaf, slot_of(order, j));
        at += 1;
    }
    set_len(tree, right, at);
    let claimed = (pmeta | APPENDING) + IN_FLIGHT_ONE;
    if pctl.compare_exchange_hi(pmeta, claimed).is_err() {
        push_all(tree, &tree.header().free_head, &[right], &[]);
        return None;
    }
    let c = order_len(count_word);
    tree.copy_entry(p, c, leaf, slot_of(order, T - 1));
    tree.set_child(p, c + 1, right);
    #[cfg(test)]
    if APPEND_STOP.get() == AppendStop::AfterClaim {
        return Some(InPlace::Retry);
    }
    let next = (c as u64 + 1) | ((count_word >> GEN_SHIFT).wrapping_add(1) << GEN_SHIFT);
    if pctl.compare_exchange(pair(count_word, claimed), pair(next, pmeta)).is_err() {
        // A copier sealed the parent first: the append never joined the tree.
        settle(tree, p);
        push_all(tree, &tree.header().free_head, &[right], &[]);
        return None;
    }
    // A newer root word sends every read that overlapped the append back to
    // the root before the trim can show it a leaf missing its upper half.
    tree.header().root.fetch_add(1 << 32, Ordering::AcqRel);
    tree.header().live.fetch_add(1, Ordering::AcqRel);
    #[cfg(test)]
    if APPEND_STOP.get() == AppendStop::BeforeTrim {
        return Some(InPlace::Done(false));
    }
    trim(tree, leaf, meta >> INCARNATION_SHIFT, T - 1);
    Some(InPlace::Done(false))
}

/// Split full inner node `node`, the last child of `grand.0`, by an append,
/// as [`append_split`] splits a leaf: the node is sealed, its keys from `T`
/// on and its children from `T` on go to a new inner node, its median and
/// the new node go to the grandparent's next position by one compare-and-
/// swap of its control pair, and the node is then trimmed to its first
/// `T - 1` keys. `grand.1` is the grandparent's count word and `word` the
/// node's, as the descent read them; the caller found room for one more
/// node. `Some(Retry)` once it is published, so the insert descends again
/// and splits its leaf under the new node; `None` when a seal or another
/// write turns it away.
fn inner_append_split<S: CowNodes + ?Sized>(tree: &S, grand: (u32, u64), node: u32, word: u64) -> Option<InPlace> {
    let (g, g_word) = grand;
    let gctl = tree.ctl(g);
    let gmeta = gctl.load_hi();
    if gmeta & (SEALED | APPENDING) != 0 || gctl.load_lo() != g_word {
        return None;
    }
    let nctl = tree.ctl(node);
    let nmeta = nctl.load_hi();
    if nmeta & (SEALED | APPENDING) != 0 {
        return None;
    }
    if nctl.compare_exchange_hi(nmeta, nmeta | SEALED).is_err() {
        return Some(InPlace::Retry);
    }
    fence(Ordering::Acquire);
    if nctl.load_lo() != word || order_len(word) != B {
        return None;
    }
    trim_spine(tree, node, T - 1);
    let right = take_node(tree)?;
    renew(tree, right);
    tree.set_leaf(right, false);
    tree.copy_entries(right, 0, node, T, B - T);
    tree.copy_children(right, 0, node, T, B + 1 - T);
    set_len(tree, right, B - T);
    let claimed = (gmeta | APPENDING) + IN_FLIGHT_ONE;
    if gctl.compare_exchange_hi(gmeta, claimed).is_err() {
        push_all(tree, &tree.header().free_head, &[right], &[]);
        return None;
    }
    let c = order_len(g_word);
    tree.copy_entry(g, c, node, T - 1);
    tree.set_child(g, c + 1, right);
    #[cfg(test)]
    if APPEND_STOP.get() == AppendStop::AfterClaim {
        return Some(InPlace::Retry);
    }
    let next = (c as u64 + 1) | ((g_word >> GEN_SHIFT).wrapping_add(1) << GEN_SHIFT);
    if gctl.compare_exchange(pair(g_word, claimed), pair(next, gmeta)).is_err() {
        settle(tree, g);
        push_all(tree, &tree.header().free_head, &[right], &[]);
        return None;
    }
    tree.header().root.fetch_add(1 << 32, Ordering::AcqRel);
    tree.header().live.fetch_add(1, Ordering::AcqRel);
    #[cfg(test)]
    if APPEND_STOP.get() == AppendStop::BeforeTrim {
        return Some(InPlace::Retry);
    }
    trim(tree, node, nmeta >> INCARNATION_SHIFT, T - 1);
    Some(InPlace::Retry)
}

/// Where a test stops this thread's append splits, as a splitter that died
/// there would.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppendStop {
    /// Every split runs to its end.
    Never,
    /// After the parent's position is claimed and written: the claim stays,
    /// the new leaf stays taken, and the insert takes the copy path.
    AfterClaim,
    /// After the append is published: the split leaf keeps its upper half.
    BeforeTrim,
}

#[cfg(test)]
thread_local! {
    pub(crate) static APPEND_STOP: std::cell::Cell<AppendStop> = const { std::cell::Cell::new(AppendStop::Never) };
    pub(crate) static CLAIM_STOP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Stops this thread's inserts in place between filling a claimed slot and
/// publishing it, by a panic, as a writer killed there would stop, until
/// dropped.
#[cfg(test)]
pub(crate) struct StopClaims;

#[cfg(test)]
impl StopClaims {
    pub(crate) fn now() -> Self {
        CLAIM_STOP.set(true);
        StopClaims
    }
}

#[cfg(test)]
impl Drop for StopClaims {
    fn drop(&mut self) {
        CLAIM_STOP.set(false);
    }
}

/// Stops this thread's append splits at `stop` until dropped.
#[cfg(test)]
pub(crate) struct StopAppends;

#[cfg(test)]
impl StopAppends {
    pub(crate) fn at(stop: AppendStop) -> Self {
        APPEND_STOP.set(stop);
        StopAppends
    }
}

#[cfg(test)]
impl Drop for StopAppends {
    fn drop(&mut self) {
        APPEND_STOP.set(AppendStop::Never);
    }
}

/// Trim `node`, which an append split, to its first `n` entries, while it
/// keeps incarnation `incarnation`: the splitter's last step, which a later
/// write may take for a splitter that stopped short of it. Once the node is
/// sealed nothing else writes the low half of its pair; a claim giving up
/// moves its meta word, and a copy may since have retired it and a write
/// taken it. A leaf's live mask keeps the bits of the slots the trim cuts:
/// their keys sort at or above the leaf's bound, so no search the leaf's
/// parents route to it counts them, a sealed leaf takes no write in place
/// that reads the mask, and a write about to raise the bound makes the mask
/// exact first by [`cut_leaf`].
fn trim<S: CowNodes + ?Sized>(tree: &S, node: u32, incarnation: u64, n: usize) {
    let ctl = tree.ctl(node);
    let mut word = ctl.load();
    loop {
        let (order, meta) = halves(word);
        if meta >> INCARNATION_SHIFT != incarnation || meta & RETIRED != 0 || order_len(order) <= n {
            return;
        }
        match ctl.compare_exchange(word, pair(first_of(order, n), meta)) {
            Ok(_) => return,
            Err(found) => word = found,
        }
    }
}

/// Trim every node on the right spine of `parent`'s child `i` that holds
/// entries at or above `parent`'s key `i`: an append splitter that stopped
/// before its trim left such a node holding an upper half its right sibling
/// holds too. Writes call it before key `i` stops bounding the child, when
/// the key moves up or out of `parent` or a larger key replaces it, so a
/// last child, which reads take whole, never holds such a half. Only
/// entries every read already cuts are dropped.
fn trim_spine<S: CowNodes + ?Sized>(tree: &S, parent: u32, i: usize) {
    let mut node = tree.child(parent, i);
    for _ in 0..MAX_TREE_DEPTH {
        if node >= tree.pool() {
            return;
        }
        let (order, meta) = halves(tree.ctl(node).load());
        let cut = bounded(tree, parent, i, node, order);
        if tree.is_leaf(node) {
            // Only a sealed leaf holds a cut half; an open one's mask is
            // exact, and its writers may be adding entries past `cut`.
            if meta & SEALED != 0 {
                cut_leaf(tree, node, meta >> INCARNATION_SHIFT, order_len(cut));
            }
            return;
        }
        if cut != order {
            trim(tree, node, meta >> INCARNATION_SHIFT, order_len(cut));
        }
        node = tree.child(node, order_len(cut));
    }
}

/// Cut sealed leaf `node` to its first `n` entries and its live mask to
/// exactly the slots those entries hold, while it keeps incarnation
/// `incarnation`. A trim leaves the mask naming the slots it cut, whose keys
/// sort at or above the bound the leaf's parents give it; before a write
/// raises that bound, a slot the mask still names could hold a key a search
/// is routed to, so [`trim_spine`] makes the mask exact here first. A sealed
/// leaf's order word only shrinks, so `n` read before the call still holds.
fn cut_leaf<S: CowNodes + ?Sized>(tree: &S, node: u32, incarnation: u64, n: usize) {
    let ctl = tree.ctl(node);
    let mut word = ctl.load();
    loop {
        let (order, meta) = halves(word);
        if meta >> INCARNATION_SHIFT != incarnation || meta & RETIRED != 0 || meta & SEALED == 0 {
            return;
        }
        let kept = if order_len(order) > n { first_of(order, n) } else { order };
        let exact = (meta & !(ALL_SLOTS << LIVE_SHIFT)) | slots_named(kept, order_len(kept)) << LIVE_SHIFT;
        if kept == order && exact == meta {
            return;
        }
        match ctl.compare_exchange(word, pair(kept, exact)) {
            Ok(_) => return,
            Err(found) => word = found,
        }
    }
}

/// A node for an append split: the free stack's top, else the bump
/// cursor's next. The reserve is for removes.
fn take_node<S: CowNodes + ?Sized>(tree: &S) -> Option<u32> {
    let header = tree.header();
    pop(tree, &header.free_head)
        .or_else(|| crate::bump::take32(&header.node_count, &crate::bump::Limit::new(u64::from(tree.bump_end()))))
}

/// Remove `key` from its leaf, copying nothing, by one compare-and-swap of
/// the leaf's control pair that drops the entry from its order word, while
/// the leaf keeps its minimum: `T - 1` entries, or one for a root leaf.
fn remove_in_place<S, F, A>(tree: &S, key: &S::Key, taken: &mut F, accept: &mut A) -> InPlace
where
    S: CowNodes + ?Sized,
    F: FnMut(u32, usize),
    A: FnMut(Option<(u32, usize)>) -> bool,
{
    let header = tree.header();
    let pool = tree.pool();
    let seen = header.root.load(Ordering::Acquire);
    let root = root_of(seen);
    if root == NIL {
        return if unchanged(header, seen) { InPlace::Done(false) } else { InPlace::Retry };
    }
    if root >= pool {
        return InPlace::Retry;
    }
    let mut idx = root;
    let mut depth = MAX_TREE_DEPTH;
    while !tree.is_leaf(idx) {
        if depth == 0 {
            return InPlace::Retry;
        }
        depth -= 1;
        let (pos, here) = tree.search(idx, key);
        if here {
            return InPlace::Copy { seen, grow: 0 };
        }
        idx = tree.child(idx, pos);
        if idx >= pool {
            return InPlace::Retry;
        }
    }
    let ctl = tree.ctl(idx);
    let mut word = ctl.load();
    if !unchanged(header, seen) {
        return InPlace::Retry;
    }
    let incarnation = halves(word).1 >> INCARNATION_SHIFT;
    let floor = if idx == root { 1 } else { T - 1 };
    loop {
        let (order, meta) = halves(word);
        if meta >> INCARNATION_SHIFT != incarnation {
            return InPlace::Retry;
        }
        if meta & SEALED != 0 {
            return InPlace::Copy { seen, grow: 0 };
        }
        let (pos, here) = tree.leaf_search(idx, key, order, meta);
        if !here {
            return InPlace::Done(false);
        }
        if order_len(order) <= floor {
            return InPlace::Copy { seen, grow: 0 };
        }
        let slot = slot_of(order, pos);
        if !accept(Some((idx, slot))) {
            return InPlace::Refused;
        }
        taken(idx, slot);
        let (next, live) = (without_slot(order, pos), meta & !live_bit(slot));
        debug_assert_eq!(slots_named(next, order_len(next)), (live >> LIVE_SHIFT) & ALL_SLOTS, "a live mask apart from its order word");
        match ctl.compare_exchange(word, pair(next, live)) {
            Ok(_) => return InPlace::Done(true),
            Err(found) => word = found,
        }
    }
}

/// Why a write stopped before it could publish.
enum Abort {
    /// No node was free for a copy.
    Full,
    /// The root moved while the write read the tree.
    Moved,
}

/// Which end of a subtree an entry is wanted from.
#[derive(Clone, Copy)]
enum Edge {
    Smallest,
    Largest,
}

/// Room for one write's three lists. Its owner keeps it uninitialized on its
/// own stack: held inside [`Write`], it would be zeroed with the struct.
type Lists = MaybeUninit<[[u32; SHADOW]; 3]>;

/// A short list of node indices, in a third of a [`Lists`]. Only the first
/// `len` slots are written.
struct Nodes<'l> {
    at: *mut u32,
    len: usize,
    _lists: PhantomData<&'l mut Lists>,
}

impl Nodes<'_> {
    fn new(at: *mut u32) -> Self {
        Self { at, len: 0, _lists: PhantomData }
    }

    fn push(&mut self, idx: u32) -> Result<(), Abort> {
        if self.len == SHADOW {
            return Err(Abort::Moved);
        }
        // SAFETY: `at` starts SHADOW slots of a `Lists` this list borrows,
        // and `len` is below SHADOW.
        unsafe { self.at.add(self.len).write(idx) };
        self.len += 1;
        Ok(())
    }

    fn as_slice(&self) -> &[u32] {
        // SAFETY: `push` wrote every slot below `len`, and `take_out` moves a
        // written slot only into another slot below the new `len`.
        unsafe { std::slice::from_raw_parts(self.at, self.len) }
    }

    fn contains(&self, idx: u32) -> bool {
        self.as_slice().contains(&idx)
    }

    /// Drop `idx` from the list; whether it was there.
    fn take_out(&mut self, idx: u32) -> bool {
        match self.as_slice().iter().position(|&n| n == idx) {
            Some(at) => {
                self.len -= 1;
                // SAFETY: both slots were written and lie below the old `len`.
                unsafe { self.at.add(at).write(self.at.add(self.len).read()) };
                true
            }
            None => false,
        }
    }

    /// Keep only the nodes `keep` answers true for, in order.
    fn retain(&mut self, mut keep: impl FnMut(u32) -> bool) {
        let mut kept = 0;
        for at in 0..self.len {
            // SAFETY: every slot below `len` was written, and `kept` is at
            // most `at`.
            let idx = unsafe { self.at.add(at).read() };
            if keep(idx) {
                // SAFETY: as above.
                unsafe { self.at.add(kept).write(idx) };
                kept += 1;
            }
        }
        self.len = kept;
    }
}

/// One write: the root word it copies from, the nodes it took, and the nodes
/// of the published tree it replaces.
struct Write<'t, 'l, S: CowNodes + ?Sized> {
    tree: &'t S,
    /// The root word the write copies from and swaps.
    seen: u64,
    /// Nodes taken for this write that its tree uses.
    fresh: Nodes<'l>,
    /// Nodes taken for this write that its tree no longer uses.
    spare: Nodes<'l>,
    /// Nodes of the published tree this write replaces.
    retired: Nodes<'l>,
    /// How many of the taken nodes came from the reserve.
    reserved: usize,
    /// Whether this write may draw on the reserve.
    removing: bool,
}

impl<'t, 'l, S: CowNodes + ?Sized> Write<'t, 'l, S> {
    fn begin(tree: &'t S, removing: bool, lists: &'l mut Lists) -> Self {
        Self::begin_at(tree, tree.header().root.load(Ordering::Acquire), removing, lists)
    }

    /// A write that copies from the root word `seen`, which its caller read.
    fn begin_at(tree: &'t S, seen: u64, removing: bool, lists: &'l mut Lists) -> Self {
        let first = lists.as_mut_ptr().cast::<u32>();
        Self {
            tree,
            seen,
            fresh: Nodes::new(first),
            // SAFETY: a `Lists` holds three runs of SHADOW slots.
            spare: Nodes::new(unsafe { first.add(SHADOW) }),
            // SAFETY: as above.
            retired: Nodes::new(unsafe { first.add(2 * SHADOW) }),
            reserved: 0,
            removing,
        }
    }

    /// Whether the root word still reads what the write started from.
    fn check(&self) -> Result<(), Abort> {
        if unchanged(self.tree.header(), self.seen) {
            Ok(())
        } else {
            Err(Abort::Moved)
        }
    }

    /// The count of a node this write may not have copied, once the root word
    /// confirms the node was live when it was read.
    fn peek_count(&self, idx: u32) -> Result<usize, Abort> {
        if idx >= self.tree.pool() {
            return Err(Abort::Moved);
        }
        let count = len_of(self.tree, idx);
        self.check()?;
        Ok(count)
    }

    /// A node for this write: the free stack, the bump cursor, and for a
    /// remove the reserve.
    fn take(&mut self) -> Result<u32, Abort> {
        if self.fresh.len == SHADOW {
            return Err(Abort::Moved);
        }
        let header = self.tree.header();
        let idx = match pop(self.tree, &header.free_head) {
            Some(idx) => idx,
            None => match crate::bump::take32(&header.node_count, &crate::bump::Limit::new(u64::from(self.tree.bump_end()))) {
                Some(idx) => idx,
                None if self.removing => match pop(self.tree, &header.reserve_head) {
                    Some(idx) => {
                        self.reserved += 1;
                        idx
                    }
                    None => return Err(Abort::Full),
                },
                None => return Err(Abort::Full),
            },
        };
        self.fresh.push(idx)?;
        renew(self.tree, idx);
        Ok(idx)
    }

    /// A new empty node.
    fn fresh_node(&mut self, leaf: bool) -> Result<u32, Abort> {
        let t = self.tree;
        let idx = self.take()?;
        t.set_leaf(idx, leaf);
        set_len(t, idx, 0);
        for i in 0..=B {
            t.set_child(idx, i, NIL);
        }
        Ok(idx)
    }

    /// Node `idx` as this write may change it: itself when the write took it,
    /// else a copy of it, checked against the root word.
    fn own(&mut self, idx: u32) -> Result<u32, Abort> {
        self.own_under(idx, None)
    }

    /// [`own`](Self::own) for node `idx`, child `under.1` of the owned node
    /// `under.0` when `under` is given. A published node is sealed before it
    /// is read, so no write lands in place in it and no append after; a leaf
    /// is copied compact, cut to the bound its parent's key sets.
    fn own_under(&mut self, idx: u32, under: Option<(u32, usize)>) -> Result<u32, Abort> {
        if self.fresh.contains(idx) {
            return Ok(idx);
        }
        let t = self.tree;
        if idx >= t.pool() {
            return Err(Abort::Moved);
        }
        let copy = self.take()?;
        if copy == idx {
            // The node came off the free stack, so a write published since
            // this one started and freed it.
            return Err(Abort::Moved);
        }
        let sealed = seal(t, idx);
        if t.is_leaf(idx) {
            let order = match under {
                Some((parent, i)) => bounded(t, parent, i, idx, sealed),
                None => sealed,
            };
            copy_leaf(t, idx, copy, order);
        } else {
            let count = match under {
                Some((parent, i)) => bounded(t, parent, i, idx, sealed),
                None => sealed,
            };
            t.copy_live(idx, copy);
            set_len(t, copy, order_len(count));
        }
        self.check()?;
        self.retired.push(idx)?;
        Ok(copy)
    }

    /// Child `i` of `parent`, a node this write owns, as this write may
    /// change it, with `parent` naming the copy.
    fn own_child(&mut self, parent: u32, i: usize) -> Result<u32, Abort> {
        let copy = self.own_under(self.tree.child(parent, i), Some((parent, i)))?;
        self.tree.set_child(parent, i, copy);
        Ok(copy)
    }

    /// The count of `parent`'s child `i`, which this write may not have
    /// copied, once the root word confirms the node was live when it was
    /// read; a leaf's cut to the bound `parent`'s key `i` sets.
    fn peek_child(&self, parent: u32, i: usize) -> Result<usize, Abort> {
        let t = self.tree;
        let idx = t.child(parent, i);
        if idx >= t.pool() {
            return Err(Abort::Moved);
        }
        let count = order_len(bounded(t, parent, i, idx, t.ctl(idx).load_lo()));
        self.check()?;
        Ok(count)
    }

    /// Give up node `idx`: a node this write took goes back with its others,
    /// a node of the published tree goes once the write publishes.
    fn release(&mut self, idx: u32) -> Result<(), Abort> {
        if self.fresh.take_out(idx) {
            self.spare.push(idx)
        } else {
            self.retired.push(idx)
        }
    }

    /// Swap the root word to name `root`: `Ok(true)` with the replaced nodes
    /// given back, `Ok(false)` with the taken ones given back when another
    /// write published first. A write that would take the tree past its
    /// capacity is refused before the swap.
    fn publish(&mut self, root: u32) -> Result<bool, Abort> {
        let header = self.tree.header();
        let growth = self.fresh.len as i64 - self.retired.len as i64;
        if growth > 0 && i64::from(header.live.load(Ordering::Acquire)) + growth > i64::from(self.tree.tree_limit()) {
            return Err(Abort::Full);
        }
        let next = successor(self.seen, root);
        if header.root.compare_exchange(self.seen, next, Ordering::AcqRel, Ordering::Acquire).is_err() {
            self.abandon();
            return Ok(false);
        }
        if growth != 0 {
            // A negative growth wraps to a subtraction.
            header.live.fetch_add(growth as u32, Ordering::AcqRel);
        }
        // A retired node with a claim in flight goes back when the claim
        // settles, not now: a leaf's write in place, an inner node's append.
        let t = self.tree;
        self.retired.retain(|idx| retire_leaf(t, idx));
        give(self.tree, self.reserved, self.spare.as_slice(), self.retired.as_slice());
        self.reserved = 0;
        self.spare.len = 0;
        self.fresh.len = 0;
        Ok(true)
    }

    /// Give back every node this write took; a second call gives nothing.
    fn abandon(&mut self) {
        give(self.tree, self.reserved, self.fresh.as_slice(), self.spare.as_slice());
        self.reserved = 0;
        self.spare.len = 0;
        self.fresh.len = 0;
        self.retired.len = 0;
    }

    /// Whether `key` is in the tree at the root word the write started from.
    fn holds(&self, key: &S::Key) -> Result<bool, Abort> {
        let t = self.tree;
        let mut idx = root_of(self.seen);
        let mut depth = MAX_TREE_DEPTH;
        while idx != NIL {
            if idx >= t.pool() || depth == 0 {
                return Err(Abort::Moved);
            }
            depth -= 1;
            if t.is_leaf(idx) {
                let found = t.leaf_find(idx, key).is_some();
                self.check()?;
                return Ok(found);
            }
            let word = t.ctl(idx).load_lo();
            fence(Ordering::Acquire);
            let (pos, found) = t.search_in(idx, key, order_len(word));
            if found {
                self.check()?;
                return Ok(true);
            }
            idx = t.child(idx, pos);
        }
        self.check()?;
        Ok(false)
    }

    /// Whether an insert of `key` would take the tree at the root word the
    /// write started from past its capacity, decided by a descent that copies
    /// nothing. Only a tree within one descent's splits of its capacity is
    /// walked.
    fn refused(&self, key: &S::Key) -> Result<bool, Abort> {
        let live = self.tree.header().live.load(Ordering::Acquire);
        let limit = self.tree.tree_limit();
        if live.saturating_add(MAX_TREE_DEPTH + 1) <= limit {
            return Ok(false);
        }
        let grow = self.growth(key)?;
        Ok(grow > 0 && live.saturating_add(grow) > limit)
    }

    /// Nodes an insert of `key` adds to the tree at the root word the write
    /// started from: one for an empty tree, two when the root splits, and one
    /// for each full child the descent splits before it reaches the key or a
    /// leaf. The counts are read unchecked and the root word is checked once
    /// after the descent, before the answer is used: an unchanged root word
    /// means no node the descent read was freed under it.
    fn growth(&self, key: &S::Key) -> Result<u32, Abort> {
        let t = self.tree;
        let pool = t.pool();
        let mut idx = root_of(self.seen);
        if idx == NIL {
            return Ok(1);
        }
        if idx >= pool {
            return Err(Abort::Moved);
        }
        let mut grow = if len_of(t, idx) == B { 2 } else { 0 };
        let mut depth = MAX_TREE_DEPTH;
        loop {
            if depth == 0 {
                return Err(Abort::Moved);
            }
            depth -= 1;
            if t.is_leaf(idx) {
                break;
            }
            let (pos, found) = t.search(idx, key);
            if found {
                break;
            }
            let child = t.child(idx, pos);
            if child >= pool {
                return Err(Abort::Moved);
            }
            if len_of(t, child) == B {
                grow += 1;
            }
            idx = child;
        }
        self.check()?;
        Ok(grow)
    }

    /// Insert or overwrite `key` in a copy of the tree: the copy's root, and
    /// whether the key was there.
    fn insert<F: FnMut(u32, usize)>(&mut self, key: &S::Key, value: &S::Value, previous: &mut F) -> Result<(u32, bool), Abort> {
        let t = self.tree;
        let root = root_of(self.seen);
        if root == NIL {
            let leaf = self.fresh_node(true)?;
            t.write_entry(leaf, 0, key, value);
            set_len(t, leaf, 1);
            return Ok((leaf, false));
        }
        let top = if self.peek_count(root)? == B {
            let taller = self.fresh_node(false)?;
            t.set_child(taller, 0, root);
            self.split_child(taller, 0)?;
            taller
        } else {
            self.own(root)?
        };
        let replaced = self.insert_nonfull(top, key, value, previous)?;
        Ok((top, replaced))
    }

    /// Insert into the owned subtree at `idx`, whose root is not full,
    /// splitting each full child before descending into it.
    fn insert_nonfull<F: FnMut(u32, usize)>(
        &mut self,
        mut idx: u32,
        key: &S::Key,
        value: &S::Value,
        previous: &mut F,
    ) -> Result<bool, Abort> {
        let t = self.tree;
        loop {
            let (pos, found) = t.search(idx, key);
            if found {
                previous(idx, pos);
                t.write_value(idx, pos, value);
                return Ok(true);
            }
            if t.is_leaf(idx) {
                let count = t.count(idx);
                if count >= B {
                    return Err(Abort::Moved);
                }
                t.copy_entries(idx, pos + 1, idx, pos, count - pos);
                t.write_entry(idx, pos, key, value);
                set_len(t, idx, count + 1);
                return Ok(false);
            }
            let child = t.child(idx, pos);
            if self.peek_child(idx, pos)? == B {
                self.split_child(idx, pos)?;
                // The median the split promoted now sits at `pos`.
                match t.order_at(idx, pos, key) {
                    KeyOrder::Equal => {
                        previous(idx, pos);
                        t.write_value(idx, pos, value);
                        return Ok(true);
                    }
                    KeyOrder::Less => idx = t.child(idx, pos + 1),
                    KeyOrder::Greater => idx = t.child(idx, pos),
                }
            } else if t.is_leaf(child) && !self.fresh.contains(child) {
                return self.copy_leaf_with(idx, pos, key, value, previous);
            } else {
                idx = self.own_child(idx, pos)?;
            }
        }
    }

    /// Copy the published leaf at `parent`'s slot `i` into a node this write
    /// takes, compact and with `key`'s entry in place, and name the copy in
    /// `parent`, a node this write owns: whether `key` was there. The leaf is
    /// sealed first and read under the order word it was sealed with; its
    /// entries move either side of the key's place, and the copy is checked
    /// against the root word before the new entry goes in.
    fn copy_leaf_with<F: FnMut(u32, usize)>(
        &mut self,
        parent: u32,
        i: usize,
        key: &S::Key,
        value: &S::Value,
        previous: &mut F,
    ) -> Result<bool, Abort> {
        let t = self.tree;
        let leaf = t.child(parent, i);
        if leaf >= t.pool() {
            return Err(Abort::Moved);
        }
        let copy = self.take()?;
        if copy == leaf {
            // The node came off the free stack, so a write published since
            // this one started and freed it.
            return Err(Abort::Moved);
        }
        let order = bounded(t, parent, i, leaf, seal(t, leaf));
        // Sealed, the leaf's mask changes no more; a trim leaves it naming
        // slots whose keys sort past every key this copy can search for.
        let meta = t.ctl(leaf).load_hi();
        let count = order_len(order);
        let (pos, found) = t.leaf_search(leaf, key, order, meta);
        if !found && count >= B {
            return Err(Abort::Moved);
        }
        t.set_leaf(copy, true);
        for j in 0..pos {
            t.copy_entry(copy, j, leaf, slot_of(order, j));
        }
        let after = if found { pos } else { pos + 1 };
        for j in pos..count {
            t.copy_entry(copy, after + j - pos, leaf, slot_of(order, j));
        }
        set_len(t, copy, if found { count } else { count + 1 });
        self.check()?;
        if found {
            previous(copy, pos);
            t.write_value(copy, pos, value);
        } else {
            t.write_entry(copy, pos, key, value);
        }
        self.retired.push(leaf)?;
        t.set_child(parent, i, copy);
        Ok(found)
    }

    /// Split the full child at `parent`'s slot `i` in two, promoting its
    /// median into `parent` at `i`. `parent` is owned and not full.
    fn split_child(&mut self, parent: u32, i: usize) -> Result<(), Abort> {
        let t = self.tree;
        let full = self.own_child(parent, i)?;
        let count = t.count(parent);
        if t.count(full) != B || count >= B {
            return Err(Abort::Moved);
        }
        let leaf = t.is_leaf(full);
        if !leaf {
            trim_spine(t, full, T - 1);
        }
        let right = self.fresh_node(leaf)?;
        t.copy_entries(right, 0, full, T, T - 1);
        if !leaf {
            t.copy_children(right, 0, full, T, T);
        }
        set_len(t, right, T - 1);
        t.copy_children(parent, i + 2, parent, i + 1, count - i);
        t.copy_entries(parent, i + 1, parent, i, count - i);
        t.set_child(parent, i + 1, right);
        t.copy_entry(parent, i, full, T - 1);
        set_len(t, parent, count + 1);
        set_len(t, full, T - 1);
        Ok(())
    }

    /// Remove `key`, which the tree holds, from a copy of the tree: the
    /// copy's root, `NIL` when the tree empties.
    fn remove<F: FnMut(u32, usize)>(&mut self, key: &S::Key, taken: &mut F) -> Result<u32, Abort> {
        let t = self.tree;
        let top = self.own(root_of(self.seen))?;
        if !self.delete_from(top, key, Some(taken))? {
            return Err(Abort::Moved);
        }
        if t.count(top) > 0 {
            return Ok(top);
        }
        // The root emptied: the tree is one level shorter, or gone.
        let next = if t.is_leaf(top) { NIL } else { t.child(top, 0) };
        self.release(top)?;
        Ok(next)
    }

    /// Delete `key` from the owned subtree at `idx`, which holds at least `T`
    /// keys or is the root: from a leaf outright, and from an internal node
    /// by taking the neighboring entry a child can spare, or by merging when
    /// neither can. `taken`, when given, sees the entry removed.
    fn delete_from<F: FnMut(u32, usize)>(&mut self, idx: u32, key: &S::Key, mut taken: Option<&mut F>) -> Result<bool, Abort> {
        let t = self.tree;
        let (pos, found) = t.search(idx, key);
        if !found {
            if t.is_leaf(idx) {
                return Ok(false);
            }
            let child = self.ensure_min_degree(idx, pos)?;
            return self.delete_from(child, key, taken);
        }
        if let Some(f) = taken.as_mut() {
            f(idx, pos);
        }
        if t.is_leaf(idx) {
            let count = t.count(idx);
            for j in pos..count - 1 {
                t.copy_entry(idx, j, idx, j + 1);
            }
            set_len(t, idx, count - 1);
            return Ok(true);
        }
        let gone = if self.peek_child(idx, pos)? >= T {
            let side = self.own_child(idx, pos)?;
            self.replace_from(idx, pos, side, Edge::Largest)?
        } else if self.peek_child(idx, pos + 1)? >= T {
            // The successor that takes the key's place bounds child `pos`
            // above the key it is trimmed at here.
            trim_spine(t, idx, pos);
            let side = self.own_child(idx, pos + 1)?;
            self.replace_from(idx, pos, side, Edge::Smallest)?
        } else {
            self.merge_at(idx, pos)?;
            let merged = t.child(idx, pos);
            self.delete_from::<F>(merged, key, None)?
        };
        if gone {
            Ok(true)
        } else {
            Err(Abort::Moved)
        }
    }

    /// Overwrite entry `pos` of `idx` with the edge entry of the owned
    /// subtree at `side`, then delete that entry from `side`.
    fn replace_from(&mut self, idx: u32, pos: usize, side: u32, edge: Edge) -> Result<bool, Abort> {
        let t = self.tree;
        let (node, at) = self.edge_entry(side, edge)?;
        t.copy_entry(idx, pos, node, at);
        self.check()?;
        let moved = t.key_at(idx, pos);
        self.delete_from::<fn(u32, usize)>(side, moved.borrow(), None)
    }

    /// The node and slot the largest or smallest entry of the subtree at
    /// `idx` lives in. A published leaf is sealed before its entry is read,
    /// so that entry is still its edge when the write's copy of it is made.
    fn edge_entry(&self, mut idx: u32, edge: Edge) -> Result<(u32, usize), Abort> {
        let t = self.tree;
        for _ in 0..MAX_TREE_DEPTH {
            if idx >= t.pool() {
                return Err(Abort::Moved);
            }
            if t.is_leaf(idx) {
                let order = if self.fresh.contains(idx) { t.ctl(idx).load_lo() } else { seal(t, idx) };
                let count = order_len(order);
                self.check()?;
                if count == 0 {
                    return Err(Abort::Moved);
                }
                let at = match edge {
                    Edge::Largest => count - 1,
                    Edge::Smallest => 0,
                };
                return Ok((idx, slot_of(order, at)));
            }
            // A published inner node is sealed before its count is read, so
            // no append moves its last child after.
            let count = if self.fresh.contains(idx) { t.count(idx) } else { order_len(seal(t, idx)) };
            let next = match edge {
                Edge::Largest => t.child(idx, count),
                Edge::Smallest => t.child(idx, 0),
            };
            self.check()?;
            idx = next;
        }
        Err(Abort::Moved)
    }

    /// Give `parent`'s child at `i` at least `T` keys before descending into
    /// it, by taking one from a sibling or merging with one, and answer the
    /// owned child to descend into.
    fn ensure_min_degree(&mut self, parent: u32, i: usize) -> Result<u32, Abort> {
        let t = self.tree;
        if self.peek_child(parent, i)? >= T {
            let child = self.own_child(parent, i)?;
            // A leaf can lose entries in place between the peek and its seal.
            if t.count(child) < T {
                return Err(Abort::Moved);
            }
            return Ok(child);
        }
        let count = t.count(parent);
        if count == 0 {
            return Err(Abort::Moved);
        }
        if i > 0 && self.peek_child(parent, i - 1)? >= T {
            self.borrow_from_left(parent, i)?;
            return Ok(t.child(parent, i));
        }
        if i < count && self.peek_child(parent, i + 1)? >= T {
            self.borrow_from_right(parent, i)?;
            return Ok(t.child(parent, i));
        }
        if i < count {
            self.merge_at(parent, i)?;
            Ok(t.child(parent, i))
        } else {
            self.merge_at(parent, i - 1)?;
            Ok(t.child(parent, i - 1))
        }
    }

    /// Move the separator down into the child and the left sibling's largest
    /// entry up into its place.
    fn borrow_from_left(&mut self, parent: u32, i: usize) -> Result<(), Abort> {
        let t = self.tree;
        let child = self.own_child(parent, i)?;
        let left = self.own_child(parent, i - 1)?;
        let count = t.count(child);
        let left_count = t.count(left);
        // The sibling must still spare an entry once sealed and copied.
        if count >= B || left_count < T {
            return Err(Abort::Moved);
        }
        let internal = !t.is_leaf(child);
        if internal {
            trim_spine(t, left, left_count - 1);
        }
        let mut j = count;
        while j > 0 {
            t.copy_entry(child, j, child, j - 1);
            j -= 1;
        }
        if internal {
            let mut j = count + 1;
            while j > 0 {
                t.set_child(child, j, t.child(child, j - 1));
                j -= 1;
            }
        }
        t.copy_entry(child, 0, parent, i - 1);
        if internal {
            t.set_child(child, 0, t.child(left, left_count));
        }
        t.copy_entry(parent, i - 1, left, left_count - 1);
        set_len(t, left, left_count - 1);
        set_len(t, child, count + 1);
        Ok(())
    }

    /// Move the separator down into the child and the right sibling's
    /// smallest entry up into its place.
    fn borrow_from_right(&mut self, parent: u32, i: usize) -> Result<(), Abort> {
        let t = self.tree;
        let child = self.own_child(parent, i)?;
        let right = self.own_child(parent, i + 1)?;
        let count = t.count(child);
        let right_count = t.count(right);
        // The sibling must still spare an entry once sealed and copied.
        if count >= B || right_count < T {
            return Err(Abort::Moved);
        }
        let internal = !t.is_leaf(child);
        if internal {
            trim_spine(t, right, 0);
        }
        t.copy_entry(child, count, parent, i);
        if internal {
            t.set_child(child, count + 1, t.child(right, 0));
        }
        t.copy_entry(parent, i, right, 0);
        for j in 0..right_count - 1 {
            t.copy_entry(right, j, right, j + 1);
        }
        if internal {
            for j in 0..right_count {
                t.set_child(right, j, t.child(right, j + 1));
            }
        }
        set_len(t, right, right_count - 1);
        set_len(t, child, count + 1);
        Ok(())
    }

    /// Fold `parent`'s child `i`, the separator at `i` and child `i + 1` into
    /// one owned node, giving up the right one.
    fn merge_at(&mut self, parent: u32, i: usize) -> Result<(), Abort> {
        let t = self.tree;
        let left = self.own_child(parent, i)?;
        let right = t.child(parent, i + 1);
        if right >= t.pool() {
            return Err(Abort::Moved);
        }
        let left_count = t.count(left);
        // A published right node is sealed and read under the word it was
        // sealed with, so its entries hold still while they move; a leaf's
        // order word is cut to the bound the parent's key sets.
        let sealed = (!self.fresh.contains(right)).then(|| seal(t, right));
        let order = sealed.map(|word| bounded(t, parent, i + 1, right, word));
        let right_count = match order {
            Some(order) => order_len(order),
            None => t.count(right),
        };
        // A published leaf's entries are found through its order word's
        // slots; an inner node's, and an owned leaf's, in place.
        let order = order.filter(|_| t.is_leaf(right));
        let count = t.count(parent);
        if left_count + 1 + right_count > B || count == 0 {
            return Err(Abort::Moved);
        }
        let internal = !t.is_leaf(left);
        t.copy_entry(left, left_count, parent, i);
        for j in 0..right_count {
            let from = match order {
                Some(order) => slot_of(order, j),
                None => j,
            };
            t.copy_entry(left, left_count + 1 + j, right, from);
        }
        if internal {
            for j in 0..=right_count {
                t.set_child(left, left_count + 1 + j, t.child(right, j));
            }
        }
        // The right node may be one of the published tree's.
        self.check()?;
        set_len(t, left, left_count + 1 + right_count);
        for j in i..count - 1 {
            t.copy_entry(parent, j, parent, j + 1);
        }
        for j in i + 1..count {
            t.set_child(parent, j, t.child(parent, j + 1));
        }
        set_len(t, parent, count - 1);
        self.release(right)
    }
}

/// Return the nodes of `a` and then `b`: the first `reserved` of them to the
/// reserve, the rest to the free stack.
fn give<S: CowNodes + ?Sized>(tree: &S, reserved: usize, a: &[u32], b: &[u32]) {
    let header = tree.header();
    let back = reserved.min(a.len() + b.len());
    if back <= a.len() {
        push_all(tree, &header.reserve_head, &a[..back], &[]);
        push_all(tree, &header.free_head, &a[back..], b);
    } else {
        let split = back - a.len();
        push_all(tree, &header.reserve_head, a, &b[..split]);
        push_all(tree, &header.free_head, &[], &b[split..]);
    }
}
