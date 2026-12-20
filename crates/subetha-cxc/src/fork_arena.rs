//! `RawForkArena`: fixed-size elements in shared memory behind handles that
//! fork in one step, so a snapshot of the whole arena costs one record and
//! one 16-byte swap whatever the arena holds. [`ForkArena`] is the same over
//! a `T: Copy` whose chunk bytes and fanout the type fixes.
//!
//! Elements sit in chunks of `1 << chunk_shift` behind a radix table of
//! nodes with `1 << fanout_shift` children each. Nodes, chunks and token
//! records are slots in three `ChunkPool`s beside the header file, named
//! by 32-bit indexes every process reads alike.
//!
//! Every handle, frozen snapshot and attached reader owns one record, and
//! its token names that record: the slot index plus one in the low half and
//! the slot's generation in the high half. Every node and chunk carries the
//! token of the record that made it. A handle writes in place only what
//! carries its own token; anything else on the path it copies, stamps and
//! installs in the parent it owns by then. Fork retires the handle's record
//! and hands out two child records with one swap of the parent's head, so
//! nothing either child can reach is written by anyone again; a handle
//! whose record owns nothing it reaches keeps its record instead, and the
//! fork gets a record beside it under the same parent.
//!
//! A record's count is the number of its child records and of the root
//! slots naming it, and its holder word (the process holding it as a
//! handle, snapshot or reader) is one more reference. A record with neither
//! is freed: its nodes and chunks go back to their pools in one walk of its
//! owned lists, its generation steps, and its parent's count drops.
//!
//! [`RawForkArena::sweep`] releases every record whose holder is gone (pid
//! plus start time), finishes any free walk a dead process left, frees every
//! record no live holder or root slot reaches through parent links whatever
//! its count says, and frees every node and chunk whose owner record is gone.

use std::collections::HashSet;
use std::io;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use memmap2::MmapMut;

use crate::atomic_pair::{self, AtomicPair};
use crate::chunk_pool::{body_offset, slot_size_for, ChunkPool, PoolHeader};
use crate::layout::Mismatch;
use crate::process_identity;

/// "FORKARN1".
const ARENA_MAGIC: u64 = 0x314E_5241_4B52_4F46;

const RECORD_POOL: usize = 64;
const NODE_POOL: usize = 128;
const CHUNK_POOL: usize = 192;
const ROOT_SLOTS: usize = 256;

const POOLS: [&str; 3] = ["records", "nodes", "chunks"];

/// Log2 of the slots one pool chunk file holds.
const POOL_CHUNK_BITS: u32 = 10;

/// Pool runs per process: a handle holding one allocates from slots no
/// other thread touches.
const WRITERS: usize = 64;

/// The owner word of a node or chunk on its pool's free list.
const FREED: u64 = u64::MAX;

/// A shared arena's chunk head word: the live buffer in bit 0, whether the
/// idle buffer holds what the live one does in bit 1, and above them a
/// generation every flip and every reuse of the slot steps.
const HEAD_LIVE: u64 = 1;
const HEAD_IN_SYNC: u64 = 2;
const HEAD_GEN: u64 = 4;

const LIVE: u64 = 1;
const RETIRED: u64 = 2;
const PENDING: u64 = 4;
const FREEING: u64 = 8;
const IN_USE: u64 = 16;
/// A record holding a shared handle, which sharer records count on.
const SHARED: u64 = 32;
/// A shared record a fork has sealed against writes.
const SEALED: u64 = 64;
/// A sharer record in the middle of a write.
const WRITING: u64 = 128;

/// The top bit of a root word or length not given yet: a shared fork's
/// children carry it, with their generation below it, until the fork is
/// finished, so a finisher never gives a shape to a later record in the
/// same slot.
const UNSET: u64 = 1 << 63;
const FLAGS: u64 = 0xFF;
const COUNT_ONE: u64 = 1 << 8;
const COUNT_MASK: u64 = 0x00FF_FFFF << 8;

#[inline]
fn gen_of(state: u64) -> u32 {
    (state >> 32) as u32
}

#[inline]
fn count_of(state: u64) -> u64 {
    (state & COUNT_MASK) >> 8
}

#[inline]
fn flags_of(state: u64) -> u64 {
    state & FLAGS
}

#[inline]
fn make_state(generation: u32, count: u64, flags: u64) -> u64 {
    (u64::from(generation) << 32) | (count << 8) | flags
}

#[inline]
fn pack(holder: u64, state: u64) -> u128 {
    u128::from(holder) | (u128::from(state) << 64)
}

#[inline]
fn holder_of(word: u128) -> u64 {
    word as u64
}

#[inline]
fn state_of(word: u128) -> u64 {
    (word >> 64) as u64
}

#[inline]
fn token(index: u32, generation: u32) -> u64 {
    (u64::from(generation) << 32) | u64::from(index + 1)
}

#[inline]
fn token_index(t: u64) -> u32 {
    (t as u32) - 1
}

#[inline]
fn token_gen(t: u64) -> u32 {
    (t >> 32) as u32
}

/// The root word or length the record `t` names carries until a shared
/// fork gives it its shape.
#[inline]
fn unset(t: u64) -> u64 {
    UNSET | u64::from(token_gen(t))
}

/// The header file's first line.
#[repr(C, align(64))]
struct ArenaHeader {
    magic: u64,
    element_size: u32,
    element_align: u32,
    chunk_shift: u32,
    fanout_shift: u32,
    root_slots: u32,
    record_files: u32,
    node_files: u32,
    chunk_files: u32,
    /// 1 when chunks carry a claim, a head and two buffers for shared
    /// handles.
    shared: u32,
    _pad: [u8; 20],
}

const _: () = assert!(size_of::<ArenaHeader>() == 64);

/// A token record's body. `head` is an [`AtomicPair`]: the holder word in
/// the low half, the state word (generation, count, flags) in the high.
#[repr(C, align(16))]
struct RecordBody {
    head: std::cell::UnsafeCell<u128>,
    parent: AtomicU64,
    pending: [AtomicU64; 2],
    len: AtomicU64,
    /// The root node (stored plus one) in the low half and the node levels
    /// above the chunks in the high half, written as one word so a reader
    /// never pairs one root with another's depth.
    root_levels: AtomicU64,
    owned_nodes: AtomicU32,
    owned_chunks: AtomicU32,
}

const _: () = assert!(size_of::<RecordBody>() == 64);

impl RecordBody {
    fn store_root(&self, root: u32, levels: u32) {
        self.root_levels.store(u64::from(root) | (u64::from(levels) << 32), Ordering::Release);
    }

    fn load_root(&self) -> (u32, u32) {
        let word = self.root_levels.load(Ordering::Acquire);
        (word as u32, (word >> 32) as u32)
    }
}

/// The head every node and chunk starts with.
#[repr(C)]
struct ObjectHead {
    /// The token of the record that made it, or [`FREED`].
    owner: AtomicU64,
    /// The next object on that record's owned list, stored plus one.
    next: AtomicU32,
    _pad: u32,
}

const OBJECT_HEAD: usize = size_of::<ObjectHead>();
const _: () = assert!(OBJECT_HEAD == 16);

/// What an arena is created with or must match when opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArenaConfig {
    /// Bytes per element.
    pub element_size: usize,
    /// Alignment of an element, a power of two up to 4096.
    pub element_align: usize,
    /// Bytes a chunk's elements may take, a power of two from 256 to 65,536.
    pub chunk_bytes: usize,
    /// Children per table node, a power of two from 16 to 256.
    pub fanout: usize,
    /// Named root slots snapshots are published in.
    pub root_slots: usize,
    /// Token records the arena can ever hold at once.
    pub max_records: usize,
    /// Table nodes the arena can ever hold at once.
    pub max_nodes: usize,
    /// Chunks the arena can ever hold at once.
    pub max_chunks: usize,
    /// The copies a handle has made of what its ancestors own, as a
    /// percentage of the chunks it reaches, at which its next write compacts
    /// it. A process's own setting, not recorded in the files.
    pub compact_percent: u32,
    /// Whether the arena's chunks carry a claim word, a head word and two
    /// buffers, so several processes can write one handle at once through a
    /// [`RawSharedHandle`].
    pub shared: bool,
}

impl ArenaConfig {
    /// 4 KB chunks, fanout 64, eight root slots, room for 65,536 records,
    /// 1,048,576 nodes and 1,048,576 chunks, and compaction once a handle's
    /// copies reach the chunks it reaches, for elements of `size` bytes
    /// aligned to `align`.
    pub fn for_element(size: usize, align: usize) -> Self {
        Self {
            element_size: size,
            element_align: align,
            chunk_bytes: 4096,
            fanout: 64,
            root_slots: 8,
            max_records: 1 << 16,
            max_nodes: 1 << 20,
            max_chunks: 1 << 20,
            compact_percent: 100,
            shared: false,
        }
    }
}

/// Why an arena call failed.
#[derive(Debug)]
pub enum ArenaError {
    /// A pool is at its ceiling even after a sweep; names the pool.
    Full(&'static str),
    /// The files at the path hold another layout.
    LayoutMismatch(Mismatch),
    /// The files could not be made, mapped or read, or an argument was
    /// refused (`InvalidInput`).
    Io(io::Error),
}

impl std::fmt::Display for ArenaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full(pool) => write!(f, "the arena's {pool} pool is full"),
            Self::LayoutMismatch(m) => write!(f, "{m}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for ArenaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Full(_) | Self::LayoutMismatch(_) => None,
        }
    }
}

impl From<io::Error> for ArenaError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn invalid(what: String) -> ArenaError {
    ArenaError::Io(io::Error::new(io::ErrorKind::InvalidInput, what))
}

/// What one [`RawForkArena::sweep`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Records whose holder process was gone, released.
    pub dead_holders: usize,
    /// Free walks a dead process left, finished.
    pub walks_finished: usize,
    /// Records no live holder or root slot reached, freed.
    pub unreachable: usize,
    /// Nodes and chunks whose owner record was gone, freed.
    pub orphans: usize,
}

/// The geometry read once from the header.
#[derive(Clone, Copy, Debug)]
struct Geometry {
    element_size: usize,
    chunk_shift: u32,
    fanout_shift: u32,
    root_slots: usize,
    record_body: usize,
    node_body: usize,
    chunk_body: usize,
    /// Where a chunk's first buffer of elements starts in its body.
    data_off: usize,
    /// Bytes from a chunk's first buffer to its second, in a shared arena.
    buffer: usize,
    /// Whether chunks carry a claim, a head and two buffers.
    shared: bool,
}

impl Geometry {
    fn fanout(&self) -> usize {
        1 << self.fanout_shift
    }

    fn per_chunk(&self) -> u64 {
        1 << self.chunk_shift
    }

    /// Elements `levels` levels of nodes address.
    fn capacity(&self, levels: u32) -> u64 {
        if levels == 0 {
            return 0;
        }
        let shift = self.chunk_shift + self.fanout_shift * levels;
        if shift >= 64 { u64::MAX } else { 1u64 << shift }
    }
}

/// Slot sizes and offsets for a configuration.
struct Plan {
    chunk_shift: u32,
    fanout_shift: u32,
    record_slot: usize,
    node_slot: usize,
    chunk_slot: usize,
    data_off: usize,
    buffer: usize,
}

fn plan(config: &ArenaConfig) -> Result<Plan, ArenaError> {
    let ArenaConfig { element_size, element_align, chunk_bytes, fanout, root_slots, .. } = *config;
    if element_size == 0 {
        return Err(invalid("an element of zero bytes".into()));
    }
    if !element_align.is_power_of_two() || element_align > 4096 {
        return Err(invalid(format!("element alignment {element_align} is not a power of two up to 4096")));
    }
    if element_size % element_align != 0 {
        return Err(invalid(format!("element size {element_size} is not a multiple of its alignment {element_align}")));
    }
    if !chunk_bytes.is_power_of_two() || !(256..=65_536).contains(&chunk_bytes) {
        return Err(invalid(format!("chunk bytes {chunk_bytes} is not a power of two from 256 to 65536")));
    }
    if !fanout.is_power_of_two() || !(16..=256).contains(&fanout) {
        return Err(invalid(format!("fanout {fanout} is not a power of two from 16 to 256")));
    }
    if root_slots == 0 || root_slots > 4096 {
        return Err(invalid(format!("{root_slots} root slots; 1 to 4096 are allowed")));
    }
    let per_chunk = chunk_bytes / element_size;
    if per_chunk == 0 {
        return Err(invalid(format!("an element of {element_size} bytes does not fit a chunk of {chunk_bytes}")));
    }
    let chunk_shift = per_chunk.ilog2();
    let fanout_shift = fanout.ilog2();
    let elements = element_size << chunk_shift;
    // A shared arena's chunk carries its claim and head words past the
    // object head, and two buffers of whole words.
    let (data_off, buffer, buffers) = if config.shared {
        let unit = element_align.max(8);
        ((OBJECT_HEAD + 16).next_multiple_of(unit), elements.next_multiple_of(unit), 2)
    } else {
        (OBJECT_HEAD.next_multiple_of(element_align), elements, 1)
    };
    let too_big = || invalid("a slot past the pool's 32-bit slot size".into());
    let record_slot = slot_size_for(size_of::<RecordBody>(), 16).ok_or_else(too_big)?;
    let node_slot = slot_size_for(OBJECT_HEAD + 4 * fanout, 16).ok_or_else(too_big)?;
    let chunk_slot = slot_size_for(data_off + buffer * buffers, element_align.max(16)).ok_or_else(too_big)?;
    Ok(Plan { chunk_shift, fanout_shift, record_slot, node_slot, chunk_slot, data_off, buffer })
}

/// Pool chunk files needed for `slots` slots.
fn files_for(slots: usize) -> usize {
    slots.div_ceil(1 << POOL_CHUNK_BITS).max(1)
}

fn header_bytes(root_slots: usize) -> usize {
    (ROOT_SLOTS + 8 * root_slots).next_multiple_of(64)
}

/// One process's view of an arena.
struct Arena {
    path: PathBuf,
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    records: ChunkPool,
    nodes: ChunkPool,
    chunks: ChunkPool,
    geometry: Geometry,
    /// Which of this process's pool runs a handle holds.
    writers: Box<[AtomicBool]>,
    /// Releases that failed in a `Drop`, where no caller could hear it.
    drop_failures: AtomicU64,
    /// [`ArenaConfig::compact_percent`] as this process opened the arena.
    compact_percent: u32,
}

// SAFETY: the mapping and the pools are shared state reached only through
// atomics and through objects a handle owns alone.
unsafe impl Send for Arena {}
unsafe impl Sync for Arena {}

impl Arena {
    fn root_slot(&self, slot: usize) -> &AtomicU64 {
        // SAFETY: `slot` is below `root_slots`, which the mapping holds.
        unsafe { &*(self.mmap.as_ptr().add(ROOT_SLOTS + 8 * slot) as *const AtomicU64) }
    }

    fn record(&self, index: u32) -> Result<&RecordBody, ArenaError> {
        let at = self.records.body(index, self.geometry.record_body)?;
        // SAFETY: a record slot's body is a `RecordBody`, 16-byte aligned.
        Ok(unsafe { &*(at as *const RecordBody) })
    }

    fn head<'a>(&self, record: &'a RecordBody) -> &'a AtomicPair {
        // SAFETY: the head is 16-byte aligned, accessed only as a pair, and
        // the arena opened only where pairs are supported.
        unsafe { AtomicPair::at(record.head.get() as *mut u8) }
    }

    fn node_head(&self, index: u32) -> Result<&ObjectHead, ArenaError> {
        let at = self.nodes.body(index, self.geometry.node_body)?;
        // SAFETY: a node body starts with its object head.
        Ok(unsafe { &*(at as *const ObjectHead) })
    }

    fn children(&self, index: u32) -> Result<&[AtomicU32], ArenaError> {
        let at = self.nodes.body(index, self.geometry.node_body)?;
        // SAFETY: `fanout` child words follow the object head.
        Ok(unsafe { std::slice::from_raw_parts(at.add(OBJECT_HEAD) as *const AtomicU32, self.geometry.fanout()) })
    }

    fn chunk_head(&self, index: u32) -> Result<&ObjectHead, ArenaError> {
        let at = self.chunks.body(index, self.geometry.chunk_body)?;
        // SAFETY: a chunk body starts with its object head.
        Ok(unsafe { &*(at as *const ObjectHead) })
    }

    /// Where chunk `index`'s first buffer of elements starts.
    fn chunk_data(&self, index: u32) -> Result<*mut u8, ArenaError> {
        let at = self.chunks.body(index, self.geometry.chunk_body)?;
        // SAFETY: the elements start `data_off` into the body.
        Ok(unsafe { at.add(self.geometry.data_off) })
    }

    /// A shared arena's chunk `x`: its claim word and its head word.
    fn chunk_words(&self, x: u32) -> Result<(&AtomicU64, &AtomicU64), ArenaError> {
        let at = self.chunks.body(x, self.geometry.chunk_body)?;
        // SAFETY: a shared arena's chunk body holds its claim and head words
        // right past its object head, eight-byte aligned.
        Ok(unsafe { (&*(at.add(OBJECT_HEAD) as *const AtomicU64), &*(at.add(OBJECT_HEAD + 8) as *const AtomicU64)) })
    }

    /// Where chunk `x`'s live elements start: its first buffer, or in a
    /// shared arena the buffer its head names.
    fn live_data(&self, x: u32) -> Result<*mut u8, ArenaError> {
        let data = self.chunk_data(x)?;
        if !self.geometry.shared {
            return Ok(data);
        }
        let (_, head) = self.chunk_words(x)?;
        let live = (head.load(Ordering::Acquire) & HEAD_LIVE) as usize;
        // SAFETY: the second buffer lies `buffer` bytes past the first,
        // inside the chunk.
        Ok(unsafe { data.add(live * self.geometry.buffer) })
    }

    /// Chunk `x`'s live elements for the one handle that owns it to write
    /// in place; in a shared arena its head then says the idle buffer no
    /// longer matches.
    fn owned_data(&self, x: u32) -> Result<*mut u8, ArenaError> {
        if self.geometry.shared {
            let (_, head) = self.chunk_words(x)?;
            let h = head.load(Ordering::Relaxed);
            if h & HEAD_IN_SYNC != 0 {
                head.store(h & !HEAD_IN_SYNC, Ordering::Release);
            }
        }
        self.live_data(x)
    }

    /// In a shared arena, chunk `x`, just taken and reached by nothing yet:
    /// no claim, buffer 0 live and not in sync, and a generation past the
    /// one its slot last had.
    fn fresh_head(&self, x: u32) -> Result<(), ArenaError> {
        if self.geometry.shared {
            let (claim, head) = self.chunk_words(x)?;
            claim.store(0, Ordering::Relaxed);
            let generation = (head.load(Ordering::Relaxed) & !(HEAD_GEN - 1)).wrapping_add(HEAD_GEN);
            head.store(generation, Ordering::Release);
        }
        Ok(())
    }

    fn take_writer(&self) -> usize {
        for (i, w) in self.writers.iter().enumerate() {
            if w.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_ok() {
                return i;
            }
        }
        usize::MAX
    }

    fn give_writer(&self, writer: usize) {
        if let Some(w) = self.writers.get(writer) {
            w.store(false, Ordering::Release);
        }
    }

    /// A slot from `pool`, sweeping once when the pool reports itself full.
    fn alloc(&self, pool: &ChunkPool, name: &'static str, writer: usize) -> Result<u32, ArenaError> {
        if let Some(index) = pool.alloc(writer)? {
            return Ok(index);
        }
        self.sweep()?;
        pool.alloc(writer)?.ok_or(ArenaError::Full(name))
    }

    /// Lay out record `index`, just taken from its pool, as held by `holder`
    /// with `flags`, and return its token.
    fn init_record(&self, index: u32, holder: u64, flags: u64, parent: u64, shape: Shape) -> Result<u64, ArenaError> {
        let rec = self.record(index)?;
        let head = self.head(rec);
        let generation = gen_of(state_of(head.load()));
        rec.parent.store(parent, Ordering::Relaxed);
        rec.pending[0].store(0, Ordering::Relaxed);
        rec.pending[1].store(0, Ordering::Relaxed);
        rec.len.store(shape.len, Ordering::Relaxed);
        rec.store_root(shape.root, shape.levels);
        rec.owned_nodes.store(0, Ordering::Relaxed);
        rec.owned_chunks.store(0, Ordering::Relaxed);
        head.store(pack(holder, make_state(generation, 0, flags | IN_USE)));
        Ok(token(index, generation))
    }

    fn clear_pending(&self, index: u32) -> Result<(), ArenaError> {
        let head = self.head(self.record(index)?);
        let mut state = head.load_hi();
        loop {
            match head.compare_exchange_hi(state, state & !PENDING) {
                Ok(_) => return Ok(()),
                Err(found) => state = found,
            }
        }
    }

    /// Raise the count of the record `t` names, unless it has gone or is
    /// being freed: `Ok(false)` then.
    fn add_count(&self, t: u64) -> Result<bool, ArenaError> {
        let head = self.head(self.record(token_index(t))?);
        let mut state = head.load_hi();
        loop {
            if gen_of(state) != token_gen(t) || flags_of(state) & (IN_USE | FREEING) != IN_USE {
                return Ok(false);
            }
            match head.compare_exchange_hi(state, state + COUNT_ONE) {
                Ok(_) => return Ok(true),
                Err(found) => state = found,
            }
        }
    }

    /// Give up the holder reference `me` has on record `t`; free the record
    /// when nothing else references it.
    fn release(&self, t: u64, me: u64) -> Result<(), ArenaError> {
        let index = token_index(t);
        let head = self.head(self.record(index)?);
        let mut cur = head.load();
        loop {
            let s = state_of(cur);
            if gen_of(s) != token_gen(t) || holder_of(cur) != me {
                return Ok(());
            }
            let last = count_of(s) == 0;
            let next = if last { pack(me, s | FREEING) } else { pack(0, s) };
            match head.compare_exchange(cur, next) {
                Ok(_) => {
                    if last {
                        self.free_record(index, me, true)?;
                    }
                    return Ok(());
                }
                Err(found) => cur = found,
            }
        }
    }

    /// Free record `index`, whose FREEING `me` holds: its owned nodes and
    /// chunks, then the record itself, then (when `counted`) one count on its
    /// parent, freeing up the chain while counts reach zero.
    fn free_record(&self, mut index: u32, me: u64, mut counted: bool) -> Result<(), ArenaError> {
        loop {
            let rec = self.record(index)?;
            self.walk_owned(rec)?;
            let parent = rec.parent.load(Ordering::Relaxed);
            let head = self.head(rec);
            let mut cur = head.load();
            // A sealed shared record held a count on its successor, taken by
            // a swap so a re-point racing this free gives back the other.
            let successor = if flags_of(state_of(cur)) & (SHARED | SEALED) == SHARED | SEALED { rec.pending[0].swap(0, Ordering::AcqRel) } else { 0 };
            loop {
                let freed = pack(0, make_state(gen_of(state_of(cur)).wrapping_add(1), 0, 0));
                match head.compare_exchange(cur, freed) {
                    Ok(_) => break,
                    Err(found) => cur = found,
                }
            }
            self.records.free_unseen(index)?;
            if successor != 0
                && let Some(next) = self.drop_count(successor, me)?
            {
                self.free_record(next, me, true)?;
            }
            if !counted || parent == 0 {
                return Ok(());
            }
            match self.drop_count(parent, me)? {
                Some(next) => {
                    index = next;
                    counted = true;
                }
                None => return Ok(()),
            }
        }
    }

    /// Unlink, mark and free every node and chunk on `rec`'s owned lists.
    /// Each object leaves the list before it is freed, so a walk a dead
    /// process left resumes without freeing anything twice.
    fn walk_owned(&self, rec: &RecordBody) -> Result<(), ArenaError> {
        loop {
            let first = rec.owned_nodes.load(Ordering::Acquire);
            if first == 0 {
                break;
            }
            let x = first - 1;
            let head = self.node_head(x)?;
            rec.owned_nodes.store(head.next.load(Ordering::Relaxed), Ordering::Release);
            head.owner.store(FREED, Ordering::Release);
            self.nodes.free_unseen(x)?;
        }
        loop {
            let first = rec.owned_chunks.load(Ordering::Acquire);
            if first == 0 {
                break;
            }
            let x = first - 1;
            let head = self.chunk_head(x)?;
            rec.owned_chunks.store(head.next.load(Ordering::Relaxed), Ordering::Release);
            head.owner.store(FREED, Ordering::Release);
            self.chunks.free_unseen(x)?;
        }
        Ok(())
    }

    /// Drop one count on the record `t` names. When that was its last
    /// reference, take its FREEING and return its index for the caller to
    /// free.
    fn drop_count(&self, t: u64, me: u64) -> Result<Option<u32>, ArenaError> {
        let index = token_index(t);
        let head = self.head(self.record(index)?);
        let mut cur = head.load();
        loop {
            let (h, s) = (holder_of(cur), state_of(cur));
            if gen_of(s) != token_gen(t) || flags_of(s) & (IN_USE | FREEING) != IN_USE || count_of(s) == 0 {
                return Ok(None);
            }
            let last = count_of(s) == 1 && h == 0;
            let next = if last { pack(me, (s - COUNT_ONE) | FREEING) } else { pack(h, s - COUNT_ONE) };
            match head.compare_exchange(cur, next) {
                Ok(_) => return Ok(last.then_some(index)),
                Err(found) => cur = found,
            }
        }
    }

    /// Take a fresh object from `pool`, stamp it with `owner` and put it on
    /// `list`, the owning record's list for that pool.
    fn new_object(&self, pool: &ChunkPool, name: &'static str, writer: usize, owner: u64, list: &AtomicU32, is_node: bool) -> Result<u32, ArenaError> {
        let x = self.alloc(pool, name, writer)?;
        let head = if is_node { self.node_head(x)? } else { self.chunk_head(x)? };
        head.next.store(list.load(Ordering::Relaxed), Ordering::Relaxed);
        head.owner.store(owner, Ordering::Release);
        list.store(x + 1, Ordering::Release);
        Ok(x)
    }

    /// A node with no children, stamped `t` and owned by `owner`.
    fn new_node(&self, writer: usize, owner: &RecordBody, t: u64) -> Result<u32, ArenaError> {
        let x = self.new_object(&self.nodes, POOLS[1], writer, t, &owner.owned_nodes, true)?;
        for child in self.children(x)? {
            child.store(0, Ordering::Relaxed);
        }
        Ok(x)
    }

    /// A copy of node `from`.
    fn copy_node(&self, from: u32, writer: usize, owner: &RecordBody, t: u64) -> Result<u32, ArenaError> {
        let x = self.new_object(&self.nodes, POOLS[1], writer, t, &owner.owned_nodes, true)?;
        let (src, dst) = (self.children(from)?, self.children(x)?);
        for (d, s) in dst.iter().zip(src) {
            d.store(s.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        Ok(x)
    }

    fn new_chunk(&self, writer: usize, owner: &RecordBody, t: u64) -> Result<u32, ArenaError> {
        let x = self.new_object(&self.chunks, POOLS[2], writer, t, &owner.owned_chunks, false)?;
        self.fresh_head(x)?;
        Ok(x)
    }

    /// A copy of chunk `from`'s live elements in a new chunk's first buffer.
    fn copy_chunk(&self, from: u32, writer: usize, owner: &RecordBody, t: u64) -> Result<u32, ArenaError> {
        let x = self.new_chunk(writer, owner, t)?;
        let bytes = self.geometry.element_size << self.geometry.chunk_shift;
        // SAFETY: two distinct chunks' element areas, each `bytes` long; the
        // source is shared with a retired record or belongs to the copying
        // handle, so nothing writes it meanwhile.
        unsafe { std::ptr::copy_nonoverlapping(self.live_data(from)?, self.chunk_data(x)?, bytes) };
        Ok(x)
    }

    /// The chunk at chunk position `c` under `shape`, for nodes of
    /// `1 << fanout_shift` children; `None` where the table has none.
    #[inline(always)]
    fn chunk_in(&self, shape: Shape, c: u64, fanout_shift: u32) -> Result<Option<u32>, ArenaError> {
        if shape.root == 0 {
            return Ok(None);
        }
        let mask = (1u64 << fanout_shift) - 1;
        let mut node = shape.root - 1;
        for level in (0..shape.levels).rev() {
            let k = ((c >> (fanout_shift * level)) & mask) as usize;
            let child = self.children(node)?[k].load(Ordering::Relaxed);
            if child == 0 {
                return Ok(None);
            }
            if level == 0 {
                return Ok(Some(child - 1));
            }
            node = child - 1;
        }
        Ok(None)
    }

    /// The element at `i` under `shape`, `None` past its length, for chunks
    /// of `1 << chunk_shift` elements of `size` bytes and nodes of
    /// `1 << fanout_shift` children.
    #[inline(always)]
    fn element_in(&self, shape: Shape, i: u64, chunk_shift: u32, fanout_shift: u32, size: usize) -> Result<Option<*mut u8>, ArenaError> {
        if i >= shape.len {
            return Ok(None);
        }
        let Some(x) = self.chunk_in(shape, i >> chunk_shift, fanout_shift)? else {
            return Ok(None);
        };
        let at = (i & ((1u64 << chunk_shift) - 1)) as usize * size;
        // SAFETY: `at` is inside the chunk's element area.
        Ok(Some(unsafe { self.live_data(x)?.add(at) }))
    }

    /// The element at `i` under `shape`, `None` past its length.
    fn element(&self, shape: Shape, i: u64) -> Result<Option<*mut u8>, ArenaError> {
        let g = self.geometry;
        self.element_in(shape, i, g.chunk_shift, g.fanout_shift, g.element_size)
    }

    /// The records reachable from a live holder or a root slot, through
    /// parent links, by slot index.
    fn reachable(&self, in_use: &[(u32, u128)]) -> Result<HashSet<u32>, ArenaError> {
        let mut marked = HashSet::new();
        let mut stack: Vec<u64> = Vec::new();
        for &(index, word) in in_use {
            let h = holder_of(word);
            if h != 0 && !process_identity::holder_gone(h) {
                stack.push(token(index, gen_of(state_of(word))));
            }
        }
        for slot in 0..self.geometry.root_slots {
            let t = self.root_slot(slot).load(Ordering::Acquire);
            if t != 0 {
                stack.push(t);
            }
        }
        while let Some(t) = stack.pop() {
            let index = token_index(t);
            let rec = self.record(index)?;
            let s = self.head(rec).load_hi();
            if gen_of(s) != token_gen(t) || flags_of(s) & IN_USE == 0 || !marked.insert(index) {
                continue;
            }
            let parent = rec.parent.load(Ordering::Relaxed);
            if parent != 0 {
                stack.push(parent);
            }
            // A sealed shared record's sharers may yet follow it to its
            // successor.
            if flags_of(s) & (SHARED | SEALED) == SHARED | SEALED {
                let next = rec.pending[0].load(Ordering::Acquire);
                if next != 0 {
                    stack.push(next);
                }
            }
        }
        Ok(marked)
    }

    fn sweep(&self) -> Result<SweepReport, ArenaError> {
        let me = process_identity::current();
        let mut report = SweepReport::default();
        let mut in_use = Vec::new();
        for index in 1..self.records.handed_out() {
            let word = self.head(self.record(index)?).load();
            if flags_of(state_of(word)) & IN_USE != 0 {
                in_use.push((index, word));
            }
        }
        for &(index, word) in &in_use {
            let h = holder_of(word);
            if h != 0 && h != me && process_identity::holder_gone(h) {
                self.take_dead(index, word, me, &mut report)?;
            }
        }
        let marked = self.reachable(&in_use)?;
        for &(index, _) in &in_use {
            if marked.contains(&index) {
                continue;
            }
            let head = self.head(self.record(index)?);
            let cur = head.load();
            let s = state_of(cur);
            if holder_of(cur) != 0 || flags_of(s) & (IN_USE | FREEING) != IN_USE {
                continue;
            }
            if head.compare_exchange(cur, pack(me, s | FREEING)).is_ok() {
                // A record left PENDING may never have been counted on its
                // parent; the next sweep frees a parent that count holds.
                self.free_record(index, me, flags_of(s) & PENDING == 0)?;
                report.unreachable += 1;
            }
        }
        report.orphans = self.free_orphans()?;
        Ok(report)
    }

    /// Release record `index`, whose holder is gone: finish its free walk,
    /// or give up the holder's reference as the holder would have.
    fn take_dead(&self, index: u32, word: u128, me: u64, report: &mut SweepReport) -> Result<(), ArenaError> {
        let rec = self.record(index)?;
        let head = self.head(rec);
        let s = state_of(word);
        if flags_of(s) & FREEING != 0 {
            if head.compare_exchange(word, pack(me, s)).is_ok() {
                self.free_record(index, me, true)?;
                report.walks_finished += 1;
            }
            return Ok(());
        }
        // A PENDING record counts on its parent only when the parent's fork
        // committed: the parent is retired and its pending names this one.
        let counted = if flags_of(s) & PENDING != 0 { self.fork_committed(rec, token(index, gen_of(s)))? } else { true };
        let last = count_of(s) == 0;
        let next = if last { pack(me, (s & !PENDING) | FREEING) } else { pack(0, s & !PENDING) };
        if head.compare_exchange(word, next).is_ok() {
            report.dead_holders += 1;
            if last {
                self.free_record(index, me, counted)?;
            }
        }
        Ok(())
    }

    fn fork_committed(&self, rec: &RecordBody, t: u64) -> Result<bool, ArenaError> {
        let parent = rec.parent.load(Ordering::Relaxed);
        if parent == 0 {
            return Ok(false);
        }
        let p = self.record(token_index(parent))?;
        let s = self.head(p).load_hi();
        Ok(gen_of(s) == token_gen(parent)
            && flags_of(s) & RETIRED != 0
            && (p.pending[0].load(Ordering::Relaxed) == t || p.pending[1].load(Ordering::Relaxed) == t))
    }

    /// Free every node and chunk whose owner record has gone, returning how
    /// many.
    fn free_orphans(&self) -> Result<usize, ArenaError> {
        let mut freed = 0;
        for (pool, is_node) in [(&self.nodes, true), (&self.chunks, false)] {
            for x in 1..pool.handed_out() {
                let head = if is_node { self.node_head(x)? } else { self.chunk_head(x)? };
                let owner = head.owner.load(Ordering::Acquire);
                if owner == 0 || owner == FREED || self.owner_alive(owner)? {
                    continue;
                }
                if head.owner.compare_exchange(owner, FREED, Ordering::AcqRel, Ordering::Relaxed).is_err() {
                    continue;
                }
                pool.free_unseen(x)?;
                freed += 1;
            }
        }
        Ok(freed)
    }

    fn owner_alive(&self, owner: u64) -> Result<bool, ArenaError> {
        let s = self.head(self.record(token_index(owner))?).load_hi();
        Ok(gen_of(s) == token_gen(owner) && flags_of(s) & IN_USE != 0)
    }

    /// Records, nodes and chunks in use right now.
    fn in_use(&self) -> Result<(usize, usize, usize), ArenaError> {
        let mut records = 0;
        for index in 1..self.records.handed_out() {
            if flags_of(self.head(self.record(index)?).load_hi()) & IN_USE != 0 {
                records += 1;
            }
        }
        let mut objects = [0usize; 2];
        for (n, (pool, is_node)) in [(&self.nodes, true), (&self.chunks, false)].into_iter().enumerate() {
            for x in 1..pool.handed_out() {
                let head = if is_node { self.node_head(x)? } else { self.chunk_head(x)? };
                let owner = head.owner.load(Ordering::Relaxed);
                if owner != 0 && owner != FREED {
                    objects[n] += 1;
                }
            }
        }
        Ok((records, objects[0], objects[1]))
    }
}

/// Where a handle's elements are: its root node (stored plus one), how many
/// node levels sit above the chunks, and how many elements it holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Shape {
    root: u32,
    levels: u32,
    len: u64,
}

/// An arena of fixed-size elements whose handles fork in one step.
#[derive(Clone)]
pub struct RawForkArena {
    inner: Arc<Arena>,
}

/// How a [`RawForkArena`] reaches its header file.
#[derive(Clone, Copy)]
enum Obtain {
    /// Attach to the arena there, or make one when none is.
    Create,
    /// Attach to the arena there, which must exist.
    Open,
    /// Make the arena afresh over whatever is there.
    Reset,
}

impl RawForkArena {
    /// Obtain the arena at `path`: attach to the one there with everything
    /// in it, or make it when no process has, refusing one laid out for
    /// another configuration.
    pub fn create(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::build(path.as_ref(), config, Obtain::Create)
    }

    /// Attach to the arena at `path`, which must exist, refusing one laid
    /// out for another configuration.
    pub fn open(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::build(path.as_ref(), config, Obtain::Open)
    }

    /// Make the arena at `path` afresh, removing whatever was there, for a
    /// caller that knows no other handle is using it.
    pub fn reset(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::build(path.as_ref(), config, Obtain::Reset)
    }

    fn build(path: &Path, config: ArenaConfig, how: Obtain) -> Result<Self, ArenaError> {
        if !atomic_pair::supported() {
            return Err(ArenaError::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "this processor has no lock-free 16-byte swap",
            )));
        }
        let p = plan(&config)?;
        let total = header_bytes(config.root_slots);
        let files = [files_for(config.max_records), files_for(config.max_nodes), files_for(config.max_chunks)];
        let init = |ptr: *mut u8| {
            // SAFETY: a zeroed staging mapping of `total` bytes.
            unsafe {
                let h = ptr as *mut ArenaHeader;
                (*h).element_size = config.element_size as u32;
                (*h).element_align = config.element_align as u32;
                (*h).chunk_shift = p.chunk_shift;
                (*h).fanout_shift = p.fanout_shift;
                (*h).root_slots = config.root_slots as u32;
                (*h).record_files = files[0] as u32;
                (*h).node_files = files[1] as u32;
                (*h).chunk_files = files[2] as u32;
                (*h).shared = u32::from(config.shared);
                PoolHeader::init(ptr.add(RECORD_POOL) as *mut PoolHeader, p.record_slot, POOL_CHUNK_BITS);
                PoolHeader::init(ptr.add(NODE_POOL) as *mut PoolHeader, p.node_slot, POOL_CHUNK_BITS);
                PoolHeader::init(ptr.add(CHUNK_POOL) as *mut PoolHeader, p.chunk_slot, POOL_CHUNK_BITS);
                std::ptr::write_volatile(&raw mut (*h).magic, ARENA_MAGIC);
            }
        };
        // SAFETY: the mapping is at least the header long.
        let magic = |ptr: *const u8| unsafe { std::ptr::read_volatile(ptr as *const u64) };
        let (file, mmap) = match how {
            Obtain::Create => crate::mmf_attach::create_or_attach(path, total, init, magic, ARENA_MAGIC),
            Obtain::Open => crate::mmf_attach::attach(path, total, magic, ARENA_MAGIC),
            Obtain::Reset => crate::mmf_attach::reset(path, total, init),
        }
        .map_err(|e| crate::mmf_attach::attach_error(e, ArenaError::LayoutMismatch))?;
        // SAFETY: published with its magic, checked by the election.
        let h = unsafe { &*(mmap.as_ptr() as *const ArenaHeader) };
        Mismatch::first(&[
            ("element size", u64::from(h.element_size), config.element_size as u64),
            ("element align", u64::from(h.element_align), config.element_align as u64),
            ("chunk shift", u64::from(h.chunk_shift), u64::from(p.chunk_shift)),
            ("fanout shift", u64::from(h.fanout_shift), u64::from(p.fanout_shift)),
            ("root slots", u64::from(h.root_slots), config.root_slots as u64),
            ("record files", u64::from(h.record_files), files[0] as u64),
            ("node files", u64::from(h.node_files), files[1] as u64),
            ("chunk files", u64::from(h.chunk_files), files[2] as u64),
            ("shared", u64::from(h.shared), u64::from(config.shared)),
        ])
        .map_err(ArenaError::LayoutMismatch)?;
        let base = mmap.as_ptr() as *mut u8;
        // SAFETY: each pool header was laid out by `init` in this mapping,
        // which the arena keeps for as long as the pools.
        let (records, nodes, chunks) = unsafe {
            (
                ChunkPool::attach(base.add(RECORD_POOL) as *mut PoolHeader, path, POOLS[0], files[0], WRITERS)?,
                ChunkPool::attach(base.add(NODE_POOL) as *mut PoolHeader, path, POOLS[1], files[1], WRITERS)?,
                ChunkPool::attach(base.add(CHUNK_POOL) as *mut PoolHeader, path, POOLS[2], files[2], WRITERS)?,
            )
        };
        let geometry = Geometry {
            element_size: config.element_size,
            chunk_shift: p.chunk_shift,
            fanout_shift: p.fanout_shift,
            root_slots: config.root_slots,
            record_body: body_offset(16),
            node_body: body_offset(16),
            chunk_body: body_offset(config.element_align.max(16)),
            data_off: p.data_off,
            buffer: p.buffer,
            shared: config.shared,
        };
        Ok(Self {
            inner: Arc::new(Arena {
                path: path.to_path_buf(),
                _file: crate::region_file::MappedFile::kept(file),
                mmap,
                records,
                nodes,
                chunks,
                geometry,
                writers: (0..WRITERS).map(|_| AtomicBool::new(false)).collect(),
                drop_failures: AtomicU64::new(0),
                compact_percent: config.compact_percent,
            }),
        })
    }

    /// Remove the arena's header file at `path` and its pools' files beside
    /// it, into a report of what was removed, missing or refused. Handles
    /// that map them keep their mappings where the platform allows it.
    pub fn unlink(path: impl AsRef<Path>) -> crate::adaptive_ring::UnlinkReport {
        crate::chunk_pool::unlink_files(path.as_ref(), &POOLS)
    }

    /// The path the arena was made or opened at.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Bytes per element.
    pub fn element_size(&self) -> usize {
        self.inner.geometry.element_size
    }

    /// Whether the arena was made for shared handles.
    pub fn is_shared(&self) -> bool {
        self.inner.geometry.shared
    }

    /// The root slots snapshots and shared handles are published in.
    pub fn root_slots(&self) -> usize {
        self.inner.geometry.root_slots
    }

    /// A new, empty handle with a record of its own.
    pub fn handle(&self) -> Result<RawHandle, ArenaError> {
        let a = &self.inner;
        let writer = a.take_writer();
        let made = a
            .alloc(&a.records, POOLS[0], writer)
            .and_then(|index| a.init_record(index, process_identity::current(), LIVE, 0, Shape::default()));
        match made {
            Ok(t) => Ok(RawHandle { arena: Arc::clone(a), token: t, shape: Shape::default(), writer, copied: 0 }),
            Err(e) => {
                a.give_writer(writer);
                Err(e)
            }
        }
    }

    /// A handle of this process on the shared handle published in root slot
    /// `slot`, under a record of its own; `None` when nothing is published
    /// there. A slot holding a snapshot is refused: [`attach`](Self::attach)
    /// reads one.
    pub fn attach_shared(&self, slot: usize) -> Result<Option<RawSharedHandle>, ArenaError> {
        let a = &self.inner;
        if slot >= a.geometry.root_slots {
            return Err(invalid(format!("root slot {slot} of {}", a.geometry.root_slots)));
        }
        let me = process_identity::current();
        loop {
            let t = a.root_slot(slot).load(Ordering::Acquire);
            if t == 0 {
                return Ok(None);
            }
            let st = a.head(a.record(token_index(t))?).load_hi();
            if gen_of(st) == token_gen(t) && flags_of(st) & SHARED == 0 {
                return Err(invalid(format!("root slot {slot} holds a snapshot, which attach reads")));
            }
            let writer = a.take_writer();
            let made = a.alloc(&a.records, POOLS[0], writer).and_then(|index| {
                let mine = a.init_record(index, me, LIVE | PENDING, t, Shape::default())?;
                if !a.add_count(t)? {
                    a.free_uncounted(index, me)?;
                    return Ok(None);
                }
                a.clear_flag(mine, PENDING)?;
                Ok(Some(mine))
            });
            match made {
                Ok(Some(mine)) => return Ok(Some(RawSharedHandle { arena: Arc::clone(a), shared: t, mine, writer, copied: 0 })),
                Ok(None) => a.give_writer(writer),
                Err(e) => {
                    a.give_writer(writer);
                    return Err(e);
                }
            }
        }
    }

    /// A reader of the snapshot published in root slot `slot`, with a record
    /// of its own under it; `None` when nothing is published there. A slot
    /// holding a shared handle is refused:
    /// [`attach_shared`](Self::attach_shared) takes one.
    pub fn attach(&self, slot: usize) -> Result<Option<RawFrozen>, ArenaError> {
        let a = &self.inner;
        if slot >= a.geometry.root_slots {
            return Err(invalid(format!("root slot {slot} of {}", a.geometry.root_slots)));
        }
        let me = process_identity::current();
        loop {
            let t = a.root_slot(slot).load(Ordering::Acquire);
            if t == 0 {
                return Ok(None);
            }
            let st = a.head(a.record(token_index(t))?).load_hi();
            if gen_of(st) == token_gen(t) && flags_of(st) & SHARED != 0 {
                return Err(invalid(format!("root slot {slot} holds a shared handle, which attach_shared takes")));
            }
            let src = a.record(token_index(t))?;
            let (root, levels) = src.load_root();
            let shape = Shape { root, levels, len: src.len.load(Ordering::Relaxed) };
            let index = a.alloc(&a.records, POOLS[0], usize::MAX)?;
            let mine = a.init_record(index, me, RETIRED | PENDING, t, shape)?;
            if a.add_count(t)? {
                a.clear_pending(index)?;
                return Ok(Some(RawFrozen { arena: Arc::clone(a), token: mine, shape }));
            }
            // The slot moved and its record went before the count landed.
            let head = a.head(a.record(index)?);
            let cur = head.load();
            if head.compare_exchange(cur, pack(me, state_of(cur) | FREEING)).is_ok() {
                a.free_record(index, me, false)?;
            }
        }
    }

    /// Release what dead processes held, free what nothing live reaches, and
    /// free nodes and chunks whose owner record has gone.
    pub fn sweep(&self) -> Result<SweepReport, ArenaError> {
        self.inner.sweep()
    }

    /// Records, nodes and chunks in use right now.
    pub fn in_use(&self) -> Result<(usize, usize, usize), ArenaError> {
        self.inner.in_use()
    }

    /// Releases that failed inside a `Drop` in this process.
    pub fn drop_failures(&self) -> u64 {
        self.inner.drop_failures.load(Ordering::Relaxed)
    }
}

/// A writable view of an arena. Writes reach only this handle; a fork's
/// two handles share everything until one of them writes.
pub struct RawHandle {
    arena: Arc<Arena>,
    token: u64,
    shape: Shape,
    writer: usize,
    /// Chunks this handle's record copied from chunks its ancestors own:
    /// what it keeps them holding.
    copied: u64,
}

impl RawHandle {
    /// Elements this handle holds.
    pub fn len(&self) -> u64 {
        self.shape.len
    }

    /// Whether the handle holds no element.
    pub fn is_empty(&self) -> bool {
        self.shape.len == 0
    }

    /// The bytes of element `i`, `None` past the end.
    pub fn get(&self, i: u64) -> Result<Option<&[u8]>, ArenaError> {
        let size = self.arena.geometry.element_size;
        // SAFETY: an element of this handle's, which only `&mut self` writes.
        Ok(self.arena.element(self.shape, i)?.map(|p| unsafe { std::slice::from_raw_parts(p as *const u8, size) }))
    }

    /// Element `i` to write in place, copying what this handle does not own
    /// on its path first; `None` past the end.
    pub fn get_mut(&mut self, i: u64) -> Result<Option<&mut [u8]>, ArenaError> {
        let size = self.arena.geometry.element_size;
        // SAFETY: an element in a chunk this handle owns alone, borrowed
        // with the handle.
        Ok(self.slot_mut(i)?.map(|p| unsafe { std::slice::from_raw_parts_mut(p, size) }))
    }

    /// Where element `i` is, in a chunk this handle owns, copying what it
    /// does not own on the path first; `None` past the end.
    fn slot_mut(&mut self, i: u64) -> Result<Option<*mut u8>, ArenaError> {
        if i >= self.shape.len {
            return Ok(None);
        }
        if self.due_compaction() {
            self.compact()?;
        }
        let g = self.arena.geometry;
        let chunk = self.owned_chunk(i >> g.chunk_shift)?;
        let at = (i & (g.per_chunk() - 1)) as usize * g.element_size;
        // SAFETY: `at` is inside the chunk's element area.
        Ok(Some(unsafe { self.arena.owned_data(chunk)?.add(at) }))
    }

    /// Write `bytes` over element `i`: `Ok(false)` past the end.
    pub fn set(&mut self, i: u64, bytes: &[u8]) -> Result<bool, ArenaError> {
        self.check_len(bytes)?;
        match self.get_mut(i)? {
            Some(slot) => {
                slot.copy_from_slice(bytes);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Append `bytes` as one element.
    pub fn push(&mut self, bytes: &[u8]) -> Result<(), ArenaError> {
        self.check_len(bytes)?;
        self.push_from(bytes.as_ptr())
    }

    /// Append the element-size bytes at `src` as one element.
    fn push_from(&mut self, src: *const u8) -> Result<(), ArenaError> {
        if self.due_compaction() {
            self.compact()?;
        }
        let a = Arc::clone(&self.arena);
        let g = a.geometry;
        let rec = a.record(token_index(self.token))?;
        if self.shape.root == 0 {
            self.shape.root = a.new_node(self.writer, rec, self.token)? + 1;
            self.shape.levels = 1;
        } else if self.shape.len == g.capacity(self.shape.levels) {
            let top = a.new_node(self.writer, rec, self.token)?;
            a.children(top)?[0].store(self.shape.root, Ordering::Relaxed);
            self.shape.root = top + 1;
            self.shape.levels += 1;
        }
        let i = self.shape.len;
        let chunk = self.owned_chunk(i >> g.chunk_shift)?;
        let at = (i & (g.per_chunk() - 1)) as usize * g.element_size;
        // SAFETY: the chunk is this handle's alone, `at` is inside it, and
        // `src` holds one element's bytes.
        unsafe { std::ptr::copy_nonoverlapping(src, a.owned_data(chunk)?.add(at), g.element_size) };
        self.shape.len += 1;
        Ok(())
    }

    /// Each chunk's elements in order, the last cut at the length.
    pub fn chunks(&self) -> RawChunks<'_> {
        RawChunks { arena: &self.arena, shape: self.shape, next: 0 }
    }

    /// Drop the last element: `false` when there is none.
    pub fn pop(&mut self) -> bool {
        if self.shape.len == 0 {
            return false;
        }
        self.shape.len -= 1;
        true
    }

    /// Keep the first `len` elements.
    pub fn truncate(&mut self, len: u64) {
        self.shape.len = self.shape.len.min(len);
    }

    /// Split into two handles that share everything this one holds; nothing
    /// is copied until either writes. A handle whose record owns what it
    /// reaches continues under a new record and the one returned has the
    /// other, by one 16-byte swap, while a handle whose record owns nothing
    /// it reaches keeps its record and the one returned gets a record beside
    /// it, under the same parent.
    pub fn fork(&mut self) -> Result<RawHandle, ArenaError> {
        if !self.owns_root()? {
            return self.fork_beside();
        }
        let a = Arc::clone(&self.arena);
        let me = process_identity::current();
        let first = a.alloc(&a.records, POOLS[0], self.writer)?;
        let second = match a.alloc(&a.records, POOLS[0], self.writer) {
            Ok(index) => index,
            Err(e) => {
                a.records.free_unseen(first)?;
                return Err(e);
            }
        };
        let t1 = a.init_record(first, me, LIVE | PENDING, self.token, self.shape)?;
        let t2 = a.init_record(second, me, LIVE | PENDING, self.token, self.shape)?;
        let rec = a.record(token_index(self.token))?;
        self.write_shape(rec);
        rec.pending[0].store(t1, Ordering::Relaxed);
        rec.pending[1].store(t2, Ordering::Relaxed);
        let head = a.head(rec);
        let mut cur = head.load();
        loop {
            let s = state_of(cur);
            match head.compare_exchange(cur, pack(0, ((s & !LIVE) | RETIRED) + 2 * COUNT_ONE)) {
                Ok(_) => break,
                Err(found) => cur = found,
            }
        }
        a.clear_pending(first)?;
        a.clear_pending(second)?;
        self.token = t1;
        // Both lines keep what this record's line copied away from its
        // ancestors, so both carry its count toward compaction.
        Ok(RawHandle { arena: Arc::clone(&a), token: t2, shape: self.shape, writer: a.take_writer(), copied: self.copied })
    }

    /// Whether this handle's record stamped its root node: a record that
    /// did not owns nothing the handle reaches.
    fn owns_root(&self) -> Result<bool, ArenaError> {
        Ok(self.shape.root != 0 && self.arena.node_head(self.shape.root - 1)?.owner.load(Ordering::Relaxed) == self.token)
    }

    /// [`fork`](Self::fork) of a handle whose record owns nothing it
    /// reaches: the handle returned gets a record under this one's parent,
    /// counted on it before it names it, and this handle keeps its record.
    fn fork_beside(&mut self) -> Result<RawHandle, ArenaError> {
        let a = Arc::clone(&self.arena);
        let me = process_identity::current();
        let parent = a.record(token_index(self.token))?.parent.load(Ordering::Relaxed);
        if parent != 0 && !a.add_count(parent)? {
            return Err(invalid("a handle whose parent record has gone".into()));
        }
        let writer = a.take_writer();
        let made = a.alloc(&a.records, POOLS[0], writer).and_then(|index| a.init_record(index, me, LIVE, parent, self.shape));
        match made {
            Ok(t) => Ok(RawHandle { arena: Arc::clone(&a), token: t, shape: self.shape, writer, copied: self.copied }),
            Err(e) => {
                a.give_writer(writer);
                if parent != 0 {
                    a.release_count(parent, me)?;
                }
                Err(e)
            }
        }
    }

    /// Stop writing: the handle's record becomes a snapshot others can
    /// read, thaw and publish.
    pub fn freeze(mut self) -> Result<RawFrozen, ArenaError> {
        let a = Arc::clone(&self.arena);
        let rec = a.record(token_index(self.token))?;
        self.write_shape(rec);
        let head = a.head(rec);
        let mut state = head.load_hi();
        loop {
            match head.compare_exchange_hi(state, (state & !LIVE) | RETIRED) {
                Ok(_) => break,
                Err(found) => state = found,
            }
        }
        let frozen = RawFrozen { arena: Arc::clone(&a), token: self.token, shape: self.shape };
        self.token = 0;
        Ok(frozen)
    }

    fn write_shape(&self, rec: &RecordBody) {
        rec.len.store(self.shape.len, Ordering::Relaxed);
        rec.store_root(self.shape.root, self.shape.levels);
    }

    fn check_len(&self, bytes: &[u8]) -> Result<(), ArenaError> {
        let size = self.arena.geometry.element_size;
        if bytes.len() != size {
            return Err(invalid(format!("{} bytes for an element of {size}", bytes.len())));
        }
        Ok(())
    }

    /// Chunk `c` of this handle, its own to write, copying and installing
    /// every node and the chunk on its path it may not write in place, and
    /// making any that is missing.
    fn owned_chunk(&mut self, c: u64) -> Result<u32, ArenaError> {
        let a = Arc::clone(&self.arena);
        let g = a.geometry;
        let t = self.token;
        let rec = a.record(token_index(t))?;
        let levels = self.shape.levels;
        let mut node = self.shape.root - 1;
        if !self.mine(a.node_head(node)?) {
            let copy = a.copy_node(node, self.writer, rec, t)?;
            self.shape.root = copy + 1;
            node = copy;
        }
        let mask = (g.fanout() - 1) as u64;
        for level in (0..levels).rev() {
            let k = ((c >> (g.fanout_shift * level)) & mask) as usize;
            let slot = &a.children(node)?[k];
            let child = slot.load(Ordering::Relaxed);
            if level == 0 {
                if child == 0 {
                    let x = a.new_chunk(self.writer, rec, t)?;
                    slot.store(x + 1, Ordering::Relaxed);
                    return Ok(x);
                }
                if self.mine(a.chunk_head(child - 1)?) {
                    return Ok(child - 1);
                }
                let x = a.copy_chunk(child - 1, self.writer, rec, t)?;
                slot.store(x + 1, Ordering::Relaxed);
                self.copied += 1;
                return Ok(x);
            }
            node = if child == 0 {
                let x = a.new_node(self.writer, rec, t)?;
                slot.store(x + 1, Ordering::Relaxed);
                x
            } else if self.mine(a.node_head(child - 1)?) {
                child - 1
            } else {
                let x = a.copy_node(child - 1, self.writer, rec, t)?;
                slot.store(x + 1, Ordering::Relaxed);
                x
            };
        }
        Err(invalid("a handle with no node levels".into()))
    }

    /// Take elements `start..end` of `from`, a handle of the same arena
    /// holding them, as this handle's own; both must hold `end` elements.
    /// Each chunk's part of the range is copied into a chunk this handle
    /// owns.
    pub fn merge(&mut self, from: &RawHandle, start: u64, end: u64) -> Result<(), ArenaError> {
        if !Arc::ptr_eq(&self.arena, &from.arena) {
            return Err(invalid("a merge from a handle of another arena".into()));
        }
        if start > end || end > self.shape.len || end > from.shape.len {
            return Err(invalid(format!("elements {start}..{end} of handles holding {} and {}", self.shape.len, from.shape.len)));
        }
        let g = self.arena.geometry;
        let mut i = start;
        while i < end {
            let c = i >> g.chunk_shift;
            let lo = c << g.chunk_shift;
            let hi = (lo + g.per_chunk()).min(end);
            let Some(x) = self.arena.chunk_in(from.shape, c, g.fanout_shift)? else {
                return Err(invalid(format!("no chunk at position {c} below the length")));
            };
            let src = self.arena.live_data(x)?;
            let chunk = self.owned_chunk(c)?;
            let dst = self.arena.owned_data(chunk)?;
            let (first, last) = ((i - lo) as usize * g.element_size, (hi - lo) as usize * g.element_size);
            // SAFETY: two distinct chunks' element areas (this handle's own
            // chunk is never one `from` reaches), `first..last` inside each.
            unsafe { std::ptr::copy_nonoverlapping(src.add(first), dst.add(first), last - first) };
            i = hi;
        }
        Ok(())
    }

    /// Whether this handle may write the object of head `head` in place:
    /// whether this handle's record stamped it.
    fn mine(&self, head: &ObjectHead) -> bool {
        head.owner.load(Ordering::Relaxed) == self.token
    }

    /// Whether the chunks this handle copied from its ancestors have reached
    /// [`ArenaConfig::compact_percent`] of the chunks it reaches.
    fn due_compaction(&self) -> bool {
        let a = &self.arena;
        let live = self.shape.len.div_ceil(a.geometry.per_chunk()).max(1);
        self.copied > 0 && self.copied.saturating_mul(100) >= u64::from(a.compact_percent).saturating_mul(live)
    }

    /// Copy what this handle reaches below its length into nodes and chunks
    /// of a fresh record with no parent, then give up the old record, so
    /// ancestors nothing else keeps go with it.
    pub fn compact(&mut self) -> Result<(), ArenaError> {
        let a = Arc::clone(&self.arena);
        let me = process_identity::current();
        let index = a.alloc(&a.records, POOLS[0], self.writer)?;
        let t = a.init_record(index, me, LIVE, 0, Shape { root: 0, levels: 0, len: self.shape.len })?;
        let rec = a.record(index)?;
        let live = self.shape.len.div_ceil(a.geometry.per_chunk());
        let root = if self.shape.root == 0 || live == 0 {
            Ok(0)
        } else {
            self.deep_copy(self.shape.root - 1, self.shape.levels, 0, live, rec, t).map(|x| x + 1)
        };
        let root = match root {
            Ok(root) => root,
            Err(e) => {
                a.release(t, me)?;
                return Err(e);
            }
        };
        let levels = if root == 0 { 0 } else { self.shape.levels };
        rec.store_root(root, levels);
        let old = self.token;
        self.token = t;
        self.shape.root = root;
        self.shape.levels = levels;
        self.copied = 0;
        a.release(old, me)
    }

    /// A copy of the subtree under node `node`, `level` node levels above
    /// the chunks and covering chunk positions from `base`, stamped `t` and
    /// owned by `rec`, leaving out chunks at or past position `live`.
    fn deep_copy(&self, node: u32, level: u32, base: u64, live: u64, rec: &RecordBody, t: u64) -> Result<u32, ArenaError> {
        let a = &self.arena;
        let x = a.new_node(self.writer, rec, t)?;
        let span = 1u64 << (a.geometry.fanout_shift * (level - 1));
        for (k, slot) in a.children(node)?.iter().enumerate() {
            let child = slot.load(Ordering::Relaxed);
            let first = base + k as u64 * span;
            if child == 0 || first >= live {
                continue;
            }
            let copy = if level == 1 {
                a.copy_chunk(child - 1, self.writer, rec, t)?
            } else {
                self.deep_copy(child - 1, level - 1, first, live, rec, t)?
            };
            a.children(x)?[k].store(copy + 1, Ordering::Relaxed);
        }
        Ok(x)
    }
}

impl Drop for RawHandle {
    fn drop(&mut self) {
        if self.token != 0 && self.arena.release(self.token, process_identity::current()).is_err() {
            self.arena.drop_failures.fetch_add(1, Ordering::Relaxed);
        }
        self.arena.give_writer(self.writer);
    }
}

/// A snapshot no one writes: a frozen handle or an attached reader.
pub struct RawFrozen {
    arena: Arc<Arena>,
    token: u64,
    shape: Shape,
}

impl RawFrozen {
    /// Elements the snapshot holds.
    pub fn len(&self) -> u64 {
        self.shape.len
    }

    /// Whether the snapshot holds no element.
    pub fn is_empty(&self) -> bool {
        self.shape.len == 0
    }

    /// The bytes of element `i`, `None` past the end.
    pub fn get(&self, i: u64) -> Result<Option<&[u8]>, ArenaError> {
        let size = self.arena.geometry.element_size;
        // SAFETY: a retired record's elements, which nothing writes.
        Ok(self.arena.element(self.shape, i)?.map(|p| unsafe { std::slice::from_raw_parts(p as *const u8, size) }))
    }

    /// Each chunk's elements in order, the last cut at the length.
    pub fn chunks(&self) -> RawChunks<'_> {
        RawChunks { arena: &self.arena, shape: self.shape, next: 0 }
    }

    /// A writable handle starting from this snapshot, under a record of its
    /// own.
    pub fn thaw(&self) -> Result<RawHandle, ArenaError> {
        let a = &self.arena;
        let me = process_identity::current();
        let writer = a.take_writer();
        let made = a.alloc(&a.records, POOLS[0], writer).and_then(|index| {
            let t = a.init_record(index, me, LIVE | PENDING, self.token, self.shape)?;
            if !a.add_count(self.token)? {
                return Err(invalid("a snapshot whose record has gone".into()));
            }
            a.clear_pending(index)?;
            Ok(t)
        });
        match made {
            Ok(t) => Ok(RawHandle { arena: Arc::clone(a), token: t, shape: self.shape, writer, copied: 0 }),
            Err(e) => {
                a.give_writer(writer);
                Err(e)
            }
        }
    }

    /// Publish this snapshot in root slot `slot`, where any process attaches
    /// to it; the slot holds it until the next publish there.
    pub fn publish(&self, slot: usize) -> Result<(), ArenaError> {
        let a = &self.arena;
        if slot >= a.geometry.root_slots {
            return Err(invalid(format!("root slot {slot} of {}", a.geometry.root_slots)));
        }
        if !a.add_count(self.token)? {
            return Err(invalid("a snapshot whose record has gone".into()));
        }
        let old = a.root_slot(slot).swap(self.token, Ordering::AcqRel);
        let me = process_identity::current();
        if old != 0
            && let Some(index) = a.drop_count(old, me)?
        {
            a.free_record(index, me, true)?;
        }
        Ok(())
    }
}

impl Drop for RawFrozen {
    fn drop(&mut self) {
        if self.token != 0 && self.arena.release(self.token, process_identity::current()).is_err() {
            self.arena.drop_failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Spin a little, then give the core away, while another writer finishes
/// its one write.
fn pause(spins: &mut u32) {
    *spins += 1;
    if *spins < 64 {
        std::hint::spin_loop();
    } else {
        std::thread::yield_now();
    }
}

/// Copy `len` bytes, a whole number of aligned words, a word at a time.
///
/// # Safety
/// `dst` and `src` are 8-byte aligned and valid for `len` bytes.
unsafe fn copy_words(dst: *mut u8, src: *const u8, len: usize) {
    for w in (0..len).step_by(8) {
        // SAFETY: the caller's contract.
        unsafe { crate::atomic_copy::store_word(dst.add(w) as *mut u64, crate::atomic_copy::load_word(src.add(w) as *const u64)) };
    }
}

/// Write `bytes` at byte `off` of the buffer at `buf`, each word they
/// touch read and written whole.
///
/// # Safety
/// `buf` is 8-byte aligned and the words covering `off..off + bytes.len()`
/// lie inside it.
unsafe fn put_bytes(buf: *mut u8, off: usize, bytes: &[u8]) {
    let end = off + bytes.len();
    let mut w = off & !7;
    while w < end {
        // SAFETY: the caller's contract.
        let mut word = unsafe { crate::atomic_copy::load_word(buf.add(w) as *const u64) }.to_ne_bytes();
        for (k, b) in word.iter_mut().enumerate() {
            if (off..end).contains(&(w + k)) {
                *b = bytes[w + k - off];
            }
        }
        // SAFETY: the caller's contract.
        unsafe { crate::atomic_copy::store_word(buf.add(w) as *mut u64, u64::from_ne_bytes(word)) };
        w += 8;
    }
}

/// Copy the bytes at `off` of the buffer at `buf` into `out`, each word
/// they lie in read whole.
///
/// # Safety
/// As for [`put_bytes`], with `out.len()` bytes.
unsafe fn take_bytes(buf: *const u8, off: usize, out: &mut [u8]) {
    let end = off + out.len();
    let mut w = off & !7;
    while w < end {
        // SAFETY: the caller's contract.
        let word = unsafe { crate::atomic_copy::load_word(buf.add(w) as *const u64) }.to_ne_bytes();
        for (k, b) in word.iter().enumerate() {
            if (off..end).contains(&(w + k)) {
                out[w + k - off] = *b;
            }
        }
        w += 8;
    }
}

/// What the shared layer does to an arena.
impl Arena {
    /// Whether the record `t` names has gone, or is held by a process that
    /// has.
    fn token_gone(&self, t: u64) -> Result<bool, ArenaError> {
        let word = self.head(self.record(token_index(t))?).load();
        let s = state_of(word);
        if gen_of(s) != token_gen(t) || flags_of(s) & IN_USE == 0 {
            return Ok(true);
        }
        let h = holder_of(word);
        Ok(h != 0 && process_identity::holder_gone(h))
    }

    /// Set `flag` in the state of the record `t` names, while it is that
    /// record.
    fn set_flag(&self, t: u64, flag: u64) -> Result<(), ArenaError> {
        let head = self.head(self.record(token_index(t))?);
        let mut s = head.load_hi();
        while gen_of(s) == token_gen(t) && s & flag == 0 {
            match head.compare_exchange_hi(s, s | flag) {
                Ok(_) => break,
                Err(found) => s = found,
            }
        }
        Ok(())
    }

    /// Clear `flag` in the state of the record `t` names, while it is that
    /// record.
    fn clear_flag(&self, t: u64, flag: u64) -> Result<(), ArenaError> {
        let head = self.head(self.record(token_index(t))?);
        let mut s = head.load_hi();
        while gen_of(s) == token_gen(t) && s & flag != 0 {
            match head.compare_exchange_hi(s, s & !flag) {
                Ok(_) => break,
                Err(found) => s = found,
            }
        }
        Ok(())
    }

    /// Free record `index`, just made and counted on nothing.
    fn free_uncounted(&self, index: u32, me: u64) -> Result<(), ArenaError> {
        let head = self.head(self.record(index)?);
        let cur = head.load();
        if head.compare_exchange(cur, pack(me, state_of(cur) | FREEING)).is_ok() {
            self.free_record(index, me, false)?;
        }
        Ok(())
    }

    /// Set the root word and length of the record `t` names to its
    /// [`unset`] value.
    fn unset_shape(&self, t: u64) -> Result<(), ArenaError> {
        let rec = self.record(token_index(t))?;
        rec.root_levels.store(unset(t), Ordering::Relaxed);
        rec.len.store(unset(t), Ordering::Release);
        Ok(())
    }

    /// Drop one count on the record `t` names, freeing it when that was its
    /// last reference.
    fn release_count(&self, t: u64, me: u64) -> Result<(), ArenaError> {
        if let Some(index) = self.drop_count(t, me)? {
            self.free_record(index, me, true)?;
        }
        Ok(())
    }

    /// Wait until no record under shared record `s` is in the middle of a
    /// write, passing any whose holder has gone.
    fn wait_out_writes(&self, s: u64) -> Result<(), ArenaError> {
        fence(Ordering::SeqCst);
        for index in 1..self.records.handed_out() {
            let rec = self.record(index)?;
            let mut spins = 0u32;
            loop {
                let word = self.head(rec).load();
                if flags_of(state_of(word)) & (IN_USE | WRITING) != (IN_USE | WRITING) || rec.parent.load(Ordering::Acquire) != s {
                    break;
                }
                let h = holder_of(word);
                if h != 0 && process_identity::holder_gone(h) {
                    break;
                }
                pause(&mut spins);
            }
        }
        Ok(())
    }

    /// Finish the fork that sealed shared record `s`: once no write is in
    /// flight under it, give both children the
    /// shape `s` was left with, each word by a swap from the child's
    /// [`unset`] value so a second finisher changes nothing, let them be
    /// used, then [`repoint`](Self::repoint) every reference to a sealed
    /// shared record.
    fn finish_shared_fork(&self, s: u64) -> Result<(), ArenaError> {
        let rec = self.record(token_index(s))?;
        let children = [rec.pending[0].load(Ordering::Acquire), rec.pending[1].load(Ordering::Acquire)];
        if children.contains(&0) {
            return Ok(());
        }
        self.wait_out_writes(s)?;
        let root = rec.root_levels.load(Ordering::Acquire);
        let len = rec.len.load(Ordering::Acquire);
        for child in children {
            let crec = self.record(token_index(child))?;
            if gen_of(self.head(crec).load_hi()) != token_gen(child) {
                continue;
            }
            let root_set = crec.root_levels.compare_exchange(unset(child), root, Ordering::AcqRel, Ordering::Acquire).is_ok();
            let len_set = crec.len.compare_exchange(unset(child), len, Ordering::AcqRel, Ordering::Acquire).is_ok();
            debug_assert!(root_set || crec.root_levels.load(Ordering::Acquire) != unset(child));
            debug_assert!(len_set || crec.len.load(Ordering::Acquire) != unset(child));
            self.clear_flag(child, PENDING)?;
        }
        self.repoint()
    }

    /// Point each sealed shared record's successor, and each root slot that
    /// names a sealed shared record, past every sealed record to the first
    /// successor whose fork has finished, so no sealed record is held by
    /// another's successor count or by a slot.
    fn repoint(&self) -> Result<(), ArenaError> {
        let me = process_identity::current();
        for index in 1..self.records.handed_out() {
            let r = self.record(index)?;
            if flags_of(self.head(r).load_hi()) & (IN_USE | SHARED | SEALED) == IN_USE | SHARED | SEALED {
                self.repoint_word(&r.pending[0], me)?;
            }
        }
        for slot in 0..self.geometry.root_slots {
            self.repoint_word(self.root_slot(slot), me)?;
        }
        Ok(())
    }

    /// Move the counted reference in `word` from each sealed shared record
    /// it names to that record's successor, while the successor's fork has
    /// finished: a count on the successor first, one swap, then the count on
    /// the record left given back, or the successor's when the swap found
    /// another value.
    fn repoint_word(&self, word: &AtomicU64, me: u64) -> Result<(), ArenaError> {
        loop {
            let from = word.load(Ordering::Acquire);
            if from == 0 {
                return Ok(());
            }
            let rec = self.record(token_index(from))?;
            let st = self.head(rec).load_hi();
            if gen_of(st) != token_gen(from) || flags_of(st) & (IN_USE | SHARED | SEALED) != IN_USE | SHARED | SEALED {
                return Ok(());
            }
            let to = rec.pending[0].load(Ordering::Acquire);
            if to == 0 || !self.add_count(to)? {
                return Ok(());
            }
            if flags_of(self.head(self.record(token_index(to))?).load_hi()) & PENDING != 0 {
                return self.release_count(to, me);
            }
            let swapped = word.compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire).is_ok();
            self.release_count(if swapped { from } else { to }, me)?;
        }
    }

    /// Claim shared chunk `x` for the sharer record `me`, waiting on a live
    /// holder's one write: whether it was taken over from a holder that has
    /// gone, whose half-done write the caller then discards.
    fn claim(&self, x: u32, me: u64) -> Result<bool, ArenaError> {
        let (claim, _) = self.chunk_words(x)?;
        let mut spins = 0u32;
        loop {
            let holder = match claim.compare_exchange(0, me, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(false),
                Err(holder) => holder,
            };
            if self.token_gone(holder)? && claim.compare_exchange(holder, me, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                return Ok(true);
            }
            pause(&mut spins);
        }
    }

    fn unclaim(&self, x: u32) -> Result<(), ArenaError> {
        self.chunk_words(x)?.0.store(0, Ordering::Release);
        Ok(())
    }

    /// Write `bytes` at byte `off` of shared chunk `x`, whose claim the
    /// caller holds: into the idle buffer, a flip of the head, then into
    /// the other buffer, so a reader never copies a half-written element.
    /// A claim taken over (`resync`) or a head not in sync first copies the
    /// live buffer over the idle one.
    fn write_two(&self, x: u32, off: usize, bytes: &[u8], resync: bool) -> Result<(), ArenaError> {
        let g = self.geometry;
        let (_, head) = self.chunk_words(x)?;
        let h = head.load(Ordering::Acquire);
        let live = (h & HEAD_LIVE) as usize;
        let base = self.chunk_data(x)?;
        // SAFETY: both buffers lie inside the chunk, `buffer` bytes apart.
        let (live_buf, idle_buf) = unsafe { (base.add(live * g.buffer), base.add((live ^ 1) * g.buffer)) };
        // SAFETY: whole aligned words of the chunk's buffers, which only the
        // claim's holder writes and readers read by whole words.
        unsafe {
            if resync || h & HEAD_IN_SYNC == 0 {
                copy_words(idle_buf, live_buf, g.buffer);
            }
            put_bytes(idle_buf, off, bytes);
        }
        let flipped = (h & !(HEAD_GEN - 1)).wrapping_add(HEAD_GEN) | (live as u64 ^ HEAD_LIVE);
        head.store(flipped, Ordering::Release);
        fence(Ordering::Release);
        // SAFETY: as above.
        unsafe { put_bytes(live_buf, off, bytes) };
        head.store(flipped | HEAD_IN_SYNC, Ordering::Release);
        Ok(())
    }

    /// Whether shared record `s` may write the object of head `head` in
    /// place: one it stamped.
    fn writable_by(&self, s: u64, head: &ObjectHead) -> bool {
        head.owner.load(Ordering::Acquire) == s
    }

    /// A fresh object from `pool` stamped `s`, on no owned list yet.
    fn new_unlinked(&self, pool: &ChunkPool, name: &'static str, writer: usize, s: u64, is_node: bool) -> Result<u32, ArenaError> {
        let x = self.alloc(pool, name, writer)?;
        let head = if is_node { self.node_head(x)? } else { self.chunk_head(x)? };
        head.owner.store(s, Ordering::Release);
        Ok(x)
    }

    /// A node for shared record `s`: empty, or a copy of node `from`.
    fn shared_node(&self, writer: usize, s: u64, from: Option<u32>) -> Result<u32, ArenaError> {
        let x = self.new_unlinked(&self.nodes, POOLS[1], writer, s, true)?;
        let dst = self.children(x)?;
        match from {
            None => {
                for d in dst {
                    d.store(0, Ordering::Relaxed);
                }
            }
            Some(from) => {
                for (d, src) in dst.iter().zip(self.children(from)?) {
                    d.store(src.load(Ordering::Acquire), Ordering::Relaxed);
                }
            }
        }
        Ok(x)
    }

    /// A chunk for shared record `s`: fresh, or holding chunk `from`'s live
    /// elements, which nothing writes since `s` may not.
    fn shared_chunk_copy(&self, writer: usize, s: u64, from: Option<u32>) -> Result<u32, ArenaError> {
        let x = self.new_unlinked(&self.chunks, POOLS[2], writer, s, false)?;
        self.fresh_head(x)?;
        if let Some(from) = from {
            let bytes = self.geometry.element_size << self.geometry.chunk_shift;
            // SAFETY: two distinct chunks' element areas, each `bytes` long;
            // no shared record writes the source in place.
            unsafe { std::ptr::copy_nonoverlapping(self.live_data(from)?, self.chunk_data(x)?, bytes) };
        }
        Ok(x)
    }

    /// Give back object `x`, `level` node levels deep (0 = a chunk), that a
    /// lost swap left unpublished.
    fn discard(&self, x: u32, level: u32) -> Result<(), ArenaError> {
        let (head, pool) = if level > 0 { (self.node_head(x)?, &self.nodes) } else { (self.chunk_head(x)?, &self.chunks) };
        head.owner.store(FREED, Ordering::Release);
        pool.free_unseen(x)?;
        Ok(())
    }

    /// Put object `x`, just published in shared record `rec`'s tree, on the
    /// record's owned list for its pool.
    fn adopt(&self, rec: &RecordBody, x: u32, is_node: bool) -> Result<(), ArenaError> {
        let (head, list) = if is_node { (self.node_head(x)?, &rec.owned_nodes) } else { (self.chunk_head(x)?, &rec.owned_chunks) };
        let mut first = list.load(Ordering::Acquire);
        loop {
            head.next.store(first, Ordering::Relaxed);
            match list.compare_exchange(first, x + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(()),
                Err(found) => first = found,
            }
        }
    }

    /// Chunk `c` of shared record `s` (body `rec`), one `s` may write in
    /// place, and whether this call copied it from a chunk `s` may not
    /// write: each node and the chunk on the path that `s` may not write is
    /// copied and published by a swap, and any that is missing is made; a
    /// swap another writer won gives the copy back and walks again.
    fn shared_chunk(&self, s: u64, rec: &RecordBody, c: u64, writer: usize) -> Result<(u32, bool), ArenaError> {
        let g = self.geometry;
        let mask = (g.fanout() - 1) as u64;
        'walk: loop {
            let word = rec.root_levels.load(Ordering::Acquire);
            let (root, levels) = (word as u32, (word >> 32) as u32);
            if root == 0 || levels == 0 {
                return Err(invalid("a shared handle with no node below its length".into()));
            }
            let mut node = root - 1;
            if !self.writable_by(s, self.node_head(node)?) {
                let copy = self.shared_node(writer, s, Some(node))?;
                let to = u64::from(copy + 1) | (u64::from(levels) << 32);
                if rec.root_levels.compare_exchange(word, to, Ordering::AcqRel, Ordering::Acquire).is_err() {
                    self.discard(copy, levels)?;
                    continue 'walk;
                }
                self.adopt(rec, copy, true)?;
                node = copy;
            }
            for level in (0..levels).rev() {
                let k = ((c >> (g.fanout_shift * level)) & mask) as usize;
                let slot = &self.children(node)?[k];
                let child = slot.load(Ordering::Acquire);
                if child != 0 {
                    let head = if level == 0 { self.chunk_head(child - 1)? } else { self.node_head(child - 1)? };
                    if self.writable_by(s, head) {
                        if level == 0 {
                            return Ok((child - 1, false));
                        }
                        node = child - 1;
                        continue;
                    }
                }
                let from = (child != 0).then(|| child - 1);
                let copy = if level == 0 { self.shared_chunk_copy(writer, s, from)? } else { self.shared_node(writer, s, from)? };
                if slot.compare_exchange(child, copy + 1, Ordering::AcqRel, Ordering::Acquire).is_err() {
                    self.discard(copy, level)?;
                    continue 'walk;
                }
                self.adopt(rec, copy, level > 0)?;
                if level == 0 {
                    return Ok((copy, child != 0));
                }
                node = copy;
            }
            return Err(invalid("a shared handle with no node levels".into()));
        }
    }

    /// Make shared record `s`'s tree tall enough to hold element `i`: a
    /// first root, or a new top over the old root, published by a swap of
    /// the root word. A lost swap frees the node it made.
    fn reach(&self, s: u64, rec: &RecordBody, i: u64, writer: usize) -> Result<(), ArenaError> {
        loop {
            let word = rec.root_levels.load(Ordering::Acquire);
            let (root, levels) = (word as u32, (word >> 32) as u32);
            if root != 0 && i < self.geometry.capacity(levels) {
                return Ok(());
            }
            let level = if root == 0 { 1 } else { levels + 1 };
            let top = self.shared_node(writer, s, None)?;
            self.children(top)?[0].store(root, Ordering::Relaxed);
            let to = u64::from(top + 1) | (u64::from(level) << 32);
            if rec.root_levels.compare_exchange(word, to, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                self.adopt(rec, top, true)?;
            } else {
                self.node_head(top)?.owner.store(FREED, Ordering::Release);
                self.nodes.free_unseen(top)?;
            }
        }
    }

    /// The chunk at position `c` under root word `word`, for a reader
    /// racing writers: `None` when the walk meets no chunk or an index past
    /// its pool.
    fn chunk_checked(&self, word: u64, c: u64) -> Result<Option<u32>, ArenaError> {
        let g = self.geometry;
        let (root, levels) = (word as u32, (word >> 32) as u32);
        let (nodes, chunks) = (self.nodes.handed_out(), self.chunks.handed_out());
        if root == 0 || root > nodes {
            return Ok(None);
        }
        let mask = (g.fanout() - 1) as u64;
        let mut node = root - 1;
        for level in (0..levels).rev() {
            let k = ((c >> (g.fanout_shift * level)) & mask) as usize;
            let child = self.children(node)?[k].load(Ordering::Acquire);
            if child == 0 {
                return Ok(None);
            }
            if level == 0 {
                return Ok((child - 1 < chunks).then_some(child - 1));
            }
            if child > nodes {
                return Ok(None);
            }
            node = child - 1;
        }
        Ok(None)
    }

    /// Whether every node and chunk the tree of shared record `s` (body
    /// `rec`) reaches is one `s` stamped.
    fn owns_tree(&self, s: u64, rec: &RecordBody) -> Result<bool, ArenaError> {
        let word = rec.root_levels.load(Ordering::Acquire);
        let (root, levels) = (word as u32, (word >> 32) as u32);
        if root == 0 || levels == 0 {
            return Ok(true);
        }
        let mut stack = vec![(root - 1, levels)];
        while let Some((node, level)) = stack.pop() {
            if !self.writable_by(s, self.node_head(node)?) {
                return Ok(false);
            }
            for slot in self.children(node)? {
                let child = slot.load(Ordering::Acquire);
                if child == 0 {
                    continue;
                }
                if level > 1 {
                    stack.push((child - 1, level - 1));
                } else if !self.writable_by(s, self.chunk_head(child - 1)?) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

impl RawHandle {
    /// Whether the arena was made with [`ArenaConfig::shared`], which
    /// [`share`](Self::share) needs.
    pub fn is_shared(&self) -> bool {
        self.arena.geometry.shared
    }

    /// Turn this handle into a shared one: its record becomes the shared
    /// record, held by the counts of the handles on it, and the handle
    /// returned writes it under a record of its own. Needs an arena made
    /// with [`ArenaConfig::shared`].
    pub fn share(mut self) -> Result<RawSharedHandle, ArenaError> {
        let a = Arc::clone(&self.arena);
        if !a.geometry.shared {
            return Err(invalid("an arena made without shared chunks".into()));
        }
        let me = process_identity::current();
        let s = self.token;
        let rec = a.record(token_index(s))?;
        self.write_shape(rec);
        let index = a.alloc(&a.records, POOLS[0], self.writer)?;
        let mine = a.init_record(index, me, LIVE | PENDING, s, Shape::default())?;
        let head = a.head(rec);
        let mut cur = head.load();
        loop {
            match head.compare_exchange(cur, pack(0, (state_of(cur) | SHARED) + COUNT_ONE)) {
                Ok(_) => break,
                Err(found) => cur = found,
            }
        }
        a.clear_flag(mine, PENDING)?;
        let writer = std::mem::replace(&mut self.writer, usize::MAX);
        self.token = 0;
        Ok(RawSharedHandle { arena: a, shared: s, mine, writer, copied: self.copied })
    }
}

/// A handle several processes, and several threads, write at once: each
/// holds its own `RawSharedHandle` on one shared record, under a record of
/// its own. A write claims the chunk it writes (waiting on a live holder's
/// one write, taking over a dead one's) and goes through the chunk's idle
/// buffer; a read copies out between two reads of the chunk's head and
/// never waits. A fork of a record that owns what it reaches waits out the
/// writes in flight, then hands out a single-writer handle holding what the
/// shared one held; a fork of one that owns nothing it reaches goes beside
/// it without waiting. A handle whose copies from the record's ancestors
/// reach [`ArenaConfig::compact_percent`] of what the record reaches
/// compacts the record in place.
pub struct RawSharedHandle {
    arena: Arc<Arena>,
    /// The shared record this handle reads and writes.
    shared: u64,
    /// This handle's own record under it.
    mine: u64,
    writer: usize,
    /// Chunks this handle copied into its shared records from chunks their
    /// ancestors own since it last compacted or found no parent: what it
    /// keeps the chain of sealed records holding, across forks.
    copied: u64,
}

impl RawSharedHandle {
    /// Another handle on the same shared record, under a record of its own,
    /// for another thread.
    pub fn share_again(&mut self) -> Result<RawSharedHandle, ArenaError> {
        let s = self.current()?;
        let a = Arc::clone(&self.arena);
        let me = process_identity::current();
        let writer = a.take_writer();
        let made = a.alloc(&a.records, POOLS[0], writer).and_then(|index| {
            let mine = a.init_record(index, me, LIVE | PENDING, s, Shape::default())?;
            if !a.add_count(s)? {
                a.free_uncounted(index, me)?;
                return Err(invalid("a shared record that has gone".into()));
            }
            a.clear_flag(mine, PENDING)?;
            Ok(mine)
        });
        match made {
            Ok(mine) => Ok(RawSharedHandle { arena: a, shared: s, mine, writer, copied: 0 }),
            Err(e) => {
                a.give_writer(writer);
                Err(e)
            }
        }
    }

    /// Publish the shared handle in root slot `slot`, where another process
    /// takes a handle on it with [`RawForkArena::attach_shared`].
    pub fn publish(&mut self, slot: usize) -> Result<(), ArenaError> {
        let s = self.current()?;
        let a = Arc::clone(&self.arena);
        if slot >= a.geometry.root_slots {
            return Err(invalid(format!("root slot {slot} of {}", a.geometry.root_slots)));
        }
        if !a.add_count(s)? {
            return Err(invalid("a shared record that has gone".into()));
        }
        let old = a.root_slot(slot).swap(s, Ordering::AcqRel);
        let me = process_identity::current();
        if old != 0
            && let Some(index) = a.drop_count(old, me)?
        {
            a.free_record(index, me, true)?;
        }
        Ok(())
    }

    /// Elements the shared handle holds.
    pub fn len(&mut self) -> Result<u64, ArenaError> {
        let s = self.current()?;
        Ok(self.arena.record(token_index(s))?.len.load(Ordering::Acquire))
    }

    /// Whether the shared handle holds no element.
    pub fn is_empty(&mut self) -> Result<bool, ArenaError> {
        Ok(self.len()? == 0)
    }

    /// Copy element `i` into `out`: `Ok(false)` past the end. Never waits on
    /// a writer.
    pub fn get(&mut self, i: u64, out: &mut [u8]) -> Result<bool, ArenaError> {
        let g = self.arena.geometry;
        if out.len() != g.element_size {
            return Err(invalid(format!("{} bytes for an element of {}", out.len(), g.element_size)));
        }
        let off = (i & (g.per_chunk() - 1)) as usize * g.element_size;
        loop {
            let s = self.current()?;
            let a = &self.arena;
            let rec = a.record(token_index(s))?;
            if i >= rec.len.load(Ordering::Acquire) {
                return Ok(false);
            }
            let word = rec.root_levels.load(Ordering::Acquire);
            let Some(x) = a.chunk_checked(word, i >> g.chunk_shift)? else {
                continue;
            };
            let (_, head) = a.chunk_words(x)?;
            let h1 = head.load(Ordering::Acquire);
            // SAFETY: the buffer the head named lies inside the chunk, and
            // whole words of it are read.
            unsafe { take_bytes(a.chunk_data(x)?.add((h1 & HEAD_LIVE) as usize * g.buffer), off, out) };
            fence(Ordering::Acquire);
            let h2 = head.load(Ordering::Relaxed);
            if (h1 ^ h2) & !HEAD_IN_SYNC == 0 && a.chunk_checked(rec.root_levels.load(Ordering::Acquire), i >> g.chunk_shift)? == Some(x) {
                return Ok(true);
            }
        }
    }

    /// Write `bytes` over element `i`: `Ok(false)` past the end.
    pub fn set(&mut self, i: u64, bytes: &[u8]) -> Result<bool, ArenaError> {
        self.check_len(bytes)?;
        self.compact_when_due()?;
        let s = self.enter()?;
        let wrote = self.set_in(s, i, bytes);
        let left = self.leave();
        let wrote = wrote?;
        left?;
        Ok(wrote)
    }

    /// Append `bytes` as one element: its index.
    pub fn push(&mut self, bytes: &[u8]) -> Result<u64, ArenaError> {
        self.check_len(bytes)?;
        self.compact_when_due()?;
        loop {
            let s = self.enter()?;
            let pushed = self.push_in(s, bytes);
            let left = self.leave();
            let pushed = pushed?;
            left?;
            if let Some(i) = pushed {
                return Ok(i);
            }
        }
    }

    /// A single-writer handle holding what this shared handle held once
    /// every write in flight had finished; the shared handle goes on. A
    /// shared record that owns nothing its tree reaches forks beside itself,
    /// without sealing or waiting.
    pub fn fork(&mut self) -> Result<RawHandle, ArenaError> {
        let me = process_identity::current();
        loop {
            let s = self.current()?;
            let a = Arc::clone(&self.arena);
            let rec = a.record(token_index(s))?;
            if let Some(fork) = self.fork_beside(s, rec)? {
                return Ok(fork);
            }
            let fi = a.alloc(&a.records, POOLS[0], self.writer)?;
            let f = a.init_record(fi, me, LIVE | PENDING, s, Shape::default())?;
            a.unset_shape(f)?;
            if !self.fork_right(rec, s, f)? {
                a.free_uncounted(fi, me)?;
                continue;
            }
            let si = a.alloc(&a.records, POOLS[0], self.writer)?;
            let s1 = a.init_record(si, 0, LIVE | SHARED | PENDING, s, Shape::default())?;
            a.unset_shape(s1)?;
            // The count `s` holds on its successor while sharers may still
            // follow it there.
            a.add_count(s1)?;
            rec.pending[0].store(s1, Ordering::Release);
            let head = a.head(rec);
            let mut cur = head.load();
            loop {
                let st = state_of(cur);
                match head.compare_exchange(cur, pack(holder_of(cur), ((st & !LIVE) | RETIRED | SEALED) + 2 * COUNT_ONE)) {
                    Ok(_) => break,
                    Err(found) => cur = found,
                }
            }
            fence(Ordering::SeqCst);
            a.finish_shared_fork(s)?;
            let frec = a.record(fi)?;
            let (root, levels) = frec.load_root();
            let shape = Shape { root, levels, len: frec.len.load(Ordering::Acquire) };
            // This handle follows `s` to its successor now.
            self.current()?;
            return Ok(RawHandle { arena: Arc::clone(&a), token: f, shape, writer: a.take_writer(), copied: 0 });
        }
    }

    /// Copy into the shared record every node and chunk its ancestors own
    /// that its tree reaches below its length, swap out to empty what it
    /// reaches of theirs past its length, wait out the writes in flight,
    /// then cut the record's parent link, so ancestors nothing else holds
    /// are freed. Writers go on throughout, each swap made as a write; a fork
    /// that seals the record meanwhile ends the compaction with nothing cut.
    pub fn compact(&mut self) -> Result<(), ArenaError> {
        let s = self.current()?;
        let a = Arc::clone(&self.arena);
        let rec = a.record(token_index(s))?;
        let parent = rec.parent.load(Ordering::Acquire);
        if parent == 0 {
            self.copied = 0;
            return Ok(());
        }
        if !self.make_own(s, rec)? {
            return Ok(());
        }
        a.wait_out_writes(s)?;
        if !a.owns_tree(s, rec)? || !self.bracket(s)? {
            return Ok(());
        }
        let cut = rec.parent.compare_exchange(parent, 0, Ordering::AcqRel, Ordering::Acquire).is_ok();
        self.leave()?;
        self.copied = 0;
        if cut {
            a.release_count(parent, process_identity::current())?;
        }
        Ok(())
    }

    /// [`compact`](Self::compact) once this handle's copies from the shared
    /// record's ancestors reach [`ArenaConfig::compact_percent`] of the
    /// chunks the record reaches.
    fn compact_when_due(&mut self) -> Result<(), ArenaError> {
        let a = &self.arena;
        if self.copied == 0 {
            return Ok(());
        }
        let len = a.record(token_index(self.shared))?.len.load(Ordering::Acquire);
        let live = len.div_ceil(a.geometry.per_chunk()).max(1);
        if self.copied.saturating_mul(100) < u64::from(a.compact_percent).saturating_mul(live) {
            return Ok(());
        }
        self.compact()
    }

    /// Copy into shared record `s` (body `rec`) every node and chunk its
    /// tree reaches below its length that `s` did not stamp, and swap out
    /// to empty each one past it, each publish a swap made inside a write
    /// mark: `false` when `s` was sealed meanwhile.
    fn make_own(&mut self, s: u64, rec: &RecordBody) -> Result<bool, ArenaError> {
        let a = Arc::clone(&self.arena);
        let g = a.geometry;
        let live = rec.len.load(Ordering::Acquire).div_ceil(g.per_chunk());
        let mut stack = Vec::new();
        loop {
            let word = rec.root_levels.load(Ordering::Acquire);
            let (root, levels) = (word as u32, (word >> 32) as u32);
            if root == 0 || levels == 0 {
                return Ok(true);
            }
            if a.writable_by(s, a.node_head(root - 1)?) {
                stack.push((root - 1, levels, 0u64));
                break;
            }
            let copy = a.shared_node(self.writer, s, Some(root - 1))?;
            if !self.bracket(s)? {
                a.discard(copy, levels)?;
                return Ok(false);
            }
            let to = u64::from(copy + 1) | (u64::from(levels) << 32);
            let swapped = rec.root_levels.compare_exchange(word, to, Ordering::AcqRel, Ordering::Acquire).is_ok();
            self.leave()?;
            if swapped {
                a.adopt(rec, copy, true)?;
                stack.push((copy, levels, 0));
                break;
            }
            a.discard(copy, levels)?;
        }
        while let Some((node, level, base)) = stack.pop() {
            let span = 1u64 << (g.fanout_shift * (level - 1));
            for (k, slot) in a.children(node)?.iter().enumerate() {
                let first = base + k as u64 * span;
                loop {
                    let child = slot.load(Ordering::Acquire);
                    if child == 0 {
                        break;
                    }
                    let head = if level == 1 { a.chunk_head(child - 1)? } else { a.node_head(child - 1)? };
                    if a.writable_by(s, head) {
                        if level > 1 {
                            stack.push((child - 1, level - 1, first));
                        }
                        break;
                    }
                    let to = if first >= live {
                        0
                    } else if level == 1 {
                        a.shared_chunk_copy(self.writer, s, Some(child - 1))? + 1
                    } else {
                        a.shared_node(self.writer, s, Some(child - 1))? + 1
                    };
                    if !self.bracket(s)? {
                        if to != 0 {
                            a.discard(to - 1, level - 1)?;
                        }
                        return Ok(false);
                    }
                    let swapped = slot.compare_exchange(child, to, Ordering::AcqRel, Ordering::Acquire).is_ok();
                    self.leave()?;
                    if !swapped {
                        if to != 0 {
                            a.discard(to - 1, level - 1)?;
                        }
                        continue;
                    }
                    if to != 0 {
                        a.adopt(rec, to - 1, level > 1)?;
                        if level > 1 {
                            stack.push((to - 1, level - 1, first));
                        }
                    }
                    break;
                }
            }
        }
        Ok(true)
    }

    /// Mark this handle's record writing under shared record `s`: `false`,
    /// with the mark taken back, when `s` is sealed.
    fn bracket(&self, s: u64) -> Result<bool, ArenaError> {
        let a = &self.arena;
        a.set_flag(self.mine, WRITING)?;
        fence(Ordering::SeqCst);
        if flags_of(a.head(a.record(token_index(s))?).load_hi()) & SEALED == 0 {
            return Ok(true);
        }
        a.clear_flag(self.mine, WRITING)?;
        Ok(false)
    }

    fn check_len(&self, bytes: &[u8]) -> Result<(), ArenaError> {
        let size = self.arena.geometry.element_size;
        if bytes.len() != size {
            return Err(invalid(format!("{} bytes for an element of {size}", bytes.len())));
        }
        Ok(())
    }

    fn set_in(&mut self, s: u64, i: u64, bytes: &[u8]) -> Result<bool, ArenaError> {
        let a = &self.arena;
        let g = a.geometry;
        let rec = a.record(token_index(s))?;
        if i >= rec.len.load(Ordering::Acquire) {
            return Ok(false);
        }
        let (x, copied) = a.shared_chunk(s, rec, i >> g.chunk_shift, self.writer)?;
        self.copied += u64::from(copied);
        let took_over = a.claim(x, self.mine)?;
        let wrote = a.write_two(x, (i & (g.per_chunk() - 1)) as usize * g.element_size, bytes, took_over);
        a.unclaim(x)?;
        wrote?;
        Ok(true)
    }

    /// One attempt at a push: the index written, or `None` when another
    /// push took the index first.
    fn push_in(&mut self, s: u64, bytes: &[u8]) -> Result<Option<u64>, ArenaError> {
        let a = &self.arena;
        let g = a.geometry;
        let rec = a.record(token_index(s))?;
        let i = rec.len.load(Ordering::Acquire);
        a.reach(s, rec, i, self.writer)?;
        let (x, copied) = a.shared_chunk(s, rec, i >> g.chunk_shift, self.writer)?;
        self.copied += u64::from(copied);
        let took_over = a.claim(x, self.mine)?;
        if rec.len.load(Ordering::Acquire) != i {
            a.unclaim(x)?;
            return Ok(None);
        }
        let wrote = a.write_two(x, (i & (g.per_chunk() - 1)) as usize * g.element_size, bytes, took_over);
        if wrote.is_ok() {
            rec.len.store(i + 1, Ordering::Release);
        }
        a.unclaim(x)?;
        wrote?;
        Ok(Some(i))
    }

    /// The shared record to use now: a sealed one's fork is finished and
    /// this handle's record moves to the successor.
    fn current(&mut self) -> Result<u64, ArenaError> {
        let mut spins = 0u32;
        loop {
            let a = Arc::clone(&self.arena);
            let s = self.shared;
            let rec = a.record(token_index(s))?;
            if flags_of(a.head(rec).load_hi()) & SEALED == 0 {
                return Ok(s);
            }
            a.finish_shared_fork(s)?;
            let next = rec.pending[0].load(Ordering::Acquire);
            if next == 0 {
                return Err(invalid("a sealed shared record with no successor".into()));
            }
            if !self.move_to(next)? {
                pause(&mut spins);
            }
        }
    }

    /// Move this handle's own record under shared record `next`: `false`
    /// when `next` has gone, its sealed predecessor having been pointed past
    /// it meanwhile, so the caller reads the successor again.
    fn move_to(&mut self, next: u64) -> Result<bool, ArenaError> {
        let a = Arc::clone(&self.arena);
        let me = process_identity::current();
        let index = a.alloc(&a.records, POOLS[0], self.writer)?;
        let mine = a.init_record(index, me, LIVE | PENDING, next, Shape::default())?;
        if !a.add_count(next)? {
            a.free_uncounted(index, me)?;
            return Ok(false);
        }
        a.clear_flag(mine, PENDING)?;
        let old = std::mem::replace(&mut self.mine, mine);
        self.shared = next;
        a.release(old, me)?;
        Ok(true)
    }

    /// Mark this handle's record writing and return the shared record to
    /// write, once it is not sealed.
    fn enter(&mut self) -> Result<u64, ArenaError> {
        loop {
            let s = self.current()?;
            if self.bracket(s)? {
                return Ok(s);
            }
        }
    }

    fn leave(&self) -> Result<(), ArenaError> {
        self.arena.clear_flag(self.mine, WRITING)
    }

    /// Take the right to fork shared record `s` for record `f`: whether it
    /// was taken, or `s` was sealed meanwhile by the fork that held it.
    fn fork_right(&self, rec: &RecordBody, s: u64, f: u64) -> Result<bool, ArenaError> {
        let a = &self.arena;
        let mut spins = 0u32;
        loop {
            let other = match rec.pending[1].compare_exchange(0, f, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(true),
                Err(other) => other,
            };
            if a.token_gone(other)? && rec.pending[1].compare_exchange(other, f, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                return Ok(true);
            }
            if flags_of(a.head(a.record(token_index(s))?).load_hi()) & SEALED != 0 {
                return Ok(false);
            }
            pause(&mut spins);
        }
    }

    /// [`fork`](Self::fork) of shared record `s` (body `rec`) while it owns
    /// nothing its tree reaches: a record under `s`'s parent holding the
    /// length and root read now, which no writer of `s` changes, since a
    /// write first copies the root it may not write. The parent is counted
    /// before the root is read, so whatever the root reaches stays held.
    /// `None` when the root is `s`'s own, a shape is not given yet, or the
    /// parent has gone.
    fn fork_beside(&self, s: u64, rec: &RecordBody) -> Result<Option<RawHandle>, ArenaError> {
        let a = &self.arena;
        let me = process_identity::current();
        let parent = rec.parent.load(Ordering::Acquire);
        if parent != 0 && !a.add_count(parent)? {
            return Ok(None);
        }
        let len = rec.len.load(Ordering::Acquire);
        let word = rec.root_levels.load(Ordering::Acquire);
        let shape = Shape { root: word as u32, levels: (word >> 32) as u32, len };
        let beside =
            (len | word) & UNSET == 0 && (shape.root == 0 || (parent != 0 && !a.writable_by(s, a.node_head(shape.root - 1)?)));
        let writer = if beside { a.take_writer() } else { usize::MAX };
        let made = if beside {
            a.alloc(&a.records, POOLS[0], writer).and_then(|index| a.init_record(index, me, LIVE, parent, shape)).map(Some)
        } else {
            Ok(None)
        };
        match made {
            Ok(Some(t)) => Ok(Some(RawHandle { arena: Arc::clone(a), token: t, shape, writer, copied: 0 })),
            other => {
                a.give_writer(writer);
                if parent != 0 {
                    a.release_count(parent, me)?;
                }
                other.map(|_| None)
            }
        }
    }
}

impl Drop for RawSharedHandle {
    fn drop(&mut self) {
        if self.arena.release(self.mine, process_identity::current()).is_err() {
            self.arena.drop_failures.fetch_add(1, Ordering::Relaxed);
        }
        self.arena.give_writer(self.writer);
    }
}

/// The elements of a handle or snapshot one chunk at a time: each chunk's
/// elements as one slice, the last cut at the length.
pub struct RawChunks<'a> {
    arena: &'a Arena,
    shape: Shape,
    next: u64,
}

impl<'a> Iterator for RawChunks<'a> {
    type Item = Result<&'a [u8], ArenaError>;

    fn next(&mut self) -> Option<Self::Item> {
        let g = self.arena.geometry;
        let start = self.next << g.chunk_shift;
        if start >= self.shape.len {
            return None;
        }
        let c = self.next;
        self.next += 1;
        let n = (self.shape.len - start).min(g.per_chunk()) as usize;
        let data = match self.arena.chunk_in(self.shape, c, g.fanout_shift) {
            Ok(Some(x)) => self.arena.live_data(x),
            Ok(None) => Err(invalid(format!("no chunk at position {c}, below the length {}", self.shape.len))),
            Err(e) => Err(e),
        };
        // SAFETY: the filled part of a chunk the borrowed handle or snapshot
        // reaches, which nothing writes while the borrow lasts.
        Some(data.map(|p| unsafe { std::slice::from_raw_parts(p as *const u8, n * g.element_size) }))
    }
}

/// An arena of `T` whose handles fork in one step: a [`RawForkArena`] with
/// `T`'s size and alignment, `CHUNK` bytes of elements per chunk and
/// `FANOUT` children per table node fixed by the type.
pub struct ForkArena<T: Copy + 'static, const CHUNK: usize = 4096, const FANOUT: usize = 64> {
    raw: RawForkArena,
    _element: PhantomData<fn() -> T>,
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> ForkArena<T, CHUNK, FANOUT> {
    /// Log2 of the elements one chunk holds.
    const CHUNK_SHIFT: u32 = {
        assert!(size_of::<T>() > 0, "an element of zero bytes");
        assert!(CHUNK.is_power_of_two() && matches!(CHUNK, 256..=65_536), "CHUNK is a power of two from 256 to 65536");
        assert!(size_of::<T>() <= CHUNK, "an element larger than a chunk");
        (CHUNK / size_of::<T>()).ilog2()
    };

    /// Log2 of the children one table node holds.
    const FANOUT_SHIFT: u32 = {
        assert!(FANOUT.is_power_of_two() && matches!(FANOUT, 16..=256), "FANOUT is a power of two from 16 to 256");
        FANOUT.ilog2()
    };

    /// The configuration the type fixes (`T`'s size and alignment, `CHUNK`
    /// and `FANOUT`), with the root slots and pool ceilings
    /// [`ArenaConfig::for_element`] gives.
    pub fn config() -> ArenaConfig {
        ArenaConfig { chunk_bytes: CHUNK, fanout: FANOUT, ..ArenaConfig::for_element(size_of::<T>(), align_of::<T>()) }
    }

    /// Obtain the arena at `path`: attach to the one there with everything
    /// in it, or make it when no process has, refusing one laid out for
    /// another configuration. `config` carries the element size, alignment,
    /// chunk bytes and fanout [`config`](Self::config) gives.
    pub fn create(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::check(&config)?;
        Ok(Self { raw: RawForkArena::create(path, config)?, _element: PhantomData })
    }

    /// Attach to the arena at `path`, which must exist, refusing one laid
    /// out for another configuration.
    pub fn open(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::check(&config)?;
        Ok(Self { raw: RawForkArena::open(path, config)?, _element: PhantomData })
    }

    /// Make the arena at `path` afresh, removing whatever was there, for a
    /// caller that knows no other handle is using it.
    pub fn reset(path: impl AsRef<Path>, config: ArenaConfig) -> Result<Self, ArenaError> {
        Self::check(&config)?;
        Ok(Self { raw: RawForkArena::reset(path, config)?, _element: PhantomData })
    }

    /// Remove the arena's header file at `path` and its pools' files beside
    /// it, into a report of what was removed, missing or refused.
    pub fn unlink(path: impl AsRef<Path>) -> crate::adaptive_ring::UnlinkReport {
        RawForkArena::unlink(path)
    }

    fn check(config: &ArenaConfig) -> Result<(), ArenaError> {
        const { assert!(Self::CHUNK_SHIFT < 32 && Self::FANOUT_SHIFT < 32) };
        let fixed = Self::config();
        for (what, asked, fixed) in [
            ("element size", config.element_size, fixed.element_size),
            ("element align", config.element_align, fixed.element_align),
            ("chunk bytes", config.chunk_bytes, fixed.chunk_bytes),
            ("fanout", config.fanout, fixed.fanout),
        ] {
            if asked != fixed {
                return Err(invalid(format!("{what} {asked}; this arena's type fixes it at {fixed}")));
            }
        }
        Ok(())
    }

    /// The path the arena was made or opened at.
    pub fn path(&self) -> &Path {
        self.raw.path()
    }

    /// A new, empty handle with a record of its own.
    pub fn handle(&self) -> Result<Handle<T, CHUNK, FANOUT>, ArenaError> {
        Ok(Handle { raw: self.raw.handle()?, _element: PhantomData })
    }

    /// A reader of the snapshot published in root slot `slot`; `None` when
    /// nothing is published there.
    pub fn attach(&self, slot: usize) -> Result<Option<Frozen<T, CHUNK, FANOUT>>, ArenaError> {
        Ok(self.raw.attach(slot)?.map(|raw| Frozen { raw, _element: PhantomData }))
    }

    /// Release what dead processes held, free what nothing live reaches, and
    /// free nodes and chunks whose owner record has gone.
    pub fn sweep(&self) -> Result<SweepReport, ArenaError> {
        self.raw.sweep()
    }

    /// Records, nodes and chunks in use right now.
    pub fn in_use(&self) -> Result<(usize, usize, usize), ArenaError> {
        self.raw.in_use()
    }

    /// Releases that failed inside a `Drop` in this process.
    pub fn drop_failures(&self) -> u64 {
        self.raw.drop_failures()
    }
}

/// A writable view of a [`ForkArena`]: a [`RawHandle`] over `T`.
pub struct Handle<T: Copy + 'static, const CHUNK: usize = 4096, const FANOUT: usize = 64> {
    raw: RawHandle,
    _element: PhantomData<T>,
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> Handle<T, CHUNK, FANOUT> {
    /// Elements this handle holds.
    pub fn len(&self) -> u64 {
        self.raw.len()
    }

    /// Whether the handle holds no element.
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }

    /// Element `i`, `None` past the end.
    #[inline]
    pub fn get(&self, i: u64) -> Result<Option<&T>, ArenaError> {
        let shifts = (ForkArena::<T, CHUNK, FANOUT>::CHUNK_SHIFT, ForkArena::<T, CHUNK, FANOUT>::FANOUT_SHIFT);
        let at = self.raw.arena.element_in(self.raw.shape, i, shifts.0, shifts.1, size_of::<T>())?;
        // SAFETY: an element of this handle's, aligned for `T`, written only
        // through `&mut self`.
        Ok(at.map(|p| unsafe { &*(p as *const T) }))
    }

    /// Element `i` to write in place, copying what this handle does not own
    /// on its path first; `None` past the end.
    pub fn get_mut(&mut self, i: u64) -> Result<Option<&mut T>, ArenaError> {
        // SAFETY: an element in a chunk this handle owns alone, aligned for
        // `T`, borrowed with the handle.
        Ok(self.raw.slot_mut(i)?.map(|p| unsafe { &mut *(p as *mut T) }))
    }

    /// Write `value` over element `i`: `Ok(false)` past the end.
    pub fn set(&mut self, i: u64, value: T) -> Result<bool, ArenaError> {
        match self.get_mut(i)? {
            Some(slot) => {
                *slot = value;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Append `value`.
    pub fn push(&mut self, value: T) -> Result<(), ArenaError> {
        self.raw.push_from(&value as *const T as *const u8)
    }

    /// Remove the last element and return it, `None` when there is none.
    pub fn pop(&mut self) -> Result<Option<T>, ArenaError> {
        let Some(last) = self.raw.len().checked_sub(1) else {
            return Ok(None);
        };
        let value = self.get(last)?.copied();
        self.raw.truncate(last);
        Ok(value)
    }

    /// Keep the first `len` elements.
    pub fn truncate(&mut self, len: u64) {
        self.raw.truncate(len);
    }

    /// Split into two handles sharing everything this one holds, as
    /// [`RawHandle::fork`] does.
    pub fn fork(&mut self) -> Result<Self, ArenaError> {
        Ok(Self { raw: self.raw.fork()?, _element: PhantomData })
    }

    /// Stop writing: the handle becomes a snapshot others can read, thaw and
    /// publish.
    pub fn freeze(self) -> Result<Frozen<T, CHUNK, FANOUT>, ArenaError> {
        Ok(Frozen { raw: self.raw.freeze()?, _element: PhantomData })
    }

    /// Each chunk's elements in order, the last cut at the length.
    pub fn chunks(&self) -> Chunks<'_, T> {
        Chunks { raw: self.raw.chunks(), _element: PhantomData }
    }
}

/// A snapshot of a [`ForkArena`] no one writes: a [`RawFrozen`] over `T`.
pub struct Frozen<T: Copy + 'static, const CHUNK: usize = 4096, const FANOUT: usize = 64> {
    raw: RawFrozen,
    _element: PhantomData<T>,
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> Frozen<T, CHUNK, FANOUT> {
    /// Elements the snapshot holds.
    pub fn len(&self) -> u64 {
        self.raw.len()
    }

    /// Whether the snapshot holds no element.
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }

    /// Element `i`, `None` past the end.
    #[inline]
    pub fn get(&self, i: u64) -> Result<Option<&T>, ArenaError> {
        let shifts = (ForkArena::<T, CHUNK, FANOUT>::CHUNK_SHIFT, ForkArena::<T, CHUNK, FANOUT>::FANOUT_SHIFT);
        let at = self.raw.arena.element_in(self.raw.shape, i, shifts.0, shifts.1, size_of::<T>())?;
        // SAFETY: a retired record's element, aligned for `T`, which nothing
        // writes.
        Ok(at.map(|p| unsafe { &*(p as *const T) }))
    }

    /// Each chunk's elements in order, the last cut at the length.
    pub fn chunks(&self) -> Chunks<'_, T> {
        Chunks { raw: self.raw.chunks(), _element: PhantomData }
    }

    /// A writable handle starting from this snapshot, under a record of its
    /// own.
    pub fn thaw(&self) -> Result<Handle<T, CHUNK, FANOUT>, ArenaError> {
        Ok(Handle { raw: self.raw.thaw()?, _element: PhantomData })
    }

    /// Publish this snapshot in root slot `slot`, where any process attaches
    /// to it; the slot holds it until the next publish there.
    pub fn publish(&self, slot: usize) -> Result<(), ArenaError> {
        self.raw.publish(slot)
    }
}

/// A [`RawSharedHandle`] over `T`: one of several handles, in any
/// processes and threads, writing one shared record at once.
pub struct SharedHandle<T: Copy + 'static, const CHUNK: usize = 4096, const FANOUT: usize = 64> {
    raw: RawSharedHandle,
    _element: PhantomData<T>,
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> SharedHandle<T, CHUNK, FANOUT> {
    fn bytes(value: &T) -> &[u8] {
        // SAFETY: a live `T`, read as its `size_of::<T>()` bytes, as the
        // arena's element copies read every element.
        unsafe { std::slice::from_raw_parts(value as *const T as *const u8, size_of::<T>()) }
    }

    /// Elements the shared handle holds.
    pub fn len(&mut self) -> Result<u64, ArenaError> {
        self.raw.len()
    }

    /// Whether the shared handle holds no element.
    pub fn is_empty(&mut self) -> Result<bool, ArenaError> {
        self.raw.is_empty()
    }

    /// Element `i`, `None` past the end. Never waits on a writer.
    pub fn get(&mut self, i: u64) -> Result<Option<T>, ArenaError> {
        let mut value = std::mem::MaybeUninit::<T>::uninit();
        // SAFETY: the `size_of::<T>()` bytes of `value`, written whole by
        // the copy below before anything reads them.
        let out = unsafe { std::slice::from_raw_parts_mut(value.as_mut_ptr() as *mut u8, size_of::<T>()) };
        if !self.raw.get(i, out)? {
            return Ok(None);
        }
        // SAFETY: every byte was copied from an element some handle of this
        // arena's type wrote as a `T`.
        Ok(Some(unsafe { value.assume_init() }))
    }

    /// Write `value` over element `i`: `Ok(false)` past the end.
    pub fn set(&mut self, i: u64, value: T) -> Result<bool, ArenaError> {
        self.raw.set(i, Self::bytes(&value))
    }

    /// Append `value`: its index.
    pub fn push(&mut self, value: T) -> Result<u64, ArenaError> {
        self.raw.push(Self::bytes(&value))
    }

    /// A single-writer handle holding what this shared handle held once
    /// every write in flight had finished.
    pub fn fork(&mut self) -> Result<Handle<T, CHUNK, FANOUT>, ArenaError> {
        Ok(Handle { raw: self.raw.fork()?, _element: PhantomData })
    }

    /// Another handle on the same shared record, for another thread.
    pub fn share_again(&mut self) -> Result<Self, ArenaError> {
        Ok(Self { raw: self.raw.share_again()?, _element: PhantomData })
    }

    /// Publish the shared handle in root slot `slot`.
    pub fn publish(&mut self, slot: usize) -> Result<(), ArenaError> {
        self.raw.publish(slot)
    }
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> Handle<T, CHUNK, FANOUT> {
    /// Turn this handle into a shared one, as [`RawHandle::share`] does.
    pub fn share(self) -> Result<SharedHandle<T, CHUNK, FANOUT>, ArenaError> {
        Ok(SharedHandle { raw: self.raw.share()?, _element: PhantomData })
    }

    /// Take elements `start..end` of `from` as this handle's own, as
    /// [`RawHandle::merge`] does.
    pub fn merge(&mut self, from: &Self, start: u64, end: u64) -> Result<(), ArenaError> {
        self.raw.merge(&from.raw, start, end)
    }
}

impl<T: Copy + 'static, const CHUNK: usize, const FANOUT: usize> ForkArena<T, CHUNK, FANOUT> {
    /// A handle on the shared handle published in root slot `slot`; `None`
    /// when nothing is published there.
    pub fn attach_shared(&self, slot: usize) -> Result<Option<SharedHandle<T, CHUNK, FANOUT>>, ArenaError> {
        Ok(self.raw.attach_shared(slot)?.map(|raw| SharedHandle { raw, _element: PhantomData }))
    }
}

/// The elements of a typed handle or snapshot one chunk at a time.
pub struct Chunks<'a, T> {
    raw: RawChunks<'a>,
    _element: PhantomData<&'a [T]>,
}

impl<'a, T: Copy + 'static> Iterator for Chunks<'a, T> {
    type Item = Result<&'a [T], ArenaError>;

    fn next(&mut self) -> Option<Self::Item> {
        // SAFETY: a chunk's filled elements, aligned for `T` and a whole
        // number of them.
        self.raw
            .next()
            .map(|r| r.map(|bytes| unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const T, bytes.len() / size_of::<T>()) }))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// A folder of its own under the temporary directory, removed when the
    /// test ends; declared before the arena so it drops after it.
    struct Folder(PathBuf);

    /// Numbers this process's folders, which tests running at once take
    /// within one reading of the wall clock.
    static FOLDERS: AtomicU64 = AtomicU64::new(0);

    impl Folder {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "subetha_fork_arena_{}_{}_{}_{name}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("the wall clock is after the epoch")
                    .as_nanos(),
                FOLDERS.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).expect("make the test's folder");
            Self(dir)
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            if let Err(e) = std::fs::remove_dir_all(&self.0) {
                eprintln!("could not remove {}: {e}", self.0.display());
            }
        }
    }

    fn arena(name: &str, chunk_bytes: usize, fanout: usize) -> (Folder, RawForkArena) {
        let folder = Folder::new(name);
        let config = ArenaConfig { chunk_bytes, fanout, ..ArenaConfig::for_element(8, 8) };
        let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
        (folder, arena)
    }

    fn word(n: u64) -> [u8; 8] {
        n.to_le_bytes()
    }

    fn read(bytes: Option<&[u8]>) -> u64 {
        u64::from_le_bytes(bytes.expect("an element").try_into().expect("eight bytes"))
    }

    /// This process's pid with another start stamp: a process that held the
    /// pid before this one, so gone.
    fn dead_holder() -> u64 {
        let stamp = process_identity::holder_stamp(process_identity::current());
        process_identity::holder(std::process::id(), stamp.wrapping_add(1).max(1))
    }

    #[test]
    fn pushes_read_back_across_chunks_and_levels() {
        // 256-byte chunks hold 32 words and nodes have 16 children, so 2,000
        // words take two node levels.
        let (_folder, arena) = arena("levels", 256, 16);
        let mut h = arena.handle().expect("a handle");
        for n in 0..2_000u64 {
            h.push(&word(n)).expect("a push");
        }
        assert_eq!(h.len(), 2_000);
        for n in 0..2_000u64 {
            assert_eq!(read(h.get(n).expect("a read")), n);
        }
        assert!(h.get(2_000).expect("a read past the end").is_none());
    }

    #[test]
    fn a_fork_shares_until_either_writes_and_then_neither_sees_the_other() {
        let (_folder, arena) = arena("fork", 256, 16);
        let mut a = arena.handle().expect("a handle");
        for n in 0..500u64 {
            a.push(&word(n)).expect("a push");
        }
        let (_, nodes_before, chunks_before) = arena.in_use().expect("counts");
        let mut b = a.fork().expect("a fork");
        assert_eq!(arena.in_use().expect("counts").1, nodes_before, "a fork copies no node");
        assert!(a.set(7, &word(70)).expect("a write"));
        assert!(b.set(9, &word(90)).expect("a write"));
        assert_eq!(read(a.get(7).expect("a read")), 70);
        assert_eq!(read(a.get(9).expect("a read")), 9, "the other handle's write is not seen");
        assert_eq!(read(b.get(7).expect("a read")), 7, "the other handle's write is not seen");
        assert_eq!(read(b.get(9).expect("a read")), 90);
        let (_, _, chunks_after) = arena.in_use().expect("counts");
        assert_eq!(chunks_after, chunks_before + 2, "each first write copies one chunk");
        b.push(&word(500)).expect("a push");
        assert_eq!((a.len(), b.len()), (500, 501));
    }

    #[test]
    fn dropping_every_handle_gives_every_slot_back() {
        let (_folder, arena) = arena("drop", 256, 16);
        {
            let mut a = arena.handle().expect("a handle");
            for n in 0..1_000u64 {
                a.push(&word(n)).expect("a push");
            }
            let mut b = a.fork().expect("a fork");
            let mut c = b.fork().expect("a fork");
            assert!(a.set(1, &word(1)).expect("a write"));
            assert!(b.set(500, &word(5)).expect("a write"));
            c.push(&word(1_000)).expect("a push");
        }
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0), "every record, node and chunk went back");
        assert_eq!(arena.drop_failures(), 0);
    }

    #[test]
    fn a_published_snapshot_outlives_its_publisher_and_frees_when_replaced() {
        let (_folder, arena) = arena("publish", 256, 16);
        {
            let mut h = arena.handle().expect("a handle");
            for n in 0..100u64 {
                h.push(&word(n)).expect("a push");
            }
            h.freeze().expect("a freeze").publish(0).expect("a publish");
        }
        let reader = arena.attach(0).expect("an attach").expect("a snapshot");
        assert_eq!(reader.len(), 100);
        assert_eq!(read(reader.get(42).expect("a read")), 42);
        let mut writer = reader.thaw().expect("a thaw");
        assert!(writer.set(42, &word(4_200)).expect("a write"));
        assert_eq!(read(reader.get(42).expect("a read")), 42, "the snapshot is not written");
        writer.freeze().expect("a freeze").publish(0).expect("a second publish");
        drop(reader);
        let latest = arena.attach(0).expect("an attach").expect("a snapshot");
        assert_eq!(read(latest.get(42).expect("a read")), 4_200);
        drop(latest);
        assert!(arena.attach(1).expect("an attach").is_none(), "nothing is published in slot 1");
    }

    #[test]
    fn a_dead_holders_records_are_swept_and_their_objects_freed() {
        let (_folder, arena) = arena("dead", 256, 16);
        let mut h = arena.handle().expect("a handle");
        for n in 0..300u64 {
            h.push(&word(n)).expect("a push");
        }
        let a = Arc::clone(&arena.inner);
        let head = a.head(a.record(token_index(h.token)).expect("its record"));
        let cur = head.load();
        assert!(head.compare_exchange(cur, pack(dead_holder(), state_of(cur))).is_ok());
        h.token = 0;
        drop(h);
        let report = arena.sweep().expect("a sweep");
        assert_eq!(report.dead_holders, 1);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
    }

    #[test]
    fn a_count_lost_between_two_steps_is_recovered_by_reachability() {
        let (_folder, arena) = arena("lost", 256, 16);
        let mut h = arena.handle().expect("a handle");
        h.push(&word(1)).expect("a push");
        let frozen = h.freeze().expect("a freeze");
        // A thaw that raised the snapshot's count and died before its own
        // record was linked: the count is one too high and names no one.
        assert!(arena.inner.add_count(frozen.token).expect("a count"));
        drop(frozen);
        assert_eq!(arena.in_use().expect("counts").0, 1, "the lost count holds the record");
        let report = arena.sweep().expect("a sweep");
        assert_eq!(report.unreachable, 1);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
    }

    fn small(element: usize) -> ArenaConfig {
        ArenaConfig { chunk_bytes: 256, fanout: 16, ..ArenaConfig::for_element(element, element.min(8)) }
    }

    /// Run only as the child of `what_a_killed_process_held_is_swept`: opens
    /// the arena at SUBETHA_FORK_ARENA_CHILD, holds a handle, a published
    /// snapshot, an attached reader and a thawed handle, says READY, and
    /// sleeps until it is killed.
    #[test]
    #[ignore = "run only as the child of what_a_killed_process_held_is_swept"]
    fn child_holds_arena_records_until_killed() {
        let path = match std::env::var("SUBETHA_FORK_ARENA_CHILD") {
            Ok(path) => PathBuf::from(path),
            Err(std::env::VarError::NotPresent) => return,
            Err(e) => panic!("SUBETHA_FORK_ARENA_CHILD: {e}"),
        };
        let arena = RawForkArena::open(&path, small(8)).expect("open");
        let mut h = arena.handle().expect("a handle");
        for n in 0..200u64 {
            h.push(&word(n)).expect("a push");
        }
        let mut forked = h.fork().expect("a fork");
        assert!(forked.set(3, &word(30)).expect("a write"));
        let frozen = forked.freeze().expect("a freeze");
        frozen.publish(1).expect("a publish");
        let reader = arena.attach(1).expect("an attach").expect("a snapshot");
        let mut thawed = reader.thaw().expect("a thaw");
        thawed.push(&word(999)).expect("a push");
        println!("READY");
        std::io::Write::flush(&mut std::io::stdout()).expect("flush");
        std::thread::sleep(std::time::Duration::from_secs(120));
        assert!(h.len() + thawed.len() + frozen.len() + reader.len() > 0);
    }

    /// A process killed holding a handle, a snapshot, a reader and a thawed
    /// handle leaves nothing behind but the snapshot it published and the
    /// record that snapshot descends from.
    #[test]
    fn what_a_killed_process_held_is_swept() {
        let folder = Folder::new("killed");
        let path = folder.0.join("arena");
        let arena = RawForkArena::create(&path, small(8)).expect("create");
        let exe = std::env::current_exe().expect("the test binary");
        let mut child = std::process::Command::new(exe)
            .args(["--exact", "fork_arena::tests::child_holds_arena_records_until_killed", "--ignored", "--nocapture"])
            .env("SUBETHA_FORK_ARENA_CHILD", &path)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("a child");
        let stdout = child.stdout.take().expect("its output");
        let mut lines = std::io::BufRead::lines(std::io::BufReader::new(stdout));
        loop {
            match lines.next() {
                Some(Ok(line)) if line.trim() == "READY" => break,
                Some(Ok(_)) => {}
                Some(Err(e)) => panic!("reading the child: {e}"),
                None => panic!("the child ended before it was ready"),
            }
        }
        // The fork retired the handle's record, so the child holds five
        // records, and the record the snapshot forked from keeps its node and
        // seven chunks.
        assert_eq!(arena.in_use().expect("counts").0, 5, "the child's records");
        child.kill().expect("kill the child");
        child.wait().expect("reap the child");
        let report = arena.sweep().expect("a sweep");
        assert_eq!(report.dead_holders, 4, "{report:?}");
        assert_eq!(arena.in_use().expect("counts"), (2, 2, 8));
        let reader = arena.attach(1).expect("an attach").expect("the published snapshot");
        assert_eq!(read(reader.get(3).expect("a read")), 30);
        assert_eq!(read(reader.get(4).expect("a read")), 4);
    }

    /// `create` makes the arena or attaches with everything in it, `open`
    /// needs it there, and `reset` starts it empty.
    #[test]
    fn create_attaches_open_needs_the_arena_and_reset_empties_it() {
        let folder = Folder::new("obtain");
        let path = folder.0.join("arena");
        match RawForkArena::open(&path, small(8)) {
            Err(ArenaError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => panic!("an open of nothing reported {e:?}"),
            Ok(_) => panic!("an open of nothing made an arena"),
        }
        let first = RawForkArena::create(&path, small(8)).expect("the create that makes it");
        let mut h = first.handle().expect("a handle");
        h.push(&word(7)).expect("a push");
        h.freeze().expect("a freeze").publish(0).expect("a publish");
        let second = RawForkArena::create(&path, small(8)).expect("the create that attaches");
        let reader = second.attach(0).expect("an attach").expect("what the first published");
        assert_eq!(read(reader.get(0).expect("a read")), 7);
        drop(reader);
        drop(second);
        drop(first);
        let fresh = RawForkArena::reset(&path, small(8)).expect("the reset");
        assert!(fresh.attach(0).expect("an attach").is_none(), "the reset kept a root slot");
        assert_eq!(fresh.in_use().expect("counts"), (0, 0, 0), "the reset kept what the pools held");
        drop(fresh);
        let report = RawForkArena::unlink(&path);
        assert_eq!((report.failed, report.missing), (0, 0), "{report:?}");
        assert!(report.removed >= 4, "the header and a file of each pool: {report:?}");
        let left = std::fs::read_dir(&folder.0).expect("the folder").count();
        assert_eq!(left, 0, "the unlink left files behind");
    }

    /// Two arenas opened on one path from two handles share records: a
    /// snapshot published through one is read and thawed through the other.
    #[test]
    fn a_second_open_of_the_path_reads_what_the_first_published() {
        let folder = Folder::new("second");
        let path = folder.0.join("arena");
        let first = RawForkArena::create(&path, small(8)).expect("create");
        let second = RawForkArena::open(&path, small(8)).expect("open");
        let mut h = first.handle().expect("a handle");
        for n in 0..50u64 {
            h.push(&word(n)).expect("a push");
        }
        h.freeze().expect("a freeze").publish(0).expect("a publish");
        let reader = second.attach(0).expect("an attach").expect("a snapshot");
        assert_eq!(read(reader.get(49).expect("a read")), 49);
        assert!(matches!(RawForkArena::open(&path, small(16)), Err(ArenaError::LayoutMismatch(_))));
    }

    fn arena_with(name: &str) -> (Folder, RawForkArena) {
        let folder = Folder::new(name);
        let arena = RawForkArena::create(folder.0.join("arena"), small(8)).expect("create");
        (folder, arena)
    }

    /// Forked, published, attached and thawed handles read what each wrote
    /// and nothing another wrote, and once they are dropped and the
    /// published slot replaced, only the replacement is left.
    #[test]
    fn handles_stay_apart_and_everything_is_freed() {
        let (_folder, arena) = arena_with("apart");
        {
            let mut a = arena.handle().expect("a handle");
            for n in 0..1_000u64 {
                a.push(&word(n)).expect("a push");
            }
            let mut b = a.fork().expect("a fork");
            let mut c = b.fork().expect("a fork");
            assert!(a.set(1, &word(10)).expect("a write"));
            assert!(b.set(500, &word(50)).expect("a write"));
            c.push(&word(1_000)).expect("a push");
            assert_eq!(read(a.get(1).expect("a read")), 10);
            assert_eq!(read(b.get(1).expect("a read")), 1);
            assert_eq!(read(c.get(500).expect("a read")), 500);
            assert_eq!(read(c.get(1_000).expect("a read")), 1_000);
            c.freeze().expect("a freeze").publish(0).expect("a publish");
            let reader = arena.attach(0).expect("an attach").expect("a snapshot");
            let mut thawed = reader.thaw().expect("a thaw");
            assert!(thawed.set(2, &word(20)).expect("a write"));
            assert_eq!(read(reader.get(2).expect("a read")), 2);
            assert_eq!(read(thawed.get(2).expect("a read")), 20);
        }
        let mut empty = arena.handle().expect("a handle");
        empty.push(&word(0)).expect("a push");
        empty.freeze().expect("a freeze").publish(0).expect("a publish replacing the snapshot");
        assert_eq!(arena.in_use().expect("counts"), (1, 1, 1), "only the replacement is left");
        assert_eq!(arena.drop_failures(), 0);
    }

    /// A long-lived handle of two chunks that forks, drops the fork and
    /// writes, a hundred times. With compaction off each fork's retired
    /// record keeps the chunk it copied until the handle goes; at the default
    /// the handle compacts once its copies reach the chunks it reaches.
    #[test]
    fn compaction_keeps_fork_churn_bounded() {
        let mut kept = Vec::new();
        for compact_percent in [u32::MAX, 100] {
            let folder = Folder::new("churn");
            let config = ArenaConfig { compact_percent, ..small(8) };
            let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
            let mut h = arena.handle().expect("a handle");
            for v in 0..64u64 {
                h.push(&word(v)).expect("a push");
            }
            for round in 0..100u64 {
                let fork = h.fork().expect("a fork");
                drop(fork);
                assert!(h.set(0, &word(round)).expect("a write"));
            }
            assert_eq!(read(h.get(0).expect("a read")), 99);
            assert_eq!(read(h.get(63).expect("a read")), 63);
            kept.push(arena.in_use().expect("counts"));
            drop(h);
            assert_eq!(arena.in_use().expect("counts"), (0, 0, 0), "at {compact_percent}: everything goes with the handle");
        }
        let (records, _, chunks) = kept[0];
        assert!(records >= 100 && chunks >= 100, "without compaction a record and a chunk stay per fork: {kept:?}");
        let (records, _, chunks) = kept[1];
        assert!(records <= 3 && chunks <= 4, "compaction keeps at most as many copies as live chunks: {kept:?}");
    }

    type Small<T> = ForkArena<T, 256, 16>;

    #[test]
    fn a_typed_arena_reads_writes_forks_and_walks_its_chunks() {
        let folder = Folder::new("typed");
        let arena = Small::<[u32; 3]>::create(folder.0.join("arena"), Small::<[u32; 3]>::config()).expect("create");
        // 256 bytes hold 21 twelve-byte elements, so a chunk takes 16.
        let mut h = arena.handle().expect("a handle");
        for n in 0..1_000u32 {
            h.push([n, n * 2, n * 3]).expect("a push");
        }
        assert_eq!(h.get(999).expect("a read"), Some(&[999, 1_998, 2_997]));
        assert_eq!(h.get(1_000).expect("a read past the end"), None);
        let mut f = h.fork().expect("a fork");
        assert!(f.set(5, [0, 0, 0]).expect("a write"));
        *h.get_mut(6).expect("a write").expect("an element") = [6, 6, 6];
        assert_eq!(h.get(5).expect("a read"), Some(&[5, 10, 15]));
        assert_eq!(f.get(6).expect("a read"), Some(&[6, 12, 18]));
        assert_eq!(h.pop().expect("a pop"), Some([999, 1_998, 2_997]));
        let chunks: Vec<&[[u32; 3]]> = h.chunks().collect::<Result<_, _>>().expect("every chunk");
        assert_eq!(chunks.len(), 63, "999 elements in chunks of 16");
        assert!(chunks[..62].iter().all(|c| c.len() == 16) && chunks[62].len() == 7);
        let want: Vec<[u32; 3]> = (0..999u32).map(|n| if n == 6 { [6, 6, 6] } else { [n, n * 2, n * 3] }).collect();
        assert_eq!(chunks.concat(), want);
        h.merge(&f, 4, 6).expect("a typed merge");
        assert_eq!(h.get(5).expect("a read"), Some(&[0, 0, 0]), "the merge took f's element 5");
        assert_eq!(h.get(6).expect("a read"), Some(&[6, 6, 6]), "element 6 stayed h's");
        let frozen = f.freeze().expect("a freeze");
        assert_eq!(frozen.chunks().map(|c| c.expect("a chunk").len()).sum::<usize>(), 1_000);
        drop(h);
        drop(frozen);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
        let folder = Folder::new("typed_mismatch");
        let refused = Small::<u64>::create(folder.0.join("arena"), ForkArena::<u64>::config());
        assert!(matches!(refused, Err(ArenaError::Io(ref e)) if e.kind() == io::ErrorKind::InvalidInput));
    }

    /// A measurement for the bench tables, not a check: what a long-lived
    /// handle of 1,048,576 elements keeps after rounds of fork, drop the
    /// fork and write one element at a random index, for a single-writer
    /// handle and for a shared one.
    #[test]
    #[ignore = "a measurement for the bench tables: run with --ignored --nocapture"]
    fn retained_memory_under_fork_churn() {
        const N: u64 = 1 << 20;
        for shared in [false, true] {
            let folder = Folder::new("retained");
            let config = ArenaConfig { shared, ..ForkArena::<u64>::config() };
            let arena = ForkArena::<u64>::create(folder.0.join("arena"), config).expect("create");
            let mut h = arena.handle().expect("a handle");
            for v in 0..N {
                h.push(v).expect("a push");
            }
            if shared {
                let mut s = h.share().expect("a share");
                churn(&arena, "shared", N, |i, v| {
                    drop(s.fork().expect("a fork"));
                    assert!(s.set(i, v).expect("a write"));
                });
            } else {
                churn(&arena, "single writer", N, |i, v| {
                    drop(h.fork().expect("a fork"));
                    assert!(h.set(i, v).expect("a write"));
                });
            }
        }
    }

    /// Runs `round` with a random index below `n` and the round's number,
    /// 1,000,000 times, printing what `arena` holds at 0 rounds and at each
    /// power of ten under `label`.
    fn churn(arena: &ForkArena<u64>, label: &str, n: u64, mut round: impl FnMut(u64, u64)) {
        let (records, nodes, chunks) = arena.in_use().expect("counts");
        println!("RETAINED {label} rounds 0 records {records} nodes {nodes} chunks {chunks}");
        let mut x = 7u64;
        let mut done = 0u64;
        for target in [10u64, 100, 1_000, 10_000, 100_000, 1_000_000] {
            while done < target {
                x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = x;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                round((z ^ (z >> 31)) % n, done);
                done += 1;
            }
            let (records, nodes, chunks) = arena.in_use().expect("counts");
            println!("RETAINED {label} rounds {done} records {records} nodes {nodes} chunks {chunks}");
        }
    }

    /// A shared arena of 16-byte elements, each a word beside its
    /// complement so a torn read shows, 16 to a 256-byte chunk.
    fn shared_arena(name: &str) -> (Folder, RawForkArena) {
        let folder = Folder::new(name);
        let config = ArenaConfig { shared: true, ..small(16) };
        let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
        (folder, arena)
    }

    fn pair(v: u64) -> [u8; 16] {
        let mut out = [0u8; 16];
        out[..8].copy_from_slice(&v.to_le_bytes());
        out[8..].copy_from_slice(&(!v).to_le_bytes());
        out
    }

    /// The word a pair holds, after checking its complement.
    fn unpair(bytes: &[u8]) -> u64 {
        let v = u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"));
        let w = u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes"));
        assert_eq!(w, !v, "a torn element: {v:#x} beside {w:#x}");
        v
    }

    /// A shared handle of `n` pairs 0..n, made from a single-writer handle.
    fn shared_of(arena: &RawForkArena, n: u64) -> RawSharedHandle {
        let mut h = arena.handle().expect("a handle");
        for v in 0..n {
            h.push(&pair(v)).expect("a push");
        }
        h.share().expect("a share")
    }

    /// Threads with their own handles on one shared record write disjoint
    /// and overlapping elements while others read: no read is ever torn,
    /// each element ends as some write left it, and once every handle is
    /// dropped the arena is empty.
    #[test]
    fn shared_handles_on_threads_never_read_a_torn_element() {
        let (_folder, arena) = shared_arena("torn");
        let mut first = shared_of(&arena, 256);
        let handles: Vec<RawSharedHandle> = (0..4).map(|_| first.share_again().expect("another handle")).collect();
        std::thread::scope(|scope| {
            for (t, mut h) in handles.into_iter().enumerate() {
                scope.spawn(move || {
                    let mut out = [0u8; 16];
                    let mut x = t as u64 + 1;
                    for n in 0..4_000u64 {
                        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                        let i = (x >> 33) % 256;
                        if t % 2 == 0 {
                            assert!(h.set(i, &pair(((t as u64) << 32) | n)).expect("a write"));
                        } else {
                            assert!(h.get(i, &mut out).expect("a read"));
                            unpair(&out);
                        }
                    }
                });
            }
        });
        let mut out = [0u8; 16];
        for i in 0..256 {
            assert!(first.get(i, &mut out).expect("a read"));
            unpair(&out);
        }
        assert_eq!(first.len().expect("a length"), 256);
        drop(first);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
        assert_eq!(arena.drop_failures(), 0);
    }

    /// Pushes from four threads land once each, in a length that counts
    /// them all.
    #[test]
    fn concurrent_shared_pushes_land_once_each() {
        let (_folder, arena) = shared_arena("pushes");
        let mut first = shared_of(&arena, 0);
        let handles: Vec<RawSharedHandle> = (0..4).map(|_| first.share_again().expect("another handle")).collect();
        std::thread::scope(|scope| {
            for (t, mut h) in handles.into_iter().enumerate() {
                scope.spawn(move || {
                    for n in 0..500u64 {
                        h.push(&pair(((t as u64) << 32) | n)).expect("a push");
                    }
                });
            }
        });
        assert_eq!(first.len().expect("a length"), 2_000);
        let mut seen = HashSet::new();
        let mut out = [0u8; 16];
        for i in 0..2_000 {
            assert!(first.get(i, &mut out).expect("a read"));
            assert!(seen.insert(unpair(&out)), "a value landed twice");
        }
        for t in 0..4u64 {
            for n in 0..500u64 {
                assert!(seen.contains(&((t << 32) | n)), "push {t}/{n} is missing");
            }
        }
    }

    /// A fork taken while writers go on holds still afterwards: two reads
    /// of it, with writes to the shared handle between, agree, and every
    /// element in it is whole.
    #[test]
    fn a_fork_of_a_shared_handle_holds_still_while_writers_go_on() {
        let (_folder, arena) = shared_arena("fork");
        let mut first = shared_of(&arena, 256);
        let writers: Vec<RawSharedHandle> = (0..2).map(|_| first.share_again().expect("another handle")).collect();
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for (t, mut h) in writers.into_iter().enumerate() {
                let stop = &stop;
                scope.spawn(move || {
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        n += 1;
                        assert!(h.set((n * 7 + t as u64) % 256, &pair((t as u64 + 1) << 40 | n)).expect("a write"));
                    }
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
            let fork = first.fork().expect("a fork");
            let before: Vec<u64> = (0..256).map(|i| unpair(fork.get(i).expect("a read").expect("an element"))).collect();
            std::thread::sleep(std::time::Duration::from_millis(20));
            let after: Vec<u64> = (0..256).map(|i| unpair(fork.get(i).expect("a read").expect("an element"))).collect();
            stop.store(true, Ordering::Relaxed);
            assert_eq!(before, after, "the fork changed after it was taken");
            drop(fork);
        });
        let mut out = [0u8; 16];
        assert!(first.set(3, &pair(3_000)).expect("a write after the fork"));
        assert!(first.get(3, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 3_000);
        drop(first);
        assert_eq!(arena.sweep().expect("a sweep").dead_holders, 0);
        assert_eq!(arena.in_use().expect("counts").0, 0, "every record went");
    }

    /// A claim whose holder died between its idle write and its flip: a
    /// reader still sees the old element, and the next writer takes the
    /// claim over, discards the half write, and leaves the chunk's other
    /// elements as they were.
    #[test]
    fn a_dead_claimant_is_taken_over_and_its_half_write_dropped() {
        let (_folder, arena) = shared_arena("claimant");
        let mut s = shared_of(&arena, 32);
        let a = Arc::clone(&arena.inner);
        let rec = a.record(token_index(s.shared)).expect("the shared record");
        let x = a.shared_chunk(s.shared, rec, 0, usize::MAX).expect("chunk 0").0;
        let dead = {
            let index = a.alloc(&a.records, POOLS[0], usize::MAX).expect("a record");
            a.init_record(index, dead_holder(), LIVE, 0, Shape::default()).expect("a dead writer's record")
        };
        assert!(!a.claim(x, dead).expect("the dead writer's claim"));
        let (_, head) = a.chunk_words(x).expect("its words");
        let idle = ((head.load(Ordering::Acquire) & HEAD_LIVE) ^ 1) as usize;
        // SAFETY: the idle buffer of a chunk whose claim is held, written a
        // word at a time.
        unsafe { put_bytes(a.chunk_data(x).expect("its data").add(idle * a.geometry.buffer), 0, &[0xEE; 64]) };
        let mut out = [0u8; 16];
        assert!(s.get(1, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 1, "the half write is not seen");
        assert!(s.set(0, &pair(900)).expect("a write taking the claim over"));
        for (i, want) in [(0u64, 900u64), (1, 1), (2, 2), (3, 3), (15, 15)] {
            assert!(s.get(i, &mut out).expect("a read"));
            assert_eq!(unpair(&out), want, "element {i}");
        }
        assert!(s.set(2, &pair(902)).expect("a second write"));
        assert!(s.get(1, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 1, "the second write's resync kept element 1");
    }

    /// Run only as the child of
    /// `a_killed_sharer_is_swept_and_its_claims_taken_over`: takes a handle
    /// on the shared handle published in slot 0 of the arena at
    /// SUBETHA_FORK_ARENA_SHARED_CHILD, says READY, and writes until it is
    /// killed.
    #[test]
    #[ignore = "run only as the child of a_killed_sharer_is_swept_and_its_claims_taken_over"]
    fn child_writes_a_shared_handle_until_killed() {
        let path = match std::env::var("SUBETHA_FORK_ARENA_SHARED_CHILD") {
            Ok(path) => PathBuf::from(path),
            Err(std::env::VarError::NotPresent) => return,
            Err(e) => panic!("SUBETHA_FORK_ARENA_SHARED_CHILD: {e}"),
        };
        let arena = RawForkArena::open(&path, ArenaConfig { shared: true, ..small(16) }).expect("open");
        let mut s = arena.attach_shared(0).expect("an attach").expect("a shared handle");
        println!("READY");
        std::io::Write::flush(&mut std::io::stdout()).expect("flush");
        let mut n = 0u64;
        loop {
            n += 1;
            assert!(s.set(n % 64, &pair((1 << 48) | n)).expect("a write"));
        }
    }

    /// A process killed while writing a shared handle: the sweep releases
    /// its record, a claim it held is taken over by the next writer, and
    /// every element reads whole.
    #[test]
    fn a_killed_sharer_is_swept_and_its_claims_taken_over() {
        let folder = Folder::new("killed-sharer");
        let path = folder.0.join("arena");
        let arena = RawForkArena::create(&path, ArenaConfig { shared: true, ..small(16) }).expect("create");
        let mut s = shared_of(&arena, 64);
        s.publish(0).expect("a publish");
        let exe = std::env::current_exe().expect("the test binary");
        let mut child = std::process::Command::new(exe)
            .args(["--exact", "fork_arena::tests::child_writes_a_shared_handle_until_killed", "--ignored", "--nocapture"])
            .env("SUBETHA_FORK_ARENA_SHARED_CHILD", &path)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("a child");
        let stdout = child.stdout.take().expect("its output");
        let mut lines = std::io::BufRead::lines(std::io::BufReader::new(stdout));
        loop {
            match lines.next() {
                Some(Ok(line)) if line.trim() == "READY" => break,
                Some(Ok(_)) => {}
                Some(Err(e)) => panic!("reading the child: {e}"),
                None => panic!("the child ended before it was ready"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        child.kill().expect("kill the child");
        child.wait().expect("reap the child");
        let report = arena.sweep().expect("a sweep");
        assert_eq!(report.dead_holders, 1, "{report:?}");
        let mut out = [0u8; 16];
        for i in 0..64 {
            assert!(s.set(i, &pair(5_000 + i)).expect("a write"));
        }
        for i in 0..64 {
            assert!(s.get(i, &mut out).expect("a read"));
            assert_eq!(unpair(&out), 5_000 + i, "element {i}");
        }
        drop(s);
        assert_eq!(arena.in_use().expect("counts").0, 1, "only the published shared record");
    }

    /// The typed shared handle: threads push and set `[u64; 2]` pairs, a
    /// fork reads back what was there, and a second process's arena
    /// attaches to the published handle.
    #[test]
    fn a_typed_shared_handle_pushes_sets_forks_and_attaches() {
        let folder = Folder::new("typed-shared");
        let config = ArenaConfig { shared: true, ..Small::<[u64; 2]>::config() };
        let arena = Small::<[u64; 2]>::create(folder.0.join("arena"), config).expect("create");
        let mut s = arena.handle().expect("a handle").share().expect("a share");
        let others: Vec<_> = (0..3).map(|_| s.share_again().expect("another handle")).collect();
        std::thread::scope(|scope| {
            for (t, mut h) in others.into_iter().enumerate() {
                scope.spawn(move || {
                    for n in 0..300u64 {
                        let v = ((t as u64) << 32) | n;
                        h.push([v, !v]).expect("a push");
                    }
                });
            }
        });
        assert_eq!(s.len().expect("a length"), 900);
        assert!(s.set(5, [7, !7]).expect("a write"));
        let fork = s.fork().expect("a fork");
        assert!(s.set(5, [8, !8]).expect("a write after the fork"));
        assert_eq!(fork.get(5).expect("a read"), Some(&[7, !7]));
        assert_eq!(s.get(5).expect("a read"), Some([8, !8]));
        for i in 0..900 {
            let [v, w] = s.get(i).expect("a read").expect("an element");
            assert_eq!(w, !v, "element {i}");
        }
        s.publish(1).expect("a publish");
        let second = Small::<[u64; 2]>::open(folder.0.join("arena"), config).expect("a second open");
        let mut other = second.attach_shared(1).expect("an attach").expect("the shared handle");
        assert_eq!(other.get(5).expect("a read"), Some([8, !8]));
        assert!(second.attach(1).is_err(), "attach refuses a shared handle");
    }

    /// Two forks write disjoint halves; a merge takes the other's half,
    /// whole chunks and partial ends alike, and leaves the two independent.
    #[test]
    fn a_merge_takes_the_other_handles_range_and_nothing_else() {
        let (_folder, arena) = arena_with("merge");
        {
            let mut a = arena.handle().expect("a handle");
            for v in 0..200u64 {
                a.push(&word(v)).expect("a push");
            }
            let mut b = a.fork().expect("a fork");
            for i in 0..100u64 {
                assert!(a.set(i, &word(1_000 + i)).expect("a write"));
            }
            for i in 100..200u64 {
                assert!(b.set(i, &word(2_000 + i)).expect("a write"));
            }
            a.merge(&b, 100, 200).expect("a merge");
            for i in 0..200u64 {
                let want = if i < 100 { 1_000 + i } else { 2_000 + i };
                assert_eq!(read(a.get(i).expect("a read")), want, "element {i}");
            }
            assert_eq!(read(b.get(5).expect("a read")), 5, "the merge wrote nothing of b's");
            assert!(b.set(150, &word(7)).expect("a write"));
            assert_eq!(read(a.get(150).expect("a read")), 2_150, "the handles are apart again");
            assert!(a.merge(&b, 190, 201).is_err(), "a range past the length is refused");
        }
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
    }

    /// A fork whose forker died after sealing is finished by the next sharer
    /// to use the handle, which then writes the successor.
    #[test]
    fn a_fork_a_dead_forker_sealed_is_finished_by_the_next_sharer() {
        let (_folder, arena) = shared_arena("forker");
        let mut s = shared_of(&arena, 8);
        let a = Arc::clone(&arena.inner);
        let old = s.shared;
        let rec = a.record(token_index(old)).expect("the shared record");
        let f = {
            let index = a.alloc(&a.records, POOLS[0], usize::MAX).expect("a record");
            let f = a.init_record(index, dead_holder(), LIVE | PENDING, old, Shape::default()).expect("the dead forker's fork");
            a.unset_shape(f).expect("unset");
            f
        };
        rec.pending[1].store(f, Ordering::Release);
        let s1 = {
            let index = a.alloc(&a.records, POOLS[0], usize::MAX).expect("a record");
            let s1 = a.init_record(index, 0, LIVE | SHARED | PENDING, old, Shape::default()).expect("the successor");
            a.unset_shape(s1).expect("unset");
            s1
        };
        assert!(a.add_count(s1).expect("the successor's count"));
        rec.pending[0].store(s1, Ordering::Release);
        let head = a.head(rec);
        let cur = head.load();
        let st = state_of(cur);
        assert!(head.compare_exchange(cur, pack(holder_of(cur), ((st & !LIVE) | RETIRED | SEALED) + 2 * COUNT_ONE)).is_ok());
        assert!(s.set(5, &pair(55)).expect("a write after the dead fork"));
        assert_eq!(s.shared, s1, "the handle moved to the successor");
        let mut out = [0u8; 16];
        assert!(s.get(5, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 55);
        assert!(s.get(6, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 6);
        assert_eq!(a.record(token_index(f)).expect("the fork").len.load(Ordering::Acquire), 8, "the fork was given its shape");
        let report = arena.sweep().expect("a sweep");
        assert_eq!(report.dead_holders, 1, "{report:?}");
    }

    /// A loop of forks with no write between them keeps the record count
    /// flat, for a single-writer handle and for a shared one: a record that
    /// owns nothing it reaches forks beside itself.
    #[test]
    fn fork_loops_without_writes_keep_the_records_flat() {
        let (_folder, arena) = arena_with("flat");
        let mut h = arena.handle().expect("a handle");
        for v in 0..100u64 {
            h.push(&word(v)).expect("a push");
        }
        let mut counts = Vec::new();
        for round in 0..10_000u64 {
            drop(h.fork().expect("a fork"));
            if round == 9 || round == 9_999 {
                counts.push(arena.in_use().expect("counts"));
            }
        }
        assert_eq!(counts[0], counts[1], "a single-writer handle's fork loop");
        assert_eq!(counts[0].0, 2, "the handle's record and the one its first fork retired");
        assert_eq!(read(h.get(99).expect("a read")), 99);
        drop(h);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));

        let (_folder, arena) = shared_arena("flat-shared");
        let mut s = shared_of(&arena, 100);
        let mut counts = Vec::new();
        for round in 0..10_000u64 {
            drop(s.fork().expect("a fork"));
            if round == 9 || round == 9_999 {
                counts.push(arena.in_use().expect("counts"));
            }
        }
        assert_eq!(counts[0], counts[1], "a shared handle's fork loop");
        assert_eq!(counts[0].0, 3, "the sealed record, its successor and the handle's own");
        let mut out = [0u8; 16];
        assert!(s.get(99, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 99);
        drop(s);
        arena.sweep().expect("a sweep");
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
    }

    /// A shared handle that forks, drops the fork and writes one element,
    /// round after round, holds its records and chunks within a small
    /// multiple of the chunks it reaches: once its copies reach that many it
    /// compacts, and the chain of sealed records goes by counts.
    #[test]
    fn a_shared_fork_and_write_loop_stays_bounded() {
        let (_folder, arena) = shared_arena("churn-shared");
        // 1,024 pairs in 64 chunks of 16.
        let n = 1_024u64;
        let live = 64usize;
        let mut s = shared_of(&arena, n);
        let mut model: Vec<u64> = (0..n).collect();
        let mut most = (0, 0, 0);
        let mut x = 7u64;
        for round in 0..3_000u64 {
            drop(s.fork().expect("a fork"));
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            let i = (x >> 33) % n;
            assert!(s.set(i, &pair(n + round)).expect("a write"));
            model[i as usize] = n + round;
            let (records, nodes, chunks) = arena.in_use().expect("counts");
            most = (most.0.max(records), most.1.max(nodes), most.2.max(chunks));
        }
        let mut out = [0u8; 16];
        for (i, want) in model.iter().enumerate() {
            assert!(s.get(i as u64, &mut out).expect("a read"));
            assert_eq!(unpair(&out), *want, "element {i}");
        }
        assert!(most.0 <= 2 * live + 16 && most.2 <= 3 * live + 16, "records, nodes and chunks at most {most:?}");
        drop(s);
        arena.sweep().expect("a sweep");
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
    }

    /// An explicit compaction of a shared handle whose record descends from
    /// a chain of forked records copies what the chain still holds for it,
    /// cuts the record's parent link, and the chain goes, objects and all.
    #[test]
    fn a_shared_compaction_cuts_the_chain_and_frees_it() {
        let folder = Folder::new("cut");
        let config = ArenaConfig { shared: true, compact_percent: u32::MAX, ..small(16) };
        let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
        let mut s = shared_of(&arena, 64);
        for round in 0..10u64 {
            drop(s.fork().expect("a fork"));
            assert!(s.set(round * 6, &pair(100 + round)).expect("a write"));
        }
        assert!(arena.in_use().expect("counts").0 >= 11, "the chain of sealed records is held");
        s.compact().expect("a compaction");
        let a = Arc::clone(&arena.inner);
        assert_eq!(a.record(token_index(s.shared)).expect("its record").parent.load(Ordering::Acquire), 0);
        // 64 pairs: one root node over four chunks, the record and the
        // handle's own.
        assert_eq!(arena.in_use().expect("counts"), (2, 1, 4));
        let mut out = [0u8; 16];
        for i in 0..64u64 {
            assert!(s.get(i, &mut out).expect("a read"));
            let want = if i % 6 == 0 && i / 6 < 10 { 100 + i / 6 } else { i };
            assert_eq!(unpair(&out), want, "element {i}");
        }
        drop(s);
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0), "a record with no parent frees by counts");
    }

    /// A fork points every root slot and every older sealed record naming
    /// the record it seals at the successor, so a slot published before many
    /// forks names the newest record, a handle that lagged behind them moves
    /// there in one step, and the records it skipped go.
    #[test]
    fn forks_point_slots_and_older_records_at_the_newest_record() {
        let folder = Folder::new("repoint");
        let config = ArenaConfig { shared: true, compact_percent: u32::MAX, ..small(16) };
        let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
        let mut first = shared_of(&arena, 64);
        first.publish(0).expect("a publish");
        let mut lagging = first.share_again().expect("a handle that lags");
        for round in 0..20u64 {
            drop(first.fork().expect("a fork"));
            assert!(first.set(round, &pair(1_000 + round)).expect("a write"));
        }
        let a = Arc::clone(&arena.inner);
        assert_eq!(a.root_slot(0).load(Ordering::Acquire), first.shared, "the slot names the newest record");
        let mut out = [0u8; 16];
        assert!(lagging.get(5, &mut out).expect("a read"));
        assert_eq!(unpair(&out), 1_005);
        assert_eq!(lagging.shared, first.shared, "the lagging handle moved to the newest record in one step");
        first.compact().expect("a compaction");
        // The newest record, held by the slot, and the two handles' own.
        assert_eq!(arena.in_use().expect("counts").0, 3);
        drop(first);
        drop(lagging);
        let attached = arena.attach_shared(0).expect("an attach").expect("the published handle");
        drop(attached);
        assert_eq!(arena.in_use().expect("counts"), (1, 1, 4), "the slot holds the record and what it reaches");
    }

    /// Two writers with handles of their own write their own elements while
    /// a reader checks that every read is whole and the main thread forks,
    /// checks each fork holds still, and compacts: no write is lost, and once
    /// everything is dropped the arena is empty.
    #[test]
    fn a_shared_compaction_racing_writers_forks_and_readers_loses_nothing() {
        let (_folder, arena) = shared_arena("compact-race");
        let n = 512u64;
        let mut first = shared_of(&arena, n);
        let writers: Vec<RawSharedHandle> = (0..2).map(|_| first.share_again().expect("another handle")).collect();
        let mut reader = first.share_again().expect("a reader");
        let stop = AtomicBool::new(false);
        let lasts: Vec<Vec<u64>> = std::thread::scope(|scope| {
            let workers: Vec<_> = writers
                .into_iter()
                .enumerate()
                .map(|(t, mut h)| {
                    let stop = &stop;
                    scope.spawn(move || {
                        let mut last: Vec<u64> = (0..n).collect();
                        let mut round = 0u64;
                        while !stop.load(Ordering::Relaxed) {
                            round += 1;
                            // Writer t writes only elements of its parity.
                            let i = ((round * 2 + t as u64) * 37) % n;
                            let v = ((t as u64 + 1) << 40) | round;
                            assert!(h.set(i, &pair(v)).expect("a write"));
                            last[i as usize] = v;
                        }
                        last
                    })
                })
                .collect();
            let stop = &stop;
            let looking = scope.spawn(move || {
                let mut out = [0u8; 16];
                let mut x = 3u64;
                while !stop.load(Ordering::Relaxed) {
                    x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    assert!(reader.get((x >> 33) % n, &mut out).expect("a read"));
                    unpair(&out);
                }
            });
            for round in 0..200u64 {
                let fork = first.fork().expect("a fork");
                let before: Vec<u64> = (0..n).map(|i| unpair(fork.get(i).expect("a read").expect("an element"))).collect();
                std::thread::yield_now();
                let after: Vec<u64> = (0..n).map(|i| unpair(fork.get(i).expect("a read").expect("an element"))).collect();
                assert_eq!(before, after, "the fork of round {round} changed after it was taken");
                drop(fork);
                if round % 10 == 0 {
                    first.compact().expect("a compaction");
                }
            }
            stop.store(true, Ordering::Relaxed);
            looking.join().expect("the reader");
            workers.into_iter().map(|w| w.join().expect("a writer")).collect()
        });
        let mut out = [0u8; 16];
        for i in 0..n {
            assert!(first.get(i, &mut out).expect("a read"));
            assert_eq!(unpair(&out), lasts[(i % 2) as usize][i as usize], "element {i}");
        }
        drop(first);
        arena.sweep().expect("a sweep");
        assert_eq!(arena.in_use().expect("counts"), (0, 0, 0));
        assert_eq!(arena.drop_failures(), 0);
    }

    #[derive(Clone, Debug)]
    enum SharedOp {
        Push(u64),
        Extend(u8),
        Set(u16, u64),
        Fork,
        ForkSet(u8, u16, u64),
        DropFork(u8),
        Compact,
        Again,
        DropSharer(u8),
        Pick(u8),
    }

    fn shared_op() -> impl Strategy<Value = SharedOp> {
        prop_oneof![
            3 => any::<u64>().prop_map(SharedOp::Push),
            1 => any::<u8>().prop_map(SharedOp::Extend),
            4 => (any::<u16>(), any::<u64>()).prop_map(|(i, v)| SharedOp::Set(i, v)),
            2 => Just(SharedOp::Fork),
            2 => (any::<u8>(), any::<u16>(), any::<u64>()).prop_map(|(k, i, v)| SharedOp::ForkSet(k, i, v)),
            1 => any::<u8>().prop_map(SharedOp::DropFork),
            1 => Just(SharedOp::Compact),
            1 => Just(SharedOp::Again),
            1 => any::<u8>().prop_map(SharedOp::DropSharer),
            2 => any::<u8>().prop_map(SharedOp::Pick),
        ]
    }

    fn check_sharer(s: &mut RawSharedHandle, model: &[u64]) -> Result<(), TestCaseError> {
        prop_assert_eq!(s.len().expect("a length"), model.len() as u64);
        let mut out = [0u8; 8];
        for (i, want) in model.iter().enumerate() {
            prop_assert!(s.get(i as u64, &mut out).expect("a read"));
            prop_assert_eq!(u64::from_le_bytes(out), *want);
        }
        prop_assert!(!s.get(model.len() as u64, &mut out).expect("a read past the end"));
        Ok(())
    }

    fn check_fork(f: &RawHandle, model: &[u64]) -> Result<(), TestCaseError> {
        prop_assert_eq!(f.len(), model.len() as u64);
        for (i, want) in model.iter().enumerate() {
            prop_assert_eq!(read(f.get(i as u64).expect("a read")), *want);
        }
        Ok(())
    }

    /// Runs `ops` over the handles of one shared handle and the forks taken
    /// from it, beside one `Vec` for the shared handle and one per fork,
    /// checking what each op touched; at the end every handle, then a sweep
    /// for the last sealed record and its successor, leave the arena empty.
    fn run_shared_model(compact_percent: u32, ops: &[SharedOp]) -> Result<(), TestCaseError> {
        let folder = Folder::new("shared-model");
        let config = ArenaConfig { compact_percent, shared: true, ..small(8) };
        let arena = RawForkArena::create(folder.0.join("arena"), config).expect("create");
        {
            let mut sharers = vec![arena.handle().expect("a handle").share().expect("a share")];
            let mut model: Vec<u64> = Vec::new();
            let mut forks: Vec<(RawHandle, Vec<u64>)> = Vec::new();
            let mut cur = 0;
            for op in ops {
                match *op {
                    SharedOp::Push(v) => {
                        prop_assert_eq!(sharers[cur].push(&word(v)).expect("a push"), model.len() as u64);
                        model.push(v);
                    }
                    SharedOp::Extend(n) => {
                        for k in 0..u64::from(n) {
                            let v = ((model.len() as u64) << 20) | k;
                            sharers[cur].push(&word(v)).expect("a push");
                            model.push(v);
                        }
                    }
                    SharedOp::Set(i, v) => {
                        let i = usize::from(i) % (model.len() + 1);
                        let wrote = sharers[cur].set(i as u64, &word(v)).expect("a write");
                        prop_assert_eq!(wrote, i < model.len());
                        if wrote {
                            model[i] = v;
                        }
                    }
                    SharedOp::Fork => {
                        let fork = sharers[cur].fork().expect("a fork");
                        check_fork(&fork, &model)?;
                        forks.push((fork, model.clone()));
                    }
                    SharedOp::ForkSet(k, i, v) => {
                        if !forks.is_empty() {
                            let len = forks.len();
                            let (f, m) = &mut forks[usize::from(k) % len];
                            let i = usize::from(i) % (m.len() + 1);
                            let wrote = f.set(i as u64, &word(v)).expect("a fork's write");
                            prop_assert_eq!(wrote, i < m.len());
                            if wrote {
                                m[i] = v;
                            }
                            check_fork(f, m)?;
                        }
                    }
                    SharedOp::DropFork(k) => {
                        if !forks.is_empty() {
                            let len = forks.len();
                            forks.swap_remove(usize::from(k) % len);
                        }
                    }
                    SharedOp::Compact => sharers[cur].compact().expect("a compaction"),
                    SharedOp::Again => {
                        let again = sharers[cur].share_again().expect("another handle");
                        sharers.push(again);
                    }
                    SharedOp::DropSharer(k) => {
                        if sharers.len() > 1 {
                            let len = sharers.len();
                            sharers.swap_remove(usize::from(k) % len);
                            cur = 0;
                        }
                    }
                    SharedOp::Pick(k) => cur = usize::from(k) % sharers.len(),
                }
                check_sharer(&mut sharers[cur], &model)?;
            }
            for s in &mut sharers {
                check_sharer(s, &model)?;
            }
            for (f, m) in &forks {
                check_fork(f, m)?;
            }
        }
        arena.sweep().expect("a sweep");
        prop_assert_eq!(arena.in_use().expect("counts"), (0, 0, 0), "every handle dropped");
        prop_assert_eq!(arena.drop_failures(), 0);
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum Op {
        Push(u64),
        Extend(u16),
        Set(u16, u64),
        Pop,
        Truncate(u16),
        Fork,
        Drop,
        FreezeThaw,
        Pick(u8),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => any::<u64>().prop_map(Op::Push),
            1 => (0u16..1_200).prop_map(Op::Extend),
            4 => (any::<u16>(), any::<u64>()).prop_map(|(i, v)| Op::Set(i, v)),
            1 => Just(Op::Pop),
            1 => any::<u16>().prop_map(Op::Truncate),
            2 => Just(Op::Fork),
            1 => Just(Op::Drop),
            1 => Just(Op::FreezeThaw),
            3 => any::<u8>().prop_map(Op::Pick),
        ]
    }

    fn check_handle(h: &Handle<u64, 256, 16>, model: &[u64]) -> Result<(), TestCaseError> {
        prop_assert_eq!(h.len(), model.len() as u64);
        for (i, want) in model.iter().enumerate() {
            prop_assert_eq!(h.get(i as u64).expect("a read"), Some(want));
        }
        prop_assert_eq!(h.get(model.len() as u64).expect("a read past the end"), None);
        let chunks: Vec<&[u64]> = h.chunks().collect::<Result<_, _>>().expect("every chunk");
        prop_assert_eq!(chunks.concat(), model);
        Ok(())
    }

    /// Runs `ops` over handles of one arena beside a `Vec` per handle,
    /// checking the handle each op touched against its `Vec`, every handle at
    /// the end, and that dropping them all frees every record, node and
    /// chunk.
    fn run_model(compact_percent: u32, shared: bool, ops: &[Op]) -> Result<(), TestCaseError> {
        let folder = Folder::new("model");
        let config = ArenaConfig { compact_percent, shared, ..Small::<u64>::config() };
        let arena = Small::<u64>::create(folder.0.join("arena"), config).expect("create");
        {
            let mut handles = vec![(arena.handle().expect("a handle"), Vec::<u64>::new())];
            let mut cur = 0;
            for op in ops {
                if handles.is_empty() {
                    handles.push((arena.handle().expect("a handle"), Vec::new()));
                    cur = 0;
                }
                match *op {
                    Op::Push(v) => {
                        let (h, m) = &mut handles[cur];
                        h.push(v).expect("a push");
                        m.push(v);
                    }
                    Op::Extend(n) => {
                        let (h, m) = &mut handles[cur];
                        for k in 0..u64::from(n) {
                            let v = ((m.len() as u64) << 20) | k;
                            h.push(v).expect("a push");
                            m.push(v);
                        }
                    }
                    Op::Set(i, v) => {
                        let (h, m) = &mut handles[cur];
                        let i = usize::from(i) % (m.len() + 1);
                        let wrote = h.set(i as u64, v).expect("a write");
                        prop_assert_eq!(wrote, i < m.len());
                        if wrote {
                            m[i] = v;
                        }
                    }
                    Op::Pop => {
                        let (h, m) = &mut handles[cur];
                        prop_assert_eq!(h.pop().expect("a pop"), m.pop());
                    }
                    Op::Truncate(n) => {
                        let (h, m) = &mut handles[cur];
                        let n = usize::from(n) % (m.len() + 1);
                        h.truncate(n as u64);
                        m.truncate(n);
                    }
                    Op::Fork => {
                        let (other, copy) = {
                            let (h, m) = &mut handles[cur];
                            (h.fork().expect("a fork"), m.clone())
                        };
                        handles.push((other, copy));
                    }
                    Op::Drop => {
                        handles.swap_remove(cur);
                        cur = 0;
                        continue;
                    }
                    Op::FreezeThaw => {
                        let (h, m) = handles.swap_remove(cur);
                        let frozen = h.freeze().expect("a freeze");
                        prop_assert_eq!(frozen.len(), m.len() as u64);
                        let chunks: Vec<&[u64]> = frozen.chunks().collect::<Result<_, _>>().expect("every chunk");
                        prop_assert_eq!(chunks.concat(), &m[..]);
                        let thawed = frozen.thaw().expect("a thaw");
                        drop(frozen);
                        handles.push((thawed, m));
                        cur = handles.len() - 1;
                    }
                    Op::Pick(k) => cur = usize::from(k) % handles.len(),
                }
                let (h, m) = &handles[cur];
                check_handle(h, m)?;
            }
            for (h, m) in &handles {
                check_handle(h, m)?;
            }
        }
        prop_assert_eq!(arena.in_use().expect("counts"), (0, 0, 0), "every handle dropped");
        prop_assert_eq!(arena.drop_failures(), 0);
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, failure_persistence: None, ..ProptestConfig::default() })]

        #[test]
        fn handles_match_a_vec_model(ops in proptest::collection::vec(op(), 1..120)) {
            run_model(100, false, &ops)?;
        }

        #[test]
        fn handles_match_a_vec_model_compacting_at_every_copy(ops in proptest::collection::vec(op(), 1..120)) {
            run_model(0, false, &ops)?;
        }

        #[test]
        fn handles_match_a_vec_model_in_a_shared_arena(ops in proptest::collection::vec(op(), 1..120)) {
            run_model(100, true, &ops)?;
        }

        #[test]
        fn shared_handles_and_their_forks_match_a_vec_model(ops in proptest::collection::vec(shared_op(), 1..120)) {
            run_shared_model(100, &ops)?;
            run_shared_model(0, &ops)?;
        }
    }
}
