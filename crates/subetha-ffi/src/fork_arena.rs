//! The forkable arena through the C ABI: fixed-size elements in shared
//! memory behind handles that fork in one step, so a snapshot of everything
//! a handle holds costs one record and one 16-byte swap, whatever it holds.
//!
//! An arena handle makes the other three kinds. A fork handle is written by
//! one caller. A fork snapshot is written by nobody, and any process that
//! attaches to it reads it. A shared fork handle, in an arena made with
//! `shared` set, is one of several handles that write the same elements at
//! once across threads and processes. Each is a handle in the table, not a
//! token, and each owns a record in the arena that its destroy releases.
//! Calls on one fork handle or one shared fork handle are serialized.
//!
//! Elements cross as bytes of the declared size. The arena runs no
//! background work, so strict and managed modes are the same.

use std::ffi::c_char;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use subetha_cxc::claim::Claim;
use subetha_cxc::fork_arena::{ArenaConfig, ArenaError, RawForkArena, RawFrozen, RawHandle, RawSharedHandle};

use crate::batch::{run_pop_many_indexed, run_push_many};
use crate::error::{
    fail, fork_arena_code, SUBETHA_E_INVALID_ARGUMENT, SUBETHA_E_INVALID_HANDLE, SUBETHA_E_OUT_OF_BOUNDS, SUBETHA_E_RING_EMPTY,
    SUBETHA_E_WRONG_KIND, SUBETHA_OK,
};
use crate::handle::{
    subetha_handle, Object, SUBETHA_HANDLE_NONE, SUBETHA_KIND_FORK_ARENA, SUBETHA_KIND_FORK_HANDLE, SUBETHA_KIND_FORK_SNAPSHOT,
    SUBETHA_KIND_SHARED_FORK_HANDLE,
};
use crate::ring::{bytes, finish_unlink, out_buffer, subetha_unlink_report, text};
use crate::runtime::{entry, issue, require_initialized, resolve_mode, with_kind};

/// What a forkable arena is created with or must match when opened.
#[repr(C)]
#[allow(non_camel_case_types)]
#[derive(Clone, Copy, Default)]
pub struct subetha_fork_arena_config {
    /// Bytes per element.
    pub element_size: u64,
    /// Alignment of an element, a power of two up to 4096.
    pub element_align: u64,
    /// Bytes a chunk's elements may take, a power of two from 256 to 65,536.
    pub chunk_bytes: u64,
    /// Children per table node, a power of two from 16 to 256.
    pub fanout: u64,
    /// Named root slots snapshots and shared handles are published in.
    pub root_slots: u64,
    /// Token records the arena can ever hold at once.
    pub max_records: u64,
    /// Table nodes the arena can ever hold at once.
    pub max_nodes: u64,
    /// Chunks the arena can ever hold at once.
    pub max_chunks: u64,
    /// The copies a handle has made of what its ancestors own, as a
    /// percentage of the chunks it reaches, at which its next write compacts
    /// it. This process's own setting, not recorded in the files.
    pub compact_percent: u32,
    /// Whether chunks carry what shared fork handles need, so several
    /// processes can write one set of elements at once.
    pub shared: bool,
}

/// A snapshot of a forkable arena.
#[repr(C)]
#[allow(non_camel_case_types)]
#[derive(Clone, Copy, Default)]
pub struct subetha_fork_arena_stats {
    /// The mode this handle was created in.
    pub mode: u32,
    /// Whether the arena was made for shared fork handles.
    pub shared: bool,
    /// Bytes per element.
    pub element_size: u64,
    /// The root slots snapshots and shared handles are published in.
    pub root_slots: u64,
    /// Token records in use right now.
    pub records_in_use: u64,
    /// Table nodes in use right now.
    pub nodes_in_use: u64,
    /// Chunks in use right now.
    pub chunks_in_use: u64,
    /// Releases that failed inside a destroy in this process.
    pub drop_failures: u64,
}

/// What one `subetha_fork_arena_sweep` did.
#[repr(C)]
#[allow(non_camel_case_types)]
#[derive(Clone, Copy, Default)]
pub struct subetha_fork_arena_sweep_report {
    /// Records whose holder process was gone, released.
    pub dead_holders: u64,
    /// Free walks a dead process left, finished.
    pub walks_finished: u64,
    /// Records no live holder or root slot reached, freed.
    pub unreachable: u64,
    /// Nodes and chunks whose owner record was gone, freed.
    pub orphans: u64,
}

pub(crate) struct ForkArenaObject {
    arena: RawForkArena,
    mode: u32,
}

pub(crate) struct ForkHandleObject {
    /// `None` once a freeze or a share has used the handle up. Shared with a
    /// merge's other handle, which holds it past this handle's borrow.
    handle: Arc<Claim<Option<RawHandle>>>,
    element_size: usize,
    mode: u32,
}

pub(crate) struct ForkSnapshotObject {
    snapshot: RawFrozen,
    element_size: usize,
    mode: u32,
}

pub(crate) struct SharedForkHandleObject {
    handle: Claim<RawSharedHandle>,
    element_size: usize,
    mode: u32,
}

impl ForkArenaObject {
    /// An arena parks nothing inside a call, so a destroy has nobody to wake.
    pub(crate) fn interrupt(&self) {}

    fn stats(&self) -> Result<subetha_fork_arena_stats, ArenaError> {
        let (records, nodes, chunks) = self.arena.in_use()?;
        Ok(subetha_fork_arena_stats {
            mode: self.mode,
            shared: self.arena.is_shared(),
            element_size: self.arena.element_size() as u64,
            root_slots: self.arena.root_slots() as u64,
            records_in_use: records as u64,
            nodes_in_use: nodes as u64,
            chunks_in_use: chunks as u64,
            drop_failures: self.arena.drop_failures(),
        })
    }
}

impl ForkHandleObject {
    /// A destroy waits for no call parked here: nothing parks on a handle.
    pub(crate) fn interrupt(&self) {}

    fn place(handle: RawHandle, element_size: usize, mode: u32) -> Object {
        Object::ForkHandle(Self { handle: Arc::new(Claim::new(Some(handle))), element_size, mode })
    }
}

impl ForkSnapshotObject {
    /// A destroy waits for no call parked here: nothing parks on a snapshot.
    pub(crate) fn interrupt(&self) {}

    fn place(snapshot: RawFrozen, element_size: usize, mode: u32) -> Object {
        Object::ForkSnapshot(Self { snapshot, element_size, mode })
    }
}

impl SharedForkHandleObject {
    /// A destroy waits for no call parked here: a write's wait on another
    /// writer ends with that writer's one write, or its death.
    pub(crate) fn interrupt(&self) {}

    fn place(handle: RawSharedHandle, element_size: usize, mode: u32) -> Object {
        Object::SharedForkHandle(Self { handle: Claim::new(handle), element_size, mode })
    }
}

fn with_arena(handle: subetha_handle, f: impl FnOnce(&ForkArenaObject) -> i32) -> i32 {
    with_kind(handle, SUBETHA_KIND_FORK_ARENA, |object| match object {
        Object::ForkArena(a) => f(a),
        _ => fail(SUBETHA_E_WRONG_KIND, "the handle does not name a forkable arena"),
    })
}

fn with_fork_handle(handle: subetha_handle, f: impl FnOnce(&ForkHandleObject) -> i32) -> i32 {
    with_kind(handle, SUBETHA_KIND_FORK_HANDLE, |object| match object {
        Object::ForkHandle(h) => f(h),
        _ => fail(SUBETHA_E_WRONG_KIND, "the handle does not name a fork handle"),
    })
}

/// The refusal of a call on a fork handle a freeze or a share used up.
fn used_up() -> i32 {
    fail(SUBETHA_E_INVALID_HANDLE, "a freeze or a share used this fork handle up; destroy it")
}

/// Run `f` on the writable handle a fork handle holds, one caller at a time.
fn with_writer(handle: subetha_handle, f: impl FnOnce(&ForkHandleObject, &mut RawHandle) -> i32) -> i32 {
    with_fork_handle(handle, |h| match h.handle.claim().as_mut() {
        Some(raw) => f(h, raw),
        None => used_up(),
    })
}

/// Run `f` on the handle a freeze or a share takes out of a fork handle,
/// which leaves it used up.
fn with_handle_taken(handle: subetha_handle, f: impl FnOnce(&ForkHandleObject, RawHandle) -> i32) -> i32 {
    with_fork_handle(handle, |h| {
        let taken = h.handle.claim().take();
        match taken {
            Some(raw) => f(h, raw),
            None => used_up(),
        }
    })
}

fn with_snapshot(handle: subetha_handle, f: impl FnOnce(&ForkSnapshotObject) -> i32) -> i32 {
    with_kind(handle, SUBETHA_KIND_FORK_SNAPSHOT, |object| match object {
        Object::ForkSnapshot(s) => f(s),
        _ => fail(SUBETHA_E_WRONG_KIND, "the handle does not name a fork snapshot"),
    })
}

/// Run `f` on the shared handle a shared fork handle holds, one caller at a
/// time.
fn with_shared(handle: subetha_handle, f: impl FnOnce(&SharedForkHandleObject, &mut RawSharedHandle) -> i32) -> i32 {
    with_kind(handle, SUBETHA_KIND_SHARED_FORK_HANDLE, |object| match object {
        Object::SharedForkHandle(s) => f(s, &mut s.handle.claim()),
        _ => fail(SUBETHA_E_WRONG_KIND, "the handle does not name a shared fork handle"),
    })
}

/// The refusal of `index` at or past `len`.
fn past_the_end(index: u64, len: u64) -> i32 {
    fail(SUBETHA_E_OUT_OF_BOUNDS, format!("index {index} is at or past the length {len}"))
}

/// A root slot argument as the arena addresses it.
fn slot_of(slot: u64) -> Result<usize, i32> {
    usize::try_from(slot).map_err(|e| fail(SUBETHA_E_INVALID_ARGUMENT, format!("root slot {slot} does not fit this platform: {e}")))
}

/// What a read found, into the slot it was read for.
fn fill_slot(found: Result<Option<&[u8]>, ArenaError>, index: u64, len: u64, slot: &mut [u8]) -> i32 {
    match found {
        Ok(Some(element)) => {
            slot[..element.len()].copy_from_slice(element);
            SUBETHA_OK
        }
        Ok(None) => past_the_end(index, len),
        Err(e) => fork_arena_code(e),
    }
}

/// What a read found, into an `out, cap` pair with its length in `out_len`.
///
/// # Safety
/// `out` is null or points to `cap` writable bytes; `out_len` is null or a
/// valid pointer.
unsafe fn copy_element(
    found: Result<Option<&[u8]>, ArenaError>,
    index: u64,
    len: u64,
    size: usize,
    out: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> i32 {
    let buf = match unsafe { out_buffer(out, cap, out_len, size) } {
        Ok(b) => b,
        Err(code) => return code,
    };
    let code = fill_slot(found, index, len, buf);
    if code == SUBETHA_OK {
        // SAFETY: `out_buffer` refused a null `out_len`.
        unsafe { *out_len = size };
    }
    code
}

/// The configuration a C caller filled in, as the arena takes it.
fn read_config(c: &subetha_fork_arena_config) -> Result<ArenaConfig, i32> {
    let count = |value: u64, what: &str| {
        usize::try_from(value).map_err(|e| fail(SUBETHA_E_INVALID_ARGUMENT, format!("{what} {value} does not fit this platform: {e}")))
    };
    Ok(ArenaConfig {
        element_size: count(c.element_size, "element_size")?,
        element_align: count(c.element_align, "element_align")?,
        chunk_bytes: count(c.chunk_bytes, "chunk_bytes")?,
        fanout: count(c.fanout, "fanout")?,
        root_slots: count(c.root_slots, "root_slots")?,
        max_records: count(c.max_records, "max_records")?,
        max_nodes: count(c.max_nodes, "max_nodes")?,
        max_chunks: count(c.max_chunks, "max_chunks")?,
        compact_percent: c.compact_percent,
        shared: c.shared,
    })
}

/// The arguments every constructor reads, in order, so the first refusal
/// names the argument at fault.
///
/// # Safety
/// `path` is a NUL-terminated UTF-8 string; `config` and `out` are valid
/// pointers.
unsafe fn read_arguments<'a>(
    path: *const c_char,
    config: *const subetha_fork_arena_config,
    mode: u32,
    out: *mut subetha_handle,
) -> Result<(&'a Path, ArenaConfig, u32), i32> {
    require_initialized()?;
    if out.is_null() {
        return Err(fail(SUBETHA_E_INVALID_ARGUMENT, "out is null"));
    }
    let path = Path::new(unsafe { text(path, "path") }?);
    if config.is_null() {
        return Err(fail(SUBETHA_E_INVALID_ARGUMENT, "config is null"));
    }
    // SAFETY: checked non-null; the caller guarantees it is readable.
    let config = read_config(unsafe { &*config })?;
    let mode = resolve_mode(mode)?;
    Ok((path, config, mode))
}

fn place(arena: Result<RawForkArena, ArenaError>, mode: u32, out: *mut subetha_handle) -> i32 {
    match arena {
        Ok(arena) => unsafe { issue(Object::ForkArena(ForkArenaObject { arena, mode }), out) },
        Err(e) => fork_arena_code(e),
    }
}

/// Fill `out` with the configuration an arena of `element_size` bytes
/// aligned to `element_align` takes by default: 4 KB chunks, fanout 64,
/// eight root slots, room for 65,536 records, 1,048,576 nodes and 1,048,576
/// chunks, compaction once a handle's copies reach the chunks it reaches,
/// and no shared handles.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_config_default(
    element_size: u64,
    element_align: u64,
    out: *mut subetha_fork_arena_config,
) -> i32 {
    entry(|| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        let defaults = ArenaConfig::for_element(0, 0);
        let config = subetha_fork_arena_config {
            element_size,
            element_align,
            chunk_bytes: defaults.chunk_bytes as u64,
            fanout: defaults.fanout as u64,
            root_slots: defaults.root_slots as u64,
            max_records: defaults.max_records as u64,
            max_nodes: defaults.max_nodes as u64,
            max_chunks: defaults.max_chunks as u64,
            compact_percent: defaults.compact_percent,
            shared: defaults.shared,
        };
        // SAFETY: checked non-null; the caller guarantees it is writable.
        unsafe { *out = config };
        SUBETHA_OK
    })
}

/// Obtain the arena at `path`: an empty one is made when none is there, and
/// an existing one is attached with everything in it. A file laid out for
/// another configuration is a `SUBETHA_E_LAYOUT_MISMATCH`.
///
/// # Safety
/// `path` is a NUL-terminated UTF-8 string; `config` and `out` are valid
/// pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_create(
    path: *const c_char,
    config: *const subetha_fork_arena_config,
    mode: u32,
    out: *mut subetha_handle,
) -> i32 {
    entry(|| {
        let (path, config, mode) = match unsafe { read_arguments(path, config, mode, out) } {
            Ok(a) => a,
            Err(code) => return code,
        };
        place(RawForkArena::create(path, config), mode, out)
    })
}

/// Attach to the arena at `path`, which must exist. `SUBETHA_E_IO` names an
/// absent file, and a file laid out for another configuration is a
/// `SUBETHA_E_LAYOUT_MISMATCH`.
///
/// # Safety
/// `path` is a NUL-terminated UTF-8 string; `config` and `out` are valid
/// pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_open(
    path: *const c_char,
    config: *const subetha_fork_arena_config,
    mode: u32,
    out: *mut subetha_handle,
) -> i32 {
    entry(|| {
        let (path, config, mode) = match unsafe { read_arguments(path, config, mode, out) } {
            Ok(a) => a,
            Err(code) => return code,
        };
        place(RawForkArena::open(path, config), mode, out)
    })
}

/// Make the arena at `path` afresh, removing whatever was there, for a
/// caller that knows no other handle is using it. On Windows the file must
/// not be mapped by any handle.
///
/// # Safety
/// `path` is a NUL-terminated UTF-8 string; `config` and `out` are valid
/// pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_reset(
    path: *const c_char,
    config: *const subetha_fork_arena_config,
    mode: u32,
    out: *mut subetha_handle,
) -> i32 {
    entry(|| {
        let (path, config, mode) = match unsafe { read_arguments(path, config, mode, out) } {
            Ok(a) => a,
            Err(code) => return code,
        };
        place(RawForkArena::reset(path, config), mode, out)
    })
}

/// A new, empty fork handle with a record of its own, into `out`.
/// `SUBETHA_E_ARENA_FULL` names the pool at its ceiling.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_handle(arena: subetha_handle, out: *mut subetha_handle) -> i32 {
    with_arena(arena, |a| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match a.arena.handle() {
            Ok(h) => unsafe { issue(ForkHandleObject::place(h, a.arena.element_size(), a.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// A reader of the snapshot published in root slot `slot`, as a fork
/// snapshot handle in `out`, or `SUBETHA_HANDLE_NONE` when nothing is
/// published there. A slot holding a shared handle is refused with
/// `SUBETHA_E_INVALID_ARGUMENT`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_attach(arena: subetha_handle, slot: u64, out: *mut subetha_handle) -> i32 {
    with_arena(arena, |a| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        let slot = match slot_of(slot) {
            Ok(s) => s,
            Err(code) => return code,
        };
        match a.arena.attach(slot) {
            Ok(Some(s)) => unsafe { issue(ForkSnapshotObject::place(s, a.arena.element_size(), a.mode), out) },
            Ok(None) => {
                // SAFETY: checked non-null; the caller guarantees it is writable.
                unsafe { *out = SUBETHA_HANDLE_NONE };
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// A shared fork handle of this process on the shared handle published in
/// root slot `slot`, under a record of its own, in `out`, or
/// `SUBETHA_HANDLE_NONE` when nothing is published there. A slot holding a
/// snapshot is refused with `SUBETHA_E_INVALID_ARGUMENT`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_attach_shared(arena: subetha_handle, slot: u64, out: *mut subetha_handle) -> i32 {
    with_arena(arena, |a| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        let slot = match slot_of(slot) {
            Ok(s) => s,
            Err(code) => return code,
        };
        match a.arena.attach_shared(slot) {
            Ok(Some(s)) => unsafe { issue(SharedForkHandleObject::place(s, a.arena.element_size(), a.mode), out) },
            Ok(None) => {
                // SAFETY: checked non-null; the caller guarantees it is writable.
                unsafe { *out = SUBETHA_HANDLE_NONE };
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Release what dead processes held, free what nothing live reaches, and
/// free nodes and chunks whose owner record has gone. `report` may be null.
///
/// # Safety
/// `report` is null or a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_sweep(arena: subetha_handle, report: *mut subetha_fork_arena_sweep_report) -> i32 {
    with_arena(arena, |a| match a.arena.sweep() {
        Ok(found) => {
            if !report.is_null() {
                // SAFETY: checked non-null; the caller guarantees it is writable.
                unsafe {
                    *report = subetha_fork_arena_sweep_report {
                        dead_holders: found.dead_holders as u64,
                        walks_finished: found.walks_finished as u64,
                        unreachable: found.unreachable as u64,
                        orphans: found.orphans as u64,
                    }
                };
            }
            SUBETHA_OK
        }
        Err(e) => fork_arena_code(e),
    })
}

/// A snapshot of the arena into `out`. The counts walk the pools, so this
/// is a look for a caller watching what the arena retains, not a fast path.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_read_stats(arena: subetha_handle, out: *mut subetha_fork_arena_stats) -> i32 {
    with_arena(arena, |a| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match a.stats() {
            Ok(stats) => {
                // SAFETY: checked non-null; the caller guarantees it is writable.
                unsafe { *out = stats };
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Remove the arena's header file at `path` and its pools' files beside it.
/// The contract is `subetha_ring_unlink`'s.
///
/// # Safety
/// `path` is a NUL-terminated UTF-8 string; `report` is null or a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_arena_unlink(path: *const c_char, report: *mut subetha_unlink_report) -> i32 {
    entry(|| {
        if let Err(code) = require_initialized() {
            return code;
        }
        let path = match unsafe { text(path, "path") } {
            Ok(p) => PathBuf::from(p),
            Err(code) => return code,
        };
        unsafe { finish_unlink(RawForkArena::unlink(path), report) }
    })
}

/// The elements this handle holds, into `out`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_len(handle: subetha_handle, out: *mut u64) -> i32 {
    with_writer(handle, |_, raw| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        // SAFETY: checked non-null; the caller guarantees it is writable.
        unsafe { *out = raw.len() };
        SUBETHA_OK
    })
}

/// Copy element `index` into `out`, at least `element_size` bytes, its
/// length into `out_len`. `SUBETHA_E_OUT_OF_BOUNDS` at or past the length.
///
/// # Safety
/// `out` points to `cap` writable bytes; `out_len` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_get(handle: subetha_handle, index: u64, out: *mut u8, cap: usize, out_len: *mut usize) -> i32 {
    with_writer(handle, |h, raw| unsafe { copy_element(raw.get(index), index, raw.len(), h.element_size, out, cap, out_len) })
}

/// Copy the `count` elements from `start` into the caller's own array, the
/// element at `start + i` into `out + i * stride`, stopping at the length,
/// and report how many it read. `SUBETHA_E_OUT_OF_BOUNDS` when `start` is
/// at or past the length.
///
/// # Safety
/// `out` addresses `count * stride` writable bytes; `out_done` is a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_read_range(
    handle: subetha_handle,
    start: u64,
    out: *mut u8,
    stride: usize,
    count: usize,
    out_done: *mut usize,
) -> i32 {
    with_writer(handle, |h, raw| {
        let read = |i: usize, slot: &mut [u8]| {
            let index = start.saturating_add(i as u64);
            fill_slot(raw.get(index), index, raw.len(), slot)
        };
        // SAFETY: the caller guarantees `out` spans `count * stride`.
        unsafe { run_pop_many_indexed(out, stride, h.element_size, count, out_done, read) }
    })
}

/// Overwrite element `index` with `data`, exactly `element_size` bytes.
/// Only this handle sees the write: anything on the path it shares with a
/// fork is copied first. `SUBETHA_E_OUT_OF_BOUNDS` at or past the length.
///
/// # Safety
/// `data` points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_set(handle: subetha_handle, index: u64, data: *const u8, len: usize) -> i32 {
    with_writer(handle, |_, raw| {
        let value = match unsafe { bytes(data, len) } {
            Ok(v) => v,
            Err(code) => return code,
        };
        match raw.set(index, value) {
            Ok(true) => SUBETHA_OK,
            Ok(false) => past_the_end(index, raw.len()),
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Append `data`, exactly `element_size` bytes, as one element, its index
/// into `out_index` when that is not null. `SUBETHA_E_ARENA_FULL` names the
/// pool at its ceiling.
///
/// # Safety
/// `data` points to `len` readable bytes; `out_index` is null or a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_push(handle: subetha_handle, data: *const u8, len: usize, out_index: *mut u64) -> i32 {
    with_writer(handle, |_, raw| {
        let value = match unsafe { bytes(data, len) } {
            Ok(v) => v,
            Err(code) => return code,
        };
        let index = raw.len();
        match raw.push(value) {
            Ok(()) => {
                if !out_index.is_null() {
                    // SAFETY: checked non-null; the caller guarantees it is writable.
                    unsafe { *out_index = index };
                }
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Append `count` elements of `len` bytes each from the caller's own array,
/// the one at `items + i * stride`. One handle lookup and one panic guard
/// for the run; the batch stops at the first refusal and reports how many
/// landed.
///
/// # Safety
/// `items` addresses `count * stride` readable bytes; `out_done` is a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_push_many(
    handle: subetha_handle,
    items: *const u8,
    stride: usize,
    len: usize,
    count: usize,
    out_done: *mut usize,
) -> i32 {
    with_writer(handle, |_, raw| {
        let push = |value: &[u8]| match raw.push(value) {
            Ok(()) => SUBETHA_OK,
            Err(e) => fork_arena_code(e),
        };
        // A full arena stops the run: `out_done` counts what landed.
        // SAFETY: the caller guarantees `items` spans `count * stride`.
        unsafe { run_push_many(items, stride, len, count, out_done, push) }
    })
}

/// Remove the last element into `out`, at least `element_size` bytes, its
/// length into `out_len`. `SUBETHA_E_RING_EMPTY` when the handle holds no
/// element.
///
/// # Safety
/// `out` points to `cap` writable bytes; `out_len` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_pop(handle: subetha_handle, out: *mut u8, cap: usize, out_len: *mut usize) -> i32 {
    with_writer(handle, |h, raw| {
        let Some(last) = raw.len().checked_sub(1) else {
            return SUBETHA_E_RING_EMPTY;
        };
        let code = unsafe { copy_element(raw.get(last), last, raw.len(), h.element_size, out, cap, out_len) };
        if code == SUBETHA_OK {
            raw.pop();
        }
        code
    })
}

/// Keep the first `len` elements. A longer `len` changes nothing.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_fork_handle_truncate(handle: subetha_handle, len: u64) -> i32 {
    with_writer(handle, |_, raw| {
        raw.truncate(len);
        SUBETHA_OK
    })
}

/// Split this handle into two that hold the same elements, by one 16-byte
/// swap, the second as a new fork handle in `out`. Nothing is copied until
/// either writes, and neither sees what the other writes after this.
/// `SUBETHA_E_ARENA_FULL` names the pool at its ceiling.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_fork(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    with_writer(handle, |h, raw| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match raw.fork() {
            Ok(forked) => unsafe { issue(ForkHandleObject::place(forked, h.element_size, h.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Stop writing: what this handle holds becomes a fork snapshot in `out`,
/// which others can read, thaw and publish. The fork handle is used up and
/// every later call on it but its destroy fails with
/// `SUBETHA_E_INVALID_HANDLE`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_freeze(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    if out.is_null() {
        return entry(|| fail(SUBETHA_E_INVALID_ARGUMENT, "out is null"));
    }
    with_handle_taken(handle, |h, raw| match raw.freeze() {
        Ok(frozen) => unsafe { issue(ForkSnapshotObject::place(frozen, h.element_size, h.mode), out) },
        Err(e) => fork_arena_code(e),
    })
}

/// Turn this handle into a shared fork handle in `out`, in an arena made
/// with `shared` set. The fork handle is used up and every later call on it
/// but its destroy fails with `SUBETHA_E_INVALID_HANDLE`. In an arena made
/// without `shared` the call is refused with `SUBETHA_E_INVALID_ARGUMENT`
/// and the fork handle is kept.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_handle_share(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    if out.is_null() {
        return entry(|| fail(SUBETHA_E_INVALID_ARGUMENT, "out is null"));
    }
    with_fork_handle(handle, |h| {
        let taken = {
            let mut held = h.handle.claim();
            if held.as_ref().is_some_and(|raw| !raw.is_shared()) {
                return fail(SUBETHA_E_INVALID_ARGUMENT, "the arena was made without shared set; the fork handle is kept");
            }
            held.take()
        };
        let Some(raw) = taken else { return used_up() };
        match raw.share() {
            Ok(shared) => unsafe { issue(SharedForkHandleObject::place(shared, h.element_size, h.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Take elements `start` up to `end` of the fork handle `from`, of the same
/// arena, as this handle's own; both must hold `end` elements. Each chunk's
/// part of the range is copied into a chunk this handle owns.
///
/// The source is taken before this handle is borrowed, and not inside that
/// borrow: a borrow of the handle table does not nest, so holding one while
/// asking for another refuses the second. Each borrow is its own guarded
/// call, so the one that fails leaves its own detail.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_fork_handle_merge(handle: subetha_handle, from: subetha_handle, start: u64, end: u64) -> i32 {
    if handle == from {
        return entry(|| fail(SUBETHA_E_INVALID_ARGUMENT, "a handle merges from another handle"));
    }
    let mut taken = None;
    let code = with_fork_handle(from, |source| {
        taken = Some(Arc::clone(&source.handle));
        SUBETHA_OK
    });
    let Some(source) = taken else { return code };
    with_fork_handle(handle, |h| {
        // Two merges in opposite directions claim the pair in one order.
        let (mut into, held) = if Arc::as_ptr(&h.handle) < Arc::as_ptr(&source) {
            let into = h.handle.claim();
            (into, source.claim())
        } else {
            let held = source.claim();
            (h.handle.claim(), held)
        };
        match (into.as_mut(), held.as_ref()) {
            (Some(into), Some(held)) => match into.merge(held, start, end) {
                Ok(()) => SUBETHA_OK,
                Err(e) => fork_arena_code(e),
            },
            _ => used_up(),
        }
    })
}

/// Copy what this handle reaches into nodes and chunks of a fresh record,
/// so ancestors nothing else keeps are freed. A handle does this on its
/// own at `compact_percent`; this is the same now.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_fork_handle_compact(handle: subetha_handle) -> i32 {
    with_writer(handle, |_, raw| match raw.compact() {
        Ok(()) => SUBETHA_OK,
        Err(e) => fork_arena_code(e),
    })
}

/// The elements this snapshot holds, into `out`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_snapshot_len(handle: subetha_handle, out: *mut u64) -> i32 {
    with_snapshot(handle, |s| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        // SAFETY: checked non-null; the caller guarantees it is writable.
        unsafe { *out = s.snapshot.len() };
        SUBETHA_OK
    })
}

/// Copy element `index` into `out`, at least `element_size` bytes, its
/// length into `out_len`. `SUBETHA_E_OUT_OF_BOUNDS` at or past the length.
///
/// # Safety
/// `out` points to `cap` writable bytes; `out_len` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_snapshot_get(handle: subetha_handle, index: u64, out: *mut u8, cap: usize, out_len: *mut usize) -> i32 {
    with_snapshot(handle, |s| unsafe { copy_element(s.snapshot.get(index), index, s.snapshot.len(), s.element_size, out, cap, out_len) })
}

/// Copy the `count` elements from `start` into the caller's own array, as
/// `subetha_fork_handle_read_range` does.
///
/// # Safety
/// `out` addresses `count * stride` writable bytes; `out_done` is a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_snapshot_read_range(
    handle: subetha_handle,
    start: u64,
    out: *mut u8,
    stride: usize,
    count: usize,
    out_done: *mut usize,
) -> i32 {
    with_snapshot(handle, |s| {
        let read = |i: usize, slot: &mut [u8]| {
            let index = start.saturating_add(i as u64);
            fill_slot(s.snapshot.get(index), index, s.snapshot.len(), slot)
        };
        // SAFETY: the caller guarantees `out` spans `count * stride`.
        unsafe { run_pop_many_indexed(out, stride, s.element_size, count, out_done, read) }
    })
}

/// A writable fork handle starting from this snapshot, under a record of
/// its own, in `out`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_fork_snapshot_thaw(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    with_snapshot(handle, |s| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match s.snapshot.thaw() {
            Ok(thawed) => unsafe { issue(ForkHandleObject::place(thawed, s.element_size, s.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Publish this snapshot in root slot `slot`, where any process attaches to
/// it. The slot holds it until the next publish there, past this handle's
/// destroy.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_fork_snapshot_publish(handle: subetha_handle, slot: u64) -> i32 {
    with_snapshot(handle, |s| {
        let slot = match slot_of(slot) {
            Ok(n) => n,
            Err(code) => return code,
        };
        match s.snapshot.publish(slot) {
            Ok(()) => SUBETHA_OK,
            Err(e) => fork_arena_code(e),
        }
    })
}

/// The elements the shared handle holds, into `out`.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_len(handle: subetha_handle, out: *mut u64) -> i32 {
    with_shared(handle, |_, raw| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match raw.len() {
            Ok(len) => {
                // SAFETY: checked non-null; the caller guarantees it is writable.
                unsafe { *out = len };
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Copy element `index` into `out`, at least `element_size` bytes, its
/// length into `out_len`, without waiting on a writer.
/// `SUBETHA_E_OUT_OF_BOUNDS` at or past the length.
///
/// # Safety
/// `out` points to `cap` writable bytes; `out_len` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_get(
    handle: subetha_handle,
    index: u64,
    out: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> i32 {
    with_shared(handle, |s, raw| {
        let buf = match unsafe { out_buffer(out, cap, out_len, s.element_size) } {
            Ok(b) => b,
            Err(code) => return code,
        };
        match raw.get(index, &mut buf[..s.element_size]) {
            Ok(true) => {
                // SAFETY: `out_buffer` refused a null `out_len`.
                unsafe { *out_len = s.element_size };
                SUBETHA_OK
            }
            Ok(false) => match raw.len() {
                Ok(len) => past_the_end(index, len),
                Err(e) => fork_arena_code(e),
            },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Overwrite element `index` with `data`, exactly `element_size` bytes, for
/// every handle on these elements. `SUBETHA_E_OUT_OF_BOUNDS` at or past the
/// length.
///
/// # Safety
/// `data` points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_set(handle: subetha_handle, index: u64, data: *const u8, len: usize) -> i32 {
    with_shared(handle, |_, raw| {
        let value = match unsafe { bytes(data, len) } {
            Ok(v) => v,
            Err(code) => return code,
        };
        match raw.set(index, value) {
            Ok(true) => SUBETHA_OK,
            Ok(false) => match raw.len() {
                Ok(held) => past_the_end(index, held),
                Err(e) => fork_arena_code(e),
            },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Append `data`, exactly `element_size` bytes, as one element, its index
/// into `out_index` when that is not null. `SUBETHA_E_ARENA_FULL` names the
/// pool at its ceiling.
///
/// # Safety
/// `data` points to `len` readable bytes; `out_index` is null or a valid
/// pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_push(handle: subetha_handle, data: *const u8, len: usize, out_index: *mut u64) -> i32 {
    with_shared(handle, |_, raw| {
        let value = match unsafe { bytes(data, len) } {
            Ok(v) => v,
            Err(code) => return code,
        };
        match raw.push(value) {
            Ok(index) => {
                if !out_index.is_null() {
                    // SAFETY: checked non-null; the caller guarantees it is writable.
                    unsafe { *out_index = index };
                }
                SUBETHA_OK
            }
            Err(e) => fork_arena_code(e),
        }
    })
}

/// A fork handle in `out` holding what the shared handle held once every
/// write in flight had finished; the shared handle goes on.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_fork(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    with_shared(handle, |s, raw| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match raw.fork() {
            Ok(forked) => unsafe { issue(ForkHandleObject::place(forked, s.element_size, s.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Another shared fork handle on the same elements, under a record of its
/// own, in `out`, for another thread.
///
/// # Safety
/// `out` is a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn subetha_shared_fork_handle_share_again(handle: subetha_handle, out: *mut subetha_handle) -> i32 {
    with_shared(handle, |s, raw| {
        if out.is_null() {
            return fail(SUBETHA_E_INVALID_ARGUMENT, "out is null");
        }
        match raw.share_again() {
            Ok(again) => unsafe { issue(SharedForkHandleObject::place(again, s.element_size, s.mode), out) },
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Publish the shared handle in root slot `slot`, where another process
/// takes a handle on it with `subetha_fork_arena_attach_shared`.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_shared_fork_handle_publish(handle: subetha_handle, slot: u64) -> i32 {
    with_shared(handle, |_, raw| {
        let slot = match slot_of(slot) {
            Ok(n) => n,
            Err(code) => return code,
        };
        match raw.publish(slot) {
            Ok(()) => SUBETHA_OK,
            Err(e) => fork_arena_code(e),
        }
    })
}

/// Copy into the shared record what its ancestors own and it reaches, so
/// ancestors nothing else holds are freed. Writers go on throughout.
#[unsafe(no_mangle)]
pub extern "C" fn subetha_shared_fork_handle_compact(handle: subetha_handle) -> i32 {
    with_shared(handle, |_, raw| match raw.compact() {
        Ok(()) => SUBETHA_OK,
        Err(e) => fork_arena_code(e),
    })
}
