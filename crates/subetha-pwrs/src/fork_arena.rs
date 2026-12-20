//! The forkable arena: fixed-size elements in shared memory behind handles
//! that fork in one step, so a snapshot of everything a handle holds costs
//! one 16-byte swap whatever it holds.

use std::sync::Arc;

use pwrs::prelude::*;

use subetha_cxc::claim::Claim;
use subetha_cxc::fork_arena::{ArenaConfig, ArenaError, RawForkArena, RawFrozen, RawHandle, RawSharedHandle};

use crate::common::{arg_err, assert_send, bytes, full_path, op_err, open_err, out_bytes, power_of_two_count, size, unlinked, UnlinkReport};

assert_send!(ForkArena, ForkHandle, ForkSnapshot, SharedForkHandle);

/// One number field of a typed element. The fields of an element are packed
/// end to end, each little-endian, with no padding between them.
#[derive(Clone, Copy)]
enum Field {
    SByte,
    Byte,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Single,
    Double,
    Boolean,
}

/// The type names a field answers to: the .NET name and PowerShell's
/// accelerator, lowercase.
const FIELD_NAMES: [(&str, Field); 20] = [
    ("sbyte", Field::SByte),
    ("byte", Field::Byte),
    ("int16", Field::Int16),
    ("short", Field::Int16),
    ("uint16", Field::UInt16),
    ("ushort", Field::UInt16),
    ("int32", Field::Int32),
    ("int", Field::Int32),
    ("uint32", Field::UInt32),
    ("uint", Field::UInt32),
    ("int64", Field::Int64),
    ("long", Field::Int64),
    ("uint64", Field::UInt64),
    ("ulong", Field::UInt64),
    ("single", Field::Single),
    ("float", Field::Single),
    ("double", Field::Double),
    ("boolean", Field::Boolean),
    ("bool", Field::Boolean),
    ("system.boolean", Field::Boolean),
];

impl Field {
    /// The field `name` names: `Int64`, `System.Double`, `long` and the
    /// like, as a string or the `[type]` itself.
    fn named(name: &str) -> PsResult<Self> {
        let bare = match name.strip_prefix("System.") {
            Some(bare) => bare,
            None => name,
        };
        let lower = bare.to_ascii_lowercase();
        FIELD_NAMES.iter().find(|entry| entry.0 == lower).map(|entry| entry.1).ok_or_else(|| {
            arg_err(format!(
                "{name} is not a type an element field takes: SByte, Byte, Int16, UInt16, Int32, UInt32, Int64, UInt64, Single, Double or Boolean"
            ))
        })
    }

    fn size(self) -> usize {
        match self {
            Self::SByte | Self::Byte | Self::Boolean => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Single => 4,
            Self::Int64 | Self::UInt64 | Self::Double => 8,
        }
    }

    /// The .NET name of the field's type.
    fn name(self) -> &'static str {
        match self {
            Self::SByte => "SByte",
            Self::Byte => "Byte",
            Self::Int16 => "Int16",
            Self::UInt16 => "UInt16",
            Self::Int32 => "Int32",
            Self::UInt32 => "UInt32",
            Self::Int64 => "Int64",
            Self::UInt64 => "UInt64",
            Self::Single => "Single",
            Self::Double => "Double",
            Self::Boolean => "Boolean",
        }
    }

    /// The field's value in `bytes`, which are its own width.
    fn read(self, bytes: &[u8]) -> PsResult<PsObject> {
        let mut word = [0u8; 8];
        word[..bytes.len()].copy_from_slice(bytes);
        let [b0, b1, b2, b3, ..] = word;
        match self {
            Self::SByte => i8::from_le_bytes([b0]).into_ps(),
            Self::Byte => b0.into_ps(),
            Self::Int16 => i16::from_le_bytes([b0, b1]).into_ps(),
            Self::UInt16 => u16::from_le_bytes([b0, b1]).into_ps(),
            Self::Int32 => i32::from_le_bytes([b0, b1, b2, b3]).into_ps(),
            Self::UInt32 => u32::from_le_bytes([b0, b1, b2, b3]).into_ps(),
            Self::Int64 => i64::from_le_bytes(word).into_ps(),
            Self::UInt64 => u64::from_le_bytes(word).into_ps(),
            Self::Single => f32::from_le_bytes([b0, b1, b2, b3]).into_ps(),
            Self::Double => f64::from_le_bytes(word).into_ps(),
            Self::Boolean => (b0 != 0).into_ps(),
        }
    }

    /// `value` as the field, appended to `out`.
    fn write(self, value: &PsObject, out: &mut Vec<u8>) -> PsResult<()> {
        match self {
            Self::SByte => out.extend_from_slice(&i8::from_ps(value)?.to_le_bytes()),
            Self::Byte => out.push(u8::from_ps(value)?),
            Self::Int16 => out.extend_from_slice(&i16::from_ps(value)?.to_le_bytes()),
            Self::UInt16 => out.extend_from_slice(&u16::from_ps(value)?.to_le_bytes()),
            Self::Int32 => out.extend_from_slice(&i32::from_ps(value)?.to_le_bytes()),
            Self::UInt32 => out.extend_from_slice(&u32::from_ps(value)?.to_le_bytes()),
            Self::Int64 => out.extend_from_slice(&i64::from_ps(value)?.to_le_bytes()),
            Self::UInt64 => out.extend_from_slice(&u64::from_ps(value)?.to_le_bytes()),
            Self::Single => out.extend_from_slice(&f32::from_ps(value)?.to_le_bytes()),
            Self::Double => out.extend_from_slice(&f64::from_ps(value)?.to_le_bytes()),
            Self::Boolean => out.push(u8::from(bool::from_ps(value)?)),
        }
        Ok(())
    }
}

/// How a fork arena's elements cross: a `byte[]` of the element's size, or
/// the numbers its fields pack.
struct ElementForm {
    size: usize,
    fields: Vec<Field>,
}

impl ElementForm {
    /// The form for `element_size` bytes or for the fields `element_type`
    /// names, which agree when both are given.
    fn new(element_size: Option<u64>, element_type: &[String]) -> PsResult<Self> {
        let fields = element_type.iter().map(|name| Field::named(name)).collect::<PsResult<Vec<Field>>>()?;
        if fields.is_empty() {
            let Some(n) = element_size else {
                return Err(arg_err("an ElementSize or an ElementType names the element"));
            };
            return Ok(Self { size: size(n, "the element size")?, fields });
        }
        let packs: usize = fields.iter().map(|field| field.size()).sum();
        if let Some(n) = element_size
            && n != packs as u64
        {
            return Err(arg_err(format!("ElementSize {n}, where the ElementType packs {packs} bytes")));
        }
        Ok(Self { size: packs, fields })
    }

    fn type_names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name().to_string()).collect()
    }

    /// An element as PowerShell reads it: a `byte[]`, the one number its
    /// field packs, or an array of several.
    fn to_ps(&self, element: &[u8]) -> PsResult<PsObject> {
        match self.fields.as_slice() {
            [] => out_bytes(element),
            [field] => field.read(element),
            fields => {
                let mut values = Vec::with_capacity(fields.len());
                let mut at = 0;
                for field in fields {
                    values.push(field.read(&element[at..at + field.size()])?);
                    at += field.size();
                }
                PsArray(values).into_ps()
            }
        }
    }

    /// The bytes of an element a script gave: a `byte[]` or a string of the
    /// element's size, or a number, or an array of one number per field.
    fn to_bytes(&self, value: &PsObject) -> PsResult<Vec<u8>> {
        let mut packed = Vec::with_capacity(self.size);
        match self.fields.as_slice() {
            [] => packed.extend_from_slice(&bytes(value)?),
            [field] => field.write(value, &mut packed)?,
            fields => {
                let values = Vec::<PsObject>::from_ps(value)?;
                if values.len() != fields.len() {
                    return Err(arg_err(format!("{} values for an element of {} fields", values.len(), fields.len())));
                }
                for (field, value) in fields.iter().zip(&values) {
                    field.write(value, &mut packed)?;
                }
            }
        }
        if packed.len() != self.size {
            return Err(arg_err(format!("{} bytes for an element of {}", packed.len(), self.size)));
        }
        Ok(packed)
    }
}

/// What a cmdlet names beside the element; the arena's defaults fill what it
/// leaves out.
struct ForkShape {
    alignment: Option<u64>,
    shared: bool,
    chunk_bytes: Option<u64>,
    fanout: Option<u64>,
    root_slots: Option<u64>,
    max_records: Option<u64>,
    max_nodes: Option<u64>,
    max_chunks: Option<u64>,
    compact_percent: Option<u32>,
}

impl ForkShape {
    fn config(&self, element_size: usize) -> PsResult<ArenaConfig> {
        let defaults = ArenaConfig::for_element(element_size, 1);
        let pick = |given: Option<u64>, default: usize, what: &str| match given {
            Some(n) => size(n, what),
            None => Ok(default),
        };
        Ok(ArenaConfig {
            element_size,
            element_align: pick(self.alignment, defaults.element_align, "the alignment")?,
            chunk_bytes: pick(self.chunk_bytes, defaults.chunk_bytes, "the chunk bytes")?,
            fanout: pick(self.fanout, defaults.fanout, "the fanout")?,
            root_slots: pick(self.root_slots, defaults.root_slots, "the root slots")?,
            max_records: pick(self.max_records, defaults.max_records, "the record ceiling")?,
            max_nodes: pick(self.max_nodes, defaults.max_nodes, "the node ceiling")?,
            max_chunks: pick(self.max_chunks, defaults.max_chunks, "the chunk ceiling")?,
            compact_percent: match self.compact_percent {
                Some(percent) => percent,
                None => defaults.compact_percent,
            },
            shared: self.shared,
        })
    }
}

/// The refusal of a call on a fork handle a freeze or a share used up.
fn used_up() -> PsError {
    PsError::new(ErrorCategory::InvalidOperation, "SubEthaUsedUp", "a freeze or a share used this fork handle up".to_string())
}

/// The refusal of an index at or past a handle's length.
fn past_the_end(index: u64) -> PsError {
    PsError::new(ErrorCategory::InvalidArgument, "SubEthaOutOfRange", format!("index {index} is at or past the length"))
}

/// The elements from `start` for `count` positions below `len`, packed end to
/// end, each read through `get`.
fn packed_range<'a>(
    start: u64,
    count: u64,
    len: u64,
    mut get: impl FnMut(u64) -> Result<Option<&'a [u8]>, ArenaError>,
) -> PsResult<Vec<u8>> {
    let end = start.saturating_add(count).min(len);
    let mut packed = Vec::new();
    for i in start..end {
        match get(i) {
            Ok(Some(element)) => packed.extend_from_slice(element),
            Ok(None) => break,
            Err(e) => return Err(op_err("reading the elements", e)),
        }
    }
    Ok(packed)
}

/// Append one element to a fork handle: its index, or `$null` when the
/// arena is full.
fn fork_push(h: &mut RawHandle, element: &[u8]) -> PsResult<Option<u64>> {
    let index = h.len();
    match h.push(element) {
        Ok(()) => Ok(Some(index)),
        Err(ArenaError::Full(_)) => Ok(None),
        Err(e) => Err(op_err("appending", e)),
    }
}

/// Fixed-size elements in shared memory behind handles that fork in one
/// step, so a snapshot of everything a handle holds costs one 16-byte swap
/// whatever it holds.
///
/// `Handle()` makes a `SubEtha.ForkHandle`, which `Fork()` splits in two
/// that share every element until one of them writes. `Freeze()` turns a
/// handle into a `SubEtha.ForkSnapshot` nobody writes, which `Publish(slot)`
/// names in a root slot for any process to `Attach(slot)`. An arena made
/// with Shared also takes `SubEtha.SharedForkHandle`s, several of which
/// write the same elements at once across threads and processes.
///
/// Elements cross as a `byte[]` of ElementSize, or, given an ElementType,
/// as the numbers its fields pack: `Get` returns a number for one field and
/// an array for several, and `Set` and `Push` take the same. The type is
/// this object's reading of the bytes and is not stored in the files, so
/// every process must name the same one.
#[psclass(name = "SubEtha.ForkArena", mode = proxy)]
pub struct ForkArena {
    /// The file the arena's header lives in; its pools' files sit beside it.
    pub path: String,
    /// Bytes per element.
    pub element_size: u64,
    /// The number type of each field of an element, empty when elements
    /// cross as bytes.
    pub element_type: Vec<String>,
    /// Whether the arena takes shared fork handles.
    pub shared: bool,
    /// The root slots snapshots and shared handles are published in.
    pub root_slots: u64,
    #[psfield(skip)]
    inner: RawForkArena,
    #[psfield(skip)]
    element: Arc<ElementForm>,
}

/// How a cmdlet reaches the arena's files.
#[derive(Clone, Copy)]
enum Obtain {
    Create,
    Open,
    Reset,
}

impl ForkArena {
    fn obtain(path: String, element_size: Option<u64>, element_type: &[String], shape: &ForkShape, how: Obtain) -> PsResult<Self> {
        let element = ElementForm::new(element_size, element_type)?;
        let config = shape.config(element.size)?;
        let inner = match how {
            Obtain::Create => RawForkArena::create(&path, config),
            Obtain::Open => RawForkArena::open(&path, config),
            Obtain::Reset => RawForkArena::reset(&path, config),
        }
        .map_err(|e| open_err("the fork arena", &path, e))?;
        Ok(Self {
            path,
            element_size: element.size as u64,
            element_type: element.type_names(),
            shared: inner.is_shared(),
            root_slots: inner.root_slots() as u64,
            inner,
            element: Arc::new(element),
        })
    }
}

/// What one sweep of a fork arena did.
#[psclass(name = "SubEtha.ForkSweep")]
#[derive(Clone, Default)]
pub struct ForkSweep {
    /// Records whose holder process was gone, released.
    pub dead_holders: u64,
    /// Free walks a dead process left, finished.
    pub walks_finished: u64,
    /// Records no live holder or root slot reached, freed.
    pub unreachable: u64,
    /// Nodes and chunks whose owner record was gone, freed.
    pub orphans: u64,
}

/// What a fork arena holds right now.
#[psclass(name = "SubEtha.ForkInUse")]
#[derive(Clone, Default)]
pub struct ForkInUse {
    /// Token records in use.
    pub records: u64,
    /// Table nodes in use.
    pub nodes: u64,
    /// Chunks in use.
    pub chunks: u64,
}

/// The operations of a `SubEtha.ForkArena`.
#[psmethods]
impl ForkArena {
    /// A new, empty fork handle with a record of its own.
    pub fn handle(&self) -> PsResult<ForkHandle> {
        let raw = self.inner.handle().map_err(|e| op_err("making a fork handle", e))?;
        Ok(ForkHandle::wrap(raw, &self.element))
    }

    /// A reader of the snapshot published in root slot `slot`, or `$null`
    /// when nothing is published there. A slot holding a shared handle is
    /// refused: `AttachShared` takes one.
    pub fn attach(&self, slot: u64) -> PsResult<Option<ForkSnapshot>> {
        let found = self.inner.attach(size(slot, "the root slot")?).map_err(|e| op_err("attaching to the snapshot", e))?;
        Ok(found.map(|raw| ForkSnapshot::wrap(raw, &self.element)))
    }

    /// A shared fork handle of this process on the shared handle published
    /// in root slot `slot`, or `$null` when nothing is published there. A
    /// slot holding a snapshot is refused: `Attach` reads one.
    pub fn attach_shared(&self, slot: u64) -> PsResult<Option<SharedForkHandle>> {
        let found =
            self.inner.attach_shared(size(slot, "the root slot")?).map_err(|e| op_err("attaching to the shared handle", e))?;
        Ok(found.map(|raw| SharedForkHandle::wrap(raw, &self.element)))
    }

    /// Releases what dead processes held, frees what nothing live reaches,
    /// and frees nodes and chunks whose owner record has gone.
    pub fn sweep(&self) -> PsResult<ForkSweep> {
        let found = self.inner.sweep().map_err(|e| op_err("sweeping the fork arena", e))?;
        Ok(ForkSweep {
            dead_holders: found.dead_holders as u64,
            walks_finished: found.walks_finished as u64,
            unreachable: found.unreachable as u64,
            orphans: found.orphans as u64,
        })
    }

    /// The records, nodes and chunks in use right now. The counts walk the
    /// pools, so this is for watching what the arena retains, not a fast
    /// path.
    pub fn in_use(&self) -> PsResult<ForkInUse> {
        let (records, nodes, chunks) = self.inner.in_use().map_err(|e| op_err("counting the fork arena", e))?;
        Ok(ForkInUse { records: records as u64, nodes: nodes as u64, chunks: chunks as u64 })
    }

    /// Releases that failed while the collector freed a handle in this
    /// process.
    pub fn drop_failures(&self) -> PsResult<u64> {
        Ok(self.inner.drop_failures())
    }
}

/// A writable view of a fork arena's elements. Calls from several threads
/// take turns.
///
/// `Fork()` splits it in two that share every element until one of them
/// writes; a write copies only the chunk it lands in and the table nodes
/// above it. `Freeze()` and `Share()` turn it into a snapshot or a shared
/// handle, after which every call but `Dispose()` is refused with
/// SubEthaUsedUp. `Dispose()` releases its record.
#[psclass(name = "SubEtha.ForkHandle", mode = proxy)]
pub struct ForkHandle {
    /// Bytes per element.
    pub element_size: u64,
    #[psfield(skip)]
    inner: Claim<Option<RawHandle>>,
    #[psfield(skip)]
    element: Arc<ElementForm>,
}

impl ForkHandle {
    fn wrap(raw: RawHandle, element: &Arc<ElementForm>) -> Self {
        Self { element_size: element.size as u64, inner: Claim::new(Some(raw)), element: Arc::clone(element) }
    }

    /// Run `f` on the handle, one call at a time. Nothing in `f` converts a
    /// value for the host, so a call waiting on the claim waits only on the
    /// handle's own work.
    fn with<T>(&self, f: impl FnOnce(&mut RawHandle) -> PsResult<T>) -> PsResult<T> {
        match self.inner.claim().as_mut() {
            Some(raw) => f(raw),
            None => Err(used_up()),
        }
    }

    /// The handle, leaving this object used up.
    fn take(&self) -> PsResult<RawHandle> {
        self.inner.claim().take().ok_or_else(used_up)
    }
}

/// The operations of a `SubEtha.ForkHandle`.
#[psmethods]
impl ForkHandle {
    /// How many elements the handle holds.
    pub fn count(&self) -> PsResult<u64> {
        self.with(|h| Ok(h.len()))
    }

    /// Whether a freeze or a share used the handle up.
    pub fn used_up(&self) -> PsResult<bool> {
        Ok(self.inner.claim().is_none())
    }

    /// Element `index`, or `$null` at or past the length.
    pub fn get(&self, index: u64) -> PsResult<Option<PsObject>> {
        let found = self.with(|h| Ok(h.get(index).map_err(|e| op_err("reading the element", e))?.map(<[u8]>::to_vec)))?;
        found.map(|element| self.element.to_ps(&element)).transpose()
    }

    /// Writes `value` over element `index`, for this handle alone: what it
    /// shares with a fork is copied first. An index at or past the length
    /// is refused with SubEthaOutOfRange.
    pub fn set(&self, index: u64, value: PsObject) -> PsResult<()> {
        let element = self.element.to_bytes(&value)?;
        self.with(|h| match h.set(index, &element) {
            Ok(true) => Ok(()),
            Ok(false) => Err(past_the_end(index)),
            Err(e) => Err(op_err("writing the element", e)),
        })
    }

    /// Appends `value` and returns its index, or `$null` when the arena is
    /// full.
    pub fn push(&self, value: PsObject) -> PsResult<Option<u64>> {
        let element = self.element.to_bytes(&value)?;
        self.with(|h| fork_push(h, &element))
    }

    /// Appends a run of values in one call, stopping when the arena is
    /// full, and returns how many landed.
    pub fn push_many(&self, values: Vec<PsObject>) -> PsResult<u64> {
        let elements = values.iter().map(|value| self.element.to_bytes(value)).collect::<PsResult<Vec<Vec<u8>>>>()?;
        self.with(|h| {
            for (landed, element) in elements.iter().enumerate() {
                if fork_push(h, element)?.is_none() {
                    return Ok(landed as u64);
                }
            }
            Ok(elements.len() as u64)
        })
    }

    /// Takes the last element off and returns it, or `$null` when there is
    /// none.
    pub fn pop(&self) -> PsResult<Option<PsObject>> {
        let taken = self.with(|h| {
            let Some(last) = h.len().checked_sub(1) else {
                return Ok(None);
            };
            let element = h.get(last).map_err(|e| op_err("reading the element", e))?.map(<[u8]>::to_vec);
            h.pop();
            Ok(element)
        })?;
        taken.map(|element| self.element.to_ps(&element)).transpose()
    }

    /// Keeps the first `len` elements; a longer `len` changes nothing.
    pub fn truncate(&self, len: u64) -> PsResult<()> {
        self.with(|h| {
            h.truncate(len);
            Ok(())
        })
    }

    /// The elements of the `count` positions from `start`, packed end to end
    /// in one `byte[]`, stopping at the length.
    pub fn read_range(&self, start: u64, count: u64) -> PsResult<PsObject> {
        let packed = self.with(|h| {
            let h: &RawHandle = h;
            packed_range(start, count, h.len(), |i| h.get(i))
        })?;
        out_bytes(&packed)
    }

    /// Splits into two handles holding the same elements, by one 16-byte
    /// swap: nothing is copied until either writes, and neither sees what
    /// the other writes after this.
    pub fn fork(&self) -> PsResult<ForkHandle> {
        let forked = self.with(|h| h.fork().map_err(|e| op_err("forking", e)))?;
        Ok(ForkHandle::wrap(forked, &self.element))
    }

    /// Stops writing: what this handle holds becomes a snapshot, which any
    /// process attaches to once it is published, and this handle is used
    /// up.
    pub fn freeze(&self) -> PsResult<ForkSnapshot> {
        let frozen = self.take()?.freeze().map_err(|e| op_err("freezing", e))?;
        Ok(ForkSnapshot::wrap(frozen, &self.element))
    }

    /// Turns this handle into a shared one, which several threads and
    /// processes write at once, in an arena made with Shared; this handle is
    /// used up. In an arena made without it this is refused and the handle
    /// is kept.
    pub fn share(&self) -> PsResult<SharedForkHandle> {
        let taken = {
            let mut held = self.inner.claim();
            if held.as_ref().is_some_and(|raw| !raw.is_shared()) {
                return Err(arg_err("the arena was made without Shared; the handle is kept"));
            }
            held.take()
        };
        let shared = taken.ok_or_else(used_up)?.share().map_err(|e| op_err("sharing", e))?;
        Ok(SharedForkHandle::wrap(shared, &self.element))
    }

    /// Takes elements `start` up to `end` of `source`, another handle of the
    /// same arena, as this handle's own; both must hold `end` elements.
    pub fn merge(&self, source: PsProxy<ForkHandle>, start: u64, end: u64) -> PsResult<()> {
        source.with(|from| {
            if std::ptr::eq(self, from) {
                return Err(arg_err("a handle merges from another handle"));
            }
            // Two merges in opposite directions claim the pair in one order.
            let (mut into, held) = if std::ptr::from_ref(&self.inner) < std::ptr::from_ref(&from.inner) {
                let into = self.inner.claim();
                (into, from.inner.claim())
            } else {
                let held = from.inner.claim();
                (self.inner.claim(), held)
            };
            let (Some(into), Some(held)) = (into.as_mut(), held.as_ref()) else {
                return Err(used_up());
            };
            into.merge(held, start, end).map_err(|e| op_err("merging", e))
        })?
    }

    /// Copies what this handle reaches into nodes and chunks of a fresh
    /// record, so ancestors nothing else keeps are freed. A handle does this
    /// on its own at the arena's CompactPercent.
    pub fn compact(&self) -> PsResult<()> {
        self.with(|h| h.compact().map_err(|e| op_err("compacting", e)))
    }
}

/// What a fork handle held when it froze, written by nobody: a frozen
/// handle, or a reader of one another process published.
///
/// `Thaw()` starts a writable handle from it, and `Publish(slot)` names it
/// in a root slot, where any process's `Attach(slot)` reads it. `Dispose()`
/// releases its record.
#[psclass(name = "SubEtha.ForkSnapshot", mode = proxy)]
pub struct ForkSnapshot {
    /// Bytes per element.
    pub element_size: u64,
    #[psfield(skip)]
    inner: RawFrozen,
    #[psfield(skip)]
    element: Arc<ElementForm>,
}

impl ForkSnapshot {
    fn wrap(raw: RawFrozen, element: &Arc<ElementForm>) -> Self {
        Self { element_size: element.size as u64, inner: raw, element: Arc::clone(element) }
    }
}

/// The operations of a `SubEtha.ForkSnapshot`.
#[psmethods]
impl ForkSnapshot {
    /// How many elements the snapshot holds.
    pub fn count(&self) -> PsResult<u64> {
        Ok(self.inner.len())
    }

    /// Element `index`, or `$null` at or past the length.
    pub fn get(&self, index: u64) -> PsResult<Option<PsObject>> {
        let found = self.inner.get(index).map_err(|e| op_err("reading the element", e))?;
        found.map(|element| self.element.to_ps(element)).transpose()
    }

    /// The elements of the `count` positions from `start`, packed end to end
    /// in one `byte[]`, stopping at the length.
    pub fn read_range(&self, start: u64, count: u64) -> PsResult<PsObject> {
        let packed = packed_range(start, count, self.inner.len(), |i| self.inner.get(i))?;
        out_bytes(&packed)
    }

    /// A writable fork handle starting from this snapshot, under a record of
    /// its own.
    pub fn thaw(&self) -> PsResult<ForkHandle> {
        let thawed = self.inner.thaw().map_err(|e| op_err("thawing", e))?;
        Ok(ForkHandle::wrap(thawed, &self.element))
    }

    /// Publishes this snapshot in root slot `slot`, where any process
    /// attaches to it. The slot holds it until the next publish there, past
    /// this object's disposal.
    pub fn publish(&self, slot: u64) -> PsResult<()> {
        self.inner.publish(size(slot, "the root slot")?).map_err(|e| op_err("publishing the snapshot", e))
    }
}

/// One of several handles that write the same elements of a shared fork
/// arena at once, across threads and processes, each under a record of its
/// own.
///
/// A write claims the chunk it lands in and waits only on another writer's
/// one write there; a read never waits. Give each thread its own handle
/// with `ShareAgain()`: calls on one handle take turns. `Publish(slot)`
/// names the elements in a root slot, where another process's
/// `AttachShared(slot)` takes a handle on them, and `Fork()` hands out a
/// `SubEtha.ForkHandle` holding what they held once the writes in flight
/// had finished.
#[psclass(name = "SubEtha.SharedForkHandle", mode = proxy)]
pub struct SharedForkHandle {
    /// Bytes per element.
    pub element_size: u64,
    #[psfield(skip)]
    inner: Claim<RawSharedHandle>,
    #[psfield(skip)]
    element: Arc<ElementForm>,
}

impl SharedForkHandle {
    fn wrap(raw: RawSharedHandle, element: &Arc<ElementForm>) -> Self {
        Self { element_size: element.size as u64, inner: Claim::new(raw), element: Arc::clone(element) }
    }
}

/// The operations of a `SubEtha.SharedForkHandle`.
#[psmethods]
impl SharedForkHandle {
    /// How many elements the shared handle holds.
    pub fn count(&self) -> PsResult<u64> {
        self.inner.claim().len().map_err(|e| op_err("reading the length", e))
    }

    /// Element `index`, or `$null` at or past the length, read without
    /// waiting on a writer.
    pub fn get(&self, index: u64) -> PsResult<Option<PsObject>> {
        let mut element = vec![0u8; self.element.size];
        let found = self.inner.claim().get(index, &mut element).map_err(|e| op_err("reading the element", e))?;
        if !found {
            return Ok(None);
        }
        self.element.to_ps(&element).map(Some)
    }

    /// Writes `value` over element `index`, for every handle on these
    /// elements. An index at or past the length is refused with
    /// SubEthaOutOfRange.
    pub fn set(&self, index: u64, value: PsObject) -> PsResult<()> {
        let element = self.element.to_bytes(&value)?;
        match self.inner.claim().set(index, &element) {
            Ok(true) => Ok(()),
            Ok(false) => Err(past_the_end(index)),
            Err(e) => Err(op_err("writing the element", e)),
        }
    }

    /// Appends `value` and returns its index, or `$null` when the arena is
    /// full.
    pub fn push(&self, value: PsObject) -> PsResult<Option<u64>> {
        let element = self.element.to_bytes(&value)?;
        match self.inner.claim().push(&element) {
            Ok(index) => Ok(Some(index)),
            Err(ArenaError::Full(_)) => Ok(None),
            Err(e) => Err(op_err("appending", e)),
        }
    }

    /// A fork handle holding what these elements held once every write in
    /// flight had finished; the shared handle goes on.
    pub fn fork(&self) -> PsResult<ForkHandle> {
        let forked = self.inner.claim().fork().map_err(|e| op_err("forking", e))?;
        Ok(ForkHandle::wrap(forked, &self.element))
    }

    /// Another shared fork handle on the same elements, under a record of
    /// its own, for another thread.
    pub fn share_again(&self) -> PsResult<SharedForkHandle> {
        let again = self.inner.claim().share_again().map_err(|e| op_err("sharing again", e))?;
        Ok(SharedForkHandle::wrap(again, &self.element))
    }

    /// Publishes the shared handle in root slot `slot`, where another
    /// process takes a handle on it with `AttachShared`.
    pub fn publish(&self, slot: u64) -> PsResult<()> {
        let slot = size(slot, "the root slot")?;
        self.inner.claim().publish(slot).map_err(|e| op_err("publishing the shared handle", e))
    }

    /// Copies into the shared record what its ancestors own and it reaches,
    /// so ancestors nothing else holds are freed. Writers go on throughout.
    pub fn compact(&self) -> PsResult<()> {
        self.inner.claim().compact().map_err(|e| op_err("compacting", e))
    }
}

/// Obtains the forkable arena at Path, creating it when no process has;
/// with Reset, makes it afresh over whatever was there.
///
/// # Examples
///
/// `$arena = New-SubEthaForkArena -Path C:\ipc\fork -ElementType Int64`
#[cmdlet(verb = "New", noun = "SubEthaForkArena", alias = "New-SEForkArena", output = ["SubEtha.ForkArena"])]
#[derive(Default)]
pub struct NewSubEthaForkArena {
    /// The file the arena's header lives in; its pools' files sit beside it.
    #[param(mandatory, position = 0)]
    pub path: String,
    /// Bytes per element, which ElementType can name instead.
    #[param]
    pub element_size: Option<u64>,
    /// The number type of each field of an element, packed little-endian
    /// end to end: Int64, Double, Byte and the rest. Left out, elements
    /// cross as byte[].
    #[param]
    pub element_type: Vec<String>,
    /// The alignment of an element, a power of two; 1 when left out.
    #[param(validate_with = power_of_two_count)]
    pub alignment: Option<u64>,
    /// Make the arena for shared fork handles.
    #[param]
    pub shared: bool,
    /// Bytes a chunk's elements may take, a power of two from 256 to
    /// 65,536; 4096 when left out.
    #[param]
    pub chunk_bytes: Option<u64>,
    /// Children per table node, a power of two from 16 to 256; 64 when left
    /// out.
    #[param]
    pub fanout: Option<u64>,
    /// Root slots to publish snapshots and shared handles in; 8 when left
    /// out.
    #[param]
    pub root_slots: Option<u64>,
    /// The most token records the arena holds at once; 65,536 when left
    /// out.
    #[param]
    pub max_records: Option<u64>,
    /// The most table nodes the arena holds at once; 1,048,576 when left
    /// out.
    #[param]
    pub max_nodes: Option<u64>,
    /// The most chunks the arena holds at once; 1,048,576 when left out.
    #[param]
    pub max_chunks: Option<u64>,
    /// This process's own setting: the copies a handle has made of what its
    /// ancestors own, as a percentage of the chunks it reaches, at which its
    /// next write compacts it; 100 when left out.
    #[param]
    pub compact_percent: Option<u32>,
    /// Make the arena afresh, removing what was there, for a caller that
    /// knows no other handle is using it.
    #[param]
    pub reset: bool,
}

impl Cmdlet for NewSubEthaForkArena {
    fn process(&mut self, ps: &Pipeline<'_>) -> PsResult<()> {
        let path = full_path(ps, &self.path)?;
        let shape = ForkShape {
            alignment: self.alignment,
            shared: self.shared,
            chunk_bytes: self.chunk_bytes,
            fanout: self.fanout,
            root_slots: self.root_slots,
            max_records: self.max_records,
            max_nodes: self.max_nodes,
            max_chunks: self.max_chunks,
            compact_percent: self.compact_percent,
        };
        let how = if self.reset { Obtain::Reset } else { Obtain::Create };
        ps.write(ForkArena::obtain(path, self.element_size, &self.element_type, &shape, how)?)
    }
}

/// Attaches to the forkable arena at Path, which must exist with the
/// layout it was made with.
///
/// # Examples
///
/// `$arena = Open-SubEthaForkArena -Path C:\ipc\fork -ElementType Int64`
#[cmdlet(verb = "Open", noun = "SubEthaForkArena", alias = "Open-SEForkArena", output = ["SubEtha.ForkArena"])]
#[derive(Default)]
pub struct OpenSubEthaForkArena {
    /// The file the arena's header lives in.
    #[param(mandatory, position = 0)]
    pub path: String,
    /// Bytes per element, which ElementType can name instead.
    #[param]
    pub element_size: Option<u64>,
    /// The number type of each field of an element, as New-SubEthaForkArena
    /// takes it.
    #[param]
    pub element_type: Vec<String>,
    /// The alignment the arena was made with; 1 when left out.
    #[param(validate_with = power_of_two_count)]
    pub alignment: Option<u64>,
    /// The arena was made for shared fork handles.
    #[param]
    pub shared: bool,
    /// The chunk bytes the arena was made with; 4096 when left out.
    #[param]
    pub chunk_bytes: Option<u64>,
    /// The fanout the arena was made with; 64 when left out.
    #[param]
    pub fanout: Option<u64>,
    /// The root slots the arena was made with; 8 when left out.
    #[param]
    pub root_slots: Option<u64>,
    /// The record ceiling the arena was made with; 65,536 when left out.
    #[param]
    pub max_records: Option<u64>,
    /// The node ceiling the arena was made with; 1,048,576 when left out.
    #[param]
    pub max_nodes: Option<u64>,
    /// The chunk ceiling the arena was made with; 1,048,576 when left out.
    #[param]
    pub max_chunks: Option<u64>,
    /// This process's own compaction setting; 100 when left out.
    #[param]
    pub compact_percent: Option<u32>,
}

impl Cmdlet for OpenSubEthaForkArena {
    fn process(&mut self, ps: &Pipeline<'_>) -> PsResult<()> {
        let path = full_path(ps, &self.path)?;
        let shape = ForkShape {
            alignment: self.alignment,
            shared: self.shared,
            chunk_bytes: self.chunk_bytes,
            fanout: self.fanout,
            root_slots: self.root_slots,
            max_records: self.max_records,
            max_nodes: self.max_nodes,
            max_chunks: self.max_chunks,
            compact_percent: self.compact_percent,
        };
        ps.write(ForkArena::obtain(path, self.element_size, &self.element_type, &shape, Obtain::Open)?)
    }
}

/// Removes the forkable arena's header file at Path and its pools' files
/// beside it, and writes how many were removed and how many were not there.
/// A removal the operating system refuses is an error naming the first file
/// refused. An arena still open keeps its mappings until it is disposed.
///
/// # Examples
///
/// `Remove-SubEthaForkArena -Path C:\ipc\fork`
#[cmdlet(verb = "Remove", noun = "SubEthaForkArena", supports_should_process, alias = "Remove-SEForkArena", output = ["SubEtha.UnlinkReport"])]
#[derive(Default)]
pub struct RemoveSubEthaForkArena {
    /// The file the arena's header lives in.
    #[param(mandatory, position = 0)]
    pub path: String,
}

impl Cmdlet for RemoveSubEthaForkArena {
    fn process(&mut self, ps: &Pipeline<'_>) -> PsResult<()> {
        let path = full_path(ps, &self.path)?;
        if !ps.should_process(&path, "Remove the fork arena's files")? {
            return Ok(());
        }
        let report: UnlinkReport = unlinked("the fork arena's files", RawForkArena::unlink(&path))?;
        ps.write(report)
    }
}
