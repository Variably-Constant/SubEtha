---
weight: 40
---

# Cells

Cross-process variants of the in-memory cell shape. Each holds a
fixed-size payload with no allocator coupling; a reader never waits on
a writer.

## `SharedCell`

Single-value mutable cell holding up to `PAYLOAD_BYTES = 56` bytes,
which any number of processes write and read at once. A write fills a
buffer that is not current and makes it current with one
compare-and-swap of the head.

```rust,no_run
pub fn create(path: impl AsRef<Path>) -> Result<Self, SharedCellError>;  // attaches if the path exists
pub fn open(path: impl AsRef<Path>) -> Result<Self, SharedCellError>;
pub fn reset(path: impl AsRef<Path>) -> Result<Self, SharedCellError>;   // truncates and zeroes

pub fn get(&self) -> T;
pub fn load(&self) -> (u64, T);
pub fn set(&self, value: T) -> u64;
pub fn compare_and_set(&self, seen: u64, value: T) -> Result<u64, u64>;
pub fn version(&self) -> u64;
```

`create` initializes a zeroed cell only when the path does not yet
exist, and otherwise attaches with the current value and generation in
place - racing creators all reach the same cell. A region built for
a different payload type is a `LayoutMismatch`. `reset` truncates
and reinitializes; on Windows it succeeds only once every process
has unmapped the region.

`T` is required to be `Copy + 'static` and to fit in `PAYLOAD_BYTES`.
The read path is:

```text
loop:
    h1 = head.load(Acquire)
    payload = copy the buffer h1 names
    h2 = head.load(Acquire)
    if h1 == h2: return payload    // no publish landed during the copy
    // otherwise retry
```

Op kinds: `OP_GET = 1`, `OP_SET = 2`.

Canonical doc:
[Shared Cell](cells/shared-cell/).

## `SharedOnceCell`

The one-shot init analog. Once-only publication with
`get_or_init`-style semantics across processes. A caller that finds
the cell empty copies its value into a free slot, the header line's
inline slot first for a value of 32 bytes or less, and one swap of the
cell's winner word publishes the first; no caller waits on another's
producer. `get_or_fetch` runs a producer under the cell's one fetch
claim and returns `Fetch::Pending` to any other caller.

The states `SharedOnceCellDyn::state` reports:

```rust,no_run
pub const STATE_EMPTY: u8 = 0;
pub const STATE_INITIALIZING: u8 = 1;
pub const STATE_INITIALIZED: u8 = 2;
```

Constructor:

```rust,no_run
pub fn create(path: impl AsRef<Path>) -> Result<Self, SharedOnceError>;  // attaches if the path exists
pub fn open(path: impl AsRef<Path>) -> Result<Self, SharedOnceError>;
pub fn reset(path: impl AsRef<Path>) -> Result<Self, SharedOnceError>;   // truncates; re-arms the once
```

Each caller copies into a slot it took with its own swap and marks
it filled; the winner word, swapped once from zero, names the slot
every reader reads. A slot whose copier is gone is freed by the next
caller that needs one, and a caller waits only while every slot is
mid-copy by a live caller.

`ONCE_PAYLOAD_BYTES` caps the value's size, `ONCE_INLINE_BYTES` the
size the header line's inline slot holds, and `ONCE_SLOTS` is the
count of slot lines. Op kinds use
the `cell` module: `OP_GET = 1`, `OP_SET = 2`.

Canonical doc:
[Shared Once Cell](cells/shared-once-cell/).

## Picking between them

| Need | Primitive |
|---|---|
| Mutable shared state across processes, payload fits in 56 B | `SharedCell` |
| One-shot init across processes | `SharedOnceCell` |

## See also

- [Role-pair selection](../../how-to/role-pair-selection.md) -
  the shared-mutable-cell role pair.
