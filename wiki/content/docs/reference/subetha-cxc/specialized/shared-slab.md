---
title: "Shared Slab"
weight: 15
---

# SharedSlab&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/per--slot-buffer_pair-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)

Fixed-capacity slab of records, each slot a pair of buffers with a head
naming the current one, addressed by an index the caller chooses.
`set(i, v)` writes a slot, `get(i)` reads one, and a reader racing a
writer of that slot retries rather than seeing a mixture.

> **The "record too large for a cache line, still read without a
> lock" primitive.** `SharedVec` reads without a lock too but caps an
> element at `VEC_PAYLOAD_BYTES` = 56. `SharedRegion` carries records
> of any size but reads and writes a slot plainly, so a concurrent read
> tears. `SharedSlab` is the third point: any record size, the caller's
> own index, and a read that never sees a mixture.

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **`T: Copy + 'static`**. A slot is a byte copy; no `Drop` runs.
- **Any number of writers and readers per slot.** Writers of one slot
  take its claim in turn, each landing whole, and a writer that dies
  holding it is taken over; a reader never waits on a writer. A `get`
  then a `set` is not one step, so a read-modify-write from two
  threads can lose an update.
- **The index is the caller's.** There is no allocator, no free list
  and no length. A caller that persists ids - a write-ahead log
  naming a slot, a snapshot restoring one - keeps addressing them
  itself, and a released id never comes back pointing at another
  record.
- **A slot spans whole cache lines.** A slot is a 16-byte prefix (its
  head and claim words) and two buffers, each holding the record
  rounded up to 8 bytes, the whole rounded up to a multiple of 64. The
  array is 64-byte aligned, so no slot's head shares a line with another
  slot. A 168-byte record takes a 384-byte slot.
- **A multi-line slot keeps the guarantee.** A write fills only the
  buffer the head does not name, and a reader checks the head after its
  copy, so a copy a write overtook is retried whatever its length. Size
  changes the retry cost, not the correctness: a reader retries only
  when a write landed during its copy.
- **A slot nothing has written reads as the zero bit pattern of `T`.**
  There is no occupancy bit. A caller that must tell absent from
  written encodes that in `T`, which a record whose zero value already
  means absent gets for free.
- **Bounded capacity at create**: no auto-grow. Segment and seal.
- **A different record size is a `LayoutMismatch`**: the header carries
  the slot stride, so the same file opened as the wrong type is
  refused rather than returning records sliced at the wrong offset.
- **`open_read_only` maps without write access**: `open` needs a
  read+write file handle, which a consumer of a privileged producer's
  slab does not hold. Reads are identical; `set` returns
  `SlabError::ReadOnly`.
- **Cross-process backed by MMF.**

---

## Bench evidence

A 168-byte record - past `VEC_PAYLOAD_BYTES`, so the case a `SharedVec`
slot cannot carry at all - against `Mutex<Vec<Record>>` and
`RwLock<Vec<Record>>`, single-threaded.

| Op | `SharedSlab` (mmf) | `Mutex<Vec>` | `RwLock<Vec>` | relative |
|---|---:|---:|---:|---|
| set(i, v) | **36.55 ns** | 68.29 ns | 37.43 ns | **1.87x faster than Mutex**, tied with RwLock |
| get(i) | 87.05 ns | **59.96 ns** | **52.96 ns** | **1.45x / 1.64x slower** |
| scattered get | 418.45 ns | **355.27 ns** | n/a | 1.18x slower |

### Reading the trade-offs

1. **Writes win.** A SeqLock write is a version increment, the copy,
   and a second increment. `Mutex` pays a lock and unlock around the
   same copy.
2. **Single-threaded reads lose.** An uncontended `Mutex` read is at
   its best case here, and the SeqLock pays two ordered loads plus a
   validation branch on top of the same copy.
3. **The comparison is single-threaded, which is the baselines' best
   case.** SeqLock reads of distinct slots do not contend; a `Mutex`
   serializes every reader against every writer and every other
   reader. Neither of those shows up in this table.

### Bench audit

- **Fair contenders**: `Mutex<Vec<T>>` (textbook) and `RwLock<Vec<T>>`
  (reader-optimized), both indexing a plain pre-sized `Vec` with no
  indirection the slab does not also have.
- **No surplus work in either arm**: the vector is pre-sized to the
  slab's capacity, so nothing pays a growth reallocation inside the
  measured loop.
- **Sized to the workload the primitive is for**: 168 bytes, chosen
  because a 4-byte record would measure `SharedVec`'s territory and
  flatter the slab's stride.

### What the numbers do not show

- **Cross-process access.** Both baselines are impossible across a
  process boundary; that is the reason to reach for the slab.
- **Concurrent readers.** Reads of distinct slots do not contend, where
  the `Mutex` arm serializes every reader and the `RwLock` arm's readers
  all write its reader count.

---

## API

| Call | Behavior |
|---|---|
| `SharedSlab::<T>::create(path, capacity)` | Obtain the slab: initialize when the path does not yet exist, else attach with live records intact. |
| `SharedSlab::<T>::reset(path, capacity)` | Truncate and reinitialize, discarding every record live peers share. |
| `SharedSlab::<T>::open(path, expected_capacity)` | Attach to an existing slab. |
| `SharedSlab::<T>::open_read_only(path, expected_capacity)` | Attach without write access. |
| `slab.get(i) -> Result<T, SlabError>` | Copy the buffer slot `i`'s head names, retrying only if a write landed during the copy. |
| `slab.set(i, v) -> Result<(), SlabError>` | Write the slot's idle buffer and make it current with one store of the head. |
| `slab.slot_version(i)` | Writes to slot `i`, doubled; even at rest, odd while a writer holds the slot. |
| `slab.capacity()` / `slab.is_writable()` / `slab.flush()` | Slots addressed; whether this mapping may write; msync. |
| `slab_slot_size::<T>()` / `slab_file_size::<T>(capacity)` | Stride of one slot; bytes the file needs. |

`SlabError` is `OutOfBounds` / `LayoutMismatch(Mismatch)` /
`InvalidArgument(&'static str)` / `PayloadTooLarge` / `ReadOnly` /
`IoError`.

---

## Worked examples

### Records past the cache line

```rust
use subetha_cxc::SharedSlab;

// Copy is the whole bound. An array past 32 elements has no Default,
// and the slab does not ask for one.
#[derive(Clone, Copy)]
#[repr(C)]
struct Record { id: u64, payload: [u8; 160] }

let slab: SharedSlab<Record> = SharedSlab::create("/tmp/cells.bin", 1 << 20)?;
slab.set(4211, Record { id: 4211, payload: [7; 160] })?;
let back = slab.get(4211)?;
assert_eq!(back.id, 4211);
```

### Segmenting past one file

Capacity is fixed at create, so a store larger than one segment picks
a slot count per file and addresses by division:

```rust
let seg = index / SLOTS_PER_SEGMENT;
let slot = index % SLOTS_PER_SEGMENT;
segments[seg].get(slot)?
```

---

## Use case patterns

### Pattern: a store whose ids outlive the process

The index is the caller's, so an id written to a log or a snapshot
still names the same record after a restart. A slab is the backing
for a store that hands ids out and takes them back.

### Pattern: a privileged writer with unprivileged readers

The writer holds the read+write handle and calls `set`; readers
attach with `open_read_only` and see every completed write without a
lock and without write access to the file.

---

## Known limitations

- **Bounded capacity at create**: no auto-grow. Segment and seal.
- **No allocator and no length.** Addressing is entirely the
  caller's; a slab does not know which slots are in use.
- **`T: Copy`**: pointer-bearing T needs indirection.

---

## Common pitfalls

- **A read-modify-write from two threads.** Each `set` lands whole, but
  a `get` then a `set` is two steps, and the second writer's value
  replaces the first's. Serialize the writer per slot when a write
  depends on what it read.

- **Reading a slot as an occupancy test.** An unwritten slot reads as
  zeroes, not as an error. Encode absence in `T`.

- **Opening with a different `T`.** The stride comes from
  `size_of::<T>()`, so a mismatch is refused as `LayoutMismatch`
  rather than returning misaligned records.

- **Reaching for a slab where a `SharedVec` fits.** A record of 56
  bytes or fewer with append-plus-index semantics is what `SharedVec`
  is; the slab costs a wider stride to carry the general case.

---

## References

- Source: `crates/subetha-cxc/src/shared_slab.rs`.
- Bench: `crates/subetha-cxc/benches/shared_slab.rs` (get, set and a
  scattered get on a 168-byte record vs `Mutex<Vec>` and
  `RwLock<Vec>`).
- Sibling primitive: [Shared Vec](../shared-vec/) - append-plus-index
  semantics in slots of one or two cache lines, each claimed by one
  compare-and-swap.
- Sibling primitive: [Shared Region](../arenas/shared-region/) -
  records of any size with an allocator and a free list, read and
  written plainly.
- Composed over it:
  [Shared Versioned Slab](../shared-versioned-slab/) - the same slab
  holding a chain of epoch-stamped versions per slot, so a pinned scan
  reads the version it pinned.
