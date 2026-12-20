---
title: "Shared Cell"
weight: 10
---

# SharedCell&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/publish-one_CAS_of_the_head-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)
![Payload](https://img.shields.io/badge/payload-up_to_56_bytes-informational)

Cross-process single-value cell that any number of processes write and
read at once, none waiting on another. A write fills a buffer that is
not current and makes it current with one compare-and-swap of the head;
a read copies the buffer the head names and checks the head again, so a
reader never sees a torn value and a writer that dies mid-write costs
one buffer, not the cell.

> **The "snapshot-able cross-process struct cell" primitive.** When
> a producer wants to publish a small struct (config, transform,
> world-state header) such that readers in other processes always
> see a consistent snapshot, SharedCell is the lock-free answer.

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **`T: Copy + 'static`**. A stable `#[repr(C)]` layout is the
  caller's responsibility for cross-language and cross-version use.
- **Payload size up to `PAYLOAD_BYTES = 56`, alignment up to 8.**
  `create` and `open` return `PayloadTooLarge` for anything else. Bigger
  structs use [Shared Slab](../specialized/shared-slab/) or a custom
  layout.
- **Any number of writers and readers.** Racing `set`s each land in
  turn; of racing `compare_and_set`s on one generation exactly one
  lands.
- **A reader never waits on a writer.** It retries only when a publish
  landed during its copy.
- **A write can wait in one case**: a write that claims a buffer waits
  only while every buffer but the current one is held by a live writer
  mid-copy or by a live handle's pair. Pairs come from the first
  `OWNED_BUFFERS = 12` of `BUFFERS = 16`, which leaves it the other
  four.
- **A dead writer costs its buffers.** A claim records its process's
  pid and start time, and a write that finds no free buffer takes over
  one whose holder is gone, by a compare-and-swap from that exact
  holder word.
- **`create` obtains, `reset` truncates.** `create(path)` initializes
  an empty cell only when the path does not yet exist, and otherwise
  attaches with the current value and generation in place; a region
  built for a different payload type is a `LayoutMismatch`. `reset`
  truncates and reinitializes, and on Windows succeeds only once every
  process has unmapped the region.
- **Durability via `flush` / `flush_async`.**
- **Cross-process backed by MMF.** The file is `CELL_FILE_SIZE` = 4096
  bytes.

---

## Table of contents

- [What it is](#what-it-is)
- [The protocol](#the-protocol)
- [Layout](#layout)
- [API](#api)
- [Worked examples](#worked-examples)
- [Bench evidence](#bench-evidence)
- [Use case patterns](#use-case-patterns)
- [Known limitations](#known-limitations)
- [Common pitfalls](#common-pitfalls)
- [References](#references)

---

## What it is

`SharedCell<T>` is an MMF-backed single-value cell with consistent
cross-process snapshot semantics. The head word holds, in its low
eleven bits, where the current value lies from the start of the region
and, above them, the generation: how many publishes have landed.

```mermaid
graph TB
    W[Writer]
    B[a buffer that is not current]
    H[head: offset and generation]
    C[the current buffer]
    R[Reader]

    W -- "1: fill" --> B
    W -- "2: one CAS: head names it" --> H
    R -- "1: load" --> H
    R -- "2: copy" --> C
    R -- "3: load again, retry if it moved" --> H

    classDef writer fill:#1e3a5f,stroke:#5b9bd5,color:#e8f1f5
    classDef state fill:#1f4a3a,stroke:#5cb85c,color:#e8f5e8
    classDef reader fill:#5a3a1f,stroke:#d5a05b,color:#f5ede0

    class W writer
    class B,H,C state
    class R reader
```

---

## The protocol

**A write through an owned pair.** The first thread to write through a
handle claims a pair of buffers for that handle, the hot pair when it
is free, and keeps them while the handle lives. Its writes fill
whichever of the two it did not publish last, which is never current,
and publish it with one compare-and-swap of the head.

**Any other write** takes a buffer that is not current by a
compare-and-swap of its claim word from zero to its holder word, loads
the head again so a buffer made current since it looked is never
written, copies the value in, makes the buffer current with one
compare-and-swap of the head, and frees the claim.

**A read** loads the head, copies the value at the offset it holds, and
loads the head again. The generation moves on every publish and a
buffer is filled only while it is not current, so an unchanged head
means the copy is whole.

---

## Layout

| Lines | Holds |
|---|---|
| 1 | `CellHeader`: magic, value size, buffer count; read when a handle attaches |
| 2 | The hot lines: the head and the two hot buffers, each value's size rounded up to 8 bytes |
| 1 | The hot buffers' claim words, on a line no read touches |
| 14 | Overflow buffers, each a claim word and a value, for writers that find both hot buffers held |

A value of 24 bytes or less keeps both hot buffers in the head's own
line, and a larger one keeps the first there and the second in the next
line, so no hot buffer crosses a line. The file is padded to 4096 bytes.

---

## API

| Call | What it does |
|---|---|
| `SharedCell::<T>::create(path)` | Obtain the cell: initialize when the path does not yet exist, else attach. |
| `SharedCell::<T>::reset(path)` | Truncate and reinitialize. |
| `SharedCell::<T>::open(path)` | Attach to a cell that must exist. |
| `cell.set(value) -> u64` | Make `value` current, after any publish that lands first; the generation it landed at. |
| `cell.compare_and_set(seen, value) -> Result<u64, u64>` | Make `value` current if the generation is still `seen`: `Ok` with the new generation, or `Err` with the generation that landed first, in which case `value` was never visible. |
| `cell.load() -> (u64, T)` | The current value and the generation that made it current. |
| `cell.get() -> T` | The current value. |
| `cell.version() -> u64` | How many publishes have landed. |
| `cell.flush()` / `cell.flush_async()` | Push to disk and wait; schedule a writeback (on Windows only partly asynchronous). |

`SharedCellError` is `LayoutMismatch(Mismatch)` / `PayloadTooLarge` /
`NotInitialized` / `IoError(std::io::Error)`.

---

## Worked examples

### Cross-process struct publication

```rust
use subetha_cxc::shared_cell::SharedCell;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
struct Config {
    version: u32,
    sample_rate: u32,
    buffer_size: u32,
}

// Process A: publish.
let cell: SharedCell<Config> = SharedCell::create("/tmp/cfg.bin").unwrap();
cell.set(Config { version: 1, sample_rate: 48000, buffer_size: 1024 });

// Process B: subscribe.
let reader: SharedCell<Config> = SharedCell::open("/tmp/cfg.bin").unwrap();
let cfg = reader.get();
assert_eq!(cfg.sample_rate, 48000);
```

### An update that depends on what it read

```rust
use subetha_cxc::shared_cell::SharedCell;

let cell: SharedCell<u64> = SharedCell::create("/tmp/counter.bin").unwrap();
loop {
    let (generation, value) = cell.load();
    if cell.compare_and_set(generation, value + 1).is_ok() {
        break;
    }
}
```

### Generations

```rust
use subetha_cxc::shared_cell::SharedCell;

let cell: SharedCell<u64> = SharedCell::create("/tmp/generations.bin").unwrap();
let before = cell.version();
cell.set(1);
cell.set(2);
assert_eq!(cell.version(), before + 2);
```

Each publish advances the generation by one.

---

## Bench evidence

Bench: `crates/subetha-cxc/benches/shared_cell.rs`, run with
`cargo bench -p subetha-cxc --bench shared_cell`. It times `get` and
`set` of a 24-byte struct against `std::sync::RwLock` holding the same
struct, the same two calls at 32, 48 and 52 bytes, one read from each
of 512 cells in turn (more lines than L1 holds, so each read comes from
L2), reads while another thread sets as fast as it can, and writes while
three threads read as fast as they can.

---

## Use case patterns

### Pattern: cross-process configuration cell

A config struct that all child processes need to read. A master
writes via `set`; children open and call `get` on each loop iteration.
No IPC channel; no daemon process; just the MMF.

### Pattern: snapshot of small world-state

Game / simulation tick state (camera transform, time-of-day,
weather flags) published every frame. Renderer / audio / network
threads in separate processes read the current snapshot.

### Pattern: leader's view of cluster topology

A leader process writes the current cluster topology (small fixed-
size record); followers read on demand.

### Pattern: telemetry headline

A monitor cell that holds the latest summary metrics (current
RPS, last-update timestamp, error flag). An external monitor process
reads it.

---

## Known limitations

- **56-byte payload limit**: larger T are rejected at create with
  `PayloadTooLarge`.
- **`Copy + 'static` bound**: types with Drop or an unstable layout
  need a serialization layer.
- **A read retries while publishes keep landing during its copy**: a
  reader makes progress whenever a copy finishes between two publishes,
  and no writer blocks it.
- **Open rejects a mismatched T size**: opening a 16-byte struct file
  via `SharedCell<u32>::open` returns `LayoutMismatch`. The type
  identity is not encoded; size is the only check.
- **No on-disk durability until flush**: visibility is immediate
  via the MMF mapping; durable persistence requires flush.

---

## Common pitfalls

- **A read-modify-write through `get` and `set`.** Each `set` lands
  whole, but the second writer's value replaces the first's. Use `load`
  and `compare_and_set` when a write depends on what it read.

- **Sending a `SharedCell<T>` reference across processes.** The
  reference is process-local; cross-process visibility is achieved
  via opening the same path with `SharedCell::open`.

- **Holding many handles that write.** Each handle whose thread writes
  owns a pair of buffers while it lives, up to the `OWNED_BUFFERS`
  there are; a writer past them claims a buffer per write.

- **Treating `version()` as a clock.** It is a per-cell count of
  publishes. Ordering across cells needs a
  [Shared Fence Clock](../locks/shared-fence-clock/) or similar.

---

## References

- Source: `crates/subetha-cxc/src/shared_cell.rs`.
- Bench: `crates/subetha-cxc/benches/shared_cell.rs` (get and set at
  24 to 52 bytes against `RwLock`, a read across cold cells, and reads
  and writes under contention).
- Sibling primitive: [Shared Atomic](../atomics/shared-atomic/) - for
  cross-process atomic ops on primitive widths. SharedAtomic
  for fetch_add semantics; SharedCell for struct snapshots.
- Sibling primitive: [Shared Once Cell](shared-once-cell/) -
  for write-once initialization across processes.
- Sibling primitive: [Offset Pointer](../pointers/offset-ptr/) - the
  foundational MMF-backed pointer.
