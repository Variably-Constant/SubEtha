---
title: "Shared Region"
weight: 30
---

# SharedRegion&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/bump_+_Treiber_free_list-ABA_safe-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)

Cross-process typed slot allocator backed by an MMF. Bump-pointer
allocation plus an ABA-safe Treiber-stack free list for reuse.
Hands out position-independent `OffsetPtr<T>` (a `u32`
index) that resolves to a `T` slot across processes.

> **The "typed cross-process arena at lock-free cost"
> primitive.** allocate at **48.11 ns** vs `Mutex<Vec>` arena
> 88.90 ns (**1.85x faster**). alloc_free_cycle at **19.62 ns**
> vs 75.37 ns (**3.84x faster**). get at **1.79 ns** vs 17.02 ns
> (**9.5x faster**). Architectural lever: typed cross-process
> arena + position-independent OffsetPtr + generation-parity
> safe-after-free.

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **`T: Copy + 'static`**: fixed-size slots.
- **Bump-pointer + free-list**: new allocations bump if no free
  slots; freed slots go to Treiber stack and reuse before bump.
- **ABA-safe via counter-packed pointer**: free-list head is
  `(counter, index)` in one AtomicU64; CAS the packed value.
- **OffsetPtr<T>** is a u32 index. Cross-process safe; same
  index resolves to same slot in any handle. It carries no
  generation, so a pointer kept past `free` reads whatever the slot
  holds next.
- **Slots are read and written plainly.** `allocate` and `free` are
  lock-free, but `get`, `set` and `free` copy a whole `T` with no
  synchronization of their own, so a `get` racing a `set` of the same
  slot can tear. A record read while it is written belongs in a
  [Shared Slab](../specialized/shared-slab/).
- **Capacity fixed at create**.
- **`create` obtains, `reset` truncates**: `create(path, capacity)`
  initializes an empty region only when the path does not yet exist,
  and otherwise attaches with allocated slots and the free list
  intact, so outstanding `OffsetPtr`s stay resolvable - racing
  creators all reach the same region. A region built with a
  different capacity or payload type is a `LayoutMismatch`.
  `reset(path, capacity)` truncates and reinitializes, invalidating
  every outstanding pointer; on Windows it succeeds only once every
  process has unmapped the region.
- **Cross-process backed by MMF.**

---

## Bench evidence

Bench harness: `crates/subetha-cxc/benches/shared_region.rs`. Captured
2026-06-02 on Windows 11 / Zen+ R7 2700, Criterion with
`--sample-size=15 --warm-up-time=1 --measurement-time=2`.

| Op | `SharedRegion<u64>` (mmf) | `Mutex<Vec<u64>>` arena | Relative |
|---|---:|---:|---|
| allocate (bump path) | **48.11 ns** | 88.90 ns | **1.85x faster** |
| alloc_free_cycle (Treiber free path) | **19.62 ns** | 75.37 ns | **3.84x faster** |
| get (resolve OffsetPtr) | **1.79 ns** | 17.02 ns | **9.5x faster** |

### Reading the trade-offs

1. **allocate 1.85x faster.** One atomic fetch_add (bump) +
   optional Treiber CAS pop. Mutex baseline: lock + Vec push +
   unlock or lock + free-list pop + slot reuse + unlock.
2. **alloc_free_cycle 3.84x faster.** The free-list hot path:
   one Treiber-push + one Treiber-pop. Pure CAS dominates over
   mutex lock/unlock.
3. **get 9.5x faster.** One unaligned read at a known slot
   offset vs Mutex lock + Vec index + unlock. The lock-free
   read scales to N concurrent readers.

### Rule 3b bench audit

- **Fair contender**: `Mutex<Vec<T>>` + `Mutex<Vec<usize>>`
  free-list is the textbook in-process typed arena. Identical
  protocol shape.
- **No `thread::spawn` inside `b.iter`**: single-threaded.
  Multi-thread concurrent allocate correctness in source
  unit tests.
- **Sizing**: 1024 slots for cycle bench; recreated per
  measurement window for the pure-bump allocate.
- **MMF lifecycle managed**: create + ops + drop + remove_file.

### What the numbers do not show

- **Cross-process arena allocation**: any process can allocate
  from the same region. OffsetPtrs resolve identically in
  every process.
- **Concurrent readers of settled slots**: a get writes nothing
  but the sidecar's sample, so readers don't serialize. The mutex
  baseline does.

---

## Worked examples

### Allocate + use + free

```rust
use subetha_cxc::SharedRegion;

let r: SharedRegion<u64> = SharedRegion::create("/tmp/r.bin", 1024).unwrap();
let ptr = r.allocate(42).unwrap();
assert_eq!(r.get(ptr).unwrap(), 42);
r.set(ptr, 100).unwrap();
r.free(ptr).unwrap();
```

### Cross-process arena

```rust
use subetha_cxc::SharedRegion;
use subetha_cxc::shared_region::OffsetPtr;

// Process A:
let r: SharedRegion<u64> = SharedRegion::create("/tmp/r.bin", 1024).unwrap();
let ptr = r.allocate(0xCAFE_BABE).unwrap();
let raw = ptr.index;   // the raw u32 slot index (a pub field)

// Process B (raw shipped via any IPC):
let r: SharedRegion<u64> = SharedRegion::open("/tmp/r.bin", 1024).unwrap();
let ptr_b = OffsetPtr::new(raw);
assert_eq!(r.get(ptr_b).unwrap(), 0xCAFE_BABE);
```

---

## Use case patterns

### Pattern: cross-process object pool

Allocate typed objects from a shared region; OffsetPtr is the
cross-process handle. Free returns slots to the Treiber stack.

### Pattern: substrate for linked structures

`SharedGraph` keeps its nodes and edges in two regions, linked by
index. Cross-process pointer encoding via OffsetPtr.

### Pattern: position-independent index store

A region of `OffsetPtr<T>` is a cross-process pointer table;
indices stable across processes that map the same file.

---

## Known limitations

- **Bounded capacity at create**: no auto-grow.
- **`T: Copy`**: pointer-bearing T needs region indirection.
- **Bump-pointer never reclaims beyond free list**: a
  region that bumps once cannot un-bump (only free slots
  reuse via the Treiber stack); `clear()` resets both, for a
  caller with no other thread using the region.
- **The free-list counter is 32 bits**: an ABA needs a CAS stalled
  across exactly 2^32 pushes and pops.
- **Cross-process backed by MMF.**

---

## Common pitfalls

- **Operating on a stale OffsetPtr.** After `free`, the slot
  may be reused, and nothing flags it: the pointer is a bare index, so
  `get` returns whatever the slot holds next. Drop a pointer when its
  slot is freed.

- **Reading a slot while it is written.** `get` and `set` copy the
  value plainly, so a read racing a write of that slot can tear. The
  allocator's lock-free protocol covers `allocate` and `free`, not the
  slots' contents.

- **Sizing the region too small.** Once bump hits capacity and
  free list is empty, `allocate` returns `Full`. Plan for
  worst-case live count.

---

## References

- Source: `crates/subetha-cxc/src/shared_region.rs` (unit tests
  covering allocate / get / set / free, free-list reuse, the exhausted
  mark, cross-handle visibility, disk persistence, and concurrent
  allocation).
- Bench: `crates/subetha-cxc/benches/shared_region.rs` (allocate,
  a refused allocate, alloc_free_cycle, get vs `Mutex<Vec>` arena).
- Consumer: [Shared Graph](../specialized/shared-graph/) - separate
  node and edge regions.
- Consumer: [K-Tower Cascade](../coordination-types/k-tower-cascade/) - each
  cascade level reads a SharedRegion slot.
- Sibling primitive: [Offset Pointer](../pointers/offset-ptr/) - the
  u32 handle type returned by allocate.
