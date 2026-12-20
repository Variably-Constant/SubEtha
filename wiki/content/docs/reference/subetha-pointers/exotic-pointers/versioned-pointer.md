---
title: "Versioned Pointer"
weight: 120
---

# VersionedPointer&lt;T&gt;, HlcVersionedPointer&lt;T&gt;, VectorClockPointer&lt;T, N&gt;, HybridLogicalClock, VectorClock&lt;N&gt;, VersionedChain&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![VersionedPointer](https://img.shields.io/badge/VersionedPointer-16_bytes-informational)
![HlcVersionedPointer](https://img.shields.io/badge/HlcVersionedPointer-24_bytes-informational)
![VectorClockPointer](https://img.shields.io/badge/VectorClockPointer-8+8N_bytes-informational)
![Scope](https://img.shields.io/badge/Scope-in--process-yellow)

Time-travel pointers for MVCC snapshot isolation, immutable
trees, and distributed causal ordering. Three pointer flavors
share a common shape `(version, target)`:

| Type | Version field | Use case |
|---|---|---|
| `VersionedPointer<T>` | `u64` (monotonic) | Local MVCC, snapshot isolation |
| `HlcVersionedPointer<T>` | `HybridLogicalClock(physical, logical)` | Distributed (HLC, CockroachDB-style) |
| `VectorClockPointer<T, N>` | `VectorClock([u64; N])` | Per-node causal ordering, concurrent-update detection (Riak-style) |

Plus `VersionedChain<T>`: a linked-list of `VersionNode<T>`s
that retains all historical versions for time-travel reads.

> **The "what was the value at time T" primitive.** Same
> architectural shape as MVCC databases, immutable persistent
> data structures, distributed CRDT systems - exposed here as
> typed primitives with bench-verified semantics.

**Constraints (read first):**

- **In-process only.** All targets are `Arc<T>`, so a version
  chain lives in one process's heap. Cross-process versioned
  storage is an MMF-backed substrate rather than this pointer.
- **`VersionedPointer::replace` panics on non-monotonic version.**
  MVCC requires strictly increasing versions; calling
  `replace(new_target, v)` where `v <= self.version` panics with
  a "monotonic" message. Compare against `version()` first if
  non-monotonic transitions need recovery.
- **`VersionedChain::push` panics on non-monotonic version.**
  Same contract as `replace` but for the chain head.
- **Wall-clock dependency in `HybridLogicalClock::now()`.** Uses
  `SystemTime::now()` (microseconds since UNIX epoch). On systems
  with clock skew or non-monotonic wall clock the `now()`
  constructor produces non-monotonic values; use `advance()` /
  `merge()` to recover the HLC's monotonicity contract.
- **`VectorClock<N>` is const-generic on node count.** Changing
  the node count requires changing the type; the type system
  cannot mix `VectorClock<3>` with `VectorClock<4>`. Workloads
  with dynamic node-count must pick a maximum at compile time.
- **`VectorClockPointer::read_at` returns `None` for concurrent
  events.** Concurrent (incomparable) events are surfaced as
  `None` rather than silently ordered; this is the architectural
  feature that distinguishes `VectorClock` from a single
  timestamp. Callers must handle the `None` case as "we don't
  know which came first."
- **`VersionedChain` is unbounded.** Every `push` adds a node
  retained by Arc-chain. There is no compaction or GC; callers
  bound history externally if memory is a concern. Time-travel
  reads at deep snapshots cost O(depth-from-head) per query.

---

## Table of contents

- [What they are](#what-they-are)
- [Choosing the right pointer](#choosing-the-right-pointer)
- [Memory layout](#memory-layout)
- [The HLC cascade](#the-hlc-cascade)
- [Vector clocks and concurrent detection](#vector-clocks-and-concurrent-detection)
- [VersionedChain time-travel](#versionedchain-time-travel)
- [API at a glance](#api-at-a-glance)
- [Worked example](#worked-example)
- [Benchmark results](#benchmark-results)
- [Use case patterns](#use-case-patterns)
- [Known limitations (verified)](#known-limitations-verified)
- [Common pitfalls](#common-pitfalls)

---

## What they are

`VersionedPointer<T>` - the simplest case, monotonic u64
versions:

```rust
pub struct VersionedPointer<T> {
    version: u64,
    target: Arc<T>,
}
```

`HybridLogicalClock` - a cascade of physical + logical:

```rust
pub struct HybridLogicalClock {
    pub physical: u64,    // wall-clock microseconds since UNIX epoch
    pub logical:  u64,    // monotonic counter, breaks ties
}
```

`HlcVersionedPointer<T>` - pointer + HLC:

```rust
pub struct HlcVersionedPointer<T> {
    clock: HybridLogicalClock,
    target: Arc<T>,
}
```

`VectorClock<const N: usize>` - per-node counters:

```rust
pub struct VectorClock<const N: usize> {
    pub clock: [u64; N],
}
```

`VectorClockPointer<T, const N: usize>` - pointer + per-node
clock:

```rust
pub struct VectorClockPointer<T, const N: usize> {
    clock: VectorClock<N>,
    target: Arc<T>,
}
```

`VersionedChain<T>` - linked-list of historical versions, its head
swapped atomically (a push installs its node with a compare-and-swap,
and a read walks from the head it loaded):

```rust
pub struct VersionedChain<T: Clone> {
    head: SwapCellOption<VersionNode<T>>,
}
```

## Choosing the right pointer

```mermaid
flowchart TD
    Q1{Is this a distributed<br/>system?} --> NO[No: single process<br/>or single node]
    Q1 --> YES[Yes: multiple processes<br/>or nodes]
    NO --> Q2{Need time-travel<br/>history?}
    Q2 -->|yes| VC[VersionedChain&lt;T&gt;<br/>retains all versions]
    Q2 -->|no| VP[VersionedPointer&lt;T&gt;<br/>current version only]
    YES --> Q3{Can concurrent events<br/>be totally ordered<br/>by wall clock + tiebreak?}
    Q3 -->|yes, accept HLC bound| HLC[HlcVersionedPointer&lt;T&gt;<br/>physical + logical]
    Q3 -->|no, need causal order<br/>with concurrent detection| VEC[VectorClockPointer&lt;T, N&gt;<br/>per-node counters]

    classDef question fill:#fbbf24,stroke:#92400e,color:#1f2937
    classDef pick fill:#059669,stroke:#065f46,color:#ffffff
    classDef neutral fill:#1e3a8a,stroke:#1e40af,color:#ffffff
    class Q1,Q2,Q3 question
    class VP,VC,HLC,VEC pick
    class NO,YES neutral
```

| Workload | Pick | Why |
|---|---|---|
| Single-process MVCC, current-only reads | `VersionedPointer<T>` | Smallest; a visibility check costs 1.30x a raw `u64` compare |
| Single-process MVCC + time-travel reads | `VersionedChain<T>` | Persists historical lineage; `fork()` shares it |
| Distributed system, ordered events with potential tick collisions | `HlcVersionedPointer<T>` | Logical counter resolves same-microsecond ties |
| Distributed system, must detect concurrent updates | `VectorClockPointer<T, N>` | `causal_cmp` returns `None` on concurrent |

## Memory layout

```mermaid
flowchart LR
    subgraph VP["VersionedPointer (16 bytes)"]
      V0["bytes 0..8<br/>version (u64)"]
      T0["bytes 8..16<br/>Arc&lt;T&gt;"]
    end
    subgraph HLC["HlcVersionedPointer (24 bytes)"]
      P1["bytes 0..8<br/>physical (u64)"]
      L1["bytes 8..16<br/>logical (u64)"]
      T1["bytes 16..24<br/>Arc&lt;T&gt;"]
    end
    subgraph VCK["VectorClockPointer&lt;T,3&gt; (32 bytes)"]
      C0["bytes 0..8<br/>clock[0]"]
      C1["bytes 8..16<br/>clock[1]"]
      C2["bytes 16..24<br/>clock[2]"]
      T2["bytes 24..32<br/>Arc&lt;T&gt;"]
    end

    classDef v fill:#1e3a8a,stroke:#1e40af,color:#ffffff
    classDef p fill:#7c3aed,stroke:#5b21b6,color:#ffffff
    classDef ptr fill:#059669,stroke:#065f46,color:#ffffff
    class V0,P1,L1,C0,C1,C2 v
    class T0,T1,T2 ptr
```

VectorClockPointer's storage scales with `N` (8 bytes per node
plus 8 for the Arc). Const-generic so the size is known at
compile time.

## The HLC cascade

`HybridLogicalClock` lexicographic compare. For
`(physical_a, logical_a)` vs `(physical_b, logical_b)`,
`a <= b` holds when `physical_a < physical_b`, or when both
physical values are equal and `logical_a <= logical_b`. When
physical timestamps differ, only the physical compare runs.
When they collide, the logical counter
disambiguates. The architectural value: high-frequency event
streams produce many events per microsecond tick; the logical
counter prevents tied physical timestamps from being
collapsed into a single point.

`HybridLogicalClock::advance(new_physical)`:

```mermaid
flowchart TD
    A([advance new_physical]) --> B{new_physical &gt;<br/>self.physical?}
    B -->|yes| C[Self physical = new_physical<br/>logical = 0]
    B -->|no| E{self.logical ==<br/>u64::MAX?}
    E -->|no| D[Self physical = self.physical<br/>logical = self.logical + 1]
    E -->|yes| F[panic<br/>checked_advance returns None]

    classDef startend fill:#0e7490,stroke:#0e7490,color:#ffffff
    classDef decision fill:#fbbf24,stroke:#92400e,color:#1f2937
    classDef action fill:#1e40af,stroke:#1e3a8a,color:#ffffff
    classDef refusal fill:#b91c1c,stroke:#7f1d1d,color:#ffffff
    class A startend
    class B,E decision
    class C,D action
    class F refusal
```

`merge(received, local_physical)` takes the max of the three
physical values and steps the logical counter of the clock holding
that max, the larger of the two when both do; a `local_physical`
ahead of both restarts logical at 0. This is the canonical HLC
receiver-side update used by CockroachDB and YugabyteDB. No reading
orders after a logical counter at `u64::MAX`, so a step from there
panics in `advance` and `merge`, in every build, and
`checked_advance` and `checked_merge` return `None`.

## Vector clocks and concurrent detection

`VectorClock<N>` is N per-node monotonic counters.
`causal_cmp(other)` returns:

| Outcome | Meaning |
|---|---|
| `Some(Less)` | every component <=, at least one < (self happens-before other) |
| `Some(Greater)` | every component >=, at least one > (other happens-before self) |
| `Some(Equal)` | every component equal (same event) |
| `None` | incomparable: some component <, another > (concurrent) |

The `None` case is the architectural distinguisher. A single
timestamp can't represent "we don't know which came first";
VectorClock does. Workloads needing CRDT-style merge or
last-writer-wins conflict detection use this directly.

## VersionedChain time-travel

```mermaid
flowchart LR
    H[head] --> V3["VersionNode v=3<br/>value=30"]
    V3 -- older --> V2["VersionNode v=2<br/>value=20"]
    V2 -- older --> V1["VersionNode v=1<br/>value=10"]
    V1 -- older --> N[None]

    classDef head fill:#0e7490,stroke:#0e7490,color:#ffffff
    classDef node fill:#1e3a8a,stroke:#1e40af,color:#ffffff
    classDef sentinel fill:#6b7280,stroke:#374151,color:#ffffff
    class H head
    class V3,V2,V1 node
    class N sentinel
```

`read_at(snapshot_version)` walks newest-first until it finds
a node with `version <= snapshot_version`. O(depth-from-head)
linear walk. The architectural value is not speed (BTreeMap
beats this by ~22-50x at depths 50-100; see bench) but **persistent historical
lineage**: `fork()` clones one `Arc` and retains the entire
chain at that point, allowing snapshot forks that BTreeMap
cannot express without a full copy.

## API at a glance

<details open>
<summary><b>VersionedPointer&lt;T&gt;</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `new(target, version)` | `const fn(Arc<T>, u64) -> Self` | Constructor |
| `version()` | `const fn(&self) -> u64` | The version |
| `target()` | `fn(&self) -> &Arc<T>` | Borrow the target |
| `visible_at(snap)` | `const fn(&self, u64) -> bool` | `version <= snap` |
| `read_at(snap)` | `fn(&self, u64) -> Option<&T>` | Target when visible |
| `replace(new_target, new_version)` | `fn(&mut self, ..) -> u64` | Panics if `new_version <= version` |

</details>

<details open>
<summary><b>HybridLogicalClock</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `new(physical, logical)` | `const fn(u64, u64) -> Self` | Manual constructor |
| `now()` | `fn() -> Self` | Wall-clock physical, logical=0 |
| `advance(new_physical)` | `fn(&self, u64) -> Self` | Increment logical or jump physical; panics when logical is at `u64::MAX` and physical does not move |
| `checked_advance(new_physical)` | `fn(&self, u64) -> Option<Self>` | `advance`, or `None` where it panics |
| `merge(received, local_physical)` | `fn(&self, &Self, u64) -> Self` | Receiver-side HLC update; panics when the logical counter it steps is at `u64::MAX` |
| `checked_merge(received, local_physical)` | `fn(&self, &Self, u64) -> Option<Self>` | `merge`, or `None` where it panics |
| `Ord` / `PartialOrd` | manual impl | Lexicographic compare (physical, then logical) |

</details>

<details open>
<summary><b>HlcVersionedPointer&lt;T&gt;</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `new(target, clock)` | `const fn(Arc<T>, HybridLogicalClock) -> Self` | Constructor |
| `clock()` | `const fn(&self) -> HybridLogicalClock` | Copy the clock |
| `target()` | `fn(&self) -> &Arc<T>` | Borrow the target |
| `visible_at(snap)` | `fn(&self, HybridLogicalClock) -> bool` | Lexicographic compare |
| `read_at(snap)` | `fn(&self, HybridLogicalClock) -> Option<&T>` | Target when visible |

</details>

<details>
<summary><b>VectorClock&lt;N&gt;</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `zero()` | `const fn() -> Self` | All-zero clock |
| `increment(node_idx)` | `fn(&mut self, usize)` | Bump one node's counter; panics when it is at `u64::MAX` |
| `checked_increment(node_idx)` | `fn(&self, usize) -> Option<Self>` | The clock with one node bumped, or `None` when that counter is at `u64::MAX` |
| `causal_cmp(other)` | `fn(&self, &Self) -> Option<Ordering>` | `None` = concurrent |
| `merge(other)` | `fn(&self, &Self) -> Self` | Pointwise max |

</details>

<details>
<summary><b>VectorClockPointer&lt;T, N&gt;</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `new(target, clock)` | `const fn(Arc<T>, VectorClock<N>) -> Self` | Constructor |
| `clock()` | `fn(&self) -> VectorClock<N>` | Copy the clock |
| `target()` | `fn(&self) -> &Arc<T>` | Borrow the target |
| `read_at(snapshot)` | `fn(&self, VectorClock<N>) -> Option<&T>` | `None` on concurrent/future |

</details>

<details>
<summary><b>VersionedChain&lt;T: Clone&gt;</b></summary>

| Method | Signature | Notes |
|---|---|---|
| `new()` / `default()` | constructors | Empty chain |
| `fork()` | `fn(&self) -> Self` | A second chain sharing this one's history, one `Arc` clone |
| `push(value, new_version)` | `fn(&self, T, u64)` | Panics if non-monotonic |
| `read_at(snap)` | `fn(&self, u64) -> Option<T>` | O(depth) walk; clones value |
| `current()` | `fn(&self) -> Option<(u64, T)>` | Latest pair |
| `len()` | `fn(&self) -> usize` | O(depth) walk |
| `is_empty()` | `fn(&self) -> bool` | O(1) head check |

</details>

## Worked example

```rust
use std::sync::Arc;
use subetha_pointers::versioned_pointer::{
    HlcVersionedPointer, HybridLogicalClock,
    VectorClock, VectorClockPointer,
    VersionedChain, VersionedPointer,
};

// Pattern 1: VersionedPointer for current-version MVCC.
let mut p = VersionedPointer::new(Arc::new("hello".to_string()), 100);
assert!(p.visible_at(150));
assert!(!p.visible_at(99));
p.replace(Arc::new("world".to_string()), 101);
assert_eq!(p.version(), 101);

// Pattern 2: HLC for distributed tie-breaking.
let local = HybridLogicalClock::new(1000, 5);
let received = HybridLogicalClock::new(1000, 8);
let merged = local.merge(&received, 1000);
// Same microsecond on both sides; logical bumps past the max.
assert_eq!(merged.physical, 1000);
assert_eq!(merged.logical, 9);

// Pattern 3: VectorClock detects concurrent updates.
let a = VectorClock::<3> { clock: [1, 0, 0] };  // node 0 has an event
let c = VectorClock::<3> { clock: [0, 0, 1] };  // node 2 has an event
assert_eq!(a.causal_cmp(&c), None);  // CONCURRENT - neither precedes
let merged_vc = a.merge(&c);
assert_eq!(merged_vc.clock, [1, 0, 1]);  // pointwise max

// Pattern 4: VersionedChain time-travel.
let chain = VersionedChain::<u64>::new();
chain.push(10, 1);
chain.push(20, 2);
chain.push(30, 3);
assert_eq!(chain.read_at(2), Some(20));  // mid-history read
assert_eq!(chain.read_at(99), Some(30)); // post-history read returns head
assert_eq!(chain.read_at(0), None);      // pre-history read returns None
```

## Benchmark results

Bench: `crates/subetha-pointers/benches/versioned_bloom.rs`
(`versioned_*`, `hlc_*`, `vector_clock_*` groups). Measured on
Windows 11 Pro 10.0.26200 on an AMD Ryzen 9 7900X, built for the
x86-64 baseline, with Criterion's defaults (3 s warm-up, 100 samples
over 5 s; middle estimate of each [low, mid, high] triple), while
other work kept 3.8 of the machine's 24 hardware threads busy. All
workloads scan 1024 entries unless noted.

### Visibility scan: VersionedPointer costs 1.30x a raw u64 compare

| Workload | Time | Per-entry | Ratio |
|---|---:|---:|---:|
| `versioned.visibility_scan/native_u64_compare` | 455 ns | 0.44 ns | baseline |
| `versioned.visibility_scan/versioned_pointer` | 592 ns | 0.58 ns | 1.30x slower |

On this host the visibility check through `VersionedPointer` costs
about 0.13 ns more per entry than the raw `u64` compare. What that
buys is the version and the target's `Arc` travelling together, with
`replace` refusing a version that does not grow.

### Chain time-travel: BTreeMap wins below the head, chain wins at the head and on lineage

100-element chain / BTreeMap. Time-travel reads at three depths:

| Workload | Chain | BTreeMap | Faster |
|---|---:|---:|---:|
| `read_at_head` (depth 1) | 11.1 ns | 12.8 ns | chain 1.15x |
| `read_at_mid` (depth 50) | 184.8 ns | 8.4 ns | **BTreeMap 22.1x** |
| `read_at_root` (depth 100) | 375.1 ns | 7.5 ns | **BTreeMap 50.2x** |

`VersionedChain::read_at` walks newest-to-oldest via Arc-clone;
each hop is about 3.6 ns. `BTreeMap::range(..=snap).next_back()` is
an O(log n) range-tree descent.

**The architectural value of VersionedChain isn't read cost** -
it is **persistent lineage retention**. `fork()` at any point
keeps the entire history alive through the Arc graph, which a
BTreeMap cannot do without a full copy. Workloads
that fork snapshots, take consistent backups across versions,
or implement CoW history (Git tree-style) use the chain; pure
"latest visible at snapshot" workloads use BTreeMap.

### HLC tie-breaking: cascade resolves same-tick events correctly

1024 events spread across 16 physical ticks (64 events per
tick). Snapshot HLC(8, 32) lands mid-tick.

| Workload | Time | Per-entry | Visible count |
|---|---:|---:|---:|
| `hlc.tie_breaking_scan/native_tuple_compare` | 651 ns | 0.64 ns | correct (545) |
| `hlc.tie_breaking_scan/hlc_pointer` | 563 ns | 0.55 ns | correct (545) |
| `hlc.tie_breaking_scan/single_u64_lossy` | 405 ns | 0.40 ns | **wrong** (576 - overcounts by 31) |

`hlc_pointer` ran **1.16x faster than the tuple baseline** over the
same data; the bench does not isolate why.

The `single_u64_lossy` row is the **correctness diagnostic**:
it uses only the physical timestamps and misclassifies the 31
events past the snapshot in its tick as "visible." Speed is 1.39x
faster than HLC but the answer is wrong. The architectural
value of HLC is the logical counter that breaks tied physical
timestamps; collapsing to a single u64 saves ~28% cost and miscounts
31 events on this query.

### Vector clock causal classification: pays cost to detect concurrent

1024 pairs of 3-node vector clocks with mixed causal /
concurrent relations.

| Workload | Time | Per-pair | Capability |
|---|---:|---:|---|
| `vector_clock.causal_classify/native_max_compare` | 766 ns | 0.75 ns | Loses concurrency detection |
| `vector_clock.causal_classify/vector_clock_cmp` | 1.73 us | 1.69 ns | detects concurrent (None) |
| `vector_clock.causal_classify/vector_clock_pointer_read_at` | 2.26 us | 2.21 ns | scan + read filter |

`vector_clock_cmp` is **2.26x slower than native_max_compare**.
The native compare reduces each clock to its max element and
compares those; this imposes a total order on logically
concurrent events (overcounts ordered relationships by
classifying concurrent events as one-side-less-than the other).

**This is the cost of correctness for distributed causal
ordering.** Workloads that don't need concurrency detection
should not use VectorClock - a u64 or HLC suffices. Workloads
that do (CRDT merge, last-writer-wins with conflict surfacing)
pay ~2x for the typed `causal_cmp` and the architectural
guarantee that concurrent events surface as `None`.

## Use case patterns

<details>
<summary><b>Pattern 1: MVCC snapshot reads</b></summary>

A database transaction at snapshot version V scans a table of
`VersionedPointer<Row>` and reads only `visible_at(V)` rows.
Writes create new pointers with monotonic version assignments;
old pointers stay in the table for concurrent reads at earlier
snapshots until garbage-collected.

</details>

<details>
<summary><b>Pattern 2: distributed event log with HLC ordering</b></summary>

CockroachDB-style: every event is tagged with
`HlcVersionedPointer<Event>` at creation time. The HLC's
physical component reflects approximate wall-clock; the
logical counter resolves ties. Cross-node reads use the
recipient's `merge(received, local_now)` to update the
receiver's local clock.

</details>

<details>
<summary><b>Pattern 3: CRDT merge with concurrent update detection</b></summary>

A distributed key-value store with N nodes uses
`VectorClockPointer<Value, N>` per key. On a write, the writer
increments its node's counter. On a read, the reader compares
the local clock vs the received clock via `causal_cmp`:

- `Less` / `Equal` - apply the received value (causal update)
- `Greater` - keep the local value (stale received)
- `None` - **conflict, apply CRDT merge or last-writer-wins**

The architectural value: the `None` case is detected
explicitly, not hidden behind a lossy total order.

</details>

<details>
<summary><b>Pattern 4: persistent immutable tree with version forks</b></summary>

A version-controlled document store retains all historical
versions via `VersionedChain<DocSnapshot>`. Forking a branch
is `chain.fork()`; both branches share history up to the fork
point, then diverge via per-branch chain pushes.
The Arc graph keeps shared history alive; only the diverged
suffixes consume new memory.

</details>

## Known limitations (verified)

1. **In-process only.** All targets are `Arc<T>`; the version
   data structure is heap-allocated and not portable across
   processes.

2. **`replace` panics on non-monotonic version.** The test
   `versioned_pointer_replace_rejects_non_monotonic` confirms the
   panic; its message names both versions.

3. **`VersionedChain::push` panics on non-monotonic version.**
   Same contract as `replace`; verified by
   `versioned_chain_push_rejects_non_monotonic`.

4. **`HybridLogicalClock::now` reads wall clock.** On systems
   with clock skew (NTP corrections, virtualization, system
   clock changes) the `now` constructor produces non-monotonic
   physical values within the same process. Use `advance` /
   `merge` to recover the HLC's monotonicity contract.

5. **`VectorClock::N` is const-generic.** Mixing nodes with
   different `N` is a type error. Workloads with dynamic node
   counts must pick a maximum (and pad smaller clocks with
   zero) at compile time.

6. **`VectorClockPointer::read_at` returns `None` for
   concurrent.** The caller must handle this distinctly from
   "future event" - both return `None` but they have different
   semantics. Use `causal_cmp` directly when the distinction
   matters.

7. **`VersionedChain` is unbounded.** No compaction or GC;
   every push is retained until the chain is dropped. Memory
   grows linearly with version count. Read cost at depth D is
   ~3.6 ns * D (linear walk). Dropping a chain frees its nodes in
   a loop, on a fixed stack at any length.

8. **`VersionedChain::read_at` is O(depth-from-head).** BTreeMap
   beats it by ~22-50x on read perf at depth 50-100. Choose
   based on architectural need (lineage retention vs read
   speed), not raw throughput.

9. **`VersionedChain::push` retries under contention.** It
   installs the new node with one compare-and-set on the head; a
   push that loses to another rebuilds its node on the new head
   and tries again, and two pushes racing with the same or
   crossing versions panic in whichever lands second. Readers
   take no lock. For high-write-rate workloads, partition across
   multiple chains.

10. **`HybridLogicalClock` ordering is a manual `impl Ord`**
    (lexicographic: `physical.cmp().then(logical.cmp())`). It
    uses `u64::cmp`, which is unsigned and correct across the
    full `0..=u64::MAX` range - there is no signedness or
    wrap-around hazard.

## Common pitfalls

<details>
<summary><b>Pitfall 1: assuming `read_at(None)` means "not found"</b></summary>

`VectorClockPointer::read_at` returns `None` for two cases:

1. **Future event**: the pointer's clock is after the snapshot.
2. **Concurrent event**: the pointer's clock is incomparable
   to the snapshot (some component <, another >).

Both look like `None` but have different semantics. If your
workload needs to distinguish these, use `causal_cmp` directly:

```rust
match ptr.clock().causal_cmp(&snapshot) {
    Some(Ordering::Less | Ordering::Equal) => /* visible */,
    Some(Ordering::Greater) => /* future event */,
    None => /* CONCURRENT - handle specially */,
}
```

</details>

<details>
<summary><b>Pitfall 2: forgetting `HLC::merge` on event receipt</b></summary>

```rust
// WRONG: just take the received clock as-is.
let received = ...;
local_clock = received;  // ignores local progress, breaks HLC invariant
```

The HLC invariant is that the receiver's clock dominates both
the local and received clocks and the local wall clock.
`merge(received, local_physical)` is the canonical update.

</details>

<details>
<summary><b>Pitfall 3: VersionedChain memory growth</b></summary>

```rust
let chain = VersionedChain::<BigBlob>::new();
for v in 1..1_000_000 {
    chain.push(blob.clone(), v);
}
// 1M nodes retained; memory grows linearly.
```

The chain has no built-in compaction. For workloads with
high update rate, either:

- Periodically replace the chain (drop the old one once readers
  have moved past it), or
- Use `VersionedPointer<T>` if only current state matters, or
- Use BTreeMap with explicit eviction below a watermark.

</details>

<details>
<summary><b>Pitfall 4: time-travel performance assumptions</b></summary>

The bench shows BTreeMap is ~22-50x faster than VersionedChain
for time-travel reads below the head. If your workload doesn't need
**persistent lineage** (the ability to `fork()` an entire chain
by cloning one Arc), use BTreeMap instead.

The chain's architectural value is exactly the persistent
forking. Without that requirement, you're paying linear walk
cost for nothing.

</details>

---

[back to subetha-pointers docs](../../)
