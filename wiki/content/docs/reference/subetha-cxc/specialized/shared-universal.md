---
title: "Shared Universal"
weight: 80
---

# SharedUniversal&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/migration-list_%3C%3E_map-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)

Cross-process set that changes how it stores itself as the workload
changes. It starts as a list, scanned from the front, which is the
cheaper insert into a short set; when membership tests dominate it moves
to a map, probed from the value's hash, whose lookup stays short however
large the set grows. Any number of processes insert, test and migrate at
once, none waiting on another, live or dead, and every handle follows a
move on its next operation.

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **`T: Copy + Eq + 'static`, stored and hashed as its bytes.** `T` must
  be plain data with no padding and no pointer, and every process
  attached to one set must agree on it. Two values are the same element
  when their bytes are.
- **A set on both strategies.** An insert reports whether the value was
  new, and the set holds each value once, as a list and as a map. Of
  several handles adding one value at once, in any processes, exactly
  one is told it was new.
- **Capacity fixed at create.** An insert into a set that holds its
  capacity is refused with `Full`; a set opened with another capacity is
  a `LayoutMismatch`.
- **Nothing migrates on its own.** `migrate_to` moves the set when it is
  called, and `maybe_migrate_by_policy` moves it when the operation
  counts every handle shares cross a ratio the caller gives.
- **Cross-process backed by MMF**: a state file and one table file per
  strategy (see [Files](#files)).

---

## Table of contents

- [What it is](#what-it-is)
- [Rounds and moves](#rounds-and-moves)
- [Files](#files)
- [API](#api)
- [Worked examples](#worked-examples)
- [Bench evidence](#bench-evidence)
- [Use case patterns](#use-case-patterns)
- [Known limitations](#known-limitations)
- [Common pitfalls](#common-pitfalls)
- [References](#references)

---

## What it is

One 64-bit state word, in a state file every handle maps, names the live
table and the round it serves. The set keeps one table per strategy, each
in a file of its own and laid out in one lock-free table format, and lives
in one of them at a time.

```mermaid
graph TB
    S["state word: version, generation, move under way, strategy"]
    L["list table: scanned from the front"]
    M["map table: probed from the value's hash"]
    W[Any process]

    W -- "1: load" --> S
    S -- "names the live table and round" --> L
    S -.-> M
    W -- "2: claim and publish a slot by CAS" --> L

    classDef state fill:#1f4a3a,stroke:#5cb85c,color:#e8f5e8
    classDef table fill:#1e3a5f,stroke:#5b9bd5,color:#e8f1f5
    classDef proc fill:#5a3a1f,stroke:#d5a05b,color:#f5ede0

    class S state
    class L,M table
    class W proc
```

The state word holds the live round's version in bits 63 to 32, its
generation in bits 31 to 16, the move under way in bits 15 to 8, and the
live strategy in bits 7 to 0. A migration or a clear moves the word as a
unit, so a handle that samples it before and after an operation and sees
the same value knows the set stayed in one round.

---

## Rounds and moves

**A round is the set's version.** A clear moves the set to the next round
of the same table, which starts empty where it lies; a migration moves it
to the next round of the other table. Every slot carries the round it was
taken in, so an earlier round's values are stale where they lie, and a
writer stopped across a move cannot publish into the round after.

**Every process writes.** A table's slots are claimed and published by
compare-and-swap, on either strategy, so no insert waits on another.

**A move seals the word first.** `migrate_to` and `clear` set the move
bits with one compare-and-swap of the state word. The move's pass then
gives up every claim still open and, for a migration, copies every value
published before the seal into the next round of the other table; only
then does the word move on to that round. A writer that finds the word
moved under its claim frees the claim, runs the move to its end, and adds
its value in the round after, so no insert is lost while a move runs. A
mover that stops part way leaves a sealed word, and the next operation
that meets it runs the move to its end.

**Any process may migrate.** When another move seals the set first, a
`migrate_to` runs that move to its end and answers
`MigrationRaced { published }` with the word that stands.

**The pair never wraps.** Each move bumps the version, which rolls into
the generation, so the (version, generation) pair is unique across 2^48
moves on one base path. With both at their maximum a migration or a clear
is refused with `VersionExhausted`, because a wrapped pair would make two
different states compare equal.

---

## Files

```text
<base>.state.bin          the state word, the shape, the operation counts
<base>-g{G}-list.bin      generation G's table on the list strategy
<base>-g{G}-map.bin       generation G's table on the map strategy
```

A generation's tables are laid out when the set reaches it: at creation,
and when the version rolls into the next generation. The process that
moves the state word past a generation removes that generation's tables.
A new set starts with its own tables only.

---

## API

| Call | What it does |
|---|---|
| `SharedUniversal::<T>::create(base, capacity)` | Obtain the set: a new one starts empty on the list strategy at generation 0, version 0; one that exists is attached in the round it is in. |
| `SharedUniversal::<T>::open(base, capacity)` | Attach to a set that must exist, at the round its state word names. |
| `SharedUniversal::<T>::reset(base, capacity)` | Truncate the state, remove every table, and start empty on the list strategy; for a caller that knows nobody else maps the set. |
| `SharedUniversal::<T>::unlink(base) -> UnlinkReport` | Remove the state file and every table. A missing file is counted, a refusal counted and the first one named; an open handle keeps its mappings until it drops. |
| `u.insert(value) -> Result<bool, _>` | Add `value`: `true` when it was new, `false` when the set held it. |
| `u.contains(&value) -> Result<bool, _>` | Whether the set holds `value`; counts toward the policy's contains total. |
| `u.len()` / `u.is_empty()` | Values held. A move found part way through is run to its end first, so the count is the set's and not one table's. |
| `u.clear()` | Empty the set by moving it to the next round of its own table. A value added while the clear runs is kept or dropped as a whole. |
| `u.snapshot() -> Result<Vec<T>, _>` | Every value, in no promised order. |
| `u.migrate_to(target)` | Move the set to `target`, carrying every value. Moving to the strategy in force changes nothing. |
| `u.maybe_migrate_by_policy(ratio, min_total_ops)` | Once the shared operation counts pass `min_total_ops`, move to the map when contains calls outnumber inserts by `ratio` or more, and to the list when they do not; `Ok(Some(strategy))` when it moved, `Ok(None)` when it did not. |
| `u.strategy()` / `u.strategy_version()` / `u.strategy_generation()` | The strategy, version and generation the state word names. |
| `u.op_histogram() -> (u64, u64)` | Inserts and contains calls since creation, summed across every handle. |

`UniversalError` is `InvalidStrategy` / `IoError(std::io::Error)` /
`LayoutMismatch(Mismatch)` / `Full` / `VersionExhausted` /
`MigrationRaced { published }`. `Strategy` is re-exported at the crate
root as `UniversalStrategy`. [`RawUniversal`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/raw_universal.rs)
is the same set at an element size chosen at run time, the face the C ABI
uses.

---

## Worked examples

### Manual migration

```rust
use subetha_cxc::{SharedUniversal, UniversalStrategy};

let u: SharedUniversal<u64> = SharedUniversal::create("/tmp/u-manual", 1024).unwrap();
for k in 0..1000u64 {
    assert!(u.insert(k).unwrap());
}
assert!(!u.insert(7).unwrap(), "a value is held once");
u.migrate_to(UniversalStrategy::Map).unwrap();
assert_eq!(u.strategy(), UniversalStrategy::Map);
assert!(u.contains(&999).unwrap());
assert_eq!(u.len().unwrap(), 1000);
```

### Policy-driven migration

```rust
use subetha_cxc::{SharedUniversal, UniversalStrategy};

let u: SharedUniversal<u64> = SharedUniversal::create("/tmp/u-policy", 1024).unwrap();
for k in 0..50u64 { u.insert(k).unwrap(); }
for _ in 0..500 { u.contains(&3).unwrap(); }

// Move to the map once contains calls outnumber inserts two to one and
// the counts pass 100 operations.
let moved = u.maybe_migrate_by_policy(2.0, 100).unwrap();
assert_eq!(moved, Some(UniversalStrategy::Map));
```

### A second process

```rust
use subetha_cxc::SharedUniversal;

// Attaches to the set the first example made, in the round it is in, and
// follows every later move on its next operation.
let u: SharedUniversal<u64> = SharedUniversal::open("/tmp/u-manual", 1024).unwrap();
let held = u.contains(&42).unwrap();
```

---

## Bench evidence

Bench: `crates/subetha-cxc/benches/shared_universal.rs`, run with
`cargo bench -p subetha-cxc --bench shared_universal`. It times the typed
set (`SharedUniversal<u64>`) and the raw one at 8-byte elements: a
`contains` on each strategy with 1024 values held, against a std
`HashSet`; 256 inserts into a set emptied before each batch, on each
strategy and into a `HashSet`; a migration of 1024 values from the list to
the map; a clear; four threads inserting into one map at once, and four
looking up at once; and lookups spread across 128 sets, too many to stay
in cache.

---

## Use case patterns

### Pattern: membership that grows

A dedup filter starts small and insert-heavy, where the list's scan is
cheap, and grows into a lookup-heavy phase. A monitor calls
`maybe_migrate_by_policy` now and then, and the set moves to the map once
the counts show it.

### Pattern: one set across processes

Several processes add to one set and test it; each insert says whether
its value was new, so exactly one process acts on a value however many
saw it. Any of them may migrate, and the others follow on their next
operation.

---

## Known limitations

- **A migration copies every value.** It costs time in proportion to the
  set; migrate when the workload shows it, not on every phase change.
- **A padded `T` reads uninitialized bytes.** Values are stored and hashed
  as their bytes, so a type such as `(u8, u32)` is undefined behavior to
  store, and two equal values can hash differently. Use integers, arrays of
  them, or `#[repr(C)]` structs whose fields leave no gaps.
- **Two strategies only**: the list and the map.
- **2^48 moves per base path**, then `VersionExhausted`.

---

## Common pitfalls

- **Testing then inserting from two processes.** A `contains` then an
  `insert` is two steps; the insert's answer is what says a value was new.
- **Opening with another capacity or another `T`.** The capacity and the
  element's size are checked, and a mismatch is a `LayoutMismatch`; the
  element's type is not, so every process must agree on it.
- **Treating `MigrationRaced` as a failure.** Another process's move
  landed first and was run to its end; the set is on the strategy that move
  chose, which `strategy()` reports.
- **Calling `reset` while other processes map the set.** It removes every
  table under them; it is for a caller that knows nobody else has the set
  open.

---

## References

- Source: `crates/subetha-cxc/src/shared_universal.rs` (the typed set and
  its tests: both strategies, explicit and policy-driven migration,
  migration racing writers in other processes, version wrap into the
  generation, exhaustion) and `crates/subetha-cxc/src/raw_universal.rs`
  (the core: rounds, the seal, the files).
- Bench: `crates/subetha-cxc/benches/shared_universal.rs`.
- Sibling primitive: [Shared Hash Map](../maps/shared-hash-map/) - a
  cross-process map of keys to values.
- Sibling primitive: [Shared Vec](shared-vec/) - a cross-process vector
  read by index.
