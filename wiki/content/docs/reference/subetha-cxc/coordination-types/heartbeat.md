---
title: "Heartbeat Table"
weight: 10
---

# HeartbeatTable

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/per_slot-64B_cache_line-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)
![Read](https://img.shields.io/badge/snapshot-identity_check-informational)

Per-process heartbeat slots stored in an MMF. Each participating
process claims one cache-line-aligned `HeartbeatSlot` via CAS;
beats are one Acquire load of the global epoch plus one Release
store to the slot's `last_seen_epoch`. A reader takes a snapshot by
reading the fields and checking the slot's identity word again. Each
slot is 64 bytes - one cache line - so cross-process beats never
false-share.

> **The "cross-process liveness primitive" everyone else builds
> from."** `beat` at **744 ps** vs `Mutex<table>` 16.85 ns
> (**22.6x faster**) and per-slot-mutex 33.08 ns (**44x faster**).
> The hot path is two atomic ops (load global + store last_seen)
> to one cache line, both in L1 after warmup. `snapshot` at
> 8.42 ns via SeqLock retry vs ~18.5 ns for both mutex baselines
> (2.2x faster). Architectural lever: the same protocol works
> cross-process via the MMF substrate; mutex baselines cannot.

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **One slot per process**: `register(pid)` returns a slot
  index; the caller stores it for `beat(slot)` / `unregister`.
- **`#[repr(C, align(64))]` per slot**: 64 bytes = one cache
  line; cross-process writes to different slots never
  false-share.
- **One identity word per slot**: the occupant's pid in the low 32
  bits, a generation advanced each time the slot is vacated in bits 32
  to 62, and a claiming flag in bit 63. A register claims the word by
  CAS, writes the fields and publishes by CAS, so a reader never waits
  on it: a slot still claiming reads as vacant. A snapshot retries only
  when the slot was vacated while it read.
- **Global epoch is one atomic counter**: `tick_global_epoch`
  is `fetch_add(1)`. The watchdog ticks; workers read.
- **`in_flight_bitmap` is 64 bits per slot**: each set bit
  represents one work unit the process is tracking. On failover
  the watchdog reclaims them.
- **`register` is O(capacity) CAS scan**: first empty slot wins
  the CAS race; subsequent contenders fall through to the next
  empty slot. When every slot is held, it takes the first one whose
  registration was left unpublished by a process now gone, judged by
  its pid and start time.
- **Cross-process backed by MMF.**

---

## Table of contents

- [What it is](#what-it-is)
- [Slot layout](#slot-layout)
- [Operations](#operations)
- [Snapshot protocol](#snapshot-protocol)
- [Bench evidence](#bench-evidence)
- [Worked examples](#worked-examples)
- [Use case patterns](#use-case-patterns)
- [Known limitations](#known-limitations)
- [Common pitfalls](#common-pitfalls)
- [References](#references)

---

## What it is

```mermaid
block-beta
  columns 1
  hdr["HeartbeatHeader - 64 B: magic, capacity, epoch AtomicU64 (watchdog ticks; everyone reads)"]
  s0["HeartbeatSlot 0 - 64 B (one cache line each): identity AtomicU64, last_seen_epoch u64, in_flight_bitmap u64, role AtomicU32, claimant AtomicU64"]
  s1["HeartbeatSlot 1 - same shape"]
  dots["..."]
  sn["HeartbeatSlot N - 1"]
  classDef hotC fill:#9a3412,color:#ffffff
  classDef slotC fill:#0f766e,color:#ffffff
  classDef padC fill:#475569,color:#ffffff
  class hdr hotC
  class s0,s1,sn slotC
  class dots padC
```

Total file size: `64 + capacity * 64` bytes. A 64-slot table is
4 KB plus the header - one page.

---

## Slot layout

| Field | Type | Purpose |
|---|---|---|
| `identity` | `AtomicU64` | pid (0 = vacant), generation, and the claiming flag; while claiming, the low bits name the process writing the registration |
| `last_seen_epoch` | `AtomicU64` | global epoch at most recent `beat` |
| `in_flight_bitmap` | `AtomicU64` | bits for 64 in-flight work units |
| `role` | `AtomicU32` | 0 = worker, 1 = coordinator |
| `_pad_role` | `[u8; 4]` | aligns the next word |
| `claimant` | `AtomicU64` | pid and start stamp of the process that wrote the registration |
| `_pad` | `[u8; 24]` | pad to 64B cache line |

The 64-byte alignment is the load-bearing invariant: process A
beating slot 0 never touches the same cache line as process B
beating slot 1.

---

## Operations

| Op | Cost | What it does |
|---|---|---|
| `register(pid)` | O(capacity) CAS scan | Claim first empty slot |
| `unregister(idx)` | 2 stores + 1 CAS | Zero bitmap and claimant, then vacate: no pid, the next generation |
| `beat(idx)` | 1 load + 1 store | Advance `last_seen_epoch` to global |
| `tick_global_epoch()` | 1 fetch_add | Bump the global counter |
| `mark_in_flight(idx, bit)` | 1 fetch_or | Set work-unit bit |
| `clear_in_flight(idx, bit)` | 1 fetch_and | Clear work-unit bit |
| `snapshot(idx)` | 5 loads, retried on a vacate | Every field from one registration |

`beat` writes only `last_seen_epoch`, so a beat never makes an
observer retry. The identity word moves only for the two lifecycle
ops, `register` and `unregister`. Every other write is a single atomic
word: `beat` stores `last_seen_epoch`, and `mark_in_flight` /
`clear_in_flight` / the watchdog's `clear_dead_bitmap` reclamation
are RMW / store on `in_flight_bitmap`. A reader sees each of those as
a single atomic load with no field-level tear; the identity check
exists so a snapshot never pairs one registrant's pid with another's
fields.

---

## Snapshot protocol

```text
loop:
   identity = slot.identity.load(Acquire)
   if identity is vacant or claiming:
       return None
   last = slot.last_seen_epoch.load(Acquire)
   inflight = slot.in_flight_bitmap.load(Acquire)
   role = slot.role.load(Acquire)
   if slot.identity.load(Acquire) == identity:
       return snapshot                  # one registration's fields
   # otherwise loop again
```

The retry happens only when the slot was vacated during the read: the
generation in the word moves on every vacate, so a slot vacated and
registered again by the same pid still reads as moved. A busy worker
beating repeatedly does not touch the word, so observers never retry
due to beats alone, and a register in progress reads as vacant.

---

## Bench evidence

Bench harness: `crates/subetha-cxc/benches/heartbeat.rs`. Captured
2026-06-02 on Windows 11 / Zen+ R7 2700, Criterion with
`--sample-size=15 --warm-up-time=1 --measurement-time=2`.

| Op | `HeartbeatTable` (mmf) | `Mutex<table>` naive | `Vec<Mutex<slot>>` per-slot | mmf relative |
|---|---:|---:|---:|---|
| beat | **744 ps** | 16.85 ns | 33.08 ns | **22.6x / 44.5x faster** |
| snapshot | **8.42 ns** | 18.56 ns | 18.43 ns | **2.20x / 2.19x faster** |
| mark_in_flight | **7.08 ns** | 16.92 ns | 16.76 ns | **2.39x / 2.37x faster** |
| register + unregister | 36.12 ns | 34.96 ns | n/a | 1.03x slower (tied) |

### Reading the trade-offs

1. **`beat` is the headline number.** 22.6x faster than the
   global-mutex baseline and 44.5x faster than the per-slot-mutex
   baseline. The per-slot-mutex variant pays two locks per beat
   (global_epoch lock + slot lock), so it's actually slower than
   the global-mutex naive version. The mmf path is two atomic
   ops to one cache line that lives in L1 after warmup.
2. **`snapshot` wins 2.2x.** SeqLock retry vs mutex acquire.
   The retry loop never iterates in this bench (no concurrent
   writers), so it's 4 atomic Acquire loads + a version check.
3. **`mark_in_flight` wins 2.4x.** Single `fetch_or` vs
   lock+OR+unlock. The atomic RMW is the synchronization
   mechanism.
4. **`register + unregister` is tied.** Both pay the O(capacity)
   first-empty-slot scan. The mmf uses lock-free CAS per slot;
   the mutex uses one global lock for the whole scan. Single-
   thread costs are similar; under concurrent register pressure
   the mmf scales (CAS retries) while the mutex serializes.

### Rule 3b bench audit

- **Fair contenders**: two baselines.
  `Mutex<(epoch, Vec<NaiveRec>)>` is the textbook naive
  global-lock shape. `Vec<Mutex<NaiveRec>>` with a separate
  global-epoch mutex is the per-slot-mutex shape (the mutex
  equivalent of per-slot atomics).
- **Workload sized for primitive**: 64-slot table (typical
  worker pool); same slot index used for beat / snapshot /
  mark_in_flight to measure per-op cost.
- **register state-mutation pitfall handled**: register +
  unregister cycled per iter so the table never fills.
- **No `thread::spawn` inside `b.iter`**: workloads are
  single-threaded.
- **MMF lifecycle managed**: create + ops + drop + remove_file
  per bench.

### What the numbers do not show

- **Cross-process beats**: every process beats its own slot in
  its own MMF window. No cross-process synchronization between
  beaters; only the global epoch is contended (and that's only
  read, not written, by beaters).
- **Concurrent register**: under high registration pressure, the
  CAS-based register scales while mutex serializes.
- **Retry under churn**: a slot vacated during a snapshot makes that
  snapshot read again. This workload measures the no-churn fast path.

---

## Worked examples

### Worker registers, beats, marks work units

```rust
use subetha_cxc::HeartbeatTable;

let t = HeartbeatTable::open("/tmp/hb.bin", 64).unwrap();
let slot = t.register(std::process::id()).unwrap();

loop {
    t.beat(slot);
    if let Some(work_id) = claim_work() {
        t.mark_in_flight(slot, work_id as u8);
        do_work(work_id);
        t.clear_in_flight(slot, work_id as u8);
    }
    std::thread::sleep(std::time::Duration::from_millis(100));
}

t.unregister(slot);   // before clean exit
```

### Observer reads any slot through a snapshot

```rust
use subetha_cxc::HeartbeatTable;

let t = HeartbeatTable::open("/tmp/hb.bin", 64).unwrap();
for i in 0..t.capacity() {
    if let Some(snap) = t.snapshot(i) {
        println!("pid={} last_seen={} in_flight={:#x}",
            snap.pid, snap.last_seen_epoch, snap.in_flight_bitmap);
    }
}
```

### Daemon ticks the global epoch

```rust
use std::time::Duration;
use subetha_cxc::HeartbeatTable;

let t = HeartbeatTable::open("/tmp/hb.bin", 64).unwrap();
loop {
    let new_epoch = t.tick_global_epoch();
    eprintln!("tick -> {new_epoch}");
    std::thread::sleep(Duration::from_millis(100));
}
```

---

## Use case patterns

### Pattern: cross-process worker pool liveness

Workers register slots, beat continuously, mark in-flight work
units. A scheduler observer reads snapshots to identify dead
workers. The `failover` primitive composes directly on top of
this.

### Pattern: leader-election quorum

A leader-election daemon scans heartbeat slots to find the
lowest-PID-still-alive. The heartbeat is the liveness source;
the leader election adds the policy.

### Pattern: phase-barrier dead-peer exclusion

`EpochBarrier` counts live peers from the heartbeat table; a
dead peer's stale heartbeat removes it from the barrier count
so the barrier releases without it.

---

## Known limitations

- **Capacity fixed at create**: no auto-grow. Size for the
  worst-case worker count.
- **64 in-flight bits per slot**: a worker can track at most 64
  concurrent work units. Pool design must keep per-worker
  concurrency below this.
- **`register` is O(capacity)**: at very large capacity the
  scan grows linearly. Practical pool sizes are well below the
  point where this matters.
- **A snapshot retries under churn**: a slot vacated while a
  snapshot reads it makes that snapshot read again. Slot churn should
  be rare relative to beats.
- **A published slot is not reclaimed**: a worker that dies registered
  leaves its pid in the slot. `register` takes a vacant slot or a
  registration left unpublished by a process now gone, not a published
  one, and the watchdog clears the slot's in-flight bits but not its
  registration, so a process that replaces the dead one calls
  `unregister` on the slot.
- **Cross-process backed by MMF.**

---

## Common pitfalls

- **Forgetting to `unregister` before process exit.** The slot
  stays held by the dead pid, and enough of them fill the table.

- **Calling `beat` with a stale slot index.** `unregister`
  vacates the slot but the index is still valid. Beating a vacant
  slot writes to the slot's `last_seen_epoch`, and a vacant slot has
  no snapshot, so the watchdog ignores it. Harmless but wasteful; if
  another process has registered there, it reads as that process's
  beat.

- **Mixing two HeartbeatTables in the same process.** Each
  process has its own slot in each table; do not assume a
  single global slot. If two heartbeat tables exist for
  different subsystems, register in both.

- **Treating `last_seen_epoch` as wall-clock time.** It is the
  global epoch counter, ticked by the watchdog. Wall-clock
  observability requires a separate clock primitive.

- **Wrapping in a Mutex.** Pointless; the CAS and atomic-store
  protocol is already concurrency-safe.

---

## References

- Source: `crates/subetha-cxc/src/heartbeat.rs` (unit tests covering
  register, table-full, beat advancing last_seen_epoch, unregister
  reuse, in-flight bitmap mark+clear, and snapshot consistency). Also
  exposes `capacity()`,
  `header() -> &HeartbeatHeader`, the `heartbeat_file_size(capacity)`
  const fn, and `HeartbeatError` (`LayoutMismatch` / `TableFull` /
  `IoError`). The `role` field (0 = worker, 1 = coordinator) is
  carried in the slot and the snapshot, and `register` initializes
  it to 0; it is read through the snapshot rather than set.
- Bench: `crates/subetha-cxc/benches/heartbeat.rs` (beat, snapshot,
  mark_in_flight, register+unregister cycle vs
  `Mutex<table>` and `Vec<Mutex<slot>>`).
- Consumer: [Failover Watchdog](failover/) - watchdog scans
  heartbeat slots for stale entries and reclaims their in-flight
  bitmaps.
- Consumer: [Epoch Barrier](epoch-barrier/) - counts live
  peers from the heartbeat to release the barrier without dead
  peers.
- Consumer: [Shared Leader Election](../ownership-types/shared-leader-election/) -
  scans heartbeat slots to find the lowest-live-PID for
  leadership claims.
