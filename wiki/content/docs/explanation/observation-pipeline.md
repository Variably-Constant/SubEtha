---
weight: 40
---

# Observation pipeline

`subetha-sidecar` drains each registered primitive's observation
ring, folds what it drains into that instance's `InstanceStats`, and
asks the instance's `Policy` whether to change its strategy. This
page follows an observation from the op that records it to the
policy that reads it.

The pipeline has four stages. A producer never waits for the
sidecar: a push either lands in the ring or is dropped. The sidecar
never waits for a producer: a scan takes what has been published and
leaves the rest for the next scan.

## Stage 1: producer push

```text
primitive_op() {
    // do the work
    if observation_worth_pushing() {
        observation_ring.push(Observation {
            instance_id, op_kind, flags, latency_ticks, ..ZERO
        });
    }
}
```

`ObservationRing` is 64-byte aligned and holds 4096 slots, each
24 bytes. Each primitive instance owns one ring, and every thread
that operates on the instance pushes into it. While no ring in the
process is armed, a push is one relaxed load of a process-global
count and a branch, with the rest of the push out of line. Once a
sidecar arms the ring, a producer claims a slot with a
compare-and-swap on the ring's tail and publishes the record through
the slot's sequence number, so two producers never write one slot
and the sidecar never reads a record that is still being written.

If the ring is full, the push returns `false` and the observation
is dropped, so a producer never blocks on the sidecar. The ring
holds 4096 records between two scans 200 µs apart, about 20 million
pushes a second for one instance. Past that rate the excess is
dropped, and the counts the scan folds are a sample of the op
stream rather than all of it.

**One ring per instance.** The sidecar keeps its statistics per
instance, so each instance's observations go into the one ring the
scan drains into that instance's `InstanceStats`. The threads
operating on one instance share its ring's tail: once a sidecar has
armed the ring, a compare-and-swap there is part of every push, and
while no ring is armed nothing past the one load is paid. A ring
allocates its 4096 slots times 24 bytes = 96 KiB only when armed.

**The producer auto-stamps `thread_id`.** Every observation
carries a `producer_thread_id` field. If the producer leaves it
zero, the push stamps in the current thread's process-local
sequential id (allocated lazily from a single atomic counter on
first call per thread - no syscall). The id is how the stats tell
one producer thread from several for each op kind.

## Stage 2: sidecar wakes per NUMA node

One scan thread per detected NUMA node, named
`subetha-sidecar-node{N}`. Each scans, then parks for up to 200 µs:

```text
while !shutdown_requested() {
    scan_node(node);
    if no scan_now request arrived during the scan {
        park(200us);   // scan_now unparks it early
    }
}
```

Per-NUMA-node sharding keeps the scan thread's cache traffic
local. An instance registered on node 0 lives in node 0's slot
table; the node 0 scan thread touches it, the node 1 scan thread
does not. The routing happens at registration time via
`current_numa_node()` - the thread that calls
`SidecarBox::new(prim)` decides which node owns the instance.

**The 200 µs interval.** An op recorded now reaches the stats at
the next scan, within one interval plus the scan itself. A process
that registers ten instances and then idles still wakes each node's
thread every 200 µs to find every ring empty.

## Stage 3: drain and fold

`scan_node` runs on the node's own thread, the only consumer of
every ring on the node (`scan_now` asks that thread for a scan and
waits rather than draining a ring itself). It enters each live
slot, counted so that an `unregister` of that instance waits for it
to leave, and walks them:

```text
for each registered instance on this node:
    drained_ops, drained_lat, drained_cont = 0
    drained_kinds = [0; N_OP_KINDS]
    drained_tids = [[]; N_OP_KINDS]        // up to 5 ids per kind

    for _ in 0..DRAIN_SAFETY_CAP:
        obs = ring.pop() or break
        drained_ops += 1
        drained_lat += obs.latency_ticks
        drained_cont += (obs.flags & 1)
        k = clamp(obs.op_kind)
        drained_kinds[k] += 1
        if obs.producer_thread_id != 0:
            drained_tids[k].push_if_new_and_room(obs.producer_thread_id)

    if drained_ops == 0: continue

    stats = copy of the instance's InstanceStats
    fold local accumulators into stats
    for (k, tid) in drained_tids:
        record_thread_for_op(stats, k, tid)
```

Three points worth attention.

**Five thread ids per op kind.** The stats remember up to
`MAX_TRACKED_THREADS_PER_KIND` = 4 thread ids for each of the
`N_OP_KINDS` = 8 op kinds, and count a fifth distinct thread as 5,
meaning more than four. The drain keeps the first five distinct ids
it sees for each kind and folds only those. Five is enough: any
five distinct ids include one the stats do not hold, so the folded
count is the one folding every observation would give. A burst of
thousands of observations from a few threads costs each observation
a probe of at most five ids, and the fold at most 40 calls to
`record_thread_for_op`.

**`DRAIN_SAFETY_CAP = 8192`.** The ring's natural capacity is
4096, so under normal operation the drain bottoms out long
before the cap. The cap is the bound for producers that push as
fast as the scan drains: they cannot pin one instance's drain so
long that other instances on the same node never get scanned.

**`drained_ops == 0` short-circuit.** If nothing was popped, the
sidecar skips the stats update and the policy decision. An idle
instance costs the scan thread the enter and leave of its
registration slot, a `fetch_add` and a `fetch_sub` on a count that
only the scan, `stats` and `unregister` touch, and one `pop`: loads
of the buffer pointer, of `head`, and of the sequence of the slot at
`head`.

## Stage 4: policy decision

After folding, the sidecar reads the per-instance `Policy`:

```text
current_tag = header.tag()
if let Some(new_tag) = policy.decide(&stats, current_tag):
    if new_tag != current_tag:
        instance.apply_migration(new_tag)   // header.set_tag for a raw registration
        stats.migrations_triggered += 1
publish stats with one atomic swap
```

The `decide` callback runs only when at least one observation
was drained. The `new_tag != current_tag` check is the
same-tag-shortcut: a policy that returns
`Some(current_strategy_tag)` does not trigger an
`apply_migration` call. `apply_migration`'s default sets the tag
on the header; a primitive whose change of strategy moves data
overrides it to do the move, and the shortcut keeps that work from
running for a decision that changes nothing.

The `decide` callback receives the scan's own copy of the
`InstanceStats`, which nothing else writes. Policies are free to
compute derived signals (averages, ratios, multi-thread predicates)
from it; the convenience accessors on `InstanceStats` are pure
functions. `Sidecar::stats` reads the last published copy whole.

Every `make_policy` in the shipped crates returns
`NoMigrationPolicy`, whose `decide` returns `None`, so in a shipped
build this stage never migrates anything. What the pipeline
produces there is the stats, which `Sidecar::stats` and each
binding's stats call read. The adaptive families change strategy on
sidecar threads of their own, from their own state:
`AdaptiveRingSidecar` from the ring's active producer and consumer
counts, and `AdaptiveIpcSidecar`, through `maybe_promote`, from
`AdaptiveIpc`'s send counters.

## What an op pays

An op pays the push in Stage 1, and while no ring in the process is
armed, only its one load. The fold, the policy decision and
`apply_migration` all run on the scan thread, after the op that
recorded the deciding observation has returned, so none of their
cost reaches the op however much the policy computes.
`AdaptiveIpcSidecar` calls `AdaptiveIpc::maybe_promote` from its own
thread in the same way.

## See also

- [Architecture](architecture.md) - where the substrate and
  sidecar sit relative to the primitive families.
- [`AdaptiveInstance`](../reference/subetha-sidecar/adaptive-instance.md) -
  the `apply_migration` the sidecar calls when a policy returns a
  new tag.
- [Migration protocol](../reference/subetha-core/migration.md) -
  the op-side and migrate-side guards over the handshake header,
  which no shipped primitive calls.
- [`ObservationRing`](../reference/subetha-core/observation.md) -
  the per-instance ring's API surface.
- [`InstanceStats`](../reference/subetha-sidecar/instance-stats.md) -
  the persistent accumulator the scan folds into.
- [Sidecar registry](../reference/subetha-sidecar/registry.md) -
  per-NUMA scan thread internals.
