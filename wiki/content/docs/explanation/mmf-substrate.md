---
title: MMF Substrate
weight: 50
---

# The MMF substrate

The `subetha-cxc` crate has more than sixty primitives. Every one of
them sits on a single mechanism: a file-mapped memory region.
Not "primitives that happen to live in shared memory" - the MMF
*is* the substrate, and every primitive is one layout on top of
it. This page says how one mechanism serves so many shapes.

## Three properties from one mechanism

A memory-mapped file gives the caller three things at once:

**Cross-thread.** Two threads in one process both map the same
file. They get two virtual mappings pointing at the same
physical pages. Lock-free CAS on bytes inside that region works
between the threads, exactly like a heap-allocated structure.

**Cross-process.** Two *processes* map the same file. The OS
page cache aliases them onto identical physical pages. The same
CAS that worked between threads in one process now works between
threads in different processes. The kernel does no copying; the
two virtual address spaces just point at the same RAM.

**Disk persistence.** The file is a real file on disk. Modify
the mapped region; eventually the dirty pages get written back
to disk by the OS, by an explicit `flush()` call, or by both.
Restart the process and reopen the file - the bytes are right
where the writer left them, the writer's data structures are
already initialized in place, and the reader can pick up.

The same byte layout gives all three. There is no "in-memory
mode" vs "shared memory mode" vs "disk mode". The MMF *is* the
layout. The deployment mode is which set of mappers are alive
right now.

## What makes the same bytes work in all three modes

A shared-memory data structure has to satisfy a stricter
contract than a heap-allocated one. Two constraints in
particular:

**No absolute pointers.** A virtual address in one process's
mapping is not valid in another process's mapping; the kernel
maps the file at whatever virtual base it pleases. So any
pointer inside the mapped region has to be a file-relative
offset, not a raw pointer. `subetha_cxc::OffsetPtr` and
`TaggedOffsetPtr` are the building blocks; the higher-level
primitives use them to express links between slots inside the
file.

**Determinism across processes.** Anything that depends on
process-local state breaks the moment a second process gets
involved. The classic example is `std::hash::RandomState`, which
re-seeds per process for DoS resistance - the same key hashes to
different slots in two processes, and the shared map becomes
unusable. `SharedHashMap` hashes with FNV-1a (`fnv1a_64`), which
has a fixed seed and gives the same hash for the same key in every
process that links the crate. A fixed hash is also one a chosen
set of keys can collide on, so a map fed keys from an untrusted
source can be driven to its slowest probes.

These two constraints together are what make "one layout, three
modes" hold. A primitive that satisfies them works identically
whether the second mapper is a sibling thread, a sibling
process, or the same process reopening the file after a crash.

## Compared with pipes and sockets

A named pipe or a socket moves bytes through the kernel: each send
and each receive is a system call, and the bytes are copied into a
kernel buffer and out again. An operation on a `subetha-cxc`
primitive is loads, stores and atomic operations on the mapping,
with no system call on its fast path.

A pipe also carries a byte stream and nothing else, so the
protocol on top has to encode which logical stream each message
belongs to, whether the peer is alive, and the like. A
`subetha-cxc` primitive keeps those as fields of its file layout:
`SharedBroadcastRing` has per-consumer cursors, `SharedRateLimiter`
keeps its refill state in its header, and `HeartbeatTable` has a
liveness slot per process. The application reads the field instead
of decoding it from a stream.

## Power-of-two capacities

Most primitives in `subetha-cxc` that take a capacity require a
power of two. `SharedDeque::create(path, 1024)` works;
`SharedDeque::create(path, 1000)` returns
`DequeError::InvalidCapacity`. (`SharedHashMap` is the exception:
it probes with `hash % capacity` and accepts any `capacity >= 2`.)

With a power-of-two capacity a ring slot is `seq & (capacity - 1)`,
one `AND` where any other capacity would take a division, and a
head advances as `(head + 1) & (N - 1)`. The header sits at offset
0 and the slot array at the next 64-byte-aligned offset, so the
K-th slot is at byte offset `header_size + K * slot_size` in every
process that maps the file.

## What the substrate does not do

The MMF substrate is the bytes plus the file mapping. It is not
a transaction layer. It is not a replication layer. It is not
a serialization layer. It does not negotiate version
compatibility across processes that link different versions of
the crate.

Per-primitive headers carry a magic constant (`MAP_MAGIC`,
`RING_MAGIC`, and the like) and the layout the file was made with,
and opening a file whose layout differs from what the caller asks
for is refused with a `LayoutMismatch` error naming what the file
holds and what was asked. The substrate does not migrate a file
from one layout to another: pinning the crate version across
deployments, or versioning the file format and migrating
explicitly, is the application's.

The substrate also does not undo a write that a crashed process
left half done. Each primitive's own protocol decides what a dead
writer can leave behind and how the next user reclaims it, as
`HeartbeatTable` does with a dead process's liveness slot and the
linked list's sweep does with the nodes a dead process took.

## See also

- [Architecture](architecture.md) - where the MMF family sits
  in the four-crate stack.
- [Frozen handshakes](frozen-handshake.md) - the topology axis
  of un-freezing that the MMF substrate is the implementation
  of.
- [`subetha-cxc` reference](../reference/subetha-cxc/) - the
  full primitive list.
- [Cross-process round-trip tutorial](../tutorial/cross-process-roundtrip.md) -
  one round trip between two processes on the substrate.
