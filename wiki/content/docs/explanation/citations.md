---
title: "Citations and references"
weight: 90
---

# Citations and references

CXC composes algorithms from the published lock-free, probabilistic
data-structure, distributed-systems and transport literature. This page
records the source of each named algorithm or pattern the codebase uses,
the original publication or canonical specification, and the file under
`crates/` that implements it, so the reader can verify the implementation
against the source.

## Lock-free queues and stacks

### Vyukov bounded MPMC queue

- **Source**: Dmitry Vyukov, *Bounded MPMC queue*, 1024cores.net, ~2010.
  <https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue>
- **Used in**:
  [`crates/subetha-cxc/src/shared_ring.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_ring.rs)
  (`SharedRing`, the MPMC ring),
  and the SPMC sequence-number protocol in
  [`crates/subetha-cxc/src/shared_broadcast_ring.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_broadcast_ring.rs).
- **Role**: producer and consumer coordinate through one atomic
  sequence number per slot, never touching a mutex, at one CAS per
  enqueue / dequeue. The byte layout works the same way whether the
  ring backs a same-process channel, a cross-process MMF, or a
  disk-persistent file.

### Lamport single-producer, single-consumer ring

- **Source**: Leslie Lamport, *Specifying Concurrent Program Modules*,
  ACM Transactions on Programming Languages and Systems 5(2), April
  1983, pp. 190-222. <https://doi.org/10.1145/69624.357207>
- **Used in**:
  [`crates/subetha-cxc/src/spsc_ring.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/spsc_ring.rs)
  (`SpscRingCore`), which `SharedRingMpmc`, `SharedRingMpsc` and the
  lanes of `AdaptiveRing` compose.
- **Role**: a head only the producer writes and a tail only the consumer
  writes, so neither side needs a CAS: a push or a pop is one Acquire
  load of the other side's counter and one Release store of its own.

### Treiber stack

- **Source**: R. Kent Treiber, *Systems Programming: Coping with
  Parallelism*, IBM Almaden Research Center Technical Report RJ 5118,
  April 1986.
- **Used in**:
  [`crates/subetha-cxc/src/shared_treiber_stack.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_treiber_stack.rs)
  (`SharedTreiberStack`, the standalone stack),
  the free-list inside
  [`crates/subetha-cxc/src/shared_handle_table.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_handle_table.rs),
  and the free-list inside
  [`crates/subetha-cxc/src/shared_region.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_region.rs).
- **Role**: lock-free LIFO with ABA defense via a packed
  `(counter, head_index)` u64 head; one CAS per push or pop.

### Bayer-McCreight B-tree

- **Source**: Rudolf Bayer, Edward McCreight, *Organization and
  Maintenance of Large Ordered Indexes*, Acta Informatica 1(3),
  1972, pp. 173-189. <https://doi.org/10.1007/BF00288683>. The
  proactive top-down split/merge variant follows Cormen, Leiserson,
  Rivest, Stein, *Introduction to Algorithms* (B-Trees chapter).
- **Used in**:
  [`crates/subetha-cxc/src/shared_btree_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_btree_map.rs)
  (`SharedBTreeMap`) and
  [`crates/subetha-cxc/src/raw_btree_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/raw_btree_map.rs)
  (`RawBTreeMap`, keys and values sized at run time).
- **Role**: cross-process ordered map with O(log N) bounds and
  cache-friendly multi-key nodes; a global seqlock makes reads
  lock-free against a single writer, and the contiguous per-node key
  array keeps lookups prefetcher-friendly.

### Chase-Lev work-stealing deque

- **Source**: David Chase and Yossi Lev, *Dynamic Circular Work-Stealing
  Deque*, Proceedings of the 17th Annual ACM Symposium on Parallelism
  in Algorithms and Architectures (SPAA), 2005, pp. 21-28.
  <https://doi.org/10.1145/1073970.1073974>
- **Used in**:
  [`crates/subetha-cxc/src/shared_deque.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque.rs)
  (`SharedDeque<T>`), and with three items per slot in
  [`crates/subetha-cxc/src/shared_deque_fcl.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_fcl.rs)
  (`SharedDequeFcl`).
- **Role**: asymmetric SPMC deque. The owner's `push` writes its slot,
  fences Release and stores `bottom`; its `pop` stores `bottom`, fences
  SeqCst and reads `top`, with a CAS on `top` only when it races a
  thief for the last item. A thief's `steal` pays one CAS on `top`.
  Lifting the protocol into a memory-mapped file
  lets the same primitive serve in-process worker-thread stealing and
  cross-process work distribution, because the atomics touch physical
  pages whose coherence is identical to the cross-thread case (kernel
  uninvolved on the steal hot path).

### Blumofe-Leiserson work-stealing scheduler

- **Source**: Robert D. Blumofe and Charles E. Leiserson, *Scheduling
  Multithreaded Computations by Work Stealing*, Journal of the ACM
  46(5), 1999.
  <https://doi.org/10.1145/324133.324234>
- **Role**: the architectural foundation SubEtha's `SharedDeque`
  serves. The Chase-Lev deque is the per-worker data structure
  Blumofe-Leiserson schedulers use; this paper proves the time-bound
  and space-bound results that make work-stealing the dominant
  parallel-fork-join scheduling discipline.

### Publication-line cache-line amortization

- **Source**: architectural pattern. The lever - pack K items per
  cache line so one Release-store publishes K items together and one
  cache-line transfer delivers K items to a claiming thief - is a
  direct application of the standard parallel-systems result that
  cross-core coherence cost is per-line, not per-byte.
  [`SharedDequeKhpd`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_khpd.rs)
  carries three 16-byte items and an 8-byte state word in each
  64-byte line.
- **Used in**:
  [`crates/subetha-cxc/src/shared_deque_khpd.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_khpd.rs)
  (`SharedDequeKhpd`).
- **Role**: a sibling to `SharedDeque` (Chase-Lev) for workloads
  where the producer can batch several items per publication and
  pay one cache-line transfer per batch instead of per item.

### LCRQ + Vyukov bounded MPMC sequence-number protocol (LOH)

- **Source (LCRQ ring)**: Adam Morrison and Yehuda Afek, *Fast
  concurrent queues for x86 processors*, Proceedings of the 18th
  ACM SIGPLAN Symposium on Principles and Practice of Parallel
  Programming (PPoPP), 2013, pp. 103-112.
  <https://doi.org/10.1145/2442516.2442527>
- **Source (per-slot sequence-number protocol)**: Dmitry Vyukov,
  *Bounded MPMC Queue*, 1024cores.net.
  <http://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue>.
  The same per-slot sequence-number gating (`seq == idx` empty;
  `seq == idx + 1` published; `seq == idx + capacity` consumed) is
  the foundation of `crossbeam-queue::ArrayQueue`, whose
  `array_queue.rs` source header credits Vyukov verbatim.
- **Source (LOH composition)**: architectural pattern. The hybrid -
  a process-private owner-side LIFO that drains a batch into a
  Vyukov-sequenced LCRQ ring via one compare-and-swap on `tail` that
  reserves N slots, plus N Release-stores - amortizes the
  producer-counter atomic over an arbitrary batch size while keeping
  the per-item owner-side push at zero atomic cost.
- **Used in**:
  [`crates/subetha-cxc/src/shared_deque_loh.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_loh.rs)
  (`SharedDequeLoh`), and in
  [`crates/subetha-cxc/src/shared_deque_khl.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_khl.rs)
  (`SharedDequeKhl`), whose Vyukov-sequenced slots carry three items
  each and whose owner reserves a batch's slots by one Release-store
  on its own `tail`.
- **Role**: a sibling to `SharedDeque` (Chase-Lev) and
  `SharedDequeKhpd` (publication-line) for workloads where the
  producer can batch K items per call and pay one compare-and-swap on
  `tail` plus K Release-stores per call instead of K independent
  Release-stores on `bottom`. The win zone is bursty
  dispatch where the per-burst migration amortizes over many items
  per cache-line bounce.

### Per-thief mailbox + WAITPKG hardware wait

- **Source (ISA)**: Intel WAITPKG extension specification
  (`UMONITOR` / `UMWAIT` / `TPAUSE`), in the Intel 64 and IA-32
  Architectures Software Developer's Manual, Volume 2.
  <https://www.intel.com/content/www/us/en/developer/articles/technical/intel-sdm.html>.
  It shipped on Intel's Tremont Atoms, Alder Lake and later client
  parts, and Sapphire Rapids and later Xeons. Tiger Lake and AMD Zen 5
  have `MOVDIR64B` without it, as
  [GCC's per-CPU lists](https://gcc.gnu.org/onlinedocs/gcc/x86-Options.html)
  show.
- **Source (deque shape)**: architectural pattern. Per-thief
  mailbox cache lines eliminate the shared-head CAS contention of
  classical work-stealing deques (Chase-Lev, LCRQ, etc.) by making
  the owner the sole writer to each mailbox and the assigned thief
  the sole reader. Push-based instead of pull-based; the owner picks
  the target by round-robin or by an explicit policy.
- **Used in**:
  [`crates/subetha-cxc/src/shared_deque_urd.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_deque_urd.rs)
  (`SharedDequeUrd`),
  with the runtime wait-strategy dispatch in
  [`crates/subetha-core/src/cpuid.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-core/src/cpuid.rs)
  (`subetha_core::has_waitpkg`).
- **Role**: the right primitive for multi-thief workloads where the
  shared-head CAS becomes the contention bottleneck. URD's per-thief
  mailbox layout gives a zero-CAS-contention steal path; the
  WAITPKG branch additionally lets the thief halt the logical CPU
  via `UMONITOR` + `UMWAIT` so idle thieves do not burn pipeline
  slots polling. Hosts without WAITPKG (AMD parts through Zen 5, and
  Intel cores before those above, Tiger Lake included) fall through to
  a `PAUSE`-spin path automatically.

## Memory reclamation and consistency

### RCU (read-copy-update) / epoch double-check

- **Source**: Paul E. McKenney and John D. Slingwine, *Read-Copy
  Update: Using Execution History to Solve Concurrency Problems*,
  Proceedings of Parallel and Distributed Computing and Systems
  (PDCS), 1998.
- **Used in**:
  [`crates/subetha-core/src/handshake.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-core/src/handshake.rs)
  (`HandshakeHeader` documents the RCU/epoch double-check pattern; its
  `enter_op`/`exit_op` bracket and the `MigrationGuard` in the
  `migration` module are a building block that no shipped primitive
  calls).
- **Role**: a writer swaps a strategy tag while live readers continue
  without taking a lock; a reader re-checks the tag after its
  operation to detect a migration that ran during it, and retries.

### Seqlock

- **Source**: Hans-J. Boehm, *Can Seqlocks Get Along With Programming
  Language Memory Models?*, 4th Workshop on Memory Systems Performance
  and Correctness (MSPC), 2012.
  <https://doi.org/10.1145/2247684.2247688>
  (The pattern itself comes from the Linux kernel; Boehm's paper is
  the formal C++/Rust-style memory-model treatment.)
- **Used in**:
  [`crates/subetha-cxc/src/shared_btree_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_btree_map.rs)
  and
  [`crates/subetha-cxc/src/raw_btree_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/raw_btree_map.rs)
  (the B-tree's version-checked reads), and
  [`crates/subetha-cxc/src/shared_hash_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_hash_map.rs)
  and
  [`crates/subetha-cxc/src/raw_hash_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/raw_hash_map.rs)
  (each 64-byte slot of a map whose entries are larger than 8 bytes).
- **Role**: even-odd version counter around payload writes; multi-word
  reads detect torn updates and retry without locking writers.

## Probabilistic data structures

### Bloom filter

- **Source**: Burton H. Bloom, *Space/Time Trade-offs in Hash Coding
  with Allowable Errors*, Communications of the ACM 13(7), July 1970.
  <https://doi.org/10.1145/362686.362692>
- **Used in**:
  [`crates/subetha-cxc/src/shared_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_bloom_filter.rs),
  [`crates/subetha-cxc/src/shared_blocked_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_blocked_bloom_filter.rs)
  and
  [`crates/subetha-pointers/src/bloom_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/bloom_pointer.rs)
  (`Bloom64`, `BloomFine`).

### Bloom-filter double-hashing

- **Source**: Adam Kirsch and Michael Mitzenmacher, *Less Hashing,
  Same Performance: Building a Better Bloom Filter*, Random Structures
  and Algorithms 33(2), 2008 (preliminary version at ESA 2006).
  <https://doi.org/10.1002/rsa.20208>
- **Used in**:
  [`crates/subetha-cxc/src/shared_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_bloom_filter.rs)
  and
  [`crates/subetha-cxc/src/shared_count_min_sketch.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_count_min_sketch.rs).
  Two hashes form a linear-combination basis for the `k` independent
  indices the filter needs, instead of paying `k` separate hash
  computations.

### Count-Min Sketch

- **Source**: Graham Cormode and S. Muthukrishnan, *An Improved Data
  Stream Summary: The Count-Min Sketch and Its Applications*,
  Journal of Algorithms 55(1), 2005 (preliminary version at LATIN 2004).
  <https://doi.org/10.1016/j.jalgor.2003.12.001>
- **Used in**:
  [`crates/subetha-cxc/src/shared_count_min_sketch.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_count_min_sketch.rs).

### HyperLogLog

- **Source**: Philippe Flajolet, Eric Fusy, Olivier Gandouet, Frederic
  Meunier, *HyperLogLog: the Analysis of a Near-Optimal Cardinality
  Estimation Algorithm*, AofA Conference on Analysis of Algorithms,
  2007.
- **Used in**:
  [`crates/subetha-cxc/src/shared_hyper_log_log.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_hyper_log_log.rs)
  (2^p AtomicU8 registers, harmonic-mean estimator with bias
  correction).

### Vitter's Algorithm R (reservoir sampling)

- **Source**: Jeffrey Scott Vitter, *Random Sampling with a Reservoir*,
  ACM Transactions on Mathematical Software 11(1), March 1985.
  <https://doi.org/10.1145/3147.3165>
- **Used in**:
  [`crates/subetha-cxc/src/shared_reservoir_sampler.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_reservoir_sampler.rs).

## Hash functions and probing

### FNV-1a

- **Source**: Glenn Fowler, Landon Curt Noll, Phong Vo, *FNV hash
  family specification*, 1991. Public-domain reference at
  <http://www.isthe.com/chongo/tech/comp/fnv/>.
- **Used in**:
  [`crates/subetha-cxc/src/shared_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_bloom_filter.rs)
  (the double-hashing seed pair),
  and
  [`crates/subetha-cxc/src/shared_hash_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_hash_map.rs)
  (`fnv1a_64`, the probe hash for the open-addressed table).

### MurmurHash3's 64-bit finalizer and FxHash

- **Source**: Austin Appleby, *SMHasher*, public domain, for `fmix64`.
  <https://github.com/aappleby/smhasher>. The rotate-xor-multiply chain
  follows FxHash, as in `rustc-hash`.
  <https://github.com/rust-lang/rustc-hash>
- **Used in**: `fmix64` in
  [`crates/subetha-cxc/src/shared_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_bloom_filter.rs),
  [`crates/subetha-cxc/src/shared_blocked_bloom_filter.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_blocked_bloom_filter.rs),
  [`crates/subetha-cxc/src/shared_count_min_sketch.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_count_min_sketch.rs),
  [`crates/subetha-cxc/src/shared_hyper_log_log.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_hyper_log_log.rs)
  and
  [`crates/subetha-pointers/src/bloom_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/bloom_pointer.rs),
  whose `FxBloomHasher` is the FxHash-style chain.
- **Role**: a multiply leaves a product's low bits depending only on the
  key's low bits, and these structures slice their indices from fixed
  bit positions, so the finalizer mixes every output bit from every
  input bit first.

### Linear probing (open-addressed hash table)

- **Source**: Donald E. Knuth, *The Art of Computer Programming, Volume
  3: Sorting and Searching*, section 6.4 (1973; algorithm analyzed in
  the 1962-63 working notes that inform this section).
- **Used in**:
  [`crates/subetha-cxc/src/shared_hash_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_hash_map.rs)
  and
  [`crates/subetha-cxc/src/raw_hash_map.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/raw_hash_map.rs):
  a map whose entries are larger than 8 bytes probes a flat array of
  64-byte slots in the MMF, one slot to a cache line.

### Purcell-Harris non-blocking open addressing

- **Source**: Chris Purcell and Tim Harris, *Non-blocking hashtables
  with open addressing*, University of Cambridge Computer Laboratory
  Technical Report UCAM-CL-TR-639, 2005.
  <https://www.cl.cam.ac.uk/techreports/UCAM-CL-TR-639.html>
- **Used in**:
  [`crates/subetha-cxc/src/w8_table.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/w8_table.rs)
  (`W8Table`, the table behind the hash maps whose entries are at most
  8 bytes).
- **Role**: each 32-byte bucket keeps the probe bound of the keys homed
  at it, so a lookup scans a key's home bucket out to that bound and a
  removed key's slot is free at once, with no tombstone; a slot's head
  word and entry word change together by one compare-and-swap, and no
  operation waits on another.

## Operating-system primitives

### POSIX `mmap` with `MAP_SHARED`

- **Source**: IEEE Std 1003.1-2024 (POSIX.1-2024).
  <https://pubs.opengroup.org/onlinepubs/9799919799/functions/mmap.html>
- **Used by**: the file-backed `Shared*` types in `subetha-cxc`,
  through the `memmap2` crate, and directly by
  [`hugepages.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/hugepages.rs)
  for huge-page mappings.
- **Role**: multiple processes attach the same memory-mapped file and
  observe each other's atomic writes because the atomic operations
  touch physical pages regardless of which page table maps them.

### `CreateFileMapping` (Windows equivalent)

- **Source**: Win32 API documentation.
  <https://learn.microsoft.com/en-us/windows/win32/api/memoryapi/nf-memoryapi-createfilemappingw>
- **Used by**: the same types as above on Windows targets, through
  `memmap2`, and directly by
  [`large_pages.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/large_pages.rs)
  and
  [`fd_handoff.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/fd_handoff.rs).

### `memmap2` crate

- **Source**: <https://crates.io/crates/memmap2>
- **Role**: portable Rust wrapper over POSIX `mmap` and the Windows
  `CreateFileMapping` + `MapViewOfFile` pair. The file-backed
  cross-process primitives map through it; the huge-page, large-page
  and fd hand-off mappings call the operating system directly.

## Distributed-system patterns

### Closure-id-not-closure-code (closure registry)

- **Source**: Philipp Moritz et al., *Ray: A Distributed Framework for
  Emerging AI Applications*, OSDI 2018, pp. 561-577.
  <https://www.usenix.org/conference/osdi18/presentation/moritz>
  (The same pattern recurs under different names in Akka typed actors
  and Erlang OTP supervised processes.)
- **Used in**:
  [`crates/subetha-cxc/src/pass_registry.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/pass_registry.rs).
- **Role**: Rust closures cannot safely cross address spaces (function
  pointers are not position-stable; captured environment can hold
  non-portable types). Each process pre-registers a
  `closure_id -> handler` map at startup and the wire carries
  `(closure_id, args_bytes)` records that any peer (including a
  failover target) can execute.

### Path expressions

- **Source**: R. H. Campbell and A. N. Habermann, *The specification of
  process synchronization by path expressions*, Operating Systems,
  Lecture Notes in Computer Science 16, 1974, pp. 89-102.
  <https://doi.org/10.1007/BFb0029355>
- **Used in**:
  [`crates/subetha-cxc/src/ring_contract.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/ring_contract.rs)
  (`RingContract`).
- **Role**: a ring's legal operation envelope declared as one artifact,
  which the rings enforce at attach time and a policy consults as a
  feasible-region filter.

## Clocks

### Hybrid logical clock

- **Source**: Sandeep S. Kulkarni, Murat Demirbas, Deepak Madappa,
  Bharadwaj Avva and Marcelo Leone, *Logical Physical Clocks*, OPODIS
  2014, pp. 17-32. <https://doi.org/10.1007/978-3-319-14472-6_2>
- **Used in**:
  [`crates/subetha-cxc/src/shared_fence_clock.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_fence_clock.rs)
  (`SharedFenceClock`) and
  [`crates/subetha-pointers/src/versioned_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/versioned_pointer.rs)
  (`HybridLogicalClock`).
- **Role**: a physical timestamp and a logical counter that breaks ties,
  giving a total order that respects causality in two `u64`s.

### Vector clocks

- **Source**: Colin J. Fidge, *Timestamps in Message-Passing Systems
  That Preserve the Partial Ordering*, 11th Australian Computer Science
  Conference, 1988, and Friedemann Mattern, *Virtual Time and Global
  States of Distributed Systems*, Parallel and Distributed Algorithms,
  1989.
- **Used in**:
  [`crates/subetha-pointers/src/versioned_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/versioned_pointer.rs)
  (`VectorClock`, `VectorClockPointer`).
- **Role**: one counter per node, so two clocks can be told apart as
  ordered or concurrent, which one timestamp cannot express.

## Pointers and capabilities

### Umbra strings

- **Source**: Thomas Neumann and Michael Freitag, *Umbra: A Disk-Based
  System with In-Memory Performance*, CIDR 2020.
  <https://www.cidrdb.org/cidr2020/papers/p29-neumann-cidr20.pdf>
- **Used in**:
  [`crates/subetha-pointers/src/umbra_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/umbra_pointer.rs)
  (`UmbraPointer`) and
  [`crates/subetha-cxc/src/shared_umbra_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/shared_umbra_pointer.rs)
  (`SharedUmbraPointer`).
- **Role**: a 4-byte content prefix beside the pointer, so a comparison
  that fails never reads the target.

### CHERI capabilities

- **Source**: Robert N. M. Watson et al., *CHERI: A Hybrid
  Capability-System Architecture for Scalable Software
  Compartmentalization*, IEEE Symposium on Security and Privacy, 2015.
  <https://doi.org/10.1109/SP.2015.9>
- **Used in**:
  [`crates/subetha-pointers/src/adaptive_cheri_pointer.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/adaptive_cheri_pointer.rs)
  (`ReadableCapability`, `WritableCapability`), and for the same
  descriptor over a batch,
  [`crates/subetha-pointers/src/adaptive_rasp_batch.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/src/adaptive_rasp_batch.rs)
  (`RaspBatch`).
- **Role**: the bounds and permissions model, checked here in software
  on every target rather than by capability hardware.

## Transport

### Reed-Solomon erasure coding with a Cauchy matrix

- **Source**: Irving S. Reed and Gustave Solomon, *Polynomial Codes Over
  Certain Finite Fields*, Journal of the SIAM 8(2), 1960, pp. 300-304.
  <https://doi.org/10.1137/0108018>. The Cauchy parity matrix follows
  Johannes Blomer et al., *An XOR-Based Erasure-Resilient Coding
  Scheme*, ICSI Technical Report TR-95-048, 1995.
- **Used in**:
  [`crates/subetha-cxc/src/fec.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/fec.rs).
- **Role**: a block of K source packets ships with R parity packets, and
  any K of the K + R reconstruct it with no retransmit round trip. Every
  square submatrix of a Cauchy matrix is invertible, which is what gives
  the code that property.

### Sliding-window random linear code

- **Source**: Vincent Roca and Belkacem Teibi, *Sliding Window Random
  Linear Code (RLC) Forward Erasure Correction (FEC) Schemes for
  FECFRAME*, RFC 8681, 2020. <https://www.rfc-editor.org/rfc/rfc8681>.
  SubEtha's coefficients come from a fixed table of 64 constants rather
  than that document's generator.
- **Used in**:
  [`crates/subetha-cxc/src/rlc_fec.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/rlc_fec.rs).
- **Role**: repair symbols interleaved with the source symbols, so an
  isolated loss is recovered from the next repair without waiting for a
  block boundary.

### BBR

- **Source**: Neal Cardwell, Yuchung Cheng, C. Stephen Gunn, Soheil
  Hassas Yeganeh and Van Jacobson, *BBR: Congestion-Based Congestion
  Control*, ACM Queue 14(5), 2016, pp. 20-53.
  <https://doi.org/10.1145/3012426.3022184>, with
  [`draft-cardwell-iccrg-bbr-congestion-control`](https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control)
  and
  [`draft-cheng-iccrg-delivery-rate-estimation`](https://datatracker.ietf.org/doc/html/draft-cheng-iccrg-delivery-rate-estimation).
- **Used in**:
  [`crates/subetha-cxc/src/bbr.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/bbr.rs)
  and
  [`crates/subetha-cxc/src/path_model_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/path_model_sensor.rs).
- **Role**: bottleneck bandwidth as a windowed maximum of the delivery
  rate and propagation delay as a windowed minimum of the round-trip
  time, which a queue moves in opposite directions.

### Sprout's stochastic forecast

- **Source**: Keith Winstein, Anirudh Sivaraman and Hari Balakrishnan,
  *Stochastic Forecasts Achieve High Throughput and Low Delay over
  Cellular Networks*, NSDI 2013.
  <https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/winstein>.
  The filter is R. E. Kalman, *A New Approach to Linear Filtering and
  Prediction Problems*, Journal of Basic Engineering 82(1), 1960,
  pp. 35-45. <https://doi.org/10.1115/1.3662552>
- **Used in**:
  [`crates/subetha-cxc/src/forecast_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/forecast_sensor.rs).
- **Role**: a conservative lower bound on the rate the next tick will
  deliver, so a sender can act ahead of a dip.

### WBest

- **Source**: Mingzhe Li, Mark Claypool and Robert Kinicki, *WBest: A
  bandwidth estimation tool for IEEE 802.11 wireless networks*, IEEE
  Conference on Local Computer Networks, 2008.
  <https://doi.org/10.1109/LCN.2008.4664193>
- **Used in**:
  [`crates/subetha-cxc/src/wbest_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/wbest_sensor.rs).
- **Role**: available bandwidth on a path whose last hop is wireless,
  from packet pairs and then a packet train, with no flooding.

### Loss differentiation

- **Source**: Song Cen, Pamela C. Cosman and Geoffrey M. Voelker,
  *End-to-end differentiation of congestion and wireless losses*,
  IEEE/ACM Transactions on Networking 11(5), 2003, pp. 703-717.
  <https://doi.org/10.1109/TNET.2003.818187>
- **Used in**:
  [`crates/subetha-cxc/src/loss_class_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/loss_class_sensor.rs).
- **Role**: a hybrid of the paper's mBiaz and Spike algorithms, telling a
  congestion drop from a random wireless one.

### IETF specifications

- [RFC 9000](https://www.rfc-editor.org/rfc/rfc9000): QUIC's
  variable-length integers in
  [`control_frame.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/control_frame.rs)
  and its anti-amplification factor in
  [`sens_rlc.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/sens_rlc.rs).
- [RFC 9265](https://www.rfc-editor.org/rfc/rfc9265): forward erasure
  correction coding and congestion control, for the signal in
  [`sens_rlc.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/sens_rlc.rs).
- [RFC 8985](https://www.rfc-editor.org/rfc/rfc8985) (RACK-TLP) and
  [RFC 2883](https://www.rfc-editor.org/rfc/rfc2883) (D-SACK): telling
  reordering from loss in
  [`reliable_udp.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/reliable_udp.rs).
- [RFC 6817](https://www.rfc-editor.org/rfc/rfc6817): the LEDBAT
  delay-based pacer in
  [`udp_bridge.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/udp_bridge.rs).
- [RFC 6298](https://www.rfc-editor.org/rfc/rfc6298): the smoothed
  round-trip time in
  [`path_model_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/path_model_sensor.rs).
- [RFC 3550](https://www.rfc-editor.org/rfc/rfc3550): interarrival jitter
  in
  [`temporal_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/temporal_sensor.rs).
- [RFC 3168](https://www.rfc-editor.org/rfc/rfc3168): the ECN codepoint
  in
  [`path_sensor.rs`](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-cxc/src/path_sensor.rs).

## See also

- [Architecture overview](../architecture/) - where each cited
  algorithm fits into SubEtha's substrate, control plane, and data
  plane.
- [MMF substrate](../mmf-substrate/) - the file-backed memory model
  the cross-process primitives lift the lock-free algorithms into.
- [Frozen-handshake explanation](../frozen-handshake/) - the
  architectural premise the RCU and Seqlock citations support.
