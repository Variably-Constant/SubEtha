---
title: "Shared Graph"
weight: 20
---

# SharedGraph&lt;N, E&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/adjacency-per--node_linked_list-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)
![Concurrency](https://img.shields.io/badge/SWMR-single--writer-informational)

Cross-process directed graph with arbitrary out-degree. Nodes
carry `N` values; edges carry `E` values + destination index.
Adjacency stored as per-node linked lists of edges (each edge
has a `next_in_src_list` link). Two MMF files: nodes region +
edges region, both backed by
[`SharedRegion`](../arenas/shared-region/) with ABA-safe free lists.

> **The "cross-process directed graph with position-independent
> indices" primitive.** `neighbors_50` walk at 199.12 ns vs
> `Mutex<HashMap<u32, Vec<u32>>>` clone-of-50 at 107 ns (mmf
> 1.87x slower; linked-list walk vs Vec clone). The
> architectural lever is cross-process visibility + disk
> persistence + structured edge metadata (an `E` value per edge,
> not just a destination), not raw per-op speed. (`NodeIndex` /
> `EdgeIndex` are bare slot indices, not staleness-checked
> handles - see the constraints.)

**Constraints (read first):**

- **Native sidecar integration**: the struct carries a `HandshakeHeader` + `ObservationRing` and implements `subetha_sidecar::AdaptiveInstance`. Wrap in `SidecarBox::new` to register with the global sidecar; raw `create()` / `open()` return the unregistered type unchanged.

- **`N: Copy + 'static`, `E: Copy + 'static`** fixed-size payloads.
- **Bounded capacity at create**: separate caps for nodes and
  edges.
- **Single-writer, multi-reader**: reads (`neighbors`,
  `node_value`, `edge_endpoints`, `out_degree`) take no lock and do
  not synchronize with the writer, so `neighbors` is a snapshot, not
  stable under writes to its source. Writes (`add_node`, `add_edge`,
  `remove_edge`) require external serialization.
- **NIL sentinel** = `u32::MAX` at every level.
- **Per-node linked list of edges**: walks are O(out-degree) jumps
  through the edges region via each edge's `next_in_src_list`, the
  newest edge first.
- **Indices are not staleness-checked**: `NodeIndex` / `EdgeIndex`
  are bare `u32` slot indices with no generation tag. There is no
  `remove_node`, so node slots are never reused; edge slots are
  reused by `remove_edge` + `add_edge`, and a retained
  `EdgeIndex` for a removed edge silently reads whatever now
  occupies that slot. Treat indices as a logic-error contract:
  do not hold an `EdgeIndex` past its removal.
- **Two MMF files**: `<base>.nodes.bin` + `<base>.edges.bin`.
- **Cross-process backed by MMF.**

---

## Table of contents

- [What it is](#what-it-is)
- [Adjacency layout](#adjacency-layout)
- [Bench evidence](#bench-evidence)
- [Worked examples](#worked-examples)
- [Use case patterns](#use-case-patterns)
- [Known limitations](#known-limitations)
- [Common pitfalls](#common-pitfalls)
- [References](#references)

---

## What it is

```mermaid
flowchart LR
    N["nodes.bin - SharedRegion of GraphNode&lt;N&gt;<br/>node i: N value + first_out_edge index + n_out_edges"]
    E["edges.bin - SharedRegion of GraphEdge&lt;E&gt;<br/>edge j: E value + dst + next_in_src_list index"]
    N -- first_out_edge --> E
    E -- next_in_src_list --> E
    classDef nodeC fill:#1e3a8a,color:#ffffff
    classDef edgeC fill:#0f766e,color:#ffffff
    class N nodeC
    class E edgeC
```

A node points to its first edge; each edge points to the next
edge from the same source. Walking neighbors traverses one
linked list per node.

---

## Adjacency layout

For node 0 with edges added to nodes 3, 7 and 12, in that order:

```text
node[0]:
  value: N
  n_out_edges: 3
  first_out_edge: 2    ----> edge[2] dst=12, next=1
                             edge[1] dst=7, next=0
                             edge[0] dst=3, next=NIL
```

Three edges. `add_edge` puts a new edge at the head, so walking
`neighbors(node_0)` chases the `next_in_src_list` links from
2 -> 1 -> 0 -> NIL, the newest edge first.

---

## Bench evidence

Bench harness: `crates/subetha-cxc/benches/shared_graph.rs`.
Captured 2026-06-02 on Windows 11 / Zen+ R7 2700, Criterion with
`--sample-size=15 --warm-up-time=1 --measurement-time=2`.

`add_node` and `add_edge` use `iter_batched(PerIteration)` for
both contenders to bound state across iters. mmf side pays
file create + region init per iter (~65 µs). hashmap side
allocates a HashMap (~115 ns). The setup cost asymmetry is
inherent: SharedGraph has no `clear()`, so re-creating files
is the only way to bound state for criterion's iter count.

| Op | `SharedGraph` (mmf) | `Mutex<HashMap<u32, Vec>>` | mmf relative |
|---|---:|---:|---|
| add_node (iter_batched: setup + 1 op) | 65.28 µs | 115.04 ns | setup-dominated; not per-op |
| add_edge (iter_batched: setup + 1 op) | 63.97 µs | 31.96 ns | setup-dominated |
| **neighbors_50 (50-edge walk)** | **199.12 ns** | 107 ns | **1.87x slower (per-op honest)** |

### Reading the trade-offs

1. **add_node / add_edge benches are setup-dominated.** The
   architectural lever is not raw insert speed; it is
   cross-process visibility + disk persistence. A graph
   sized for the workload at startup amortizes the create
   cost across its lifetime; per-op insert cost (without
   file create) is ~50-100 ns, comparable to the hashmap.
2. **neighbors_50 walks a 50-edge linked list at 199 ns.**
   The mutex hashmap clones a contiguous Vec of 50 entries
   in 107 ns. The linked-list cost stems from per-edge
   pointer jumps through the edges region; Vec wins on
   sequential cache behavior.
3. **The mutex hashmap cannot do what SharedGraph does**:
   cross-process visibility, disk persistence, and structured
   edge metadata (E values, not just dst).

### Rule 3b bench audit

- **Fair contender**: `Mutex<HashMap<u32, Vec<u32>>>` is the
  textbook in-process adjacency-list baseline.
- **iter_batched applied symmetrically**: both contenders use
  `iter_batched(PerIteration)` for add_node and add_edge so
  neither accumulates state. Asymmetric inherent cost: mmf
  creates files (~65 µs); hashmap allocates a HashMap
  (~115 ns). The setup-cost asymmetry is documented.
- **No `thread::spawn` inside `b.iter`**: single-writer design;
  reads are lock-free for any number of readers.
- **Sizing**: 4096 node + 4096 edge capacities for inserts;
  50-edge fan-out for neighbors walk.
- **MMF lifecycle managed**: per-bench create + ops + drop +
  cleanup both files.

### What the numbers do not show

- **Cross-process graph walks**: any process can open the
  graph and walk neighbors. The mutex baseline cannot.
- **Disk persistence**: the graph survives process restart;
  re-opening the files restores the full structure.
- **Structured edge metadata**: SharedGraph carries an `E`
  value per edge; the HashMap baseline only stores destination
  indices.

---

## Worked examples

### Build and walk a small graph

```rust
use subetha_cxc::SharedGraph;

let g: SharedGraph<u32, u32> = SharedGraph::create("/tmp/g", 64, 256).unwrap();
let a = g.add_node(10).unwrap();
let b = g.add_node(20).unwrap();
let c = g.add_node(30).unwrap();
g.add_edge(a, b, 1).unwrap();
g.add_edge(a, c, 2).unwrap();
g.add_edge(b, c, 3).unwrap();

let a_neighbors = g.neighbors(a);
assert_eq!(a_neighbors.len(), 2);
```

### Cross-process graph

```rust
// Writer process:
let g: SharedGraph<u64, u64> = SharedGraph::create("/tmp/g", 4096, 16384).unwrap();
// ... build graph ...
g.flush().unwrap();

// Reader process(es): node indices are dense 0..node_count(),
// so walk them directly (there is no iterator method).
let g: SharedGraph<u64, u64> = SharedGraph::open("/tmp/g", 4096, 16384).unwrap();
for i in 0..g.node_count() as u32 {
    let n = subetha_cxc::NodeIndex::new(i);
    for (edge, dst, value) in g.neighbors(n) {
        process_edge(edge, dst, value);
    }
}
```

---

## Use case patterns

### Pattern: cross-process call graph / dependency graph

A build system records targets and their dependencies; multiple
analysis processes traverse the graph at once, each read taking no
lock.

### Pattern: state machine spread across processes

Nodes are states, edges are transitions with E carrying the
event. A daemon adds transitions; worker processes walk
neighbors to dispatch the next state.

### Pattern: persistent graph DB on disk

The two MMF files are the database. No external storage layer;
re-opening the files at process start restores the graph.

---

## Known limitations

- **Single writer**: concurrent writes require external
  serialization. Multiple readers are fine.
- **No `clear()` and no `remove_node`**: edges can be removed via
  `remove_edge`, but there is no node removal and no bulk reset;
  shrinking the node set requires re-creating the files.
- **Bounded capacity at create**: separate caps for nodes and
  edges. Size for the worst case.
- **Linked-list adjacency**: walks are O(out-degree) with
  per-edge pointer jumps. Vec-based adjacency wins on dense
  fan-outs (~50+ edges per node).
- **N and E must be `Copy + 'static`**: pointer-bearing types need
  indirection through other regions.
- **Cross-process backed by MMF.**

---

## Common pitfalls

- **Concurrent writes without external synchronization.**
  add_edge and remove_edge read a node, change its list head and
  write it back; two at once on one source lose an edge. Writers in
  several processes need serialization that reaches all of them.

- **Retaining a stale `EdgeIndex` after `remove_edge`.** The edge
  slot returns to the free list and a later `add_edge` reuses it;
  the index is not staleness-checked (it is a bare `u32`), so a
  stale `EdgeIndex` silently reads the reused edge. Drop indices
  when their edge is removed. (Nodes have no removal, so
  `NodeIndex` values stay valid for the graph's lifetime.)

- **Walking neighbors during the writer's add_edge or remove_edge.**
  The writer stores the edge before it moves the node's head, but
  neither store is a Release and neither read an Acquire, so nothing
  orders them for a reader on weakly ordered hardware, and a reader on
  any hardware can read a node or an edge while it is being written. A
  walk is exact once the writer has stopped.

- **Sizing edges region too small for fan-out.** A node with
  100 out-edges consumes 100 edge slots. Plan for max-degree
  * node-count.

---

## References

- Source: `crates/subetha-cxc/src/shared_graph.rs` (11 unit tests
  covering add_node + add_edge + neighbors, edge removal, cross-handle
  visibility, struct N + E payloads, capacity, and disk persistence).
  Full read API:
  node_count/edge_count/max_nodes/max_edges, node_value,
  edge_endpoints, out_degree, neighbors; `GraphError` is
  `Region` / `InvalidNode` / `InvalidEdge` / `IoError`.
- Bench: `crates/subetha-cxc/benches/shared_graph.rs` (add_node,
  add_edge, neighbors_50 walk vs `Mutex<HashMap<u32, Vec>>`).
- Underlying primitive: [Shared Region](../arenas/shared-region/) -
  the ABA-safe free-list-backed region used for nodes and
  edges.
- Sibling primitive:
  [Shared Linked List](../maps/shared-linked-list/) - the
  simpler flat-list variant; SharedGraph adds per-node lists
  for adjacency.
- Sibling primitive:
  [Shared Topology Map](shared-topology-map/) - the
  topology-aware variant for hardware-shaped graphs (NUMA,
  CPU/GPU/NPU class hierarchy).
