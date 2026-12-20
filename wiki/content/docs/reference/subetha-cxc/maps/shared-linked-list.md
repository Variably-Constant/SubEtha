---
title: "Shared Linked List"
weight: 30
---

# SharedLinkedList&lt;T&gt;

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/handle--remove-O(1)-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)

A doubly linked list in a mapped file that any number of threads and
processes push to, pop from, remove from and set at once, none of them
waiting on another, live or dead. Removal by handle is O(1).
`RawLinkedList` reads and writes the same file format with element sizes
fixed at run time, for callers in other languages.

**Constraints (read first):**

- **`T: Copy + Default + 'static`**: a fixed-size value per node.
- **Bounded capacity, set at create**: fewer than 536,870,848 nodes; a
  larger capacity is refused as an invalid argument.
- **A lock-free 16-byte compare-and-swap**: creating or opening a list
  fails as unsupported on a processor without one.
- **Order per thread of a handle**: a thread's pushes through one handle
  keep their order; across threads or handles, order follows no clock
  (see [Order](#order)).

---

## Table of contents

- [What it is](#what-it-is)
- [Order](#order)
- [API surface](#api-surface)
- [Worked examples](#worked-examples)
- [Known limitations](#known-limitations)
- [References](#references)

---

## What it is

- **Nodes.** Each node holds its links (`next` and `prev`), the word
  naming the process that holds it, and its value. A node is 64 bytes
  for values of up to 24 bytes, and grows past that by the value's size.
  A remover marks a node's `next`, which freezes it, then swaps its
  predecessor's `next` past it; `prev` is a hint a walk checks before it
  trusts it.
- **The sentinel.** The list's head is no node: its `next` and `prev` are
  8-byte words in the file header naming slot 0, generation 0, and they
  are never marked or reused. `HEAD_INDEX` names it, so a walk that
  comes back to it has passed the last node.
- **Handles.** A push returns a `NodeHandle`: the node's slot and
  generation, which `to_raw` packs into one `u64` (slot in the low half,
  generation in the high half), the form `RawLinkedList` and the C ABI
  take. A handle names the same node in every process until that node is
  removed or popped. A handle used after that names a generation the slot
  no longer has, and the list refuses it: `get` and `remove` return
  `None`, `set` returns `LinkedListError::InvalidHandle`.
  `NodeHandle::NIL` (`NIL_INDEX`, `u64::MAX`) names no node.
- **Values.** A value lives in its node until a `set`, which fills a frame
  from a second pool and swaps the frame's number into the node's `next`,
  so a set and a removal of one node order on that one word.
- **Dead processes.** Every node, frame and registry entry records the
  pid and process start time of the process that took it, so a sweep
  frees what a dead process left, even once the system has handed its pid
  to another process. Attaching sweeps, as does `reclaim`, and a push or
  set that finds nothing free runs the sweep an exit owes.
- **The file.** Format 3; a list file an earlier SubEtha made is refused
  as a layout mismatch.

## Order

A thread pushing at the back through a handle that holds a registry
entry takes fresh nodes a run at a time and links each run with one swap;
its next pushes through that handle fill the run's nodes with no locked
operation. A thread's first run is a sixty-fourth of the capacity, at
most 16, and each later one double the last, up to a sixteenth of the
capacity and at most 64; a list of fewer than 128 nodes takes no runs.

So a thread's pushes through one handle keep their order, but another
thread's or another handle's push can land after a run and before that
run's later pushes. Readers, pops, removals, `len` and the walks pass a
node a run holds unfilled. A thread's exit, or the handle's drop, unlinks
and frees the nodes its runs hold unfilled, and a sweep frees a dead
process's.

---

## API surface

```rust
use subetha_cxc::{SharedLinkedList, NodeHandle, LinkedListError};

impl<T: Copy + Default + 'static> SharedLinkedList<T> {
    pub fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, LinkedListError>;
    pub fn open(path: impl AsRef<Path>, capacity: usize) -> Result<Self, LinkedListError>;

    pub fn push_front(&self, value: T) -> Result<NodeHandle<T>, LinkedListError>;
    pub fn push_back(&self, value: T) -> Result<NodeHandle<T>, LinkedListError>;
    pub fn pop_front(&self) -> Option<T>;
    pub fn pop_back(&self) -> Option<T>;
    pub fn remove(&self, handle: NodeHandle<T>) -> Option<T>;

    pub fn get(&self, handle: NodeHandle<T>) -> Option<T>;
    pub fn set(&self, handle: NodeHandle<T>, value: T) -> Result<(), LinkedListError>;
    pub fn first(&self) -> Option<T>;
    pub fn last(&self) -> Option<T>;

    pub fn iter_forward(&self) -> Vec<T>;
    pub fn iter_backward(&self) -> Vec<T>;
    pub fn iter_forward_with_handles(&self) -> Vec<(NodeHandle<T>, T)>;

    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn capacity(&self) -> usize;
    pub fn node_size(&self) -> usize;
    pub fn reclaim(&self) -> usize;
    pub fn flush(&self) -> Result<(), LinkedListError>;
    pub fn flush_async(&self) -> Result<(), LinkedListError>;
}
```

`LinkedListError` has four variants: `Region(RegionError)` (a push into
a full list returns `Region(RegionError::Full)`), `InvalidHandle`,
`LayoutMismatch` and `IoError(std::io::Error)`. `len` walks the list;
`is_empty` reads its head. `iter_forward_with_handles` is the "find, then
remove" path: snapshot `(handle, value)` pairs, pick the one a predicate
matches, then `remove(handle)` in O(1).

---

## Worked examples

### Remove from the middle

```rust
use subetha_cxc::SharedLinkedList;

let l: SharedLinkedList<u32> = SharedLinkedList::create("ll.bin", 1024).unwrap();
let _first = l.push_back(1).unwrap();
let middle = l.push_back(2).unwrap();
let _last = l.push_back(3).unwrap();

assert_eq!(l.remove(middle), Some(2));
assert_eq!(l.iter_forward(), vec![1, 3]);
assert_eq!(l.get(middle), None, "a removed node's handle is refused");
```

### Move to the front

```rust
use subetha_cxc::SharedLinkedList;

let l: SharedLinkedList<u64> = SharedLinkedList::create("mtf.bin", 256).unwrap();
let a = l.push_back(100).unwrap();
let _b = l.push_back(200).unwrap();
// Touch A: take it out and put it back at the front.
let value = l.remove(a).unwrap();
let _a_again = l.push_front(value).unwrap();
// The back is the entry touched least recently.
assert_eq!(l.pop_back(), Some(200));
```

---

## Known limitations

- **Bounded capacity at create**, under 536,870,848 nodes.
- **No global order across threads or handles**: two threads pushing at
  the back through one handle each keep their own order, not one shared
  order. A caller needing one order across producers sequences them
  itself.
- **`T: Copy + Default`**: a value holding pointers needs an index into a
  region of its own instead.

---

## References

- Source: `crates/subetha-cxc/src/shared_linked_list.rs` (the typed
  list) over `crates/subetha-cxc/src/list_core.rs` (the protocol and the
  file layout, which `crates/subetha-cxc/src/raw_linked_list.rs` shares).
- Bench: `crates/subetha-cxc/benches/shared_linked_list.rs`.
