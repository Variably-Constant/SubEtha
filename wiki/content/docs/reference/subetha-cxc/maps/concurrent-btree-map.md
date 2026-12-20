---
title: "Concurrent B-Tree Map"
weight: 22
---

# ConcurrentBTreeMap&lt;K, V&gt; and RawConcurrentBTreeMap

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Layout](https://img.shields.io/badge/Layout-MMF--backed-green)
![Protocol](https://img.shields.io/badge/MWMR-any_number_of_writers-brightgreen)
![Cross-Process](https://img.shields.io/badge/Cross--Process-yes-success)

An ordered map in a mapped file that any number of threads and
processes write at once. Nodes have the shape the
[Shared B-Tree Map](../shared-btree-map/) uses, up to `B = 15` sorted
keys each (`T = 8`), but no writer serializes: a search never waits,
and a writer that dies before it publishes leaves the tree as it was.

`RawConcurrentBTreeMap` is the same tree with key and value sizes fixed
at run time and keys ordered by unsigned byte comparison, for a caller
in another language. Python's `BTreeMap` and PowerShell's
`SubEtha.BTreeMap` are this type, and Python's and PowerShell's
`VersionedMap` are a [Versioned BTree Map](../versioned-btree-map/)
over the typed one.

> **What a second writer costs.** Against `SharedBTreeMap` on a Zen 3
> Linux host, five paired rounds: a fresh insert takes 1.77x as long, a
> refused insert 1.25x and an ascending walk 1.25x, while a hit takes
> 0.86x, a miss 0.78x and a hit among 100,000 keys 0.93x. An insert
> runs three locked instructions where the single-writer tree runs one.
> Where one writer is the real shape, `SharedBTreeMap` stays the faster
> map.

**Constraints (read first):**

- **`K: Copy + Ord + Default`, `V: Copy + Default`** for the typed map;
  the raw map takes `key_size` and `value_size` in bytes at create.
- **Its own file layout.** The typed map's file carries the magic
  `BTREEIL1` and the raw map's `RAWBTIL1`, so a `SharedBTreeMap` or
  `RawBTreeMap` file opened as this type, or the other way round, is a
  `LayoutMismatch`. The C ABI's B-tree map is `RawBTreeMap`, so a file
  it makes does not open in Python's or PowerShell's `BTreeMap`.
- **A processor that swaps 16 bytes without a lock**, `cmpxchg16b` on
  x86-64. `create` and `open` refuse one that cannot with an `IoError`
  of kind `Unsupported`.
- **`capacity` is a node count**, and the file also holds the nodes
  writes copy into, so it is larger than a `SharedBTreeMap` file of the
  same capacity.
- **One `range` call reads one published tree.** A walk starts again
  from the root when a write publishes during it, so `limit` bounds what
  a restart costs; over a large range under steady writes an unbounded
  walk need never finish. A scan made of several calls resumes by key
  and is not a snapshot.

---

## How a write lands

A leaf's first 16 bytes are its control pair: an order word, which
lists the occupied slots in key order, and a meta word, which holds the
slot claims, the live slots and an incarnation count.

- **A write one leaf can take lands in place.** The writer claims a free
  slot with a compare-and-swap on the meta word, writes the entry into
  it, and publishes the new order with one 16-byte compare-and-swap of
  the whole pair. Two writers can never fill the same slot, because
  each holds its claim before it writes.
- **Every other write copies.** A split or a merge copies the nodes it
  changes and publishes the new tree with one compare-and-swap on the
  header's root word.
- **A search starts again rather than waits.** A lookup reads a leaf
  under its order word and starts again when a write published under
  it. A walk checks the whole pair of every leaf it read at the end,
  because the order word alone can return to an earlier value across
  incarnations of the leaf.

---

## Conditional writes

`insert_if` and `remove_if` land only while a caller's test accepts
what the key holds, and no other write lands on the key between the
test and the publish:

- `insert_if(key, value, accept)` calls `accept` with `None` when the
  key is absent or `Some(value)` when it is present, and writes only
  when it answers `true`.
- `remove_if(key, accept)` calls `accept` with the value the key holds
  and removes it only when it answers `true`.

Both answer `Ok(false)` when the write did not land, with the map as it
was. A read-modify-write built on them retries rather than overwriting
a write it never saw, which is how a
[Versioned BTree Map](../versioned-btree-map/) over this tree keeps
every write when several writers touch one key.

---

## API

| Call | Behavior |
|---|---|
| `ConcurrentBTreeMap::<K, V>::create(path, capacity)` | Obtain the map, initializing it when the file does not exist. |
| `ConcurrentBTreeMap::<K, V>::open(path, expected_capacity)` | Attach to an existing map. |
| `ConcurrentBTreeMap::<K, V>::reset(path, capacity)` | Truncate the file and initialize an empty map, discarding the tree live peers share. |
| `map.get(&k)` / `map.contains_key(&k)` | Look a key up; a search never waits. |
| `map.insert(k, v) -> Result<Option<V>, BTreeError>` | Insert or overwrite; returns the value replaced. |
| `map.remove(&k) -> Result<Option<V>, BTreeError>` | Remove; returns the value taken. |
| `map.insert_if(k, v, accept) -> Result<bool, BTreeError>` | Write only while `accept` takes what the key holds. |
| `map.remove_if(&k, accept) -> Result<bool, BTreeError>` | Remove only while `accept` takes the value. |
| `map.first()` | The smallest entry. |
| `map.range(low, high, limit) -> Vec<(K, V)>` | At most `limit` entries in key order, from one published tree. |
| `map.iter_ascending()` | Every entry in key order. |
| `map.len()` / `map.capacity()` / `map.node_count()` / `map.flush()` | Entries; nodes; nodes handed out; msync. |

`RawConcurrentBTreeMap::create(path, capacity, key_size, value_size,
tag)` and `open` take the sizes and a layout tag the creator chose; an
open that states another tag is refused. Its reads and writes take byte
slices: `get(key, out)`, `insert(key, value, previous)`,
`remove(key, out)`, `insert_if(key, value, accept)`,
`remove_if(key, accept)`, `first`, `last`, `range` and `clear`.

---

## Worked example

Four threads insert into the same leaves at once, then the same four
raise one counter, each raise landing only on the value it read:

```rust {filename="src/main.rs"}
use subetha::cxc::ConcurrentBTreeMap;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let map: ConcurrentBTreeMap<u64, u64> = ConcurrentBTreeMap::create("ordered", 4096)?;
    std::thread::scope(|s| {
        for t in 0..4u64 {
            let map = &map;
            s.spawn(move || {
                for i in 0..1000u64 {
                    map.insert(i * 4 + t, i).expect("the arena has room");
                }
            });
        }
    });
    println!("{} entries after four writers", map.len());

    std::thread::scope(|s| {
        for _ in 0..4 {
            let map = &map;
            s.spawn(move || {
                for _ in 0..250 {
                    loop {
                        let held = map.get(&4000);
                        let next = match held {
                            Some(n) => n + 1,
                            None => 1,
                        };
                        if map.insert_if(4000, next, |now| now == held).expect("the arena has room") {
                            break;
                        }
                    }
                }
            });
        }
    });
    println!("the counter reads {:?}", map.get(&4000));
    Ok(())
}
```

```text {filename="Output"}
4000 entries after four writers
the counter reads Some(1000)
```

---

## Known limitations

- **Bounded nodes at create**: no auto-grow.
- **Inserts and walks cost more than on `SharedBTreeMap`**, by the
  ratios above, whether or not a second writer exists.
- **No throughput figure for several writers at once.** The numbers
  above are one thread against the single-writer tree.

---

## Common pitfalls

- **Opening a single-writer file as this type.** The layouts differ on
  purpose; a file is one or the other for its whole life.
- **A read-modify-write with `get` then `insert`.** Another writer can
  land between them, and the plain `insert` overwrites what it wrote.
  Use `insert_if` with the value read.
- **An unbounded `range` over a hot map.** Each publish during the walk
  starts it again; bound it with `limit` and resume by key.

---

## References

- Source: `crates/subetha-cxc/src/concurrent_btree_map.rs` (27 unit
  tests, among them racing writers and readers losing nothing, two
  inserters on one leaf losing nothing, a write stopped before its swap
  holding up nobody, and conditional raises from eight threads losing
  none),
  `crates/subetha-cxc/src/raw_concurrent_btree_map.rs` (19 unit tests),
  and `crates/subetha-cxc/src/btree_cow.rs`, the write paths both share.
- Single-writer sibling: [Shared B-Tree Map](../shared-btree-map/), the
  faster map where one writer is the shape.
- Composed over it: [Versioned BTree Map](../versioned-btree-map/), with
  the tree as its third type parameter.
