---
title: "How the Python binding works"
weight: 81
---

# How the Python binding works

This describes the shape of the `subetha` package: how it reaches Rust
without a `ctypes` shim, what the interpreter lock has to do with it,
how its values are held, and which parts of the surface can be
awaited. To use the package, start at
[SubEtha from Python](../../tutorial/python/).

## There is no C shim

The usual way to reach a native library from Python is to declare its C
functions to `ctypes` and marshal arguments across on every call. This
binding is compiled against the interpreter instead: the classes are
Rust types with Python methods on them, built with PyO3.

Measured by `crates/subetha-py/bench/call_shapes.py` on a Ryzen 9
7900X, the same atomic load costs **30.1 ns through this binding and
584.4 ns through a `ctypes` shim**, nineteen times dearer for the same
work, because every crossing in the second case marshals through a
generic layer that knows nothing about the types involved.

It also means there is nothing to install beside the wheel: no shared
library to place, no header to match, no version skew between a shim
and the library it wraps.

## The cost that is left is Python's own

An empty Python loop costs 7.7 ns an iteration on that machine, and the
binding's call costs 30.1. So roughly 22 ns of the 30 is the call
itself: the interpreter building a frame, binding arguments, and
returning. Nothing in the Rust can reduce that, and the library
underneath is 7.1 ns of it.

That is why the surface has batch forms everywhere. `fetch_add_many`
does not make the operation faster; it makes one call do a thousand of
them, which amortizes the 22 ns to about 1.3. In this binding the time
goes on how often a call crosses, not on what happens on the far side.

The buffer path is the same idea taken further: `memoryview(region)`
crosses once and is then read with no call at all, at 0.3 ns a byte.
The trap is that walking that view element by element from Python costs
33 ns an element, because now you are paying Python's per-element cost
instead. A buffer is fast when something consumes it whole and slow
when a Python loop walks it, and the mapping has nothing to do with
either number.

## It genuinely releases the interpreter

The module declares that it does not need the interpreter lock. On a
free-threaded build the lock stays off once `subetha` is imported, and
several threads really do run inside these calls at once rather than
taking turns.

That declaration is a claim about every call that could block, so it is
tested as one: `tests/test_threading.py` runs the counters, a set, a
ring several senders share, a map, a pinned scan running beside
writers, a Bloom filter, a buffer view held across other threads' work,
an observed object and a registration raced by many threads, each under
eight threads, on CPython 3.14 free-threaded with the lock reported off.

One wheel serves every interpreter with the lock from 3.11 upward,
since the stable ABI rides the crate's default feature. From 3.15 the
free-threaded build has a stable ABI of its own, abi3t, and the wheel
built against it serves every interpreter from 3.15 upward, with the
lock or without it. A free-threaded interpreter before 3.15 has no
stable ABI and takes a wheel built for its one version.
`subetha.free_threaded` reads the running interpreter's own build, not
the wheel's, because the abi3t wheel runs on both kinds.

## What can be awaited

`subetha.aio` is a small pure-Python module: four coroutines (`recv`,
`send`, `wait` and `poll`), no Rust. The Rust side has a reactor, an
executor and a task pool, and none of it is bound, because every entry
point there takes or returns a Rust future, which has no Python
equivalent to hand back. A coroutine needs a way to wait without
blocking its own loop, and that is what the module gives it.

Which parts can be awaited follows from what can cross a thread
boundary:

- **A queue can.** What comes back is `bytes`, which belongs to nobody.
- **A `SensReceiver` cannot leave its thread at all**, so `aio.poll`
  polls on the calling thread and yields between tries.

## Every value is boxed

Python's object allocator aligns to sixteen bytes. `HandshakeHeader` is
cache-line aligned, and many of the primitives embed one. A class
holding such a value inline compiles, imports, and then faults inside
its constructor on the first aligned store.

So every value is held in a box, and a compile-time assertion per class
checks it. An access costs one indirection.

## A borrowed guard is declared first

Rust drops struct fields in declaration order. A pin or an ordered
receiver written the obvious way round, the handle first and the
borrowed guard after, releases the object it borrowed from before the
guard that still has to use it.

Both `SlabPin` and `OrderedReceiver` are declared the other way round,
and both have a test that collects the owning object and then uses the
borrower. What you see from Python is the pleasant consequence: a pin
keeps its structure alive, so dropping the structure first is safe and
the mapping goes when the last borrower does.

## A refusal is a return value

The surface returns `False` for a full ring, `None` for an empty one,
`0` for a sweep that freed nothing. None of those raises, so a polling
loop needs no `try` around its reads, and an exception always means a
fault rather than a ring that was briefly empty.

One distinction inside that convention is easy to miss: a value that is
not measured yet is `None`, which is a different value from zero. Zero
means it was measured and it was zero.

## Where to go next

- [The reference](../../reference/subetha-py/) for the surface this
  describes.
- [Make it fast](../../how-to/python/make-it-fast/) to act on the cost
  model above.
- [How the PowerShell binding works](../powershell-binding/) for the
  same primitives reached from a shell, where the trade-offs land
  differently.
