---
title: "Shared NaN Value"
weight: 30
---

# SharedNaNValue

![Rust](https://img.shields.io/badge/Rust-1.96+-orange?logo=rust)
![Edition](https://img.shields.io/badge/Edition-2024-blue)
![Slot Size](https://img.shields.io/badge/SharedNaNValue-8_bytes-success)
![Variants](https://img.shields.io/badge/variants-f64_%7C_i32_%7C_u32_%7C_bool_%7C_nil_%7C_OffsetPtr-informational)
![Scope](https://img.shields.io/badge/Scope-cross--process-brightgreen)

A 64-bit NaN-boxed value that packs `f64 | i32 | u32 | bool | nil
| OffsetPtr<T>` into a single `u64` slot, every boxed value being a
negative quiet NaN with its tag and payload in the mantissa. Same
shape as SpiderMonkey's NaN boxing but cross-process safe: the
`OffsetPtr` variant carries a 32-bit index into a `SharedRegion`,
not a virtual address, so the same `u64` bit pattern resolves to
the same logical pointer in every process that has the region
mapped.

> **The "8-byte heterogeneous value slot" primitive.** Rust's
> idiomatic alternative is `enum { F64(f64), I32(i32), ... }`
> which pays a 1-byte discriminant + alignment padding = 16
> bytes per slot (the bench measures it at exactly 2x larger).
> Storing 1 M values: NaN-boxed = 8 MiB, enum = 16 MiB. The
> storage density is the architectural lever for cross-process
> shared collections.

**Constraints (read first):**

- **Boxed-prefix `0xFFF8_0000_0000_0000`.** Sign bit 1 + all-ones
  exponent + quiet-NaN bit. This is also the NaN an x86 invalid
  operation produces, `0.0 / 0.0` among them, and those bits read
  as nil, so any NaN passed to `from_f64` is canonicalized to the
  positive canonical qNaN (`0x7FF8_0000_0000_0000`) and the stored
  bits never look boxed.
- **3-bit tag field (8 slots: 5 used here, tag 5 used by
  `SharedNaNTaggedValue`, 2 free).** Adding a new tag value takes one
  of the free slots; no expansion path beyond 8.
- **48-bit payload.** `i32` and `u32` use 32 bits; `OffsetPtr` uses
  32 bits (max region size = 4 G slots); `bool` uses 1 bit;
  remaining payload bits are zero.
- **`OffsetPtr<T>` is type-erased in the slot.** The `T` parameter
  is dropped at construction; callers reconstruct any `T` at
  extraction time. This is what makes the slot uniform-size across
  heterogeneous payloads but it defeats compile-time type safety on
  the pointer.
- **Extraction checks the tag and nothing else.** `as_i32`, `as_f64`,
  etc. return `None` if the tag doesn't match. An `OffsetPtr`'s `T`
  is the caller's to know.
- **`from_f64(NaN)` is lossy.** Any NaN input
  (positive, negative, signaling, quiet, with specific payload
  bits) is collapsed to `CANONICAL_QNAN`. The original NaN bit
  pattern is not recoverable.
- **`#[repr(C)]` 8-byte slot.** Layout-stable for cross-process bit
  patterns.
- **Boolean payload uses only the lowest bit.** Other bits in the
  48-bit payload area are zero. If you construct a SharedNaNValue
  from raw bits with tag=bool and non-zero payload, `as_bool()`
  returns based on bit 0 only.
- **Tags 6 and 7 are free.** Construct via the public constants -
  `from_raw(BOXED_PREFIX | (6 << TAG_SHIFT))` (the `pack` helper is
  private); `type_tag()` returns `NaNValueType::Reserved(6)`. The
  tag is what a caller reads to recognize its own extension; the
  payload beneath it is the caller's to interpret.

---

## Table of contents

- [What it is](#what-it-is)
- [The NaN-boxing encoding](#the-nan-boxing-encoding)
- [Tag values](#tag-values)
- [Layout](#layout)
- [API at a glance](#api-at-a-glance)
- [Worked examples](#worked-examples)
- [Benchmark results](#benchmark-results)
- [Use case patterns](#use-case-patterns)
- [Known limitations (verified)](#known-limitations-verified)
- [Common pitfalls](#common-pitfalls)

---

## What it is

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct SharedNaNValue {
    raw: u64,
}
```

One `u64` slot. The high 13 bits act as the discriminator: if they
match the boxed-prefix `0xFFF8_0000_0000_0000`, the next 3 bits
hold the tag (`nil | i32 | u32 | bool | OffsetPtr | reserved`) and
the low 48 bits hold the payload. If the high 13 bits do not match
the prefix, the whole `u64` is interpreted as an IEEE-754 `f64`
bit pattern.

The 8-byte size is the storage-density win. Rust's enum
alternative is 16 bytes (1-byte discriminant + padding to
8-byte-align the f64 variant). The bench measures both at exactly
those sizes.

---

## The NaN-boxing encoding

IEEE-754 binary64 reserves all bit patterns with `exponent =
0x7FF` and any nonzero mantissa for NaN values. There are 2^53 - 2
distinct NaN bit patterns, roughly 9e15 of them, 2^52 - 1 for each
sign. An invalid operation on non-NaN inputs produces one default
NaN: on x86 the negative quiet NaN with a zero payload, on Arm and
RISC-V the positive one. Every other pattern is unused by float math
on non-NaN inputs.

NaN-boxing claims those unused patterns to store typed payloads:

```mermaid
block-beta
  columns 4
  s["bit 63: sign = 1"] e["bits 62..52: exp 0x7FF (all ones)"] q["bits 51..48: qNaN = 1 + tag (3 bits)"] p["bits 47..0: payload (48 bits)"]
  classDef signC fill:#9a3412,color:#ffffff
  classDef expC fill:#1e3a8a,color:#ffffff
  classDef tagC fill:#475569,color:#ffffff
  classDef plC fill:#0f766e,color:#ffffff
  class s signC
  class e expC
  class q tagC
  class p plC
```

The prefix `sign=1 + exp=0x7FF + qNaN=1` is
`0xFFF8_0000_0000_0000`, which is x86's default NaN: `0.0 / 0.0`
produces exactly those bits, and read as a boxed value they are nil.
So `from_f64(NaN)` canonicalizes every NaN, computed or caller-built
(e.g. `f64::from_bits(0xFFF8_FFFF_FFFF_FFFF)`), to
`0x7FF8_0000_0000_0000` (positive canonical qNaN, not boxed).

NaN boxing fits every value of a dynamic language (number, string
pointer, object pointer, undefined, null, boolean) in 8 bytes, as
SpiderMonkey does. SharedNaNValue stores indices (OffsetPtr) instead
of virtual addresses, so the 8-byte bit pattern is portable across
processes that share the SharedRegion.

---

## Tag values

| Tag | Meaning | Payload encoding |
|---|---|---|
| 0 | `Nil` | payload bits ignored (all 0) |
| 1 | `I32` | low 32 bits |
| 2 | `U32` | low 32 bits |
| 3 | `Bool` | low 1 bit (0 = false, 1 = true) |
| 4 | `OffsetPtr` | low 32 bits = SharedRegion index |
| 5 | reserved here; `SharedNaNTaggedValue`'s `TaggedOffsetPtr` | - |
| 6, 7 | free | - |

Three bits = 8 values; 5 carry a type here, tag 5 carries one in
`SharedNaNTaggedValue`, and 2 are free as caller-defined extension
slots. The `NaNValueType::Reserved(u64)` variant exposes the raw tag
if you query a slot with tag 5, 6 or 7, so existing readers don't
crash on tags they don't understand.

---

## Layout

```mermaid
flowchart LR
    A[raw u64] --> B{high 13 bits = boxed prefix}
    B -->|no| F[interpret as f64 via from_bits]
    B -->|yes| T[extract tag bits 48-50]
    T --> P[payload bits 0-47]
    T --> N{tag value}
    N -->|0| N0[Nil]
    N -->|1| N1[I32 payload as i32]
    N -->|2| N2[U32 payload as u32]
    N -->|3| N3[Bool payload bit 0]
    N -->|4| N4[OffsetPtr index]
    N -->|5,6,7| NR[Reserved tag]
    classDef store fill:#dceefb,stroke:#1f4e79,color:#000
    classDef test fill:#fff2cc,stroke:#7f6000,color:#000
    classDef variant fill:#d5e8d4,stroke:#2d5d2d,color:#000
    classDef reserved fill:#f8cecc,stroke:#a52626,color:#000
    class A store
    class B,N test
    class F,N0,N1,N2,N3,N4,T,P variant
    class NR reserved
```

`#[repr(C)]` 8-byte slot; `Vec<SharedNaNValue>` has the same
layout as `Vec<u64>`. Eight slots per cache line.

---

## API at a glance

```rust
use subetha_cxc::SharedNaNValue;
use subetha_cxc::shared_region::OffsetPtr;

// Constructors
let nil  = SharedNaNValue::NIL;
let i    = SharedNaNValue::from_i32(-42);
let u    = SharedNaNValue::from_u32(0xFFFF_FFFF);
let b    = SharedNaNValue::from_bool(true);
let f    = SharedNaNValue::from_f64(2.5);
let ptr  = SharedNaNValue::from_offset_ptr(OffsetPtr::<u64>::new(99));
let raw  = SharedNaNValue::from_raw(0x7FF8_0000_0000_0000);  // raw bits

// Type queries
assert!(i.is_i32());
let kind = i.type_tag();  // NaNValueType::I32

// Extractors (return Option; None on type mismatch)
let v: Option<i32> = i.as_i32();
let v: Option<f64> = f.as_f64();
let v: Option<OffsetPtr<u64>> = ptr.as_offset_ptr();

// Round-trip via raw bits (cross-process safe)
let bytes: u64 = i.raw();
let restored = SharedNaNValue::from_raw(bytes);
assert_eq!(i, restored);
```

`SharedNaNValue` derives `Copy + Clone + Debug + PartialEq + Eq +
Hash` (no `Ord`/`PartialOrd`), so it works as a `HashMap` value or
`HashSet` element but not directly as a `BTreeMap`/`BTreeSet` key.
The default value is `NIL`.

---

## Worked examples

### Heterogeneous shared hash map

```rust
use subetha_cxc::{SharedHashMap, SharedNaNValue};
use subetha_cxc::shared_region::OffsetPtr;

let m: SharedHashMap<u32, SharedNaNValue>
    = SharedHashMap::create(&path, 16)?;

m.insert(0, SharedNaNValue::from_i32(42))?;
m.insert(1, SharedNaNValue::from_f64(2.5))?;
m.insert(2, SharedNaNValue::from_bool(true))?;
m.insert(3, SharedNaNValue::NIL)?;
m.insert(4, SharedNaNValue::from_offset_ptr::<u64>(OffsetPtr::new(99)))?;

// Each value is exactly 8 bytes; no per-variant padding.
// Cross-process: another process opens the map and sees the
// same canonical bit patterns.
```

### Reconstructing OffsetPtr<T> with any T

The `T` parameter is type-erased in the slot, so the caller can
re-attach any T at extraction time:

```rust
let p: OffsetPtr<u64> = OffsetPtr::new(0xABCD);
let n = SharedNaNValue::from_offset_ptr(p);

// Later, extract as a different T (the slot just holds the index).
struct Foo { x: u32 }
let p2: OffsetPtr<Foo> = n.as_offset_ptr().unwrap();
assert_eq!(p2.index, 0xABCD);
```

This is the cost of the uniform 8-byte slot: compile-time T
discipline is the caller's responsibility.

---

## Benchmark results

Bench: `crates/subetha-cxc/benches/shared_nan_value.rs`. Four
contender groups; SharedNaNValue vs Rust enum baseline.

### Construction

| Op | SharedNaNValue | Rust enum | Ratio |
|---|---|---|---|
| `construct_i32` | **1.09 ns** | 2.99 ns | **2.7x faster** |
| `construct_f64` | **1.23 ns** | 3.69 ns | **3.0x faster** |

The construct path is simple shift + OR for SharedNaNValue; the
enum path writes the discriminant byte and the payload, then
returns the larger 16-byte value (more work + more bytes to
zero).

### Extraction

| Op | SharedNaNValue | Rust enum | Ratio |
|---|---|---|---|
| `extract_i32` | **9.29 ns** | 9.28 ns | parity |
| `extract_f64` | **1.83 ns** | 4.98 ns | **2.7x faster** |

i32 extraction is at parity: both paths check the discriminator
and mask the low bits. f64 extraction is faster on the NaN-box
because there's no tag check (the boxed-prefix test fails and
the whole u64 is the f64 bit pattern), whereas the enum path
walks the discriminant.

### Storage size

| Type | Size |
|---|---|
| SharedNaNValue | **8 bytes** |
| Rust enum (6 variants) | **16 bytes** |

**Exactly 2x larger for the enum.** The discriminant is 1 byte
but Rust aligns the enum to 8 bytes for the `f64(f64)` variant,
yielding a 16-byte total. For a million-element collection that's
8 MiB savings.

### Batch sum (i32 filter over 4 096 heterogeneous slots)

| Contender | Time | Notes |
|---|---|---|
| `batch_sum_i32_4096/mmf` | **2.09 us** | 4 K slots, 1/4 are i32. |
| `batch_sum_i32_4096/enum` | **2.18 us** | 4 K slots, 1/4 are i32. |

Within 4% of each other. Filter-then-sum is dominated by the
extraction logic at each slot; the storage density doesn't help
here because the 4 K slots fit in L1 either way (32 KiB for
NaN-box vs 64 KiB for enum, both L1-resident on commodity
hardware). The win compounds for collections that exceed
L1 / L2 / L3 boundaries.

**The benchmark is fair:** each
contender does the same logical work (construct, extract, filter,
sum) with the only difference being the storage representation.
Both paths are inlined; both compile to similar shift+mask
sequences. The numbers are an honest comparison of representation
overhead, not algorithmic differences.

---

## Use case patterns

| Pattern | Use SharedNaNValue for | Why |
|---|---|---|
| **Cross-process scripting** | Dynamic-language values shared across processes | The 8-byte slot survives MMF transit; pointers are indices not VAs. |
| **Heterogeneous config maps** | `SharedHashMap<K, SharedNaNValue>` | Per-value compactness; mixed int/float/bool/ptr in one map. |
| **Tagged-union slots in shared state** | Replacement for `enum` in cross-process structs | 8-byte slot vs 16-byte enum slot. |
| **Weakly-typed message payloads** | Event queues where the schema varies per event | Sender stores typed; receiver dispatches on `type_tag()`. |
| **Interpreter value representations** | JavaScript-shape values for embedded language | Same shape as SpiderMonkey's but cross-process. |

---

## Known limitations (verified)

All confirmed against the source or the bench:

- **NaN payloads are lossy.** `from_f64(NaN)` canonicalizes to
  `0x7FF8_0000_0000_0000`. The specific NaN bit pattern (sNaN vs
  qNaN, NaN payload bits) is not preserved. Test
  `f64_nan_canonicalized` exercises this.
- **OffsetPtr's `T` parameter is type-erased.** The caller can
  reconstruct as any `T`. Test
  `offset_ptr_phantom_type_erased_then_reconstructed` exercises
  this. Type safety is the caller's responsibility.
- **3-bit tag field = 8 slots, 2 free.** Adding a value type past
  them requires restructuring the encoding.
- **`OffsetPtr` uses 32 of the 48 payload bits.** Its index is a
  `u32`, and `from_offset_ptr` stores it in the low 32 bits.
- **`from_raw` does not check its bits.** A NaN with `sign=1` passed
  via `from_raw(...)` (bypassing `from_f64`) decodes as "boxed", and
  x86's default NaN decodes as nil: `from_raw((0.0 / 0.0).to_bits())`
  is `NIL` there. A float goes through `from_f64`.
- **`raw()` returns the underlying u64.** Cross-process callers
  must agree on endianness if they transit the value via raw
  bytes outside the MMF (e.g. over a network socket). On a single
  host, all processes share endianness.
- **Tags 5, 6 and 7 decode as `NaNValueType::Reserved(u64)`.** No
  accessor is exposed for their payloads; callers using them
  construct with `from_raw` and read `raw()`.

---

## Common pitfalls

- **Don't use `from_raw(...)` with hand-constructed bit patterns
  unless you understand the boxed prefix.** A `from_raw(0xFFF8_...)`
  with `tag = 0` is a `Nil`; a `from_raw(0xFFF8_...)` with a
  reserved tag returns `NaNValueType::Reserved`.
- **Don't expect to round-trip a specific NaN payload through
  `from_f64`.** Use `from_raw(specific_nan_bits)` if you need
  to preserve the bit pattern. Be aware that doing so may
  collide with the boxed prefix and decode as a boxed value.
- **Don't assume `as_i32()` works on a `from_u32(...)` slot.** The
  tag is checked; a u32 value returns `None` from `as_i32()`. Use
  `type_tag()` to inspect first if you don't know the variant.
- **Don't mix `OffsetPtr<T1>` and `OffsetPtr<T2>` in the same
  slot without caller-tracked T discipline.** The slot only holds
  the index; T is reconstructed at extraction time. An index
  resolved through the wrong `SharedRegion<T>` reads whichever slot
  that region holds there.

---
