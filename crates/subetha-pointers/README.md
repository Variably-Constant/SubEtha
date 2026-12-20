# subetha-pointers

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/LICENSE-MIT)
[![Wiki](https://img.shields.io/badge/wiki-variably--constant.github.io-blue)](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/)

Exotic pointer types for the
[SubEtha](https://github.com/Variably-Constant/SubEtha) (CXC) adaptive
primitives library. Each carries a payload beside the address, or in
place of it, and declares the `K_*` axis it engages as a
`subetha_core::AxisMask` in a `SIGNATURE` constant.

## Features

- [`UmbraPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/umbra-pointer/) holds a 4-byte prefix of its target's content, so a comparison that fails never reads the target
- [`BloomPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/bloom-pointer/) holds a Bloom filter over its target's keys, so a key the filter rejects never reads the target; `BloomCascade` puts a 32-byte filter behind the 8-byte one
- [`KStepPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/kstep-pointer/) walks a power-of-two stride whose log2 rides in a `u8`
- [`KTower2` and `KTower3`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/ktower-pointer/) pack a region index and an offset into a `u64` that holds no virtual address, so a value resolves identically in any process with the same region table
- [`SelfDescPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/self-desc-pointer/) keeps a type ID and a layout shape in the high 11 bits of an 8-byte pointer, for dispatch with no vtable
- [`VersionedPointer`, `HlcVersionedPointer` and `VectorClockPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/versioned-pointer/) carry a counter, a hybrid logical clock or a vector clock for snapshot and causal-order reads; `VersionedChain` keeps every version behind one compare-and-swapped head
- [`CardinalityPointer`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/exotic-pointers/cardinality-pointer/) keeps the log2 of a size estimate in the top byte of an 8-byte pointer, so a planner picks an algorithm with no dereference
- [CHERI-style capabilities](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/bounds-check/cheri-capability/) check bounds and read and write permissions in software at every access, over borrowed or owned memory, and a capability cannot outlive what it was made from
- [`RaspBatch`](https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/bounds-check/rasp-pointer/) stores a batch of pointers' bounds and permissions as parallel arrays and checks them with AVX-512F or AVX2 where the CPU has them, scalar elsewhere

## Quick start

```bash
cargo add subetha-pointers
```

```rust
use std::sync::Arc;

use subetha_pointers::adaptive_cheri_pointer::{
    CapabilityError, CapabilityPermission, ReadableCapability,
};
use subetha_pointers::bloom_pointer::BloomPointer;
use subetha_pointers::umbra_pointer::UmbraPointer;

// A key the filter rejects is never looked for in the target.
let keys = Arc::new(vec![3u64, 5, 8]);
let pointer = BloomPointer::from_keys(keys.clone(), keys.iter().copied());
assert!(pointer.might_contain(&5u64));
assert!(!pointer.might_contain(&999_999u64));

// Different prefixes mean different values, with neither target read.
let a = UmbraPointer::with_content_prefix(0xBEEFu64);
let b = UmbraPointer::with_content_prefix(0xCAFEu64);
assert!(!a.ptr().prefix_eq(b.ptr()));
assert_eq!(*a.value(), 0xBEEF);

// A capability refuses a range outside the one it was made over.
let values = [1u64, 2, 3, 4];
let read = CapabilityPermission::Read as u32;
let (cap, _) = ReadableCapability::from_slice(&values, read);
assert_eq!(cap.read(), Ok(1));
let past_the_end = values.as_ptr() as usize + 32;
assert_eq!(cap.narrow(past_the_end, 8, read).err(), Some(CapabilityError::OutOfBounds));
```

<details>
<summary><b>Modules and their public types</b></summary>

| Module | Public types | Carries |
|---|---|---|
| `umbra_pointer` | `UmbraPointer<T>`, `UmbraOwner<T>`, `ArcUmbra<T>` | a 4-byte content prefix beside the address |
| `bloom_pointer` | `BloomPointer<T>`, `BloomCascade<T>`, `Bloom64`, `BloomFine`, `CascadeOutcome` | a Bloom filter over the target's keys beside an `Arc<T>` |
| `kstep_pointer` | `KStepPointer<T>`, `StridedIter<'a, T>` | a log2 stride in a `u8` beside the address |
| `k_tower_pointer` | `KTower2<T>`, `KTower3<T>` | indices in place of an address, in one `u64` |
| `self_desc_pointer` | `SelfDescPointer<T>`, `LayoutShape` | a type ID and a layout shape in the address's high 11 bits |
| `versioned_pointer` | `VersionedPointer<T>`, `HlcVersionedPointer<T>`, `VectorClockPointer<T, N>`, `VectorClock<N>`, `HybridLogicalClock`, `VersionedChain<T>` | a counter, a hybrid logical clock or a vector clock beside an `Arc<T>` |
| `cardinality_pointer` | `CardinalityPointer<T>`, `SizeTier` | log2 of a cardinality estimate in the address's high byte |
| `adaptive_cheri_pointer` | `ReadableCapability<'a, T>`, `WritableCapability<'a, T>`, `OwnedReadableCapability<T>`, `OwnedWritableCapability<T>`, `CapabilityPermission`, `CapabilityError` | a base, a length and permissions beside the address |
| `adaptive_rasp_batch` | `RaspBatch<T>`, `RaspBatchIndex<T>`, `RaspPermission`, `RaspError` | a base, a length and permissions per entry, in parallel arrays |

</details>

## Where it sits

`subetha-pointers` is one of the two primitive families in the SubEtha
stack; it sits on the shared substrate:

```text
your code
    -> subetha-pointers   (this crate; in-process exotic pointers)
       -> subetha-core     (substrate: AxisMask, Marshal, SwapCell)
```

It depends only on `subetha-core`.

## Requirements

SubEtha builds on **stable Rust** (edition 2024, MSRV 1.96). The
`rust-toolchain.toml` at the workspace root pins the stable channel;
downstream projects need only a recent stable toolchain.

## Documentation

Full reference at the published wiki:
<https://variably-constant.github.io/SubEtha/docs/reference/subetha-pointers/>.

## License

MIT. See [LICENSE-MIT](https://github.com/Variably-Constant/SubEtha/blob/main/crates/subetha-pointers/LICENSE-MIT).
