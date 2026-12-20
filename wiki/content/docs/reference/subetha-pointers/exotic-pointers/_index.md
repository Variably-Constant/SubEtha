---
title: Exotic Pointers
weight: 90
sidebar:
  open: true
---

# Exotic pointers

A family of pointer types that embed extra information alongside
the address. Each one steals bits, inlines a summary, decomposes
the address, or carries a content prefix - all to answer a question
about the target **without dereferencing**.

| Pointer | What it carries inline | Answers without deref |
|---|---|---|
| [Umbra Pointer](umbra-pointer/) | Short content prefix (4 bytes) | "Is the prefix equal to X?" |
| [Bloom Pointer](bloom-pointer/) | 64-bit Bloom filter of the target | "Can the target contain X?" |
| [Cardinality Pointer](cardinality-pointer/) | log2 element count of the target | "Is the target small, medium, or large?" |
| [K-Step Pointer](kstep-pointer/) | log2 stride beside the pointer | "Where is element + N steps?" with a shift for the stride |
| [K-Tower Pointer](ktower-pointer/) | Multi-segment zone/region/offset address | "Which region is this in, at what offset?" |
| [Self-Describing Pointer](self-desc-pointer/) | Type discriminant | "What type does this point at?" |
| [Versioned Pointer](versioned-pointer/) | Version tag (or HLC timestamp) | "Is this visible at version V?" |

## Why these exist

Every one of these pointer types is a **frozen handshake**
(see [the frozen-handshake explanation](../../../explanation/frozen-handshake/))
between the structure that constructs the pointer (writer side)
and the consumer that reads it (reader side). The conventional
choice - raw `*const T` - forces a memory load to answer any
question about the target. These pointers move the answer to the
most common question **into or beside the pointer**, so the
question can be answered with a single `AND` / compare / mask, no
dereference, no cache miss.

What that buys depends on the shape, and each page measures its own.
A content prefix skips the deref when candidates differ early (1.36x
over scattered payloads). A Bloom filter skips loads that would miss
anyway (1.21x to 4.50x). A K-Tower pointer costs a table lookup over
a resolved pointer (3.55x), the price of a value that means the same
thing in every process. A versioned pointer settles visibility with
no deref of its target, at 1.30x a raw `u64` compare.

## Direction signatures

Every pointer here declares the `K_*` axes it engages as a
[`subetha_core::AxisMask`] in its `SIGNATURE` constant:
`KStepPointer` engages `K_stride`, `BloomPointer` `K_content_prefix`,
and so on. Nothing in the crates routes on these constants.

## Composition

These are not exclusive choices. A `KTower2<UmbraPointer<T>>`
composes multi-segment addressing with a content prefix at every
leaf. A `BloomPointer<KStepPointer<T>>` composes set-membership
with strided indexing. The composition shape is left to the
consumer; the crate offers each axis as a separable type.

## See also

- [The bounds-checking siblings](../bounds-check/) - the CHERI-style
  capability pair and the `RaspBatch` SIMD validator.
- [`subetha-cxc` IPC pointers](../../subetha-cxc/pointers/_index.md) -
  the cross-process sibling pointer family (OffsetPtr,
  TaggedOffsetPtr).
