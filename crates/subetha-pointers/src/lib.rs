//! CXC exotic pointer types.
//!
//! Each pointer type declares the `K_*` axes it engages as a
//! [`subetha_core::AxisMask`] in its `SIGNATURE` constant.
//!
//! - [`umbra_pointer::UmbraPointer<T>`] for content-prefix
//! - [`bloom_pointer::BloomPointer<T>`] for probabilistic set summary
//! - [`kstep_pointer::KStepPointer<T>`] for log2-strided iteration
//! - [`k_tower_pointer::KTower2<T>`] / [`k_tower_pointer::KTower3<T>`]
//!   for multi-segment address space
//! - [`self_desc_pointer::SelfDescPointer<T>`] for type discriminant
//! - [`versioned_pointer::VersionedPointer<T>`] /
//!   [`versioned_pointer::HlcVersionedPointer<T>`] for version metadata
//! - [`cardinality_pointer::CardinalityPointer<T>`] for log2 cardinality
//! - [`adaptive_cheri_pointer::ReadableCapability<T>`] /
//!   [`adaptive_cheri_pointer::WritableCapability<T>`] for CHERI-style
//!   bounds and permissions, checked in software on every target
//! - [`adaptive_rasp_batch::RaspBatch<T>`] for bounds + permission checks
//!   over a batch of pointers (SoA layout; AVX-512F or AVX2 where the CPU
//!   has them, scalar elsewhere)
//!
//! ## Stable-Rust portable
//!
//! No nightly features. The pointer types are pure-Rust structs over
//! raw pointers, `Arc<T>`s or packed `u64`s, with content metadata.

pub mod adaptive_cheri_pointer;
pub mod adaptive_rasp_batch;
pub mod bloom_pointer;
pub mod cardinality_pointer;
pub mod k_tower_pointer;
pub mod kstep_pointer;
pub mod self_desc_pointer;
pub mod umbra_pointer;
pub mod versioned_pointer;

/// The README, whose Rust examples `cargo test --doc` compiles.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
