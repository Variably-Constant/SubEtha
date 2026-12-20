//! Bench: SharedUmbraPointer<T> prefix-shortcircuit scan vs naive
//! resolve-every-target scan.
//!
//! Scanning a 10k-entry Vec<SharedUmbraPointer<T>> for a rare matching
//! prefix is dominated by the in-register prefix check, with no region
//! MMF reads except on the few actual matches. The naive baseline that
//! resolves every target's value first then compares pays one MMF read
//! per entry, the cache miss the prefix skips.
//!
//! Construction clears the region between runs of its capacity, so no
//! timed iteration takes the refused path of a full region.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, Criterion};

use subetha_core::{Marshal, MarshalError};
use subetha_cxc::shared_region::OffsetPtr;
use subetha_cxc::shared_umbra_pointer::UmbraExtension;
use subetha_cxc::{SharedRegion, SharedUmbraPointer};

fn tmp(name: &str) -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    let pid = std::process::id();
    p.push(format!("subetha-bench-umbra-{name}-{pid}.bin"));
    p
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Wide {
    key: u32,
    pad: [u32; 7],
}

fn build_n(n: usize) -> (std::path::PathBuf, SharedRegion<Wide>, Vec<SharedUmbraPointer<Wide>>) {
    let p = tmp(&format!("n-{n}"));
    let region: SharedRegion<Wide> = SharedRegion::create(&p, n).unwrap();
    let pointers: Vec<SharedUmbraPointer<Wide>> = (0..n as u32)
        .map(|i| SharedUmbraPointer::from_region_alloc(
            &region, Wide { key: i, pad: [0; 7] }, i,
        ).unwrap())
        .collect();
    (p, region, pointers)
}

fn prefix_scan_no_match(c: &mut Criterion) {
    // 10k entries, query for a prefix that does not match any.
    const N: usize = 10_000;
    let (path, region, pointers) = build_n(N);

    c.bench_function("umbra.prefix_scan_no_match/in_register", |b| {
        let q = u32::MAX;  // no prefix in 0..N equals u32::MAX
        b.iter(|| {
            let count = pointers.iter()
                .filter(|p| p.matches_prefix(black_box(q)))
                .count();
            black_box(count)
        });
    });

    c.bench_function("umbra.prefix_scan_no_match/resolve_then_compare", |b| {
        // Naive baseline: resolve every target's value via the region
        // MMF, then compare the value's key field.
        let q = u32::MAX;
        b.iter(|| {
            let count = pointers.iter()
                .filter(|p| {
                    let w = p.resolve(&region).unwrap();
                    w.key == black_box(q)
                })
                .count();
            black_box(count)
        });
    });

    drop(region);
    std::fs::remove_file(&path).ok();
}

fn prefix_scan_rare_match(c: &mut Criterion) {
    // 10k entries, query for a prefix that matches exactly one entry.
    const N: usize = 10_000;
    let (path, region, pointers) = build_n(N);

    c.bench_function("umbra.prefix_scan_rare_match/in_register", |b| {
        let q = 4242u32;  // matches exactly i=4242
        b.iter(|| {
            let mut hits = 0;
            for p in &pointers {
                if p.matches_prefix(black_box(q)) {
                    // Only on prefix match do we resolve.
                    black_box(p.resolve(&region).unwrap());
                    hits += 1;
                }
            }
            black_box(hits)
        });
    });

    c.bench_function("umbra.prefix_scan_rare_match/resolve_every", |b| {
        let q = 4242u32;
        b.iter(|| {
            let mut hits = 0;
            for p in &pointers {
                let w = p.resolve(&region).unwrap();
                if w.key == black_box(q) {
                    hits += 1;
                }
            }
            black_box(hits)
        });
    });

    drop(region);
    std::fs::remove_file(&path).ok();
}

fn construct_with_content_prefix<T>(c: &mut Criterion, name: &str, value: T)
where
    T: Copy + Marshal + 'static,
{
    const CAPACITY: u64 = 1 << 12;
    let path = tmp(&format!("ctor-{}", std::mem::size_of::<T>()));
    let region: SharedRegion<T> = SharedRegion::create(&path, CAPACITY as usize).unwrap();

    c.bench_function(name, |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            let mut left = iters;
            while left > 0 {
                let run = left.min(CAPACITY);
                let start = Instant::now();
                for _ in 0..run {
                    black_box(
                        SharedUmbraPointer::from_region_alloc_content_prefix(
                            &region, black_box(value),
                        ).unwrap(),
                    );
                }
                elapsed += start.elapsed();
                region.clear();
                left -= run;
            }
            elapsed
        });
    });

    drop(region);
    std::fs::remove_file(&path).unwrap();
}

fn construction_overhead(c: &mut Criterion) {
    construct_with_content_prefix(c, "umbra.from_region_alloc_content_prefix/mmf/8_bytes", 0xBEEF_u64);
    construct_with_content_prefix(c, "umbra.from_region_alloc_content_prefix/mmf/32_bytes", [0xBEEF_u64; 4]);
    construct_with_content_prefix(c, "umbra.from_region_alloc_content_prefix/mmf/128_bytes", [0xBEEF_u64; 16]);
    construct_with_content_prefix(c, "umbra.from_region_alloc_content_prefix/mmf/512_bytes", [0xBEEF_u64; 64]);
}

#[derive(Clone, Copy)]
struct RegionId(u32);

// SAFETY: the encoding is a u32's.
unsafe impl Marshal for RegionId {
    const PAYLOAD_BYTES: usize = u32::PAYLOAD_BYTES;
    fn marshal(&self, dst: &mut [u8]) {
        self.0.marshal(dst);
    }
    fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
        u32::unmarshal(src).map(Self)
    }
}

impl UmbraExtension for RegionId {
    const TAG: u8 = 1;
}

fn extension_access(c: &mut Criterion) {
    let mut pointer: SharedUmbraPointer<u64> = SharedUmbraPointer::new(OffsetPtr::new(7), 0xABCD);

    c.bench_function("umbra.set_ext/u32", |b| {
        let mut next = 0u32;
        b.iter(|| {
            black_box(&mut pointer).set_ext(RegionId(next));
            next = next.wrapping_add(1);
        });
    });

    pointer.set_ext(RegionId(42));
    c.bench_function("umbra.ext/u32", |b| {
        b.iter(|| {
            let found = black_box(&pointer).ext::<RegionId>().unwrap();
            black_box(found.unwrap().0)
        });
    });
}

criterion_group!(benches,
    prefix_scan_no_match,
    prefix_scan_rare_match,
    construction_overhead,
    extension_access,
);
criterion_main!(benches);
