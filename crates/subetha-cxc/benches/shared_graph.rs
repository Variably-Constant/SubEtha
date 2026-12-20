//! Bench: SharedGraph vs Mutex<HashMap<u32, Vec<u32>>> (textbook
//! adjacency-list graph baseline).

// clippy::disallowed_types is allowed here: this bench measures against lock-based baselines.
#![allow(clippy::disallowed_types)]

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, Criterion};

use subetha_cxc::{NodeIndex, SharedGraph};

/// Inserts timed per run, each run into a fresh structure.
const RUN: u64 = 4096;

/// Criterion's `iter_custom` body: `iters` calls of `op`, in runs of at most
/// [`RUN`] on a structure from `fresh`. Making and dropping each structure
/// stay out of the time, so the figure is the insert and the first touch of
/// the memory it lands in.
fn timed_runs<S>(iters: u64, mut fresh: impl FnMut() -> S, mut op: impl FnMut(&S, u64)) -> Duration {
    let mut elapsed = Duration::ZERO;
    let mut left = iters;
    while left > 0 {
        let run = left.min(RUN);
        let structure = fresh();
        let start = Instant::now();
        for i in 0..run {
            op(&structure, i);
        }
        elapsed += start.elapsed();
        drop(structure);
        left -= run;
    }
    elapsed
}

fn tmp_base(name: &str) -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    let pid = std::process::id();
    p.push(format!("subetha-bench-graph-{name}-{pid}"));
    p
}

fn cleanup(base: &std::path::Path) {
    let stem = base.file_name().unwrap().to_string_lossy().to_string();
    for ext in ["nodes", "edges"] {
        let mut p = base.to_path_buf();
        p.set_file_name(format!("{stem}.{ext}.bin"));
        std::fs::remove_file(&p).ok();
    }
}

fn add_node(c: &mut Criterion) {
    let base = tmp_base("add-node");
    c.bench_function("graph.add_node/mmf", |b| {
        b.iter_custom(|iters| {
            timed_runs(
                iters,
                || {
                    cleanup(&base);
                    SharedGraph::<u32, u32>::create(&base, RUN as usize, 8).unwrap()
                },
                |g, i| {
                    black_box(g.add_node(black_box(i as u32)).unwrap());
                },
            )
        });
    });
    cleanup(&base);

    c.bench_function("graph.add_node/mutex_hashmap", |b| {
        b.iter_custom(|iters| {
            timed_runs(
                iters,
                || Mutex::new(HashMap::<u32, Vec<u32>>::new()),
                |m, i| {
                    black_box(m.lock().unwrap().insert(black_box(i as u32), Vec::new()));
                },
            )
        });
    });
}

fn add_edge(c: &mut Criterion) {
    let base = tmp_base("add-edge");
    c.bench_function("graph.add_edge/mmf", |b| {
        b.iter_custom(|iters| {
            timed_runs(
                iters,
                || {
                    cleanup(&base);
                    let g: SharedGraph<u32, u32> =
                        SharedGraph::create(&base, 4, RUN as usize).unwrap();
                    let src = g.add_node(0).unwrap();
                    let dst = g.add_node(1).unwrap();
                    (g, src, dst)
                },
                |(g, src, dst), i| {
                    black_box(g.add_edge(*src, *dst, black_box(i as u32)).unwrap());
                },
            )
        });
    });
    cleanup(&base);

    c.bench_function("graph.add_edge/mutex_hashmap", |b| {
        b.iter_custom(|iters| {
            timed_runs(
                iters,
                || {
                    let mut h = HashMap::<u32, Vec<(u32, u32)>>::new();
                    h.insert(0, Vec::new());
                    Mutex::new(h)
                },
                |m, i| {
                    let mut g = m.lock().unwrap();
                    g.get_mut(&0).unwrap().push((1, black_box(i as u32)));
                },
            )
        });
    });
}

fn neighbors_walk(c: &mut Criterion) {
    let base = tmp_base("neighbors");
    let g: SharedGraph<u32, u32> = SharedGraph::create(&base, 100, 1024).unwrap();
    let src = g.add_node(0).unwrap();
    let dsts: Vec<NodeIndex<u32>> = (1..=50).map(|i| g.add_node(i).unwrap()).collect();
    for (i, &d) in dsts.iter().enumerate() {
        g.add_edge(src, d, i as u32).unwrap();
    }
    c.bench_function("graph.neighbors_50/mmf", |b| {
        b.iter(|| black_box(g.neighbors(src)));
    });
    drop(g);
    cleanup(&base);

    let m: Mutex<HashMap<u32, Vec<(u32, u32)>>> = Mutex::new({
        let mut h = HashMap::new();
        h.insert(0u32, (1..=50).map(|i| (i, i)).collect());
        h
    });
    c.bench_function("graph.neighbors_50/mutex_hashmap", |b| {
        b.iter(|| {
            let g = m.lock().unwrap();
            black_box(g.get(&0).cloned().unwrap())
        });
    });
}

criterion_group!(benches, add_node, add_edge, neighbors_walk);
criterion_main!(benches);
