//! The forkable arena against `Vec<u64>` and `Arc<Vec<u64>>`, over 1,048,576
//! elements: fork or clone, a read at a random index, the first write after a
//! fork, a write to an element the handle owns, and 4,096 pushes into an
//! empty handle.

use std::hint::black_box;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, Criterion};
use subetha_cxc::fork_arena::{ArenaConfig, ForkArena, Frozen, Handle};

const N: u64 = 1 << 20;
const INDEXES: usize = 1 << 16;
/// Forks one thawed handle takes before it is dropped, so a run never
/// builds a record chain past the record pool.
const BATCH: u64 = 1_000;

/// A folder under the temporary directory, removed when the bench ends.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("subetha_bench_fork_arena_{}_{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("make the bench's folder");
        Self(dir)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0) {
            eprintln!("could not remove {}: {e}", self.0.display());
        }
    }
}

fn splitmix(x: &mut u64) -> u64 {
    *x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn indexes() -> Vec<u64> {
    let mut x = 7;
    (0..INDEXES).map(|_| splitmix(&mut x) % N).collect()
}

/// An arena with a handle of N elements, frozen.
fn filled() -> (Folder, ForkArena<u64>, Frozen<u64>) {
    let folder = Folder::new("single");
    let arena = ForkArena::<u64>::create(folder.0.join("arena"), ForkArena::<u64>::config()).expect("create");
    let mut h = arena.handle().expect("a handle");
    for v in 0..N {
        h.push(v).expect("a push");
    }
    let frozen = h.freeze().expect("a freeze");
    (folder, arena, frozen)
}

/// A handle of N elements that owns every node and chunk it reaches.
fn owned(arena: &ForkArena<u64>) -> Handle<u64> {
    let mut h = arena.handle().expect("a handle");
    for v in 0..N {
        h.push(v).expect("a push");
    }
    h
}

/// `iters` runs of `step` over handles thawed from `base`, BATCH to a
/// handle, the thaw and the drop of each handle timed with them.
fn batched(base: &Frozen<u64>, iters: u64, mut step: impl FnMut(&mut Handle<u64>, u64)) -> Duration {
    let mut total = Duration::ZERO;
    let mut done = 0;
    while done < iters {
        let k = (iters - done).min(BATCH);
        let start = Instant::now();
        let mut h = base.thaw().expect("a thaw");
        for n in done..done + k {
            step(&mut h, n);
        }
        drop(h);
        total += start.elapsed();
        done += k;
    }
    total
}

fn fork_arena(c: &mut Criterion) {
    let at = indexes();
    let v: Vec<u64> = (0..N).collect();
    let shared = Arc::new(v.clone());
    let (_folder, arena, base) = filled();

    c.bench_function("forkarena.fork/arena", |b| {
        b.iter_custom(|iters| {
            batched(&base, iters, |h, _| {
                let f = h.fork().expect("a fork");
                drop(black_box(f));
            })
        })
    });
    c.bench_function("forkarena.fork/vec_clone", |b| b.iter(|| black_box(v.clone())));
    c.bench_function("forkarena.fork/arc_clone", |b| b.iter(|| black_box(Arc::clone(&shared))));

    let h = base.thaw().expect("a thaw");
    let mut n = 0usize;
    c.bench_function("forkarena.get/arena", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            *h.get(black_box(at[n])).expect("a read").expect("an element")
        })
    });
    let mut n = 0usize;
    c.bench_function("forkarena.get/vec", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            v[black_box(at[n]) as usize]
        })
    });

    c.bench_function("forkarena.first_write/arena", |b| {
        b.iter_custom(|iters| {
            batched(&base, iters, |h, n| {
                let mut f = h.fork().expect("a fork");
                assert!(f.set(at[n as usize & (INDEXES - 1)], n).expect("a write"));
                drop(black_box(f));
            })
        })
    });
    let mut n = 0usize;
    c.bench_function("forkarena.first_write/vec_clone", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            let mut copy = v.clone();
            copy[at[n] as usize] = n as u64;
            black_box(copy)
        })
    });
    let mut n = 0usize;
    c.bench_function("forkarena.first_write/arc_make_mut", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            let mut mine = Arc::clone(&shared);
            Arc::make_mut(&mut mine)[at[n] as usize] = n as u64;
            black_box(mine)
        })
    });

    let mut h = owned(&arena);
    let mut n = 0usize;
    c.bench_function("forkarena.owned_write/arena", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            h.set(black_box(at[n]), n as u64).expect("a write")
        })
    });
    let mut mine = v.clone();
    let mut n = 0usize;
    c.bench_function("forkarena.owned_write/vec", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            mine[black_box(at[n]) as usize] = n as u64;
        })
    });

    c.bench_function("forkarena.push_4096/arena", |b| {
        b.iter(|| {
            let mut h = arena.handle().expect("a handle");
            for v in 0..4_096u64 {
                h.push(v).expect("a push");
            }
            black_box(h)
        })
    });
    c.bench_function("forkarena.push_4096/vec", |b| {
        b.iter(|| {
            let mut v = Vec::new();
            for x in 0..4_096u64 {
                v.push(x);
            }
            black_box(v)
        })
    });
}

/// The shared layer: a read and a write at a random index of 1,048,576
/// through one shared handle, writes from four threads with handles of their
/// own, and a fork of a 4,096-element shared handle, a fresh one per batch of
/// forks (the arena swept between batches, outside the timing).
fn shared(c: &mut Criterion) {
    let at = indexes();
    let folder = Folder::new("shared");
    let config = ArenaConfig { shared: true, ..ForkArena::<u64>::config() };
    let arena = ForkArena::<u64>::create(folder.0.join("arena"), config).expect("create");
    let mut h = arena.handle().expect("a handle");
    for v in 0..N {
        h.push(v).expect("a push");
    }
    let mut s = h.share().expect("a share");
    let mut n = 0usize;
    c.bench_function("forkarena.shared_get/arena", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            s.get(black_box(at[n])).expect("a read").expect("an element")
        })
    });
    let mut n = 0usize;
    c.bench_function("forkarena.shared_set/arena", |b| {
        b.iter(|| {
            n = (n + 1) & (INDEXES - 1);
            s.set(black_box(at[n]), n as u64).expect("a write")
        })
    });
    c.bench_function("forkarena.shared_set_4/arena", |b| {
        b.iter_custom(|iters| {
            let handles: Vec<_> = (0..4).map(|_| s.share_again().expect("another handle")).collect();
            let per = iters.div_ceil(4);
            let at = &at;
            let start = Instant::now();
            std::thread::scope(|scope| {
                for (t, mut h) in handles.into_iter().enumerate() {
                    scope.spawn(move || {
                        for k in 0..per {
                            let n = (k as usize * 4 + t) & (INDEXES - 1);
                            h.set(at[n], k).expect("a write");
                        }
                    });
                }
            });
            start.elapsed()
        })
    });
    c.bench_function("forkarena.shared_fork/arena", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            let mut done = 0;
            while done < iters {
                let k = (iters - done).min(BATCH);
                let mut small = arena.handle().expect("a handle");
                for v in 0..4_096u64 {
                    small.push(v).expect("a push");
                }
                let mut shared = small.share().expect("a share");
                let start = Instant::now();
                for _ in 0..k {
                    let f = shared.fork().expect("a fork");
                    drop(black_box(f));
                }
                total += start.elapsed();
                drop(shared);
                arena.sweep().expect("a sweep");
                done += k;
            }
            total
        })
    });
}

criterion_group!(benches, fork_arena, shared);
criterion_main!(benches);
