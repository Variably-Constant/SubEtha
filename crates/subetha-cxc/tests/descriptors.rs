//! Every ring layout the bindings expose, and a file-backed structure of
//! each kind beside them, gives back every descriptor (Unix) or handle
//! (Windows) it took once its handles drop. The rings run anonymous,
//! file-backed, and named in shared memory, alone and with the wakers and
//! notifier a blocking ring adds. On Unix none of them keeps a descriptor
//! on a file it has mapped while it lives, since a mapping keeps its pages
//! without one; what a layout does keep, such as a notifier's pipe, is
//! printed beside the check. The count is the whole process's, so the
//! layouts run one after another in one test, each once beforehand so a
//! one-time cost of first use is not read as a leak.

use std::any::Any;
use std::path::Path;
use std::sync::Arc;

use subetha_cxc::adaptive_ring::AdaptiveRing;
use subetha_cxc::laned_versioned_map::LanedVersionedMap;
use subetha_cxc::ring_holders::LastHolder;
use subetha_cxc::shared_atomic::SharedAtomicU64;
use subetha_cxc::shared_cell::SharedCell;
use subetha_cxc::shared_epochs::SharedEpochs;
use subetha_cxc::shared_hash_map::SharedHashMap;
use subetha_cxc::shared_region::SharedRegion;
use subetha_cxc::shared_slab::SharedSlab;
use subetha_cxc::shared_string_arena::SharedStringArena;
use subetha_cxc::shared_universal::SharedUniversal;
use subetha_cxc::shared_vec::SharedVec;
use subetha_cxc::shm_file::ShmNamespace;
use subetha_cxc::BlockingAdaptiveRing;

/// Waiters each waker of a blocking ring makes room for.
const WAITERS: usize = 4;

/// The descriptors this process holds.
#[cfg(target_os = "linux")]
fn descriptors() -> Vec<i32> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir("/proc/self/fd").expect("this process's descriptors") {
        let name = entry.expect("a descriptor entry").file_name();
        let number = name.to_str().expect("a descriptor's name is text");
        found.push(number.parse().expect("a descriptor's name is its number"));
    }
    found
}

/// The descriptors this process holds.
#[cfg(all(unix, not(target_os = "linux")))]
fn descriptors() -> Vec<i32> {
    // SAFETY: getdtablesize and fcntl(F_GETFD) only read the descriptor table.
    let top = unsafe { libc::getdtablesize() };
    (0..top).filter(|&fd| unsafe { libc::fcntl(fd, libc::F_GETFD) } != -1).collect()
}

/// Descriptors this process holds.
#[cfg(unix)]
fn held() -> usize {
    descriptors().len()
}

/// Handles this process holds.
#[cfg(windows)]
fn held() -> usize {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};
    let mut count = 0u32;
    // SAFETY: the pseudo-handle of this process, and a count the call writes.
    let done = unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut count) };
    assert_ne!(done, 0, "GetProcessHandleCount: {}", std::io::Error::last_os_error());
    count as usize
}

/// Adds the device and inode of every regular file under `dir`, at any
/// depth, to `files`.
#[cfg(unix)]
fn regular_files(dir: &Path, files: &mut std::collections::HashSet<(libc::dev_t, libc::ino_t)>) {
    use std::os::unix::ffi::OsStrExt;
    for entry in std::fs::read_dir(dir).expect("a folder of the layouts' files") {
        let path = entry.expect("an entry of the layouts' files").path();
        let name = std::ffi::CString::new(path.as_os_str().as_bytes()).expect("a path without a NUL");
        // SAFETY: zeroed bytes are a valid stat, and lstat fills it from a
        // NUL-terminated path.
        let mut status: libc::stat = unsafe { std::mem::zeroed() };
        let done = unsafe { libc::lstat(name.as_ptr(), &mut status) };
        assert_eq!(done, 0, "lstat {}: {}", path.display(), std::io::Error::last_os_error());
        match status.st_mode & libc::S_IFMT {
            libc::S_IFREG => {
                files.insert((status.st_dev, status.st_ino));
            }
            libc::S_IFDIR => regular_files(&path, files),
            _ => {}
        }
    }
}

/// How many of this process's descriptors hold a regular file under `dir`.
#[cfg(unix)]
fn files_held_under(dir: &Path) -> usize {
    let mut files = std::collections::HashSet::new();
    regular_files(dir, &mut files);
    descriptors()
        .into_iter()
        .filter(|&fd| {
            // SAFETY: zeroed bytes are a valid stat, and fstat fills it.
            let mut status: libc::stat = unsafe { std::mem::zeroed() };
            let done = unsafe { libc::fstat(fd, &mut status) };
            done == 0 && files.contains(&(status.st_dev, status.st_ino))
        })
        .count()
}

/// One item sent through `from` and received through `to`. A receive
/// copies the whole slot, so the item is the bytes sent, then zeros.
fn round_trip(from: &AdaptiveRing, to: &AdaptiveRing) {
    let item = b"ping";
    from.try_send(0, item).expect("send");
    let mut out = [0u8; 64];
    let n = to.try_recv(0, &mut out).expect("receive");
    assert!(n >= item.len(), "a {n}-byte receive of a {}-byte item", item.len());
    assert_eq!(&out[..item.len()], item);
}

/// Builds one layout, uses it, and returns every handle it made.
type Layout = fn(&Path, &str) -> Box<dyn Any>;

/// An anonymous ring, after an item has crossed it.
fn anonymous(_dir: &Path, _name: &str) -> Box<dyn Any> {
    let ring = AdaptiveRing::create_anon(1, 1, 8).expect("make the ring");
    round_trip(&ring, &ring);
    Box::new(ring)
}

/// A ring in files, made and opened, with a blocking ring's wakers and an
/// attached notifier beside the made handle, after an item has crossed it.
fn file_backed(dir: &Path, name: &str) -> Box<dyn Any> {
    let prefix = dir.join(name);
    let made = Arc::new(AdaptiveRing::create(&prefix, 1, 1, 8).expect("make the ring"));
    let opened = AdaptiveRing::open(&prefix, 1, 1, 8).expect("open the ring");
    let blocking = BlockingAdaptiveRing::beside_files(Arc::clone(&made), &prefix, WAITERS).expect("its wakers");
    let notifier = blocking.notifiers().attach().expect("attach a notifier");
    round_trip(&opened, &made);
    Box::new((made, opened, blocking, notifier))
}

/// A ring in named shared memory, made and opened by name, each side with a
/// blocking ring's wakers, and an attached notifier, after an item has
/// crossed it. The last holder removes every name.
fn named(_dir: &Path, name: &str) -> Box<dyn Any> {
    let suffixes = ["_cwaker", "_pwaker", "_notify"];
    let made = AdaptiveRing::create_shmfs(name, 1, 1, 8)
        .expect("make the ring")
        .with_last_holder(2, LastHolder::Unlink, &suffixes)
        .expect("hold the ring");
    let made = Arc::new(made);
    let made_blocking = BlockingAdaptiveRing::beside_shm(Arc::clone(&made), name, ShmNamespace::Session, true, None, WAITERS)
        .expect("the made side's wakers");
    let opened = AdaptiveRing::open_shmfs(name, 1, 1, 8)
        .expect("open the ring by name")
        .with_last_holder(2, LastHolder::Unlink, &suffixes)
        .expect("hold the ring");
    let opened = Arc::new(opened);
    let opened_blocking = BlockingAdaptiveRing::beside_shm(Arc::clone(&opened), name, ShmNamespace::Session, false, None, WAITERS)
        .expect("the opened side's wakers");
    let notifier = made_blocking.notifiers().attach().expect("attach a notifier");
    round_trip(&opened, &made);
    Box::new((made_blocking, opened_blocking, made, opened, notifier))
}

/// A file-backed structure made at `name` in `dir` by `make`, and attached
/// to again by the same call, the way a second process attaches.
fn made_and_attached<T: Any, E: std::fmt::Debug>(
    dir: &Path,
    name: &str,
    make: fn(&Path) -> Result<T, E>,
) -> Box<dyn Any> {
    let path = dir.join(name);
    let made = make(&path).expect("make the structure");
    let attached = make(&path).expect("attach to the structure");
    Box::new((made, attached))
}

#[test]
fn every_layout_gives_back_what_it_took() {
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("subetha-descriptors-{pid}"));
    std::fs::create_dir_all(&dir).expect("a folder for the layouts' files");
    let layouts: [(&str, Layout); 13] = [
        ("anonymous", anonymous),
        ("file", file_backed),
        ("named", named),
        ("cell", |dir, name| made_and_attached(dir, name, |path| SharedCell::<u64>::create(path))),
        ("atomic", |dir, name| made_and_attached(dir, name, |path| SharedAtomicU64::create(path, 0))),
        ("region", |dir, name| made_and_attached(dir, name, |path| SharedRegion::<u64>::create(path, 64))),
        ("slab", |dir, name| made_and_attached(dir, name, |path| SharedSlab::<u64>::create(path, 64))),
        ("vec", |dir, name| made_and_attached(dir, name, |path| SharedVec::<u64>::create(path, 64, 1))),
        ("hash_map", |dir, name| made_and_attached(dir, name, |path| SharedHashMap::<u64, u64>::create(path, 64))),
        ("string_arena", |dir, name| made_and_attached(dir, name, |path| SharedStringArena::create(path, 4096))),
        ("epochs", |dir, name| made_and_attached(dir, name, |path| SharedEpochs::create(path, 4))),
        ("universal_set", |dir, name| made_and_attached(dir, name, |path| SharedUniversal::<u64>::create(path, 64))),
        ("laned_map", |dir, name| {
            made_and_attached(dir, name, |path| LanedVersionedMap::<u64, u64>::create(path, 2, 64, 4))
        }),
    ];
    for (layout, run) in layouts {
        drop(run(&dir, &format!("warm_{layout}_{pid}")));
        let before = held();
        let alive = run(&dir, &format!("measured_{layout}_{pid}"));
        let during = held();
        #[cfg(unix)]
        assert_eq!(files_held_under(&dir), 0, "{layout}: a descriptor holds a file it has mapped");
        drop(alive);
        let after = held();
        eprintln!("{layout}: {} held while alive", during.saturating_sub(before));
        assert_eq!(
            after,
            before,
            "{layout}: {} descriptors or handles kept after every handle dropped",
            after.saturating_sub(before)
        );
    }
    std::fs::remove_dir_all(&dir).expect("remove the layouts' files");
}
