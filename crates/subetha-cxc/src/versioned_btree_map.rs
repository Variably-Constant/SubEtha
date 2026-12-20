//! `VersionedBTreeMap<K, V>` - an ordered map whose entries carry the
//! epochs they were current between, so a scan reads a fixed view while
//! writers keep running.
//!
//! # What it is
//!
//! A tree holding [`Versioned<V>`] beside a [`SharedEpochs`]. An entry
//! records the epoch it became current and
//! the epoch it stopped being current; a delete stamps the second
//! rather than removing the entry; a scan pins an epoch and sees the
//! entries that were current then. Superseded entries are dropped once
//! no pin can still reach them.
//!
//! # Writers
//!
//! The tree is the third type parameter. The default, a
//! [`SharedBTreeMap`], takes one writer at a time. A
//! [`ConcurrentBTreeMap`] takes any number of threads and processes at
//! once: every insert, removal, sweep and void lands only on the entry it
//! read and goes round again when another write landed first, so no
//! write is lost.
//!
//! # Retention
//!
//! Nothing is copied and no root is retained, so the arena holds the
//! live entries plus the tombstones created since the last sweep.
//! Retention is bounded by write volume between horizon advances, not
//! by how long a scan runs.
//!
//! # The one refusal
//!
//! A map holds one entry per key. When a key that is currently a
//! tombstone is inserted again while a live pin can still need that
//! tombstone, there is nowhere to put the new entry that does not
//! destroy the old one - and destroying it makes the pinned scan lose a
//! row it should have seen, silently. [`insert`](VersionedBTreeMap::insert)
//! refuses with [`VersionedError::RebornUnderPin`] rather than take
//! that trade. What lifts the restriction is the birth epoch joining
//! the key ordering, which makes versions of one key distinct entries;
//! that changes every range bound a caller writes, so it is a decision
//! for the caller and not a default.
//!
//! # Reclamation
//!
//! An insert that exhausts the node arena sweeps entries whose death
//! epoch is below the reclaim horizon and retries, so the caller sizes
//! for live entries plus what dies between sweeps rather than for every
//! entry that has ever existed. Under a live pin the horizon does not
//! move and the sweep frees nothing - a bulk rewrite performed while a
//! scan is running needs the arena to hold the old entries and the new
//! ones at once.

use std::ops::Bound;
use std::path::Path;

use crate::concurrent_btree_map::ConcurrentBTreeMap;
use crate::shared_btree_map::{BTreeError, SharedBTreeMap};
use crate::shared_epochs::{Epoch, EpochError, PinGuard, SharedEpochs};

/// The death epoch of an entry that is still current.
pub const DIED_LIVE: Epoch = Epoch::MAX;

/// A value and the epochs it was current between.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Versioned<V: Copy + Default + 'static> {
    /// The epoch this became current.
    pub born: Epoch,
    /// The epoch it stopped being current, or [`DIED_LIVE`].
    pub died: Epoch,
    pub value: V,
}

impl<V: Copy + Default + 'static> Versioned<V> {
    #[inline]
    pub fn is_live(&self) -> bool {
        self.died == DIED_LIVE
    }

    /// Whether a reader pinned at `pin` sees this entry: it was born at
    /// or before the pin, and had not yet been superseded when the pin
    /// was taken.
    #[inline]
    pub fn visible_at(&self, pin: Epoch) -> bool {
        self.born <= pin && self.died > pin
    }
}

#[derive(Debug)]
pub enum VersionedError {
    /// A key that is a tombstone a live pin can still reach was
    /// inserted again. One entry per key leaves nowhere to put the new
    /// version without destroying a row that scan must still see.
    RebornUnderPin,
    /// The node arena is full and no entry is dead enough to reclaim.
    Full,
    LayoutMismatch(crate::layout::Mismatch),
    /// A zero capacity, a key or value size the map cannot hold, or a
    /// key or value slice of another size than the map's.
    InvalidConfig,
    Epochs(EpochError),
    /// The operating system refused to open, size or map a file; the
    /// error carries its code and message.
    IoError(std::io::Error),
}

impl From<BTreeError> for VersionedError {
    fn from(e: BTreeError) -> Self {
        match e {
            BTreeError::Full => VersionedError::Full,
            BTreeError::LayoutMismatch(m) => VersionedError::LayoutMismatch(m),
            BTreeError::InvalidConfig => VersionedError::InvalidConfig,
            BTreeError::IoError(e) => VersionedError::IoError(e),
        }
    }
}

impl From<EpochError> for VersionedError {
    fn from(e: EpochError) -> Self {
        VersionedError::Epochs(e)
    }
}

impl std::fmt::Display for VersionedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VersionedError::RebornUnderPin => write!(
                f,
                "the key is a tombstone a live scan can still reach; \
                 put the birth epoch in the key to hold both versions"
            ),
            VersionedError::Full => write!(f, "node arena full, nothing reclaimable"),
            VersionedError::LayoutMismatch(m) => write!(f, "a versioned map of another shape: {m}"),
            VersionedError::InvalidConfig => write!(
                f,
                "a zero capacity, a key or value size the map cannot hold, or a wrong-size slice"
            ),
            VersionedError::Epochs(e) => write!(f, "epoch table: {e}"),
            VersionedError::IoError(e) => write!(f, "versioned map io: {e}"),
        }
    }
}

impl std::error::Error for VersionedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            VersionedError::Epochs(e) => Some(e),
            VersionedError::IoError(e) => Some(e),
            VersionedError::RebornUnderPin
            | VersionedError::Full
            | VersionedError::LayoutMismatch(_)
            | VersionedError::InvalidConfig => None,
        }
    }
}

/// Entries a sweep examines per pass. A sweep walks the whole key range
/// in chunks so one pass never builds an unbounded vector.
const SWEEP_CHUNK: usize = 4096;

mod sealed {
    pub trait Sealed {}
}

/// Whether two reads of a key name the same entry, judged by its birth
/// and death epochs: a write stamps a fresh epoch or its compound's
/// ticket, so only two writes of one key inside one compound share both,
/// and those resolve as last writer wins.
fn same<V: Copy + Default + 'static>(a: Option<Versioned<V>>, b: Option<Versioned<V>>) -> bool {
    a.map(|e| (e.born, e.died)) == b.map(|e| (e.born, e.died))
}

/// The ordered map a [`VersionedBTreeMap`] keeps its entries in:
/// [`SharedBTreeMap`], written by one writer at a time, or
/// [`ConcurrentBTreeMap`], written by any number of threads and processes
/// at once. Only those two implement it.
pub trait VersionTree<K, E>: sealed::Sealed + Sized
where
    K: Copy + Ord + Default + 'static,
    E: Copy + Default + 'static,
{
    fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, BTreeError>;
    fn open(path: impl AsRef<Path>, expected_capacity: usize) -> Result<Self, BTreeError>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool;
    fn capacity(&self) -> usize;
    fn get(&self, key: &K) -> Option<E>;
    fn insert(&self, key: K, entry: E) -> Result<Option<E>, BTreeError>;
    /// Insert or overwrite `key` only while `accept` takes what it holds.
    fn insert_if(&self, key: K, entry: E, accept: impl FnMut(Option<E>) -> bool) -> Result<bool, BTreeError>;
    fn remove(&self, key: &K) -> Result<Option<E>, BTreeError>;
    /// Remove `key` only while `accept` takes what it holds.
    fn remove_if(&self, key: &K, accept: impl FnMut(E) -> bool) -> Result<bool, BTreeError>;
    fn range(&self, low: Bound<&K>, high: Bound<&K>, limit: usize) -> Vec<(K, E)>;
    fn flush(&self) -> Result<(), BTreeError>;
}

impl<K: Copy + Ord + Default + 'static, E: Copy + Default + 'static> sealed::Sealed for SharedBTreeMap<K, E> {}

/// One writer at a time, so a conditional write reads, judges and writes
/// with nothing landing between.
impl<K: Copy + Ord + Default + 'static, E: Copy + Default + 'static> VersionTree<K, E> for SharedBTreeMap<K, E> {
    fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, BTreeError> {
        SharedBTreeMap::create(path, capacity)
    }
    fn open(path: impl AsRef<Path>, expected_capacity: usize) -> Result<Self, BTreeError> {
        SharedBTreeMap::open(path, expected_capacity)
    }
    fn len(&self) -> usize {
        SharedBTreeMap::len(self)
    }
    fn is_empty(&self) -> bool {
        SharedBTreeMap::is_empty(self)
    }
    fn capacity(&self) -> usize {
        SharedBTreeMap::capacity(self)
    }
    fn get(&self, key: &K) -> Option<E> {
        SharedBTreeMap::get(self, key)
    }
    fn insert(&self, key: K, entry: E) -> Result<Option<E>, BTreeError> {
        SharedBTreeMap::insert(self, key, entry)
    }
    fn insert_if(&self, key: K, entry: E, mut accept: impl FnMut(Option<E>) -> bool) -> Result<bool, BTreeError> {
        if !accept(SharedBTreeMap::get(self, &key)) {
            return Ok(false);
        }
        SharedBTreeMap::insert(self, key, entry).map(|_| true)
    }
    fn remove(&self, key: &K) -> Result<Option<E>, BTreeError> {
        SharedBTreeMap::remove(self, key)
    }
    fn remove_if(&self, key: &K, mut accept: impl FnMut(E) -> bool) -> Result<bool, BTreeError> {
        match SharedBTreeMap::get(self, key) {
            Some(held) if accept(held) => SharedBTreeMap::remove(self, key).map(|removed| removed.is_some()),
            Some(_) | None => Ok(false),
        }
    }
    fn range(&self, low: Bound<&K>, high: Bound<&K>, limit: usize) -> Vec<(K, E)> {
        SharedBTreeMap::range(self, low, high, limit)
    }
    fn flush(&self) -> Result<(), BTreeError> {
        SharedBTreeMap::flush(self)
    }
}

impl<K: Copy + Ord + Default + 'static, E: Copy + Default + 'static> sealed::Sealed for ConcurrentBTreeMap<K, E> {}

impl<K: Copy + Ord + Default + 'static, E: Copy + Default + 'static> VersionTree<K, E> for ConcurrentBTreeMap<K, E> {
    fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, BTreeError> {
        ConcurrentBTreeMap::create(path, capacity)
    }
    fn open(path: impl AsRef<Path>, expected_capacity: usize) -> Result<Self, BTreeError> {
        ConcurrentBTreeMap::open(path, expected_capacity)
    }
    fn len(&self) -> usize {
        ConcurrentBTreeMap::len(self)
    }
    fn is_empty(&self) -> bool {
        ConcurrentBTreeMap::is_empty(self)
    }
    fn capacity(&self) -> usize {
        ConcurrentBTreeMap::capacity(self)
    }
    fn get(&self, key: &K) -> Option<E> {
        ConcurrentBTreeMap::get(self, key)
    }
    fn insert(&self, key: K, entry: E) -> Result<Option<E>, BTreeError> {
        ConcurrentBTreeMap::insert(self, key, entry)
    }
    fn insert_if(&self, key: K, entry: E, accept: impl FnMut(Option<E>) -> bool) -> Result<bool, BTreeError> {
        ConcurrentBTreeMap::insert_if(self, key, entry, accept)
    }
    fn remove(&self, key: &K) -> Result<Option<E>, BTreeError> {
        ConcurrentBTreeMap::remove(self, key)
    }
    fn remove_if(&self, key: &K, accept: impl FnMut(E) -> bool) -> Result<bool, BTreeError> {
        ConcurrentBTreeMap::remove_if(self, key, accept)
    }
    fn range(&self, low: Bound<&K>, high: Bound<&K>, limit: usize) -> Vec<(K, E)> {
        ConcurrentBTreeMap::range(self, low, high, limit)
    }
    fn flush(&self) -> Result<(), BTreeError> {
        ConcurrentBTreeMap::flush(self)
    }
}

pub struct VersionedBTreeMap<K, V, T = SharedBTreeMap<K, Versioned<V>>>
where
    K: Copy + Ord + Default + 'static,
    V: Copy + Default + 'static,
    T: VersionTree<K, Versioned<V>>,
{
    tree: T,
    epochs: SharedEpochs,
    _types: std::marker::PhantomData<(K, V)>,
}

impl<K, V, T> VersionedBTreeMap<K, V, T>
where
    K: Copy + Ord + Default + 'static,
    V: Copy + Default + 'static,
    T: VersionTree<K, Versioned<V>>,
{
    /// Obtain the map at `tree_path` with its epoch table at
    /// `epochs_path`, initializing either that does not yet exist.
    ///
    /// `capacity` is a node count, as [`SharedBTreeMap::create`] takes;
    /// `max_pins` is how many scans may hold a pin at once.
    pub fn create(
        tree_path: impl AsRef<Path>,
        capacity: usize,
        epochs_path: impl AsRef<Path>,
        max_pins: usize,
    ) -> Result<Self, VersionedError> {
        Ok(Self {
            tree: T::create(tree_path, capacity)?,
            epochs: SharedEpochs::create(epochs_path, max_pins)?,
            _types: std::marker::PhantomData,
        })
    }

    /// Attach to an existing map and its epoch table.
    pub fn open(
        tree_path: impl AsRef<Path>,
        expected_capacity: usize,
        epochs_path: impl AsRef<Path>,
        expected_pins: usize,
    ) -> Result<Self, VersionedError> {
        Ok(Self {
            tree: T::open(tree_path, expected_capacity)?,
            epochs: SharedEpochs::open(epochs_path, expected_pins)?,
            _types: std::marker::PhantomData,
        })
    }

    /// The epoch table, for a caller that reclaims or that wants the
    /// horizon.
    #[inline]
    pub fn epochs(&self) -> &SharedEpochs {
        &self.epochs
    }

    /// Pin the current epoch. Every read taken through the returned
    /// guard sees one fixed view.
    pub fn pin(&self) -> Result<PinGuard<'_>, VersionedError> {
        Ok(self.epochs.pin()?)
    }

    /// Entries the tree holds, live and tombstone alike.
    #[inline]
    pub fn len(&self) -> usize {
        self.tree.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }

    /// Nodes the arena holds.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.tree.capacity()
    }

    /// The value current at `pin`, or `None` if the key was not yet
    /// born then or had already been superseded.
    pub fn get_at(&self, key: &K, pin: &PinGuard<'_>) -> Option<V> {
        self.tree
            .get(key)
            .filter(|e| e.visible_at(pin.epoch()))
            .map(|e| e.value)
    }

    /// The value current right now.
    pub fn get(&self, key: &K) -> Option<V> {
        self.tree.get(key).filter(Versioned::is_live).map(|e| e.value)
    }

    /// Make `key` current with `value`.
    ///
    /// Returns the value it replaced, if the key was live. A key that
    /// is a tombstone a live pin can still reach is refused with
    /// [`VersionedError::RebornUnderPin`]: one entry per key leaves
    /// nowhere to put the new version without destroying a row that
    /// scan must still see.
    pub fn insert(&self, key: K, value: V) -> Result<Option<V>, VersionedError> {
        let born = self.epochs.advance();
        self.insert_at(key, value, born)
    }

    /// Make `key` current with `value`, stamped as born at `born` - the
    /// epoch of an [`EpochTicket`](crate::shared_epochs::EpochTicket)
    /// shared by every entry of one compound write, so a scan sees them
    /// all or none. The refusal is [`insert`](Self::insert)'s.
    pub fn insert_at(&self, key: K, value: V, born: Epoch) -> Result<Option<V>, VersionedError> {
        let entry = Versioned { born, died: DIED_LIVE, value };
        let mut swept = false;
        loop {
            let existing = self.tree.get(&key);
            // Reclaimable is `died <= horizon`, because the horizon is the
            // newest epoch no reader holds. A tombstone above it is one a
            // live pin can still reach.
            if let Some(prev) = existing
                && !prev.is_live()
                && prev.died > self.epochs.reclaim_horizon()
            {
                return Err(VersionedError::RebornUnderPin);
            }
            // The write lands only on the entry this read saw; another
            // writer's landing first sends it round again.
            match self.tree.insert_if(key, entry, |held| same(held, existing)) {
                Ok(true) => return Ok(existing.filter(Versioned::is_live).map(|e| e.value)),
                Ok(false) => {}
                // One sweep, then one more try whatever it freed: another
                // thread's sweep may have taken the tombstones this one
                // would have, and freed the nodes all the same.
                Err(BTreeError::Full) if !swept => {
                    swept = true;
                    match self.sweep() {
                        Ok(_) | Err(VersionedError::Full) => {}
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Stamp `key` as superseded. The entry stays until no pin can
    /// reach it.
    ///
    /// Returns the value that was current, or `None` if the key was
    /// absent or already a tombstone.
    pub fn remove(&self, key: &K) -> Result<Option<V>, VersionedError> {
        let Some(prev) = self.tree.get(key) else {
            return Ok(None);
        };
        if !prev.is_live() {
            return Ok(None);
        }
        let died = self.epochs.advance();
        self.stamp_dead(key, prev, died)
    }

    /// Stamp `key` as superseded at `died`, an
    /// [`EpochTicket`](crate::shared_epochs::EpochTicket)'s epoch shared
    /// by every entry of one compound write. Otherwise as
    /// [`remove`](Self::remove).
    pub fn remove_at(&self, key: &K, died: Epoch) -> Result<Option<V>, VersionedError> {
        let Some(prev) = self.tree.get(key) else {
            return Ok(None);
        };
        if !prev.is_live() {
            return Ok(None);
        }
        self.stamp_dead(key, prev, died)
    }

    fn stamp_dead(&self, key: &K, mut prev: Versioned<V>, died: Epoch) -> Result<Option<V>, VersionedError> {
        loop {
            let stamped = Versioned { died, ..prev };
            match self.tree.insert_if(*key, stamped, |held| same(held, Some(prev))) {
                Ok(true) => return Ok(Some(prev.value)),
                // Another write replaced the entry since it was read: stamp
                // the one current now, if any is live.
                Ok(false) => match self.tree.get(key) {
                    Some(now) if now.is_live() => prev = now,
                    Some(_) | None => return Ok(None),
                },
                // Stamping replaces a key already present, so the arena
                // cannot grow here; a Full is a torn read of a key that
                // vanished under us, and the delete has nothing to do.
                Err(BTreeError::Full) => return Ok(None),
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// The entries current at `pin`, in key order, at most `limit` of
    /// them.
    ///
    /// Resume from a partial result with `Bound::Excluded(last_key)`.
    /// The limit counts entries examined, not entries returned, so a
    /// range dense in tombstones can return fewer than `limit` while
    /// more remain; resume from the last key of the underlying walk,
    /// which [`range_at_with_cursor`](Self::range_at_with_cursor)
    /// reports.
    pub fn range_at(
        &self,
        low: Bound<&K>,
        high: Bound<&K>,
        limit: usize,
        pin: &PinGuard<'_>,
    ) -> Vec<(K, V)> {
        self.range_at_with_cursor(low, high, limit, pin).0
    }

    /// As [`range_at`](Self::range_at), and also the last key the walk
    /// examined, so a caller can resume past the tombstones that were
    /// filtered out.
    pub fn range_at_with_cursor(
        &self,
        low: Bound<&K>,
        high: Bound<&K>,
        limit: usize,
        pin: &PinGuard<'_>,
    ) -> (Vec<(K, V)>, Option<K>) {
        let raw = self.tree.range(low, high, limit);
        let cursor = raw.last().map(|(k, _)| *k);
        let at = pin.epoch();
        let out = raw
            .into_iter()
            .filter(|(_, e)| e.visible_at(at))
            .map(|(k, e)| (k, e.value))
            .collect();
        (out, cursor)
    }

    /// Undo every stamp this map holds at `epoch`: an entry born there is
    /// removed, and an entry superseded there is made current again.
    /// For an epoch whose ticket holder died mid-compound, as
    /// [`SharedEpochs::dead_tickets`] reports; once every structure
    /// sharing the table has voided the epoch, the caller frees the
    /// ticket with [`SharedEpochs::free_dead_ticket`]. Returns the
    /// entries touched.
    ///
    /// Safe to run while the ticket is still held, which is the point:
    /// nothing stamped with an unpublished epoch is visible to any pin,
    /// so undoing it races no reader.
    pub fn void_epoch(&self, epoch: Epoch) -> Result<usize, VersionedError> {
        let mut touched = 0usize;
        let mut cursor: Option<K> = None;
        loop {
            let low = match &cursor {
                Some(k) => Bound::Excluded(k),
                None => Bound::Unbounded,
            };
            let chunk = self.tree.range(low, Bound::Unbounded, SWEEP_CHUNK);
            if chunk.is_empty() {
                break;
            }
            cursor = chunk.last().map(|(k, _)| *k);
            // Each undo lands only on the entry read; one a later write has
            // replaced already superseded the voided stamp.
            for (k, e) in chunk {
                let undone = if e.born == epoch {
                    self.tree.remove_if(&k, |held| same(Some(held), Some(e)))?
                } else if e.died == epoch {
                    self.tree.insert_if(k, Versioned { died: DIED_LIVE, ..e }, |held| same(held, Some(e)))?
                } else {
                    false
                };
                if undone {
                    touched += 1;
                }
            }
        }
        Ok(touched)
    }

    /// Drop every entry superseded below the reclaim horizon, and
    /// report how many went.
    ///
    /// Called on a full arena before an insert reports failure, and
    /// available to a caller that would rather reclaim on its own
    /// schedule. Under a live pin the horizon does not move, so a sweep
    /// during a scan frees only what died before that scan started.
    pub fn sweep(&self) -> Result<usize, VersionedError> {
        let horizon = self.epochs.reclaim_horizon();
        let mut freed = 0usize;
        let mut cursor: Option<K> = None;
        loop {
            let low = match &cursor {
                Some(k) => Bound::Excluded(k),
                None => Bound::Unbounded,
            };
            let chunk = self.tree.range(low, Bound::Unbounded, SWEEP_CHUNK);
            if chunk.is_empty() {
                break;
            }
            cursor = chunk.last().map(|(k, _)| *k);
            for (k, e) in chunk {
                // Removed only while it is still the tombstone read, so an
                // entry written for the key since is kept.
                if !e.is_live() && e.died <= horizon && self.tree.remove_if(&k, |held| same(Some(held), Some(e)))? {
                    freed += 1;
                }
            }
        }
        if freed == 0 {
            return Err(VersionedError::Full);
        }
        Ok(freed)
    }

    pub fn flush(&self) -> Result<(), VersionedError> {
        self.tree.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Concurrent = ConcurrentBTreeMap<u64, Versioned<u64>>;

    struct Fixture<T = SharedBTreeMap<u64, Versioned<u64>>>
    where
        T: VersionTree<u64, Versioned<u64>>,
    {
        dir: std::path::PathBuf,
        map: VersionedBTreeMap<u64, u64, T>,
    }

    impl<T: VersionTree<u64, Versioned<u64>>> Drop for Fixture<T> {
        fn drop(&mut self) {
            // The map is a field and drops after this body runs, so its
            // mappings are still live here; a removal that the OS refuses for
            // that reason is reported, and a panic during an unwinding test
            // would abort the run in place of its own failure message.
            if let Err(e) = std::fs::remove_dir_all(&self.dir) {
                eprintln!("fixture directory {} not removed: {e}", self.dir.display());
            }
        }
    }

    /// A fresh directory for one test: whatever an earlier run left there is
    /// removed, and a removal refused for any reason but absence fails the
    /// test rather than gating it on stale files.
    fn fixture(name: &str, capacity: usize) -> Fixture {
        fixture_over(name, capacity)
    }

    fn fixture_over<T: VersionTree<u64, Versioned<u64>>>(name: &str, capacity: usize) -> Fixture<T> {
        let dir = std::env::temp_dir()
            .join(format!("subetha_vbt_{name}_{}", std::process::id()));
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("stale directory {} not removed: {e}", dir.display()),
        }
        std::fs::create_dir_all(&dir).unwrap();
        let map = VersionedBTreeMap::create(
            dir.join("tree.bin"),
            capacity,
            dir.join("epochs.bin"),
            16,
        )
        .unwrap();
        Fixture { dir, map }
    }

    #[test]
    fn a_scan_pinned_before_a_delete_still_sees_the_row() {
        let f = fixture("pinned_delete", 256);
        f.map.insert(1, 10).unwrap();
        f.map.insert(2, 20).unwrap();

        let pin = f.map.pin().unwrap();
        f.map.remove(&2).unwrap();

        assert_eq!(f.map.get(&2), None, "gone for a reader with no pin");
        assert_eq!(
            f.map.get_at(&2, &pin),
            Some(20),
            "the scan pinned before the delete must still see it"
        );
        let seen = f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &pin);
        assert_eq!(seen, vec![(1, 10), (2, 20)]);
    }

    #[test]
    fn a_scan_does_not_see_a_row_written_after_it_pinned() {
        let f = fixture("pinned_insert", 256);
        f.map.insert(1, 10).unwrap();
        let pin = f.map.pin().unwrap();
        f.map.insert(2, 20).unwrap();

        assert_eq!(f.map.get(&2), Some(20), "current for an unpinned reader");
        assert_eq!(f.map.get_at(&2, &pin), None, "not born when the scan pinned");
        assert_eq!(
            f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &pin),
            vec![(1, 10)]
        );
    }

    /// One entry per key: an update replaces the entry in place, so a
    /// pin taken before it sees neither the old value nor the new.
    #[test]
    fn an_update_replaces_the_entry_so_an_earlier_pin_sees_neither_value() {
        let f = fixture("update", 256);
        f.map.insert(1, 10).unwrap();
        let pin = f.map.pin().unwrap();
        assert_eq!(f.map.insert(1, 11).unwrap(), Some(10));

        assert_eq!(f.map.get(&1), Some(11));
        assert_eq!(
            f.map.get_at(&1, &pin),
            None,
            "the entry the pin saw was replaced in place, so its birth is above the pin"
        );
    }

    /// The refusal, and the reason for it: one entry per key means a
    /// rebirth would overwrite a tombstone a live scan still needs, and
    /// that scan would lose the row with nothing reporting it.
    #[test]
    fn reinserting_a_key_a_live_pin_still_needs_is_refused() {
        let f = fixture("reborn", 256);
        f.map.insert(1, 10).unwrap();
        let pin = f.map.pin().unwrap();
        f.map.remove(&1).unwrap();
        assert_eq!(f.map.get_at(&1, &pin), Some(10));

        assert!(
            matches!(f.map.insert(1, 99).unwrap_err(), VersionedError::RebornUnderPin),
            "the tombstone is still reachable, so it must not be overwritten"
        );
        assert_eq!(
            f.map.get_at(&1, &pin),
            Some(10),
            "the refusal left the pinned view intact"
        );
    }

    #[test]
    fn reinserting_a_key_no_pin_can_reach_is_allowed() {
        let f = fixture("reborn_free", 256);
        f.map.insert(1, 10).unwrap();
        f.map.remove(&1).unwrap();
        // No pin is held, so the horizon has caught up and the
        // tombstone is nobody's.
        assert_eq!(f.map.insert(1, 99).unwrap(), None);
        assert_eq!(f.map.get(&1), Some(99));
    }

    #[test]
    fn a_sweep_drops_only_what_no_pin_can_reach() {
        let f = fixture("sweep", 256);
        for k in 0..8u64 {
            f.map.insert(k, k * 10).unwrap();
        }
        f.map.remove(&3).unwrap();
        let before = f.map.len();

        let pin = f.map.pin().unwrap();
        f.map.remove(&5).unwrap();
        assert_eq!(
            f.map.sweep().unwrap(),
            1,
            "key 3 died before the pin; key 5 died after it and stays"
        );
        assert_eq!(f.map.len(), before - 1);
        assert_eq!(f.map.get_at(&5, &pin), Some(50), "the pinned view is intact");
        drop(pin);

        assert_eq!(f.map.sweep().unwrap(), 1, "with the pin gone key 5 goes too");
    }

    #[test]
    fn a_sweep_with_nothing_reclaimable_reports_full() {
        let f = fixture("sweep_empty", 256);
        f.map.insert(1, 10).unwrap();
        assert!(matches!(f.map.sweep().unwrap_err(), VersionedError::Full));
    }

    /// An insert that exhausts the arena reclaims and retries rather
    /// than failing while dead entries are still held.
    #[test]
    fn an_insert_that_exhausts_the_arena_sweeps_and_retries() {
        let f = fixture("exhaust", 4);
        let mut wrote = 0u64;
        // Fill until the arena is genuinely out of nodes.
        loop {
            match f.map.insert(wrote, wrote) {
                Ok(_) => wrote += 1,
                Err(VersionedError::Full) => break,
                Err(e) => panic!("unexpected {e:?}"),
            }
            assert!(wrote < 10_000, "arena never filled");
        }
        assert!(wrote > 0, "nothing was ever written");

        // Retire half of them with no pin held, so the horizon covers
        // every tombstone.
        for k in 0..wrote / 2 {
            f.map.remove(&k).unwrap();
        }
        f.map
            .insert(wrote, wrote)
            .expect("the insert must reclaim the tombstones and succeed");
        assert_eq!(f.map.get(&wrote), Some(wrote));
    }

    #[test]
    fn a_range_matches_a_std_btreemap_filtered_at_the_pin() {
        let f = fixture("oracle", 4096);
        let mut oracle = std::collections::BTreeMap::new();
        for i in 0..200u64 {
            let k = i * 3 + 7;
            f.map.insert(k, i).unwrap();
            oracle.insert(k, i);
        }
        let pin = f.map.pin().unwrap();
        // Everything after the pin is invisible to it.
        for i in 200..260u64 {
            f.map.insert(i * 3 + 7, i).unwrap();
        }
        // Each of these was inserted live above (k = 3i + 7 for i = 1, 31,
        // 81), so a remove that finds nothing is a defect, not a no-op.
        for k in [10u64, 100, 250] {
            assert!(f.map.remove(&k).unwrap().is_some(), "key {k} was live and must be removed");
        }

        let got = f.map.range_at(Bound::Unbounded, Bound::Unbounded, 4096, &pin);
        let want: Vec<(u64, u64)> = oracle.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(got, want, "the pinned view is the store as it was at the pin");
    }

    #[test]
    fn a_chunked_resume_covers_the_same_rows_as_one_call() {
        let f = fixture("chunked", 4096);
        for i in 0..300u64 {
            f.map.insert(i, i).unwrap();
        }
        for k in (0..300u64).step_by(3) {
            f.map.remove(&k).unwrap();
        }
        let pin = f.map.pin().unwrap();

        let whole = f.map.range_at(Bound::Unbounded, Bound::Unbounded, 4096, &pin);
        let mut chunked = Vec::new();
        let mut cursor: Option<u64> = None;
        loop {
            let low = match &cursor {
                Some(k) => Bound::Excluded(k),
                None => Bound::Unbounded,
            };
            let (rows, next) =
                f.map.range_at_with_cursor(low, Bound::Unbounded, 7, &pin);
            chunked.extend(rows);
            match next {
                Some(k) => cursor = Some(k),
                None => break,
            }
        }
        assert_eq!(chunked, whole, "resuming past filtered tombstones loses nothing");
    }

    /// Entries stamped from one ticket are seen all or none: a pin taken
    /// while the ticket is open sees none of them (and still sees what
    /// they superseded); a pin taken after publish sees them all.
    #[test]
    fn a_compound_write_is_all_or_none_to_a_scan() {
        let f = fixture("compound", 256);
        f.map.insert(1, 10).unwrap();
        f.map.insert(2, 20).unwrap();

        let t = f.map.epochs().begin().unwrap();
        f.map.insert_at(3, 30, t.epoch()).unwrap();
        f.map.insert_at(4, 40, t.epoch()).unwrap();
        f.map.remove_at(&1, t.epoch()).unwrap();

        let mid = f.map.pin().unwrap();
        assert_eq!(
            f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &mid),
            vec![(1, 10), (2, 20)],
            "mid-write: nothing the compound did is visible, and what it removed still is"
        );
        t.publish();
        let after = f.map.pin().unwrap();
        assert_eq!(
            f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &after),
            vec![(2, 20), (3, 30), (4, 40)],
            "after publish: all of it, at once"
        );
        assert_eq!(
            f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &mid),
            vec![(1, 10), (2, 20)],
            "the earlier pin keeps its view"
        );
    }

    /// A compound write whose ticket is never published - its writer
    /// died - is undone by void_epoch: what it inserted goes, what it
    /// removed is current again, and the map reads as before it began.
    #[test]
    fn voiding_an_epoch_undoes_a_dead_compound_write() {
        let f = fixture("void", 256);
        f.map.insert(1, 10).unwrap();
        f.map.insert(2, 20).unwrap();
        let before = f.map.pin().unwrap();
        let base = f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &before);
        drop(before);

        let t = f.map.epochs().begin().unwrap();
        let e = t.epoch();
        f.map.insert_at(3, 30, e).unwrap();
        f.map.insert_at(2, 21, e).unwrap();
        f.map.remove_at(&1, e).unwrap();
        // The writer dies here: the ticket is neither published nor
        // dropped through its guard.
        std::mem::forget(t);

        assert_eq!(f.map.void_epoch(e).unwrap(), 3, "two inserts and one removal undone");
        assert_eq!(f.map.get(&3), None);
        assert_eq!(f.map.get(&1), Some(10), "the removal is undone");
        // An update stamped at e replaced key 2's live entry; voiding
        // removes the version born at e, and the key reads as absent
        // until the caller restores it from its own record - which is
        // why every structure sharing the table voids, not just this one.
        assert_eq!(f.map.get(&2), None);
        let now = f.map.pin().unwrap();
        let after = f.map.range_at(Bound::Unbounded, Bound::Unbounded, 64, &now);
        assert_eq!(after, vec![(1, 10)]);
        assert_ne!(after, base, "the overwritten value is the caller's to restore");
    }

    /// Threads inserting at once into shared leaves all land: the lost
    /// insert a free-threaded Python map showed, on the tree built for
    /// concurrent writers.
    #[test]
    fn inserts_from_many_threads_all_land_on_the_concurrent_tree() {
        const THREADS: u64 = 8;
        const EACH: u64 = 500;
        let f = fixture_over::<Concurrent>("mt_insert", 16384);
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let map = &f.map;
                s.spawn(move || {
                    for i in 0..EACH {
                        let k = i * THREADS + t;
                        assert_eq!(map.insert(k, k + 1).unwrap(), None, "key {k} was never written before");
                    }
                });
            }
        });
        assert_eq!(f.map.len(), (THREADS * EACH) as usize);
        for k in 0..THREADS * EACH {
            assert_eq!(f.map.get(&k), Some(k + 1), "key {k} lost");
        }
    }

    /// Writers racing on the same few keys while another thread sweeps.
    /// Every value written is reported exactly once: displaced by an
    /// insert, returned by a remove, or current at the end. A write lost
    /// to a race, or a sweep that took a fresh entry, leaves a value never
    /// reported; a write that landed on an entry it did not read reports
    /// one twice.
    #[test]
    fn same_key_writers_racing_a_sweep_lose_and_repeat_nothing() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const THREADS: u64 = 8;
        const ROUNDS: u64 = 2000;
        const KEYS: u64 = 16;
        let f = fixture_over::<Concurrent>("mt_sweep", 16384);
        let stop = AtomicBool::new(false);
        let mut seen = std::thread::scope(|s| {
            let map = &f.map;
            let stop = &stop;
            let sweeper = s.spawn(move || {
                let mut passes = 0u64;
                while !stop.load(Ordering::Acquire) {
                    match map.sweep() {
                        Ok(_) | Err(VersionedError::Full) => passes += 1,
                        Err(e) => panic!("sweep failed: {e:?}"),
                    }
                }
                passes
            });
            let writers: Vec<_> = (0..THREADS)
                .map(|t| {
                    s.spawn(move || {
                        let mut reported = Vec::new();
                        for r in 0..ROUNDS {
                            let k = r % KEYS;
                            if let Some(d) = map.insert(k, t * ROUNDS + r + 1).unwrap() {
                                reported.push(d);
                            }
                            if r % 2 == 1
                                && let Some(d) = map.remove(&k).unwrap()
                            {
                                reported.push(d);
                            }
                        }
                        reported
                    })
                })
                .collect();
            let all: Vec<u64> = writers.into_iter().flat_map(|w| w.join().unwrap()).collect();
            stop.store(true, Ordering::Release);
            assert!(sweeper.join().unwrap() > 0, "the sweep never ran");
            all
        });
        for k in 0..KEYS {
            if let Some(v) = f.map.get(&k) {
                seen.push(v);
            }
        }
        seen.sort_unstable();
        let written: Vec<u64> = (1..=THREADS * ROUNDS).collect();
        assert_eq!(seen.len(), written.len(), "values reported against values written");
        assert_eq!(seen, written);
    }
}
