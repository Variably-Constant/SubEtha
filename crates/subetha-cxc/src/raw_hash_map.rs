//! `RawHashMap` - the shared hash map at key and value sizes chosen at
//! run time, for attachers that know their entry as two byte counts
//! rather than two Rust types.
//!
//! It shares the region layout, the header, the slot and the protocol of
//! [`SharedHashMap`](crate::SharedHashMap): FNV-1a over the key bytes, a
//! linear probe, a state byte claimed by CAS, a SeqLock per slot, the hash
//! stored last as the publish, every write to a published entry re-checked
//! under the slot's lock, and the removal count an insert of a new key
//! reads again before it publishes. A raw handle and a typed handle on
//! the same file interoperate when `key_size` is `size_of::<K>()` and
//! `value_size` is `size_of::<V>()`, since the typed map stores exactly
//! the bytes of its `K` and `V`. Keys compare as bytes, which is what the
//! typed map's `Eq` means for a plain-data key.
//!
//! Every operation copies bytes: a key or value shorter than its size is
//! refused, never padded, because a padded key would be a different key.

use std::fs::File;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::Ordering;

use memmap2::{MmapMut, MmapOptions};

use crate::shared_hash_map::{
    fnv1a_64, map_file_size, remove_in_flight, word_map_file_size, InsertOutcome, MapError, MapHeader, MapSlot,
    HASH_UNSET, MAP_MAGIC, MAP_PAYLOAD_BYTES, MAP_W8_MAGIC, SLOT_EMPTY, SLOT_OCCUPIED, SLOT_TOMBSTONE,
};
use crate::w8_table::{self, W8Table};

/// Where a probe left the key.
enum Placed {
    New,
    /// The key was present; its previous value was copied out.
    Existing,
}

/// One probe pass's verdict.
enum Probe {
    Placed(Placed),
    /// A claim went to another writer or was given back, or the key's
    /// entry was removed under the probe; probe again.
    Restart,
    Full,
}

/// What an occupied slot says about the key a probe is placing.
enum Found {
    /// The slot holds the key; its value, the one replaced when the probe
    /// overwrites, was copied out.
    Here,
    /// The slot holds another key.
    Elsewhere,
    /// The slot stopped being occupied while the probe waited on it, a
    /// claim given back or a remove, and is a tombstone the probe may take.
    Vacated,
    /// The slot held the key when the probe matched its hash and no longer
    /// did under its lock.
    Moved,
}

/// How a claim on a free slot ended.
enum Claim {
    Placed,
    /// Another writer took the slot first.
    Lost,
    /// A remove landed during the walk, so the slot was given back.
    GaveBack,
}

pub struct RawHashMap {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    capacity: usize,
    cap_mask: usize,
    cap_is_pow2: bool,
    key_size: usize,
    value_size: usize,
    /// Whether this is a word map, its entries in `w8`.
    word: bool,
    /// The buckets a word map keeps its entries in; a table over none for
    /// a map of slots.
    w8: W8Table,
    header_sidecar: subetha_core::HandshakeHeader,
    ring_sidecar: Box<subetha_core::ObservationRing>,
}

unsafe impl Send for RawHashMap {}
unsafe impl Sync for RawHashMap {}

impl subetha_sidecar::AdaptiveInstance for RawHashMap {
    fn header(&self) -> &subetha_core::HandshakeHeader { &self.header_sidecar }
    fn ring(&self) -> &subetha_core::ObservationRing { &self.ring_sidecar }
    fn make_policy(&self) -> Box<dyn subetha_sidecar::Policy> {
        Box::new(subetha_sidecar::NoMigrationPolicy)
    }
}

impl RawHashMap {
    /// Whether a map of these sizes is a word map, as the typed map of a
    /// key and value of the same sizes is.
    const fn is_word(key_size: usize, value_size: usize) -> bool {
        key_size >= 1 && key_size + value_size <= 8
    }

    fn file_size(capacity: usize, key_size: usize, value_size: usize) -> usize {
        if Self::is_word(key_size, value_size) { word_map_file_size(capacity) } else { map_file_size(capacity) }
    }

    fn magic(key_size: usize, value_size: usize) -> u32 {
        if Self::is_word(key_size, value_size) { MAP_W8_MAGIC } else { MAP_MAGIC }
    }

    fn check_sizes(key_size: usize, value_size: usize) -> Result<(), MapError> {
        if key_size == 0 || key_size + value_size > MAP_PAYLOAD_BYTES {
            return Err(MapError::PayloadTooLarge);
        }
        if Self::is_word(key_size, value_size) && !crate::atomic_pair::supported() {
            return Err(MapError::IoError(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "this processor has no lock-free 16-byte compare-and-swap",
            )));
        }
        Ok(())
    }

    /// `key` and `value`, each exactly its size, as a word map's entry: the
    /// key's bytes, then the value's.
    fn entry(key: &[u8], value: &[u8]) -> u64 {
        let mut e = [0u8; 8];
        e[..key.len()].copy_from_slice(key);
        e[key.len()..key.len() + value.len()].copy_from_slice(value);
        u64::from_le_bytes(e)
    }

    /// Copy the value of a word map's entry `e` into `value_out`.
    fn copy_value(&self, e: u64, value_out: &mut [u8]) {
        let bytes = e.to_le_bytes();
        value_out[..self.value_size].copy_from_slice(&bytes[self.key_size..self.key_size + self.value_size]);
    }

    /// A word map's home bucket for `key`: FNV-1a over its bytes, where the
    /// typed map finds it too.
    fn word_home(&self, key: &[u8]) -> usize {
        self.w8.home_of(fnv1a_64(key))
    }

    /// Obtain the map at `path` for `key_size`-byte keys and
    /// `value_size`-byte values, initializing an empty one if the path
    /// does not yet exist and attaching to it if it does. A region built
    /// with another capacity or other sizes is a `LayoutMismatch`.
    pub fn create(path: impl AsRef<Path>, capacity: usize, key_size: usize, value_size: usize) -> Result<Self, MapError> {
        Self::check_sizes(key_size, value_size)?;
        assert!(capacity >= 2);
        let total = Self::file_size(capacity, key_size, value_size);
        let (file, mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            total,
            |ptr| unsafe { Self::init_region(ptr, capacity, key_size, value_size) },
            |ptr| unsafe { u64::from((*(ptr as *const MapHeader)).magic) },
            u64::from(Self::magic(key_size, value_size)),
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, MapError::LayoutMismatch))?;
        Self::from_region(file, mmap, capacity, key_size, value_size)
    }

    /// Truncate the map at `path` and initialize an empty one, discarding
    /// whatever entries a live peer holds.
    pub fn reset(path: impl AsRef<Path>, capacity: usize, key_size: usize, value_size: usize) -> Result<Self, MapError> {
        Self::check_sizes(key_size, value_size)?;
        assert!(capacity >= 2);
        let total = Self::file_size(capacity, key_size, value_size);
        let (file, mmap) = crate::mmf_attach::reset(path.as_ref(), total, |ptr| unsafe {
            Self::init_region(ptr, capacity, key_size, value_size)
        })?;
        Self::from_region(file, mmap, capacity, key_size, value_size)
    }

    /// Attach to an existing map; an absent file is an I/O error and a
    /// region of another shape a `LayoutMismatch`.
    pub fn open(path: impl AsRef<Path>, expected_capacity: usize, key_size: usize, value_size: usize) -> Result<Self, MapError> {
        Self::check_sizes(key_size, value_size)?;
        let total = Self::file_size(expected_capacity, key_size, value_size);
        let file = crate::region_file::open_existing(path.as_ref())?;
        let len = file.metadata()?.len();
        if len < total as u64 {
            return Err(MapError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                len,
                total as u64,
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        Self::from_region(file, mmap, expected_capacity, key_size, value_size)
    }

    /// Lay out an empty map: the layout fields first, magic last, because
    /// attachers spin on the magic.
    ///
    /// # Safety
    /// `ptr` addresses at least `map_file_size(capacity)` writable zeroed
    /// bytes.
    unsafe fn init_region(ptr: *mut u8, capacity: usize, key_size: usize, value_size: usize) {
        let hdr = ptr as *mut MapHeader;
        unsafe {
            (*hdr).capacity = capacity as u32;
            (*hdr).key_size = key_size as u32;
            (*hdr).value_size = value_size as u32;
            std::ptr::write_volatile(&raw mut (*hdr).magic, Self::magic(key_size, value_size));
        }
    }

    fn from_region(file: File, mmap: MmapMut, capacity: usize, key_size: usize, value_size: usize) -> Result<Self, MapError> {
        let hdr = unsafe { &*(mmap.as_ptr() as *const MapHeader) };
        crate::layout::Mismatch::first(&[
            ("magic", u64::from(hdr.magic), u64::from(Self::magic(key_size, value_size))),
            ("capacity", u64::from(hdr.capacity), capacity as u64),
            ("key size", u64::from(hdr.key_size), key_size as u64),
            ("value size", u64::from(hdr.value_size), value_size as u64),
        ])
        .map_err(MapError::LayoutMismatch)?;
        let word = Self::is_word(key_size, value_size);
        let w8 = if word {
            // SAFETY: the buckets follow the 64-byte header in the page-aligned
            // mapping of word_map_file_size(capacity) bytes the handle holds,
            // and check_sizes found the 16-byte swap.
            unsafe { W8Table::new(mmap.as_ptr().add(size_of::<MapHeader>()) as *mut u8, capacity, key_size) }
        } else {
            W8Table::unused()
        };
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file),
            mmap,
            capacity,
            cap_mask: capacity.wrapping_sub(1),
            cap_is_pow2: capacity.is_power_of_two(),
            key_size,
            value_size,
            word,
            w8,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    #[inline]
    fn wrap(&self, i: usize) -> usize {
        if self.cap_is_pow2 { i & self.cap_mask } else { i % self.capacity }
    }

    #[inline]
    pub fn capacity(&self) -> usize { self.capacity }

    #[inline]
    pub fn key_size(&self) -> usize { self.key_size }

    #[inline]
    pub fn value_size(&self) -> usize { self.value_size }

    #[inline]
    pub fn len(&self) -> usize {
        self.header().count.load(Ordering::Acquire) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    fn header(&self) -> &MapHeader {
        unsafe { &*(self.mmap.as_ptr() as *const MapHeader) }
    }

    fn slot(&self, idx: usize) -> &MapSlot {
        let base = unsafe { self.mmap.as_ptr().add(size_of::<MapHeader>()) };
        unsafe { &*(base.add(idx * size_of::<MapSlot>()) as *const MapSlot) }
    }

    /// FNV-1a over the key bytes, with 0 remapped to 1: 0 marks a claimed
    /// slot not yet published.
    fn hash_key(key: &[u8]) -> u64 {
        match fnv1a_64(key) {
            HASH_UNSET => 1,
            h => h,
        }
    }

    /// The key and value a caller passes, each exactly its size.
    fn check_entry(&self, key: &[u8], value: &[u8]) -> Result<(), MapError> {
        if key.len() != self.key_size || value.len() != self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        Ok(())
    }

    fn check_key(&self, key: &[u8]) -> Result<(), MapError> {
        if key.len() != self.key_size {
            return Err(MapError::PayloadTooLarge);
        }
        Ok(())
    }

    /// Take a slot's SeqLock for writing: CAS the version from even to
    /// odd, spinning while another writer holds it.
    #[inline]
    fn lock_slot(&self, slot: &MapSlot) -> u32 {
        loop {
            let v = slot.version.load(Ordering::Acquire);
            if v & 1 == 0
                && slot
                    .version
                    .compare_exchange_weak(v, v + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return v + 1;
            }
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn unlock_slot(&self, slot: &MapSlot, held: u32) {
        slot.version.store(held + 1, Ordering::Release);
    }

    #[inline]
    fn payload_ptr(&self, slot_idx: usize) -> *mut u8 {
        unsafe {
            self.mmap
                .as_ptr()
                .add(size_of::<MapHeader>())
                .add(slot_idx * size_of::<MapSlot>())
                .add(std::mem::offset_of!(MapSlot, payload)) as *mut u8
        }
    }

    /// Copy a key and a value into a slot's payload; the caller holds the
    /// slot's SeqLock.
    unsafe fn copy_payload(&self, slot_idx: usize, key: &[u8], value: &[u8]) {
        let base = self.payload_ptr(slot_idx);
        unsafe {
            std::ptr::copy_nonoverlapping(key.as_ptr(), base, self.key_size);
            std::ptr::copy_nonoverlapping(value.as_ptr(), base.add(self.key_size), self.value_size);
        }
    }

    fn write_payload(&self, slot_idx: usize, key: &[u8], value: &[u8]) {
        let slot = self.slot(slot_idx);
        let held = self.lock_slot(slot);
        unsafe { self.copy_payload(slot_idx, key, value) };
        self.unlock_slot(slot, held);
    }

    fn publish_claimed(&self, slot_idx: usize, h: u64, key: &[u8], value: &[u8]) {
        self.write_payload(slot_idx, key, value);
        self.slot(slot_idx).hash.store(h, Ordering::Release);
    }

    /// A claimed slot's hash, waiting out a writer that has claimed the
    /// slot and not yet published it.
    #[inline]
    fn published_hash(&self, slot: &MapSlot) -> u64 {
        loop {
            let h = slot.hash.load(Ordering::Acquire);
            if h != HASH_UNSET {
                return h;
            }
            if slot.state.load(Ordering::Acquire) != SLOT_OCCUPIED {
                return HASH_UNSET;
            }
            std::hint::spin_loop();
        }
    }

    /// SeqLock-read a slot's payload into `key_out` and `value_out`, each
    /// at least its size long; the copy is retried while a writer holds
    /// the slot.
    fn read_payload(&self, slot_idx: usize, key_out: &mut [u8], value_out: &mut [u8]) {
        let slot = self.slot(slot_idx);
        loop {
            let v1 = slot.version.load(Ordering::Acquire);
            if v1 & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            unsafe { self.copy_out_locked(slot_idx, key_out, value_out) };
            let v2 = slot.version.load(Ordering::Acquire);
            if v1 == v2 {
                return;
            }
        }
    }

    /// Copy a slot's payload out; the caller holds the slot's SeqLock or
    /// validates the version around the copy.
    unsafe fn copy_out_locked(&self, slot_idx: usize, key_out: &mut [u8], value_out: &mut [u8]) {
        let src = self.payload_ptr(slot_idx);
        unsafe {
            std::ptr::copy_nonoverlapping(src, key_out.as_mut_ptr(), self.key_size);
            std::ptr::copy_nonoverlapping(src.add(self.key_size), value_out.as_mut_ptr(), self.value_size);
        }
    }

    /// Insert or update. `Inserted` for a new key, `Updated` when an
    /// existing key's value was overwritten, `Err(Full)` when the probe
    /// found no slot, `Err(PayloadTooLarge)` when `key` or `value` is not
    /// exactly its size.
    pub fn insert(&self, key: &[u8], value: &[u8]) -> Result<InsertOutcome, MapError> {
        self.check_entry(key, value)?;
        let mut scratch = [0u8; MAP_PAYLOAD_BYTES];
        let r = self.place(key, value, true, &mut scratch);
        self.ring_sidecar.push_op(
            crate::sidecar_ops::hash_map::OP_INSERT,
            if matches!(r, Err(MapError::Full)) { 1 } else { 0 },
        );
        match r? {
            Placed::New => Ok(InsertOutcome::Inserted),
            Placed::Existing => Ok(InsertOutcome::Updated),
        }
    }

    /// Insert `key` only if it is absent: `Ok(false)` when this call
    /// placed it, `Ok(true)` when a value was already present, copied into
    /// `existing_out` (at least `value_size` long), and nothing written.
    pub fn insert_if_absent(&self, key: &[u8], value: &[u8], existing_out: &mut [u8]) -> Result<bool, MapError> {
        self.check_entry(key, value)?;
        if existing_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        let r = self.place(key, value, false, existing_out);
        self.ring_sidecar.push_op(
            crate::sidecar_ops::hash_map::OP_INSERT,
            if matches!(r, Err(MapError::Full)) { 1 } else { 0 },
        );
        match r? {
            Placed::New => Ok(false),
            Placed::Existing => Ok(true),
        }
    }

    /// Insert or replace, copying what was replaced into `old_out` (at
    /// least `value_size` long): `Ok(false)` when the key was absent and
    /// this call placed it, `Ok(true)` when it replaced a value. The old
    /// value is read and overwritten under the slot's lock, so no other
    /// writer lands between them, and a value leaves the map exactly once,
    /// through `swap`, [`remove`](Self::remove) or a
    /// [`compare_exchange`](Self::compare_exchange) that succeeds.
    pub fn swap(&self, key: &[u8], value: &[u8], old_out: &mut [u8]) -> Result<bool, MapError> {
        self.check_entry(key, value)?;
        if old_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        let r = self.place(key, value, true, old_out);
        self.ring_sidecar.push_op(
            crate::sidecar_ops::hash_map::OP_INSERT,
            if matches!(r, Err(MapError::Full)) { 1 } else { 0 },
        );
        match r? {
            Placed::New => Ok(false),
            Placed::Existing => Ok(true),
        }
    }

    fn place(&self, key: &[u8], value: &[u8], overwrite: bool, existing_out: &mut [u8]) -> Result<Placed, MapError> {
        if self.word {
            return match self.w8.insert(self.word_home(key), Self::entry(key, value), overwrite) {
                Ok(w8_table::Placed::Inserted) => {
                    self.header().count.fetch_add(1, Ordering::AcqRel);
                    Ok(Placed::New)
                }
                Ok(w8_table::Placed::Replaced(old) | w8_table::Placed::Present(old)) => {
                    self.copy_value(old, existing_out);
                    Ok(Placed::Existing)
                }
                Err(w8_table::Full) => Err(MapError::Full),
            };
        }
        let h = Self::hash_key(key);
        let start = self.wrap(h as usize);
        loop {
            match self.probe_once(h, start, key, value, overwrite, existing_out) {
                Probe::Placed(p) => return Ok(p),
                Probe::Restart => continue,
                Probe::Full => return Err(MapError::Full),
            }
        }
    }

    /// One pass of the linear probe from `start`, tracking the first
    /// tombstone so a probe that ends at an Empty claims the tombstone in
    /// preference to the Empty, unless a remove is in flight as the walk
    /// begins.
    fn probe_once(&self, h: u64, start: usize, key: &[u8], value: &[u8], overwrite: bool, existing_out: &mut [u8]) -> Probe {
        // Compared again once a slot is claimed; see `claim`. The walk's
        // loads are SeqCst so they fall in one order with the claims and
        // with the marks' reads and writes.
        let removes = self.header().removes.load(Ordering::SeqCst);
        let reuse = !remove_in_flight(removes);
        let mut first_tombstone: Option<usize> = None;
        for i in 0..self.capacity {
            let idx = self.wrap(start + i);
            let slot = self.slot(idx);
            let mut state = slot.state.load(Ordering::SeqCst);
            if state == SLOT_EMPTY {
                if let Some(tomb_idx) = first_tombstone {
                    return match self.claim(tomb_idx, SLOT_TOMBSTONE, removes, h, key, value) {
                        Claim::Placed => Probe::Placed(Placed::New),
                        Claim::Lost | Claim::GaveBack => Probe::Restart,
                    };
                }
                match self.claim(idx, SLOT_EMPTY, removes, h, key, value) {
                    Claim::Placed => return Probe::Placed(Placed::New),
                    Claim::GaveBack => return Probe::Restart,
                    Claim::Lost => state = slot.state.load(Ordering::SeqCst),
                }
            }
            if state == SLOT_TOMBSTONE {
                if reuse && first_tombstone.is_none() {
                    first_tombstone = Some(idx);
                }
                continue;
            }
            match self.present(idx, h, key, value, overwrite, existing_out) {
                Found::Here => return Probe::Placed(Placed::Existing),
                Found::Moved => return Probe::Restart,
                Found::Vacated => {
                    if reuse && first_tombstone.is_none() {
                        first_tombstone = Some(idx);
                    }
                }
                Found::Elsewhere => {}
            }
        }
        match first_tombstone {
            Some(tomb_idx) => match self.claim(tomb_idx, SLOT_TOMBSTONE, removes, h, key, value) {
                Claim::Placed => Probe::Placed(Placed::New),
                Claim::Lost | Claim::GaveBack => Probe::Restart,
            },
            None => Probe::Full,
        }
    }

    /// What the occupied slot `idx` says about `key`, waiting out a writer
    /// still publishing it; the value found is copied into `existing_out`.
    /// With `overwrite`, a slot holding the key takes `value` under the
    /// slot's lock, once the lock shows the slot still holds the key: a
    /// remove and another key's claim can land between the hash matching
    /// and the lock.
    fn present(&self, idx: usize, h: u64, key: &[u8], value: &[u8], overwrite: bool, existing_out: &mut [u8]) -> Found {
        let slot = self.slot(idx);
        match self.published_hash(slot) {
            HASH_UNSET => return Found::Vacated,
            published if published != h => return Found::Elsewhere,
            _ => {}
        }
        let mut found_key = [0u8; MAP_PAYLOAD_BYTES];
        if !overwrite {
            self.read_payload(idx, &mut found_key[..self.key_size], existing_out);
            return if found_key[..self.key_size] == *key { Found::Here } else { Found::Elsewhere };
        }
        let held = self.lock_slot(slot);
        unsafe { self.copy_out_locked(idx, &mut found_key[..self.key_size], existing_out) };
        let found = if found_key[..self.key_size] != *key {
            Found::Elsewhere
        } else if !self.holds(slot, h) {
            Found::Moved
        } else {
            #[cfg(test)]
            crate::test_races::pause_point();
            unsafe { self.copy_payload(idx, key, value) };
            Found::Here
        };
        self.unlock_slot(slot, held);
        found
    }

    /// Whether a slot is a published entry with hash `h`. Read under the
    /// slot's lock, a true answer holds until the lock is released, since
    /// a remove takes the lock before it tombstones.
    #[inline]
    fn holds(&self, slot: &MapSlot, h: u64) -> bool {
        slot.state.load(Ordering::Acquire) == SLOT_OCCUPIED && slot.hash.load(Ordering::Acquire) == h
    }

    /// Claim the free slot `idx`, found in state `from`, for a new entry,
    /// and publish the entry unless a remove has landed since the walk
    /// began. That remove may have opened a slot the walk passed while
    /// another key held it, where another insert of this key can land
    /// without passing this claim, so the claim is given back as a
    /// tombstone and the probe walks again.
    fn claim(&self, idx: usize, from: u8, removes: u64, h: u64, key: &[u8], value: &[u8]) -> Claim {
        #[cfg(test)]
        crate::test_races::pause_point();
        let slot = self.slot(idx);
        if slot
            .state
            .compare_exchange(from, SLOT_OCCUPIED, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Claim::Lost;
        }
        if from == SLOT_TOMBSTONE {
            // A tombstone written by this code already carries HASH_UNSET;
            // one left by an older map file still names the removed key,
            // so it is cleared here before the payload lands.
            slot.hash.store(HASH_UNSET, Ordering::Release);
        }
        if self.header().removes.load(Ordering::SeqCst) != removes {
            slot.state.store(SLOT_TOMBSTONE, Ordering::SeqCst);
            if from == SLOT_EMPTY {
                self.header().tombstones.fetch_add(1, Ordering::AcqRel);
            }
            return Claim::GaveBack;
        }
        self.publish_claimed(idx, h, key, value);
        self.header().count.fetch_add(1, Ordering::AcqRel);
        if from == SLOT_TOMBSTONE {
            self.release_tombstone();
        }
        Claim::Placed
    }

    /// Count one tombstone fewer, for one claimed back into an entry. The
    /// loop never takes the count below zero, whatever raced it there.
    fn release_tombstone(&self) {
        loop {
            let cur = self.header().tombstones.load(Ordering::Acquire);
            if cur == 0 {
                break;
            }
            if self
                .header()
                .tombstones
                .compare_exchange(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
    }

    /// The slot holding `key`, or `None`.
    fn find(&self, key: &[u8]) -> Option<usize> {
        let h = Self::hash_key(key);
        let start = self.wrap(h as usize);
        let mut found_key = [0u8; MAP_PAYLOAD_BYTES];
        let mut found_value = [0u8; MAP_PAYLOAD_BYTES];
        for i in 0..self.capacity {
            let idx = self.wrap(start + i);
            let slot = self.slot(idx);
            let state = slot.state.load(Ordering::Acquire);
            if state == SLOT_EMPTY {
                return None;
            }
            if state == SLOT_OCCUPIED && self.published_hash(slot) == h {
                self.read_payload(idx, &mut found_key[..self.key_size], &mut found_value[..self.value_size]);
                if found_key[..self.key_size] == *key {
                    return Some(idx);
                }
            }
        }
        None
    }

    /// Look up `key`, copying its value into `value_out` (at least
    /// `value_size` long). `Ok(true)` when present, `Ok(false)` when absent.
    pub fn get(&self, key: &[u8], value_out: &mut [u8]) -> Result<bool, MapError> {
        self.check_key(key)?;
        if value_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        if self.word {
            let e = self.w8.get(self.word_home(key), Self::entry(key, &[]));
            if let Some(e) = e {
                self.copy_value(e, value_out);
            }
            self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_GET, if e.is_some() { 0 } else { 2 });
            return Ok(e.is_some());
        }
        let h = Self::hash_key(key);
        let start = self.wrap(h as usize);
        let mut found_key = [0u8; MAP_PAYLOAD_BYTES];
        let mut found = false;
        for i in 0..self.capacity {
            let idx = self.wrap(start + i);
            let slot = self.slot(idx);
            let state = slot.state.load(Ordering::Acquire);
            if state == SLOT_EMPTY {
                break;
            }
            if state == SLOT_OCCUPIED && self.published_hash(slot) == h {
                self.read_payload(idx, &mut found_key[..self.key_size], value_out);
                if found_key[..self.key_size] == *key {
                    found = true;
                    break;
                }
            }
        }
        self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_GET, if found { 0 } else { 2 });
        Ok(found)
    }

    /// Whether `key` is present.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool, MapError> {
        self.check_key(key)?;
        let found = if self.word {
            self.w8.get(self.word_home(key), Self::entry(key, &[])).is_some()
        } else {
            self.find(key).is_some()
        };
        self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_CONTAINS, if found { 0 } else { 2 });
        Ok(found)
    }

    /// Remove `key`, copying the value it had into `value_out` (at least
    /// `value_size` long). `Ok(true)` when it was present. The value is
    /// read and the entry tombstoned under the slot's lock, so it is the
    /// one the entry held when it went.
    pub fn remove(&self, key: &[u8], value_out: &mut [u8]) -> Result<bool, MapError> {
        self.check_key(key)?;
        if value_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        let removed = self.remove_inner(key, value_out);
        self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_REMOVE, if removed { 0 } else { 2 });
        Ok(removed)
    }

    fn remove_inner(&self, key: &[u8], value_out: &mut [u8]) -> bool {
        if self.word {
            let Some(e) = self.w8.remove(self.word_home(key), Self::entry(key, &[])) else {
                return false;
            };
            self.header().count.fetch_sub(1, Ordering::AcqRel);
            self.copy_value(e, value_out);
            return true;
        }
        let h = Self::hash_key(key);
        let start = self.wrap(h as usize);
        let mut found_key = [0u8; MAP_PAYLOAD_BYTES];
        for i in 0..self.capacity {
            let idx = self.wrap(start + i);
            let slot = self.slot(idx);
            let state = slot.state.load(Ordering::Acquire);
            if state == SLOT_EMPTY {
                return false;
            }
            if state != SLOT_OCCUPIED || self.published_hash(slot) != h {
                continue;
            }
            let held = self.lock_slot(slot);
            unsafe { self.copy_out_locked(idx, &mut found_key[..self.key_size], value_out) };
            if found_key[..self.key_size] != *key {
                self.unlock_slot(slot, held);
                continue;
            }
            // Another remove took the entry between the hash matching and
            // the lock.
            if !self.holds(slot, h) {
                self.unlock_slot(slot, held);
                return false;
            }
            // Marked before the tombstone lands, so an insert of a new key
            // whose walk passed this entry sees the mark move before it
            // publishes, and again after, so a walk that passed the entry
            // inside this window sees it too.
            self.header().begin_remove();
            #[cfg(test)]
            crate::test_races::pause_point();
            // Under the lock this fails only against a remove from a
            // process of an earlier release, which takes no lock.
            let tombstoned = slot
                .state
                .compare_exchange(SLOT_OCCUPIED, SLOT_TOMBSTONE, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok();
            if tombstoned {
                slot.hash.store(HASH_UNSET, Ordering::Release);
            }
            self.header().end_remove();
            self.unlock_slot(slot, held);
            if tombstoned {
                self.header().count.fetch_sub(1, Ordering::AcqRel);
                self.header().tombstones.fetch_add(1, Ordering::AcqRel);
            }
            return tombstoned;
        }
        false
    }

    /// Replace `key`'s value with `new` only if its current value is
    /// byte-for-byte `expected`: `Ok(true)` on the swap, `Ok(false)` when
    /// the value differed, with the current value copied into
    /// `current_out`, `Err(KeyAbsent)` when the key has no entry. The
    /// comparison and the write happen under the slot's SeqLock.
    pub fn compare_exchange(&self, key: &[u8], expected: &[u8], new: &[u8], current_out: &mut [u8]) -> Result<bool, MapError> {
        self.check_entry(key, new)?;
        if expected.len() != self.value_size || current_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        if self.word {
            return match self.w8.compare_exchange(self.word_home(key), Self::entry(key, expected), Self::entry(key, new)) {
                None => Err(MapError::KeyAbsent),
                Some(Ok(())) => {
                    current_out[..self.value_size].copy_from_slice(expected);
                    Ok(true)
                }
                Some(Err(found)) => {
                    self.copy_value(found, current_out);
                    Ok(false)
                }
            };
        }
        let h = Self::hash_key(key);
        let start = self.wrap(h as usize);
        let mut found_key = [0u8; MAP_PAYLOAD_BYTES];
        for i in 0..self.capacity {
            let idx = self.wrap(start + i);
            let slot = self.slot(idx);
            let state = slot.state.load(Ordering::Acquire);
            if state == SLOT_EMPTY {
                return Err(MapError::KeyAbsent);
            }
            if state != SLOT_OCCUPIED || self.published_hash(slot) != h {
                continue;
            }
            #[cfg(test)]
            crate::test_races::pause_point();
            let held = self.lock_slot(slot);
            unsafe { self.copy_out_locked(idx, &mut found_key[..self.key_size], current_out) };
            if found_key[..self.key_size] != *key {
                self.unlock_slot(slot, held);
                continue;
            }
            // A remove may have taken the entry between the hash matching
            // and the lock, and another writer claimed the slot since; the
            // entry is gone, not mismatched.
            if !self.holds(slot, h) {
                self.unlock_slot(slot, held);
                return Err(MapError::KeyAbsent);
            }
            let swapped = current_out[..self.value_size] == *expected;
            if swapped {
                unsafe { self.copy_payload(idx, key, new) };
            }
            self.unlock_slot(slot, held);
            return Ok(swapped);
        }
        Err(MapError::KeyAbsent)
    }

    /// Mark every slot empty and zero both counters. Not safe against a
    /// concurrent insert or remove.
    pub fn clear(&self) {
        if self.word {
            self.w8.clear();
        } else {
            for i in 0..self.capacity {
                self.slot(i).state.store(SLOT_EMPTY, Ordering::Release);
            }
        }
        self.header().count.store(0, Ordering::Release);
        self.header().tombstones.store(0, Ordering::Release);
        self.header().removes.store(0, Ordering::SeqCst);
        self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_CLEAR, 0);
    }

    /// Slots holding a removed entry that `compact` has not reclaimed. A
    /// word map's removes leave none, so it reads 0.
    #[inline]
    pub fn tombstone_count(&self) -> usize {
        self.header().tombstones.load(Ordering::Acquire) as usize
    }

    pub fn load_factor(&self) -> f64 {
        self.len() as f64 / self.capacity as f64
    }

    /// Reclaim tombstones by re-inserting every live entry into an
    /// emptied table. Returns the number of tombstones reclaimed. Not
    /// safe against a concurrent writer in any process. A word map holds
    /// none, and returns 0 without touching its table.
    pub fn compact(&self) -> Result<usize, MapError> {
        self.ring_sidecar.push_op(crate::sidecar_ops::hash_map::OP_COMPACT, 0);
        if self.word {
            // A word map's removes leave no tombstone to reclaim.
            return Ok(0);
        }
        let entry = self.key_size + self.value_size;
        let mut live: Vec<u8> = Vec::with_capacity(self.len() * entry);
        let mut reclaimed = 0usize;
        let mut key = [0u8; MAP_PAYLOAD_BYTES];
        let mut value = [0u8; MAP_PAYLOAD_BYTES];
        for i in 0..self.capacity {
            let s = self.slot(i).state.load(Ordering::Acquire);
            if s == SLOT_OCCUPIED {
                self.read_payload(i, &mut key[..self.key_size], &mut value[..self.value_size]);
                live.extend_from_slice(&key[..self.key_size]);
                live.extend_from_slice(&value[..self.value_size]);
            } else if s == SLOT_TOMBSTONE {
                reclaimed += 1;
            }
        }
        for i in 0..self.capacity {
            self.slot(i).state.store(SLOT_EMPTY, Ordering::Release);
        }
        self.header().count.store(0, Ordering::Release);
        self.header().tombstones.store(0, Ordering::Release);
        self.header().removes.store(0, Ordering::SeqCst);
        for pair in live.chunks_exact(entry) {
            self.insert(&pair[..self.key_size], &pair[self.key_size..])?;
        }
        Ok(reclaimed)
    }

    /// The next published entry at or after `cursor`, its key and value
    /// copied out; returns the slot index to continue from (one past the
    /// entry), or `None` once the table is walked. An entry is seen once
    /// its insert has published it: an insert claims its slot before it
    /// writes the payload, so a slot claimed and not yet published is
    /// passed over rather than handed back with the zeroed payload of an
    /// insert in flight. Under concurrent writers a walk sees the entries
    /// published before it reached their slots; a walker that must see
    /// every entry walks again once the writers have returned.
    pub fn next_entry(&self, cursor: usize, key_out: &mut [u8], value_out: &mut [u8]) -> Result<Option<usize>, MapError> {
        if key_out.len() < self.key_size || value_out.len() < self.value_size {
            return Err(MapError::PayloadTooLarge);
        }
        if self.word {
            for i in cursor..self.capacity {
                if let Some(e) = self.w8.member_at(i) {
                    key_out[..self.key_size].copy_from_slice(&e.to_le_bytes()[..self.key_size]);
                    self.copy_value(e, value_out);
                    return Ok(Some(i + 1));
                }
            }
            return Ok(None);
        }
        let mut i = cursor;
        while i < self.capacity {
            let slot = self.slot(i);
            if slot.state.load(Ordering::Acquire) == SLOT_OCCUPIED && slot.hash.load(Ordering::Acquire) != HASH_UNSET {
                self.read_payload(i, key_out, value_out);
                return Ok(Some(i + 1));
            }
            i += 1;
        }
        Ok(None)
    }

    /// Every entry, best effort under concurrent writers, as
    /// `(key, value)` byte vectors.
    pub fn snapshot(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::with_capacity(self.len());
        let mut key = vec![0u8; self.key_size];
        let mut value = vec![0u8; self.value_size];
        let mut cursor = 0;
        loop {
            match self.next_entry(cursor, &mut key, &mut value) {
                Ok(Some(next)) => {
                    out.push((key.clone(), value.clone()));
                    cursor = next;
                }
                Ok(None) => break,
                Err(e) => {
                    eprintln!("subetha: raw map snapshot stopped: {e:?}");
                    break;
                }
            }
        }
        out
    }

    pub fn flush(&self) -> Result<(), MapError> {
        self.mmap.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SharedHashMap;
    use crate::test_races::{settle, stopped, PARK};
    use std::sync::Arc;
    use std::thread;

    fn tmp(name: &str) -> crate::test_paths::TmpFile {
        crate::test_paths::TmpFile::new(format!("subetha-rawmap-{name}-{}.bin", std::process::id()))
    }

    /// A walk that read the remove count after a remove's bump and passed
    /// that remove's slot before its tombstone landed, and an insert of the
    /// same key that then took the tombstone, leave the key in one slot.
    #[test]
    fn one_key_holds_one_slot_when_a_remove_opens_a_slot_behind_an_insert() {
        let p = tmp("behind");
        let m = Arc::new(RawHashMap::create(&p, 64, 8, 8).unwrap());
        let home = |k: u64| m.wrap(RawHashMap::hash_key(&k.to_le_bytes()) as usize);
        let other = 1u64;
        let key = (2..).find(|&k| home(k) == home(other)).unwrap().to_le_bytes();
        m.insert(&other.to_le_bytes(), &[0; 8]).unwrap();

        let (removing, remove) = stopped({
            let m = Arc::clone(&m);
            move || m.remove(&other.to_le_bytes(), &mut [0; 8]).unwrap()
        });
        let (placing, first) = stopped({
            let m = Arc::clone(&m);
            move || m.insert(&key, &[1; 8])
        });
        removing.release();
        assert!(remove.join().unwrap());
        let second = m.insert(&key, &[2; 8]).unwrap();
        placing.release();
        let first = first.join().unwrap().unwrap();

        assert_eq!(m.len(), 1, "one key in one slot, the inserts returning {first:?} and {second:?}");
    }

    /// A walk that begins with a remove in flight passes a tombstone and
    /// takes the first Empty, and a remover that never finishes stops
    /// nothing but tombstone reuse, until `compact`.
    #[test]
    fn a_remove_in_flight_stops_tombstone_reuse_and_nothing_else() {
        let p = tmp("in-flight");
        let m = RawHashMap::create(&p, 64, 8, 8).unwrap();
        let home = |k: u64| m.wrap(RawHashMap::hash_key(&k.to_le_bytes()) as usize);
        let opened = 1u64;
        let key = (2..).find(|&k| home(k) == home(opened)).unwrap().to_le_bytes();
        m.insert(&opened.to_le_bytes(), &[0; 8]).unwrap();
        assert!(m.remove(&opened.to_le_bytes(), &mut [0; 8]).unwrap());
        assert_eq!(m.tombstone_count(), 1);

        m.header().begin_remove();
        m.insert(&key, &[1; 8]).unwrap();
        assert_eq!(m.tombstone_count(), 1, "the tombstone stayed, the key took the Empty past it");

        assert_eq!(m.compact().unwrap(), 1);
        assert!(m.remove(&key, &mut [0; 8]).unwrap());
        m.insert(&key, &[2; 8]).unwrap();
        assert_eq!(m.tombstone_count(), 0, "the tombstone is taken once no remove is in flight");
    }

    #[test]
    fn insert_get_remove_at_runtime_sizes() {
        let p = tmp("basic");
        let m = RawHashMap::create(&p, 32, 8, 16).unwrap();
        assert_eq!(m.key_size(), 8);
        assert_eq!(m.value_size(), 16);
        let mut out = [0u8; 16];
        assert!(!m.get(&[1; 8], &mut out).unwrap());
        assert_eq!(m.insert(&[1; 8], &[10; 16]).unwrap(), InsertOutcome::Inserted);
        assert_eq!(m.insert(&[2; 8], &[20; 16]).unwrap(), InsertOutcome::Inserted);
        assert_eq!(m.insert(&[1; 8], &[11; 16]).unwrap(), InsertOutcome::Updated);
        assert_eq!(m.len(), 2);
        assert!(m.get(&[1; 8], &mut out).unwrap());
        assert_eq!(out, [11; 16]);
        assert!(m.contains_key(&[2; 8]).unwrap());
        assert!(!m.contains_key(&[3; 8]).unwrap());
        assert!(m.remove(&[2; 8], &mut out).unwrap());
        assert_eq!(out, [20; 16]);
        assert!(!m.remove(&[2; 8], &mut out).unwrap());
        assert_eq!(m.len(), 1);
        assert_eq!(m.tombstone_count(), 1);
        assert!(matches!(m.insert(&[1; 7], &[0; 16]), Err(MapError::PayloadTooLarge)), "a short key is refused");
        assert!(matches!(m.get(&[1; 8], &mut out[..8]), Err(MapError::PayloadTooLarge)), "a short buffer is refused");
    }

    #[test]
    fn insert_if_absent_and_compare_exchange() {
        let p = tmp("cas");
        let m = RawHashMap::create(&p, 16, 4, 4).unwrap();
        let mut existing = [0u8; 4];
        assert!(!m.insert_if_absent(&[7, 0, 0, 0], &[1, 0, 0, 0], &mut existing).unwrap());
        assert!(m.insert_if_absent(&[7, 0, 0, 0], &[2, 0, 0, 0], &mut existing).unwrap());
        assert_eq!(existing, [1, 0, 0, 0]);
        let mut current = [0u8; 4];
        assert!(matches!(m.compare_exchange(&[9, 0, 0, 0], &[0; 4], &[5; 4], &mut current), Err(MapError::KeyAbsent)));
        assert!(!m.compare_exchange(&[7, 0, 0, 0], &[9; 4], &[5; 4], &mut current).unwrap());
        assert_eq!(current, [1, 0, 0, 0]);
        assert!(m.compare_exchange(&[7, 0, 0, 0], &[1, 0, 0, 0], &[5; 4], &mut current).unwrap());
        let mut out = [0u8; 4];
        assert!(m.get(&[7, 0, 0, 0], &mut out).unwrap());
        assert_eq!(out, [5; 4]);
    }

    /// An insert claims its slot before it writes the payload and
    /// publishes the hash, so a walk that trusted the state alone would
    /// hand back the zeroed payload of an insert in flight. A claimed,
    /// unpublished slot is passed over; once published it is seen.
    #[test]
    fn a_walk_passes_over_a_slot_claimed_but_not_yet_published() {
        let p = tmp("claimed");
        let m = RawHashMap::create(&p, 8, 8, 8).unwrap();
        assert_eq!(m.insert(&[1; 8], &[10; 8]).unwrap(), InsertOutcome::Inserted);

        // A second insert held between its claim and its publish, as a
        // writer descheduled there leaves it.
        let idx = (0..m.capacity())
            .find(|&i| m.slot(i).state.load(Ordering::Acquire) == SLOT_EMPTY)
            .expect("a free slot");
        m.slot(idx)
            .state
            .compare_exchange(SLOT_EMPTY, SLOT_OCCUPIED, Ordering::AcqRel, Ordering::Acquire)
            .expect("the claim");

        let walk = |m: &RawHashMap| {
            let mut key = [0u8; 8];
            let mut value = [0u8; 8];
            let mut seen = Vec::new();
            let mut cursor = 0;
            while let Some(next) = m.next_entry(cursor, &mut key, &mut value).unwrap() {
                seen.push((key, value));
                cursor = next;
            }
            seen.sort();
            seen
        };
        assert_eq!(
            walk(&m),
            vec![([1; 8], [10; 8])],
            "a slot an insert has claimed and not yet written is not an entry"
        );

        m.publish_claimed(idx, RawHashMap::hash_key(&[2; 8]), &[2; 8], &[20; 8]);
        m.header().count.fetch_add(1, Ordering::AcqRel);
        assert_eq!(walk(&m), vec![([1; 8], [10; 8]), ([2; 8], [20; 8])], "published, it is seen");
    }

    #[test]
    fn full_compact_walk_and_clear() {
        let p = tmp("walk");
        let m = RawHashMap::create(&p, 8, 1, 8).unwrap();
        for k in 0..8u8 {
            assert_eq!(m.insert(&[k], &[k + 100; 8]).unwrap(), InsertOutcome::Inserted);
        }
        assert!(matches!(m.insert(&[9], &[0; 8]), Err(MapError::Full)));
        let mut out = [0u8; 8];
        for k in 0..4u8 {
            assert!(m.remove(&[k], &mut out).unwrap());
        }
        assert_eq!(m.tombstone_count(), 4);
        assert_eq!(m.compact().unwrap(), 4);
        assert_eq!(m.tombstone_count(), 0);
        assert_eq!(m.len(), 4);
        let mut walked = m.snapshot();
        walked.sort();
        assert_eq!(walked, (4..8u8).map(|k| (vec![k], vec![k + 100; 8])).collect::<Vec<_>>());
        let mut key = [0u8];
        let mut value = [0u8; 8];
        let mut cursor = 0;
        let mut seen = 0;
        while let Some(next) = m.next_entry(cursor, &mut key, &mut value).unwrap() {
            assert_eq!(value, [key[0] + 100; 8]);
            seen += 1;
            cursor = next;
        }
        assert_eq!(seen, 4);
        m.clear();
        assert!(m.is_empty());
        assert_eq!(m.load_factor(), 0.0);
    }

    /// A word map of 1-byte keys and values fills, refuses a key past its
    /// capacity, frees a removed key's bucket at once (no tombstone,
    /// nothing to compact), walks its entries and clears.
    #[test]
    fn a_word_map_fills_frees_walks_and_clears() {
        let p = tmp("word-walk");
        let m = RawHashMap::create(&p, 8, 1, 1).unwrap();
        for k in 0..8u8 {
            assert_eq!(m.insert(&[k], &[k + 100]).unwrap(), InsertOutcome::Inserted);
        }
        assert!(matches!(m.insert(&[9], &[0]), Err(MapError::Full)));
        let mut out = [0u8];
        for k in 0..4u8 {
            assert!(m.remove(&[k], &mut out).unwrap());
            assert_eq!(out, [k + 100]);
        }
        assert_eq!(m.tombstone_count(), 0);
        assert_eq!(m.compact().unwrap(), 0);
        assert_eq!(m.len(), 4);
        assert_eq!(m.insert(&[9], &[109]).unwrap(), InsertOutcome::Inserted, "a removed key's bucket is free at once");
        let mut walked = m.snapshot();
        walked.sort();
        let mut want: Vec<_> = (4..8u8).map(|k| (vec![k], vec![k + 100])).collect();
        want.push((vec![9], vec![109]));
        assert_eq!(walked, want);
        let (mut key, mut value, mut cursor, mut seen) = ([0u8], [0u8], 0, 0);
        while let Some(next) = m.next_entry(cursor, &mut key, &mut value).unwrap() {
            assert_eq!(value[0], key[0] + 100);
            seen += 1;
            cursor = next;
        }
        assert_eq!(seen, 5);
        m.clear();
        assert!(m.is_empty());
        assert!(m.snapshot().is_empty());
    }

    /// A typed map over `(u32, u32)` and a raw map at 4 and 4 bytes share a
    /// word map's file and see each other's entries; a raw map at 2 and 4
    /// bytes, a word map too, is refused on its key size.
    #[test]
    fn a_typed_word_map_and_a_raw_map_share_a_region() {
        let p = tmp("typed-word");
        let typed: SharedHashMap<u32, u32> = SharedHashMap::create(&p, 16).unwrap();
        typed.insert(5, 500).unwrap();
        let raw = RawHashMap::open(&p, 16, 4, 4).unwrap();
        let mut out = [0u8; 4];
        assert!(raw.get(&5u32.to_ne_bytes(), &mut out).unwrap());
        assert_eq!(u32::from_ne_bytes(out), 500);
        raw.insert(&6u32.to_ne_bytes(), &600u32.to_ne_bytes()).unwrap();
        assert_eq!(typed.get(&6), Some(600));
        assert!(matches!(
            RawHashMap::open(&p, 16, 2, 4),
            Err(MapError::LayoutMismatch(crate::layout::Mismatch { field: "key size", found: 4, wanted: 2 })),
        ));
    }

    /// A typed map over `(u32, u64)` and a raw map at 4 and 8 bytes
    /// address the same region and see each other's entries.
    #[test]
    fn a_typed_map_and_a_raw_map_share_a_region() {
        let p = tmp("typed");
        let typed: SharedHashMap<u32, u64> = SharedHashMap::create(&p, 32).unwrap();
        typed.insert(5, 500).unwrap();
        let raw = RawHashMap::open(&p, 32, 4, 8).unwrap();
        let mut out = [0u8; 8];
        assert!(raw.get(&5u32.to_ne_bytes(), &mut out).unwrap());
        assert_eq!(u64::from_ne_bytes(out), 500);
        raw.insert(&6u32.to_ne_bytes(), &600u64.to_ne_bytes()).unwrap();
        assert_eq!(typed.get(&6), Some(600));
        assert!(matches!(
            RawHashMap::open(&p, 32, 8, 4),
            Err(MapError::LayoutMismatch(crate::layout::Mismatch { field: "key size", found: 4, wanted: 8 })),
        ));
        assert!(matches!(
            RawHashMap::open(&p, 16, 4, 8),
            Err(MapError::LayoutMismatch(crate::layout::Mismatch { field: "capacity", found: 32, wanted: 16 })),
        ));
    }

    #[test]
    fn concurrent_writers_land_every_key_once() {
        let p = tmp("threads");
        let m = Arc::new(RawHashMap::create(&p, 4096, 8, 8).unwrap());
        let writers: Vec<_> = (0..4u64)
            .map(|t| {
                let m = Arc::clone(&m);
                thread::spawn(move || {
                    for i in 0..500u64 {
                        let key = ((t << 32) | i).to_ne_bytes();
                        assert_eq!(m.insert(&key, &i.to_ne_bytes()).unwrap(), InsertOutcome::Inserted);
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        assert_eq!(m.len(), 2000);
        let mut out = [0u8; 8];
        for t in 0..4u64 {
            for i in 0..500u64 {
                assert!(m.get(&((t << 32) | i).to_ne_bytes(), &mut out).unwrap());
                assert_eq!(u64::from_ne_bytes(out), i);
            }
        }
    }

    /// As the typed map's test of the same name: two inserts of one new
    /// key, racing a remove in the key's chain, place it once, because the
    /// removal count sends one of them back to find the other's entry.
    #[test]
    fn inserts_of_one_key_racing_a_remove_in_its_chain_place_it_once() {
        use std::sync::Barrier;
        let p = tmp("ifabsent-across-remove");
        let m = Arc::new(RawHashMap::create(&p, 16, 8, 8).unwrap());
        let bytes = |k: u64| k.to_ne_bytes();
        let key = bytes(1);
        let home = |k: &[u8]| m.wrap(RawHashMap::hash_key(k) as usize);
        let s = home(&key);
        let mut sharing = (2u64..).map(bytes).filter(|k| home(k) == s);
        let (x, y, z) = (sharing.next().unwrap(), sharing.next().unwrap(), sharing.next().unwrap());
        let mut out = [0u8; 8];
        m.insert(&x, &bytes(10)).unwrap();
        m.insert(&y, &bytes(20)).unwrap();
        assert!(m.remove(&y, &mut out).unwrap(), "y sat after x and leaves its tombstone there");
        let claimed = m.wrap(s + 2);
        m.slot(claimed)
            .state
            .compare_exchange(SLOT_EMPTY, SLOT_OCCUPIED, Ordering::AcqRel, Ordering::Acquire)
            .expect("the slot after the tombstone is free");

        let start = |value: u64| {
            let m = Arc::clone(&m);
            let running = Arc::new(Barrier::new(2));
            let go = Arc::clone(&running);
            let insert = thread::spawn(move || {
                go.wait();
                let mut existing = [0u8; 8];
                m.insert_if_absent(&key, &value.to_ne_bytes(), &mut existing)
                    .unwrap()
                    .then_some(u64::from_ne_bytes(existing))
            });
            running.wait();
            thread::sleep(PARK);
            insert
        };
        let a = start(100);
        assert!(m.remove(&x, &mut out).unwrap());
        let b = start(200);
        m.publish_claimed(claimed, RawHashMap::hash_key(&z), &z, &bytes(30));
        m.header().count.fetch_add(1, Ordering::AcqRel);

        let (a, b) = (a.join().unwrap(), b.join().unwrap());
        assert_eq!(
            [a, b].iter().filter(|r| r.is_none()).count(),
            1,
            "exactly one insert places the key: A got {a:?}, B got {b:?}"
        );
        let winner = if a.is_none() { 100 } else { 200 };
        assert_eq!(a.or(b), Some(winner), "the other insert reads the winner's value");
        assert_eq!(m.snapshot().iter().filter(|(k, _)| k[..] == key).count(), 1, "the key holds one slot");
        assert!(m.get(&key, &mut out).unwrap());
        assert_eq!(u64::from_ne_bytes(out), winner);
    }

    /// As the typed map's test of the same name: a remove stopped between
    /// matching its key and tombstoning it holds the slot's lock, so a
    /// compare_exchange of the key waits on it and then finds the entry
    /// gone, and the value leaves the map once, through the remove.
    #[test]
    fn a_remove_stopped_before_its_tombstone_holds_off_a_compare_exchange() {
        let p = tmp("remove-vs-exchange");
        let m = Arc::new(RawHashMap::create(&p, 16, 8, 8).unwrap());
        let (key, first, second) = (7u64.to_ne_bytes(), 100u64.to_ne_bytes(), 200u64.to_ne_bytes());
        m.insert(&key, &first).unwrap();
        let (pause, remove) = stopped({
            let m = Arc::clone(&m);
            move || {
                let mut out = [0u8; 8];
                m.remove(&key, &mut out).unwrap().then_some(out)
            }
        });
        let exchange = {
            let m = Arc::clone(&m);
            thread::spawn(move || m.compare_exchange(&key, &first, &second, &mut [0u8; 8]))
        };
        settle(&exchange);
        assert!(!exchange.is_finished(), "the compare_exchange waits on the slot lock the stopped remove holds");
        pause.release();
        assert_eq!(remove.join().unwrap(), Some(first), "the remove hands back the value the entry held when it went");
        assert!(matches!(exchange.join().unwrap(), Err(MapError::KeyAbsent)), "the compare_exchange finds the entry gone");
        assert!(!m.contains_key(&key).unwrap());
        assert_eq!(m.len(), 0);
    }

    /// As the typed map's test of the same name: a compare_exchange stopped
    /// between matching its hash and taking the slot's lock finds, under
    /// the lock, that a remove and another key's unpublished claim have
    /// taken the slot, though its key's bytes are still in place.
    #[test]
    fn a_compare_exchange_stopped_before_its_lock_finds_no_entry_after_a_remove_and_a_claim() {
        let p = tmp("exchange-vs-claim");
        let m = Arc::new(RawHashMap::create(&p, 16, 8, 8).unwrap());
        let home = |k: &[u8]| m.wrap(RawHashMap::hash_key(k) as usize);
        let a = 1u64.to_ne_bytes();
        let b = (2u64..).map(u64::to_ne_bytes).find(|k| home(k) == home(&a)).unwrap();
        let (first, second) = (100u64.to_ne_bytes(), 200u64.to_ne_bytes());
        m.insert(&a, &first).unwrap();
        let (pause, exchange) = stopped({
            let m = Arc::clone(&m);
            move || m.compare_exchange(&a, &first, &second, &mut [0u8; 8])
        });
        let mut out = [0u8; 8];
        assert!(m.remove(&a, &mut out).unwrap());
        assert_eq!(out, first);
        let slot = home(&a);
        m.slot(slot)
            .state
            .compare_exchange(SLOT_TOMBSTONE, SLOT_OCCUPIED, Ordering::AcqRel, Ordering::Acquire)
            .expect("the remove left a's slot a tombstone");
        pause.release();
        assert!(matches!(exchange.join().unwrap(), Err(MapError::KeyAbsent)), "the compare_exchange finds the entry gone");
        m.publish_claimed(slot, RawHashMap::hash_key(&b), &b, &20u64.to_ne_bytes());
        m.header().count.fetch_add(1, Ordering::AcqRel);
        assert!(!m.get(&a, &mut out).unwrap());
        assert!(m.get(&b, &mut out).unwrap());
        assert_eq!(out, 20u64.to_ne_bytes());
        assert_eq!(m.len(), 1);
    }

    /// As the typed map's test of the same name: a swap stopped between
    /// matching its key and writing holds the slot's lock, so a remove of
    /// the key waits on it and takes the value the swap put there, and the
    /// swap hands back the one it replaced.
    #[test]
    fn a_swap_stopped_before_its_write_holds_off_a_remove() {
        let p = tmp("swap-vs-remove");
        let m = Arc::new(RawHashMap::create(&p, 16, 8, 8).unwrap());
        let (key, first, second) = (7u64.to_ne_bytes(), 100u64.to_ne_bytes(), 200u64.to_ne_bytes());
        m.insert(&key, &first).unwrap();
        let (pause, swap) = stopped({
            let m = Arc::clone(&m);
            move || {
                let mut old = [0u8; 8];
                m.swap(&key, &second, &mut old).unwrap().then_some(old)
            }
        });
        let remove = {
            let m = Arc::clone(&m);
            thread::spawn(move || {
                let mut out = [0u8; 8];
                m.remove(&key, &mut out).unwrap().then_some(out)
            })
        };
        settle(&remove);
        assert!(!remove.is_finished(), "the remove waits on the slot lock the stopped swap holds");
        pause.release();
        assert_eq!(swap.join().unwrap(), Some(first), "the swap hands back the value it replaced");
        assert_eq!(remove.join().unwrap(), Some(second), "the remove hands back the value the swap put there");
        assert!(!m.contains_key(&key).unwrap());
        assert_eq!(m.len(), 0);
    }

    /// As the typed map's test of the same name: an update of a key stopped
    /// between matching it and writing holds the slot's lock, so a remove
    /// of the key and an insert of another key into the slot the remove
    /// leaves wait on it, and the update lands on its own key's entry.
    #[test]
    fn an_update_stopped_before_its_write_holds_off_another_keys_claim_of_its_slot() {
        let p = tmp("update-vs-reclaim");
        let m = Arc::new(RawHashMap::create(&p, 16, 8, 8).unwrap());
        let home = |k: &[u8]| m.wrap(RawHashMap::hash_key(k) as usize);
        let a = 1u64.to_ne_bytes();
        let b = (2u64..).map(u64::to_ne_bytes).find(|k| home(k) == home(&a)).unwrap();
        m.insert(&a, &10u64.to_ne_bytes()).unwrap();
        let (pause, update) = stopped({
            let m = Arc::clone(&m);
            move || m.insert(&a, &11u64.to_ne_bytes()).unwrap()
        });
        let reclaim = {
            let m = Arc::clone(&m);
            thread::spawn(move || {
                let mut out = [0u8; 8];
                let removed = m.remove(&a, &mut out).unwrap().then_some(out);
                m.insert(&b, &20u64.to_ne_bytes()).unwrap();
                removed
            })
        };
        settle(&reclaim);
        assert!(!reclaim.is_finished(), "the remove waits on the slot lock the stopped update holds");
        pause.release();
        assert_eq!(update.join().unwrap(), InsertOutcome::Updated);
        assert_eq!(reclaim.join().unwrap(), Some(11u64.to_ne_bytes()), "the remove takes the value the update wrote");
        let mut out = [0u8; 8];
        assert!(!m.get(&a, &mut out).unwrap());
        assert!(m.get(&b, &mut out).unwrap());
        assert_eq!(out, 20u64.to_ne_bytes());
        let (mut key, mut value) = ([0u8; 8], [0u8; 8]);
        for i in 0..m.capacity() {
            let slot = m.slot(i);
            if slot.state.load(Ordering::Acquire) == SLOT_OCCUPIED {
                m.read_payload(i, &mut key, &mut value);
                assert_eq!(
                    slot.hash.load(Ordering::Acquire),
                    RawHashMap::hash_key(&key),
                    "slot {i} holds key {key:?} under another key's hash"
                );
            }
        }
        assert_eq!(m.len(), 1);
    }
}
