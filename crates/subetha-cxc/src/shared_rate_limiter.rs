//! `SharedRateLimiter` - cross-process token-bucket rate limiter.
//!
//! Tokens accumulate at a configured rate up to a configured
//! capacity; `acquire(n)` atomically deducts n tokens or returns
//! `Err(InsufficientTokens)`. Refill happens lazily on each
//! acquire - no background thread needed.
//!
//! # Layout
//!
//! Single MMF file:
//!
//! ```text
//! +---------------------------+
//! | RateLimiterHeader (64B)   |
//! |   magic, capacity         |
//! |   refill_rate_per_sec     |
//! |   state: AtomicU64        |  // packed (tokens, refill_us_low)
//! +---------------------------+
//! ```
//!
//! # Packed state
//!
//! The hot atomic packs `(tokens_remaining: u32, last_refill_us_low: u32)`
//! into one u64. Updates are CAS-only so multiple processes
//! concurrently acquiring don't race-update either field
//! independently.
//!
//! - `tokens_remaining` (low 32 bits) supports capacities up to
//!   ~4B tokens; well past any realistic rate-limit budget.
//! - `last_refill_us_low` (high 32 bits) holds the low 32 bits of
//!   the monotonic count, in microseconds, at the last refill: the
//!   count the operating system keeps from boot, which no clock
//!   setting or time service moves and every process on the host
//!   reads alike. Low 32 bits give a 4295-second (~71 minute) window
//!   before wrap-around, which wrapping subtraction spans. The count
//!   restarts at boot, so a file kept across a reboot reads one
//!   arbitrary elapsed time at its first refill. Linux does not count
//!   time spent suspended, and Linux processes in different time
//!   namespaces read different counts.
//!
//! # Refill on acquire
//!
//! Each `acquire(n)` reads the coarse monotonic clock
//! (`QueryInterruptTime` on Windows, `CLOCK_MONOTONIC_COARSE` on
//! Linux, `CLOCK_MONOTONIC_FAST` on FreeBSD), which never runs ahead of
//! the precise count and usually trails it by less than twice the period
//! it advances by, and credits what has accrued from the stored stamp up
//! to that reading: `elapsed_us * refill_rate_per_sec / 1_000_000`, never
//! more than has truly accrued. The new token count is
//! `min(current + refilled, capacity)`. Then `n` is subtracted; if
//! the result goes negative, the acquire fails without
//! modifying state. Unless the bucket reaches capacity, the stamp
//! moves forward by the time the credited tokens took to accrue, so
//! the part of a token still accruing carries to the next refill. A
//! bucket that reaches capacity is stamped with the precise count
//! (`CLOCK_MONOTONIC`, `QueryInterruptTimePrecise`), never earlier than
//! the moment it filled, so a coarse reading taken after it may trail
//! that stamp; a stamp that leads a reading by up to one second
//! (`TRAIL_WINDOW_US`) has accrued nothing by it. The bucket never holds more than its
//! capacity, so a burst never exceeds it. Where the platform has no
//! coarse clock, or its period cannot be read, the precise count serves
//! for both.
//!
//! An acquire whose bucket already holds `n` tokens and cannot have
//! reached capacity since its stamp takes them and leaves the stamp in
//! place, so what has accrued is credited in full at the next refill.
//! The coarse reading decides that: the time since the stamp it reads,
//! plus `TRAIL_WINDOW_US`, bounds the true time from above, so a bucket
//! whose rate fills its room within that window refills on every acquire.

use std::fs::File;
use std::mem::size_of;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use memmap2::{MmapMut, MmapOptions};

pub const RATE_LIMITER_MAGIC: u64 = 0x4150_5246_4C4D_5452;

#[repr(C, align(64))]
pub struct RateLimiterHeader {
    pub magic: u64,
    pub capacity: u32,
    pub refill_rate_per_sec: u32,
    pub state: AtomicU64,
    _pad: [u8; 40],
}

const _: () = {
    assert!(size_of::<RateLimiterHeader>() == 64);
};

#[derive(Debug)]
pub enum RateLimiterError {
    InsufficientTokens { available: u32, requested: u32 },
    Timeout,
    InvalidConfig,
    LayoutMismatch(crate::layout::Mismatch),
    /// The operating system refused to open, size or map the file; the
    /// error carries its code and message.
    IoError(std::io::Error),
}

impl std::fmt::Display for RateLimiterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InsufficientTokens { available, requested } => {
                write!(f, "{requested} tokens requested with {available} available")
            }
            Self::Timeout => write!(f, "timed out waiting for tokens"),
            Self::InvalidConfig => {
                write!(f, "the capacity and the refill rate must both be above zero")
            }
            Self::LayoutMismatch(m) => write!(f, "a limiter of another shape: {m}"),
            Self::IoError(e) => write!(f, "io: {e}"),
        }
    }
}

impl std::error::Error for RateLimiterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::IoError(e) => Some(e),
            Self::InsufficientTokens { .. }
            | Self::Timeout
            | Self::InvalidConfig
            | Self::LayoutMismatch(_) => None,
        }
    }
}

impl From<std::io::Error> for RateLimiterError {
    fn from(e: std::io::Error) -> Self { Self::IoError(e) }
}

/// The precise monotonic count: microseconds, low 32 bits.
#[cfg(unix)]
#[inline]
fn now_us_low() -> u32 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `ts` is a valid timespec for the call to write.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } != 0 {
        monotonic_count_unreadable();
    }
    (ts.tv_sec as u64).wrapping_mul(1_000_000).wrapping_add(ts.tv_nsec as u64 / 1_000) as u32
}

/// The precise monotonic count: microseconds, low 32 bits.
#[cfg(windows)]
#[inline]
fn now_us_low() -> u32 {
    let mut hundreds_of_ns = 0u64;
    // SAFETY: `hundreds_of_ns` is a valid u64 for the call to write.
    unsafe { windows_sys::Win32::System::WindowsProgramming::QueryInterruptTimePrecise(&mut hundreds_of_ns) };
    (hundreds_of_ns / 10) as u32
}

/// Panics: CLOCK_MONOTONIC, which every POSIX system provides, could not
/// be read.
#[cfg(unix)]
#[cold]
#[inline(never)]
fn monotonic_count_unreadable() -> ! {
    panic!("CLOCK_MONOTONIC could not be read: {}", std::io::Error::last_os_error())
}

#[inline]
fn pack_state(tokens: u32, refill_us_low: u32) -> u64 {
    ((refill_us_low as u64) << 32) | (tokens as u64)
}
#[inline]
fn unpack_state(state: u64) -> (u32, u32) {
    (state as u32, (state >> 32) as u32)
}

/// The most a coarse reading is taken to trail the precise count, in
/// microseconds: a stamp that leads a reading by up to this has accrued
/// nothing, and the gate adds it to the time a reading shows since a stamp.
/// Measured trails stay within a few milliseconds (3,010 us at most on a
/// virtual machine with a 1 ms tick).
const TRAIL_WINDOW_US: u32 = 1_000_000;

/// The stamp of a bucket that has just filled: the precise count, never
/// earlier than the moment it filled.
#[inline]
fn filled_stamp() -> u32 {
    now_us_low()
}

/// The bucket at `now` from its stored `tokens` and `stamp`: the tokens
/// it holds and the stamp to store beside them. A stamp that leads `now`
/// by at most `lead`, the most any stamp leads a reading, has accrued
/// nothing. A bucket that reaches `capacity` holds it from `now`;
/// otherwise the stamp moves forward by the time the credited tokens took
/// to accrue, rounded up, so the part of a token still accruing carries
/// to the next refill and no token is credited before it has accrued.
/// `rate` is above zero.
#[inline]
fn refill(tokens: u32, stamp: u32, now: u32, lead: u32, capacity: u32, rate: u32) -> (u32, u32) {
    // Wrapping subtraction spans the stamp's 71-minute wrap.
    let since = now.wrapping_sub(stamp);
    if since == 0 || stamp.wrapping_sub(now) <= lead {
        return (tokens.min(capacity), stamp);
    }
    let rate = u64::from(rate);
    let elapsed = u64::from(since);
    let credit = elapsed * rate / 1_000_000;
    let room = u64::from(capacity.saturating_sub(tokens));
    if credit >= room {
        return (capacity, now);
    }
    let accrued_in = (credit * 1_000_000).div_ceil(rate);
    (tokens + credit as u32, stamp.wrapping_add(accrued_in as u32))
}

/// Whether a bucket holding `tokens` at `stamp` cannot have reached
/// `capacity` by the time a clock trailing the precise one by at most
/// `trail` microseconds reads `now`: what accrues over the time since the
/// stamp plus `trail` stays short of the room left. A reading behind the
/// stamp bounds nothing and returns false, as does a bound too wide to
/// compute.
#[inline]
fn cannot_have_filled(tokens: u32, stamp: u32, now: u32, trail: u32, capacity: u32, rate: u32) -> bool {
    let since = now.wrapping_sub(stamp);
    if since >= 1 << 31 {
        return false;
    }
    (u64::from(since) + u64::from(trail))
        .checked_mul(u64::from(rate))
        .and_then(|accrual| accrual.checked_add(u64::from(tokens) * 1_000_000))
        .is_some_and(|reach| reach < u64::from(capacity) * 1_000_000)
}

/// The coarse monotonic clock, counted as `now_us_low` counts the precise
/// one: microseconds, low 32 bits.
mod coarse {
    use std::sync::atomic::{AtomicU32, Ordering};

    /// The coarse count, `None` where the platform has no coarse clock.
    #[cfg(windows)]
    #[inline]
    fn count() -> Option<u32> {
        let mut hundreds_of_ns = 0u64;
        // SAFETY: `hundreds_of_ns` is a valid u64 for the call to write.
        unsafe { windows_sys::Win32::System::WindowsProgramming::QueryInterruptTime(&mut hundreds_of_ns) };
        Some((hundreds_of_ns / 10) as u32)
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC_COARSE;
    #[cfg(target_os = "freebsd")]
    const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC_FAST;

    /// The coarse count, `None` where the platform has no coarse clock.
    #[cfg(target_os = "freebsd")]
    #[inline]
    fn count() -> Option<u32> {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` is a valid timespec for the call to write.
        if unsafe { libc::clock_gettime(CLOCK, &mut ts) } != 0 {
            return None;
        }
        Some(micros(&ts))
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    type ClockGettime = unsafe extern "C" fn(libc::clockid_t, *mut libc::timespec) -> libc::c_int;

    /// The address of the `clock_gettime` the coarse count calls, zero
    /// until the first count resolves it.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    static GETTIME: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// The coarse count, `None` where the platform has no coarse clock. It
    /// calls the vDSO's own `clock_gettime`, which libc's wraps.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[inline]
    fn count() -> Option<u32> {
        let mut at = GETTIME.load(Ordering::Relaxed);
        if at == 0 {
            at = resolve_gettime();
        }
        // SAFETY: `resolve_gettime` stores only the address of a function
        // with `clock_gettime`'s signature.
        let gettime = unsafe { std::mem::transmute::<usize, ClockGettime>(at) };
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` is a valid timespec for the call to write.
        if unsafe { gettime(CLOCK, &mut ts) } != 0 {
            return None;
        }
        Some(micros(&ts))
    }

    /// The vDSO's `clock_gettime` when the loader has the vDSO mapped
    /// (`__vdso_clock_gettime`, `__kernel_clock_gettime` on arm64), else
    /// libc's; stored for every later count.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cold]
    #[inline(never)]
    fn resolve_gettime() -> usize {
        // SAFETY: the name is NUL-terminated, and RTLD_NOLOAD only finds an
        // object already mapped.
        let vdso = unsafe { libc::dlopen(c"linux-vdso.so.1".as_ptr(), libc::RTLD_LAZY | libc::RTLD_NOLOAD) };
        let mut at = libc::clock_gettime as ClockGettime as usize;
        if !vdso.is_null() {
            for name in [c"__vdso_clock_gettime", c"__kernel_clock_gettime"] {
                // SAFETY: the handle is live and the name NUL-terminated.
                let symbol = unsafe { libc::dlsym(vdso, name.as_ptr()) };
                if !symbol.is_null() {
                    at = symbol as usize;
                    break;
                }
            }
        }
        GETTIME.store(at, Ordering::Relaxed);
        at
    }

    /// A `timespec` as `now_us_low` counts: microseconds, low 32 bits.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    #[inline]
    fn micros(ts: &libc::timespec) -> u32 {
        (ts.tv_sec as u64).wrapping_mul(1_000_000).wrapping_add(ts.tv_nsec as u64 / 1_000) as u32
    }

    /// The coarse count, `None` where the platform has no coarse clock.
    #[cfg(not(any(windows, target_os = "linux", target_os = "android", target_os = "freebsd")))]
    #[inline]
    fn count() -> Option<u32> {
        None
    }

    /// The coarse clock's reading and its lag, the most the reading trails
    /// the precise count; `None` where the platform has no coarse clock or
    /// its period cannot be read.
    #[inline]
    pub(super) fn read() -> Option<(u32, u32)> {
        let lag = lag_us();
        if lag == u32::MAX {
            return None;
        }
        count().map(|now| (now, lag))
    }

    /// Twice the period the coarse clock advances by: the clock interrupt
    /// period on Windows.
    #[cfg(windows)]
    fn twice_the_period_us() -> u32 {
        let (mut adjustment, mut increment, mut disabled) = (0u32, 0u32, 0);
        // SAFETY: the three out-pointers are valid for the call to write.
        let ok = unsafe {
            windows_sys::Win32::System::SystemInformation::GetSystemTimeAdjustment(
                &mut adjustment,
                &mut increment,
                &mut disabled,
            )
        };
        if ok == 0 {
            return u32::MAX;
        }
        // The increment counts 100 ns.
        (u64::from(increment).div_ceil(10) * 2).min(u64::from(u32::MAX)) as u32
    }

    /// Twice the period the coarse clock advances by: its resolution, one
    /// clock tick.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    fn twice_the_period_us() -> u32 {
        let mut res = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `res` is a valid timespec for the call to write.
        if unsafe { libc::clock_getres(CLOCK, &mut res) } != 0 {
            return u32::MAX;
        }
        let period = (res.tv_sec as u64).saturating_mul(1_000_000)
            .saturating_add((res.tv_nsec as u64).div_ceil(1_000));
        period.saturating_mul(2).min(u64::from(u32::MAX)) as u32
    }

    /// No coarse clock: the precise count serves alone.
    #[cfg(not(any(windows, target_os = "linux", target_os = "android", target_os = "freebsd")))]
    fn twice_the_period_us() -> u32 {
        u32::MAX
    }

    /// The most a reading trails the precise count, in microseconds:
    /// twice the period the coarse clock advances by, taken once per
    /// process. `u32::MAX` where there is no coarse clock or its period
    /// cannot be read, and then no coarse reading is used.
    #[inline]
    fn lag_us() -> u32 {
        static LAG_US: AtomicU32 = AtomicU32::new(0);
        match LAG_US.load(Ordering::Relaxed) {
            0 => {
                let lag = twice_the_period_us().max(1);
                LAG_US.store(lag, Ordering::Relaxed);
                lag
            }
            lag => lag,
        }
    }
}

pub struct SharedRateLimiter {
    _file: crate::region_file::MappedFile,
    mmap: MmapMut,
    header_sidecar: subetha_core::HandshakeHeader,
    ring_sidecar: Box<subetha_core::ObservationRing>,
}

unsafe impl Send for SharedRateLimiter {}
unsafe impl Sync for SharedRateLimiter {}

impl subetha_sidecar::AdaptiveInstance for SharedRateLimiter {
    fn header(&self) -> &subetha_core::HandshakeHeader { &self.header_sidecar }
    fn ring(&self) -> &subetha_core::ObservationRing { &self.ring_sidecar }
    fn make_policy(&self) -> Box<dyn subetha_sidecar::Policy> {
        Box::new(subetha_sidecar::NoMigrationPolicy)
    }
}

impl SharedRateLimiter {
    /// Obtain the limiter at `path`, initializing a full bucket if the
    /// path does not yet exist and attaching to it if it does.
    /// Attaching leaves the live token count in place; a region built
    /// with a different capacity or refill rate is a `LayoutMismatch`.
    /// `refill_rate_per_sec` controls the steady-state rate; both
    /// fields must be > 0. [`reset`](Self::reset) refills a live
    /// bucket in place.
    pub fn create(
        path: impl AsRef<Path>, capacity: u32, refill_rate_per_sec: u32,
    ) -> Result<Self, RateLimiterError> {
        if capacity == 0 || refill_rate_per_sec == 0 {
            return Err(RateLimiterError::InvalidConfig);
        }
        let (file, mmap) = crate::mmf_attach::create_or_attach(
            path.as_ref(),
            size_of::<RateLimiterHeader>(),
            |ptr| unsafe { Self::init_region(ptr, capacity, refill_rate_per_sec) },
            |ptr| unsafe { (*(ptr as *const RateLimiterHeader)).magic },
            RATE_LIMITER_MAGIC,
        )
        .map_err(|e| crate::mmf_attach::attach_error(e, RateLimiterError::LayoutMismatch))?;
        Self::from_region(file, mmap, capacity, refill_rate_per_sec)
    }

    /// Lay out a full bucket: config fields and the packed state first,
    /// magic last, because attachers spin on it.
    ///
    /// # Safety
    /// `ptr` addresses at least `size_of::<RateLimiterHeader>()`
    /// writable zeroed bytes.
    unsafe fn init_region(ptr: *mut u8, capacity: u32, refill_rate_per_sec: u32) {
        let hdr = ptr as *mut RateLimiterHeader;
        unsafe {
            (*hdr).capacity = capacity;
            (*hdr).refill_rate_per_sec = refill_rate_per_sec;
            std::ptr::write(
                &raw mut (*hdr).state,
                AtomicU64::new(pack_state(capacity, now_us_low())),
            );
            std::ptr::write_volatile(&raw mut (*hdr).magic, RATE_LIMITER_MAGIC);
        }
    }

    /// Wrap an initialized region, refusing one built with a different
    /// capacity or refill rate.
    fn from_region(
        file: File,
        mmap: MmapMut,
        capacity: u32,
        refill_rate_per_sec: u32,
    ) -> Result<Self, RateLimiterError> {
        let hdr = unsafe { &*(mmap.as_ptr() as *const RateLimiterHeader) };
        crate::layout::Mismatch::first(&[
            ("magic", hdr.magic, RATE_LIMITER_MAGIC),
            ("capacity", u64::from(hdr.capacity), u64::from(capacity)),
            ("refill rate per second", u64::from(hdr.refill_rate_per_sec), u64::from(refill_rate_per_sec)),
        ])
        .map_err(RateLimiterError::LayoutMismatch)?;
        Ok(Self {
            _file: crate::region_file::MappedFile::kept(file), mmap,
            header_sidecar: subetha_core::HandshakeHeader::new(),
            ring_sidecar: Box::new(subetha_core::ObservationRing::new()),
        })
    }

    pub fn open(
        path: impl AsRef<Path>, capacity: u32, refill_rate_per_sec: u32,
    ) -> Result<Self, RateLimiterError> {
        let file = crate::region_file::open_existing(path.as_ref())?;
        let total = size_of::<RateLimiterHeader>();
        let len = file.metadata()?.len();
        if len < total as u64 {
            return Err(RateLimiterError::LayoutMismatch(crate::layout::Mismatch::new(
                "length",
                len,
                total as u64,
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(total).map_mut(&file)? };
        Self::from_region(file, mmap, capacity, refill_rate_per_sec)
    }

    fn header(&self) -> &RateLimiterHeader {
        unsafe { &*(self.mmap.as_ptr() as *const RateLimiterHeader) }
    }

    #[inline]
    pub fn capacity(&self) -> u32 { self.header().capacity }
    #[inline]
    pub fn refill_rate_per_sec(&self) -> u32 { self.header().refill_rate_per_sec }

    /// [`refill`] for this bucket's capacity and rate, a stamp up to
    /// `TRAIL_WINDOW_US` ahead of `now` having accrued nothing.
    #[inline]
    fn refilled(&self, tokens: u32, stamp: u32, now: u32) -> (u32, u32) {
        refill(tokens, stamp, now, TRAIL_WINDOW_US, self.capacity(), self.refill_rate_per_sec())
    }

    /// Read current available tokens, leaving the state alone.
    /// Returns the count after accounting for refill since the
    /// last update.
    pub fn available(&self) -> u32 {
        let state = self.header().state.load(Ordering::Acquire);
        let (tokens, stamp) = unpack_state(state);
        let (have, _) = self.refilled(tokens, stamp, now_us_low());
        self.ring_sidecar
            .push_op(crate::sidecar_ops::rate_limiter::OP_AVAILABLE, 0);
        have
    }

    /// Non-blocking acquire. Deducts `n` tokens in one compare-and-swap,
    /// refilling from the coarse monotonic clock first unless the bucket
    /// already holds them and cannot have reached capacity since its stamp.
    /// Returns `Err(InsufficientTokens)` immediately if fewer than `n`
    /// tokens are available after refill.
    pub fn try_acquire(&self, n: u32) -> Result<(), RateLimiterError> {
        let (capacity, rate) = (self.capacity(), self.refill_rate_per_sec());
        loop {
            let state = self.header().state.load(Ordering::Acquire);
            let (tokens, stamp) = unpack_state(state);
            // A deduction from a bucket that cannot have filled leaves the
            // stamp in place: everything accrued since it is credited in
            // full at the next refill.
            let coarse_now = coarse::read();
            let taken = if tokens >= n
                && coarse_now.is_some_and(|(now, _lag)| {
                    cannot_have_filled(tokens, stamp, now, TRAIL_WINDOW_US, capacity, rate)
                })
            {
                pack_state(tokens - n, stamp)
            } else {
                // The coarse reading never runs ahead of the precise count:
                // accrual is credited up to the reading, never past the
                // truth, and a bucket that fills is stamped with the precise
                // count, so its next accrual never starts early. Without a
                // coarse clock the precise count serves both.
                let now = coarse_now.map_or_else(now_us_low, |(now, _lag)| now);
                if tokens >= n && cannot_have_filled(tokens, stamp, now, TRAIL_WINDOW_US, capacity, rate) {
                    pack_state(tokens - n, stamp)
                } else {
                    let (have, stamp) = refill(tokens, stamp, now, TRAIL_WINDOW_US, capacity, rate);
                    let stamp = if have == capacity { filled_stamp() } else { stamp };
                    if have < n {
                        self.ring_sidecar
                            .push_op(crate::sidecar_ops::rate_limiter::OP_TRY_ACQUIRE, 1); // insufficient tokens
                        return Err(RateLimiterError::InsufficientTokens {
                            available: have, requested: n,
                        });
                    }
                    pack_state(have - n, stamp)
                }
            };
            if self.header().state.compare_exchange(
                state, taken, Ordering::AcqRel, Ordering::Acquire,
            ).is_ok() {
                self.ring_sidecar
                    .push_op(crate::sidecar_ops::rate_limiter::OP_TRY_ACQUIRE, 0);
                return Ok(());
            }
            // CAS lost; retry.
        }
    }

    /// Blocking acquire with deadline. Spins with backoff until
    /// enough tokens are available or the deadline passes.
    pub fn acquire_or_wait(
        &self, n: u32, timeout: Duration,
    ) -> Result<(), RateLimiterError> {
        if n > self.capacity() {
            return Err(RateLimiterError::InsufficientTokens {
                available: self.capacity(), requested: n,
            });
        }
        let deadline = Instant::now() + timeout;
        let mut spins = 0u32;
        loop {
            match self.try_acquire(n) {
                Ok(()) => return Ok(()),
                Err(RateLimiterError::InsufficientTokens { .. }) => {}
                Err(e) => return Err(e),
            }
            if Instant::now() >= deadline {
                return Err(RateLimiterError::Timeout);
            }
            spins += 1;
            if spins < 32 {
                std::hint::spin_loop();
            } else if spins < 256 {
                std::thread::yield_now();
            } else {
                // Compute how long until we expect enough tokens.
                let need = n.saturating_sub(self.available());
                if need == 0 { continue; }
                let micros_needed = (need as u64 * 1_000_000) / self.refill_rate_per_sec() as u64;
                let sleep_us = micros_needed.min(10_000); // cap at 10ms
                std::thread::sleep(Duration::from_micros(sleep_us));
            }
        }
    }

    /// Reset tokens to full capacity. Useful for tests / admin
    /// recovery. Not concurrency-coordinated; expect transient
    /// races with concurrent acquires.
    pub fn reset(&self) {
        self.header().state.store(
            pack_state(self.capacity(), now_us_low()),
            Ordering::Release,
        );
    }

    pub fn flush(&self) -> Result<(), RateLimiterError> {
        self.mmap.flush()?;
        Ok(())
    }

    pub fn flush_async(&self) -> Result<(), RateLimiterError> {
        self.mmap.flush_async()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    /// A file for one test, removed when the test ends; declared before the
    /// primitive that maps it so it drops after it.
    fn tmp(name: &str) -> crate::test_paths::TmpFile {
        crate::test_paths::TmpFile::new(format!("subetha-ratelim-{name}-{}.bin", std::process::id()))
    }

    #[test]
    fn create_starts_with_full_bucket() {
        let p = tmp("init");
        let r = SharedRateLimiter::create(&p, 100, 10).unwrap();
        assert_eq!(r.capacity(), 100);
        assert_eq!(r.refill_rate_per_sec(), 10);
        assert_eq!(r.available(), 100);
    }

    /// A second create attaches with the live token count in place;
    /// the in-place reset is what refills.
    #[test]
    fn second_create_attaches_and_keeps_the_bucket() {
        let p = tmp("attach");
        let r = SharedRateLimiter::create(&p, 100, 1).unwrap();
        r.try_acquire(40).unwrap();

        let r2 = SharedRateLimiter::create(&p, 100, 1).unwrap();
        // At 1 token/sec a second between the acquire and this read
        // refills one, so the claim is that attaching did not refill
        // the bucket, not that no time passed.
        let avail = r2.available();
        assert!(
            (60..=61).contains(&avail),
            "attach refilled a live bucket: available={avail}",
        );
        assert!(matches!(
            SharedRateLimiter::create(&p, 50, 1),
            Err(RateLimiterError::LayoutMismatch(crate::layout::Mismatch {
                field: "capacity",
                found: 100,
                wanted: 50,
            })),
        ));

        r2.reset();
        assert_eq!(r.available(), 100, "reset did not refill for every handle");
        drop(r);
        drop(r2);
    }

    #[test]
    fn invalid_config_rejected() {
        let p = tmp("invalid");
        assert!(matches!(
            SharedRateLimiter::create(&p, 0, 10).err(),
            Some(RateLimiterError::InvalidConfig)
        ));
        assert!(matches!(
            SharedRateLimiter::create(&p, 10, 0).err(),
            Some(RateLimiterError::InvalidConfig)
        ));
    }

    #[test]
    fn try_acquire_deducts_tokens() {
        let p = tmp("deduct");
        let r = SharedRateLimiter::create(&p, 100, 1).unwrap();  // slow refill
        r.try_acquire(30).unwrap();
        let avail = r.available();
        // available may include a few refilled tokens (microsecond
        // elapsed at rate=1/s gives < 1 token). Should be near 70.
        assert!((70..=71).contains(&avail), "after 30-token acquire from cap 100, available={avail} should be ~70");
    }

    #[test]
    fn empty_bucket_rejects() {
        let p = tmp("empty");
        let r = SharedRateLimiter::create(&p, 5, 1).unwrap();  // slow refill
        r.try_acquire(5).unwrap();
        // Immediately try to acquire more (no time has passed).
        match r.try_acquire(1) {
            Err(RateLimiterError::InsufficientTokens { available, requested }) => {
                assert!(available < 1);
                assert_eq!(requested, 1);
            }
            other => panic!("expected InsufficientTokens, got {other:?}"),
        }
    }

    #[test]
    fn refill_scales_with_elapsed_time() {
        let p = tmp("refill");
        // 1000 tokens/sec means 1 token per millisecond. Draining the full
        // bucket stamps the clock inside the acquire, so the time since the
        // acquire returned is a floor on what has accrued and the time
        // since before it is a ceiling.
        let r = SharedRateLimiter::create(&p, 100, 1000).unwrap();
        let started = Instant::now();
        r.try_acquire(100).unwrap();
        let drained = Instant::now();
        let just_after = r.available();
        let accrued = (started.elapsed().as_millis() as u32).min(100);
        assert!(
            just_after <= accrued + 5,
            "after a full drain available={just_after} exceeds the {accrued} tokens that could \
             have accrued since the drain"
        );
        // Expect one token per millisecond of elapsed time, clamped at
        // capacity. A sleep is a floor, not a duration: a 30ms request
        // that the scheduler turns into 60ms refills 60 tokens, which a
        // window built around the requested 30 rejects.
        thread::sleep(Duration::from_millis(30));
        let lo = (drained.elapsed().as_millis() as u32).min(100);
        let after = r.available();
        let hi = (started.elapsed().as_millis() as u32).min(100);
        assert!(
            after + 5 >= lo && after <= hi + 5,
            "over {lo}..{hi}ms at 1000/s, available={after} should track elapsed"
        );
    }

    #[test]
    fn refill_clamped_to_capacity() {
        let p = tmp("clamp");
        let r = SharedRateLimiter::create(&p, 50, 10_000).unwrap();
        // Drain.
        r.try_acquire(50).unwrap();
        // Wait long enough that uncapped refill exceeds capacity.
        thread::sleep(Duration::from_millis(100));  // refills 1000 uncapped
        assert_eq!(r.available(), 50, "available should clamp to capacity");
    }

    #[test]
    fn acquire_or_wait_blocks_then_succeeds() {
        let p = tmp("wait");
        // 10 tokens/sec = 1 every 100ms, slow enough that a scheduling
        // gap cannot hand the call a free token.
        let r = SharedRateLimiter::create(&p, 1, 10).unwrap();
        // The drain stamps the clock, so the next token accrues from here.
        r.try_acquire(1).unwrap();
        let start = Instant::now();
        // Need 1 more token; should wait ~100ms.
        r.acquire_or_wait(1, Duration::from_millis(2_000)).unwrap();
        let elapsed = start.elapsed();
        // It had to wait for a refill, and one token at 10/s is 100ms.
        // Returning Ok is itself the proof it finished inside the budget
        // it was given; an upper bound here would assert how fast the
        // scheduler is rather than what the limiter does.
        assert!(elapsed >= Duration::from_millis(20),
            "should have waited some time, got {elapsed:?}");
    }

    #[test]
    fn acquire_or_wait_returns_timeout() {
        let p = tmp("timeout");
        let r = SharedRateLimiter::create(&p, 1, 1).unwrap();  // 1 per second
        r.try_acquire(1).unwrap();
        let start = Instant::now();
        let result = r.acquire_or_wait(1, Duration::from_millis(50));
        let elapsed = start.elapsed();
        assert!(matches!(result, Err(RateLimiterError::Timeout)));
        assert!(elapsed >= Duration::from_millis(40),
            "should have waited ~50ms, got {elapsed:?}");
    }

    #[test]
    fn acquire_or_wait_oversized_request_fails_fast() {
        let p = tmp("oversize");
        let r = SharedRateLimiter::create(&p, 10, 100).unwrap();
        // Requesting more than capacity can never be satisfied.
        let result = r.acquire_or_wait(100, Duration::from_secs(10));
        assert!(matches!(result, Err(RateLimiterError::InsufficientTokens { .. })));
    }

    #[test]
    fn concurrent_acquirers_sum_to_at_most_capacity_no_refill() {
        let p = tmp("concurrent");
        // Slow refill so the test window sees ~no refilled tokens.
        let r = Arc::new(SharedRateLimiter::create(&p, 100, 1).unwrap());
        let n_threads = 8;
        let per_thread = 50;
        let mut handles = vec![];
        for _ in 0..n_threads {
            let r = r.clone();
            handles.push(thread::spawn(move || {
                let mut acquired = 0u32;
                for _ in 0..per_thread {
                    if r.try_acquire(1).is_ok() { acquired += 1; }
                }
                acquired
            }));
        }
        let total: u32 = handles.into_iter()
            .map(|h| h.join().unwrap()).sum();
        // Total acquired across all threads must be <= capacity +
        // very small refill (rate=1/sec, test window << 1 sec).
        assert!(total <= 101, "total acquired {total} should not exceed capacity {} + tiny refill", 100);
        // We should have acquired exactly the capacity (or very close).
        assert!(total >= 95, "total acquired {total} should be near capacity 100");
    }

    #[test]
    fn cross_handle_state_shared() {
        let p = tmp("cross-handle");
        // The writer's acquire stamps the clock, and the window starts
        // before it: at 10/sec the reader gains a token for every 100ms
        // since then.
        let writer = SharedRateLimiter::create(&p, 100, 10).unwrap();
        let reader = SharedRateLimiter::open(&p, 100, 10).unwrap();
        let started = Instant::now();
        writer.try_acquire(40).unwrap();
        let avail = reader.available();
        let elapsed_ms = started.elapsed().as_millis() as u32;
        let refilled = elapsed_ms / 100;
        assert!(
            (59..=60 + refilled).contains(&avail),
            "the reading handle must see the writer's acquire: available={avail} \
             after {elapsed_ms}ms, which allows {refilled} refilled",
        );
    }

    #[test]
    fn config_mismatch_at_open_rejected() {
        let p = tmp("mismatch");
        let _w = SharedRateLimiter::create(&p, 100, 10).unwrap();
        assert!(matches!(
            SharedRateLimiter::open(&p, 50, 10),
            Err(RateLimiterError::LayoutMismatch(crate::layout::Mismatch {
                field: "capacity",
                found: 100,
                wanted: 50,
            }))
        ));
        assert!(matches!(
            SharedRateLimiter::open(&p, 100, 20),
            Err(RateLimiterError::LayoutMismatch(crate::layout::Mismatch {
                field: "refill rate per second",
                found: 10,
                wanted: 20,
            }))
        ));
    }

    #[test]
    fn reset_refills_to_capacity() {
        let p = tmp("reset");
        let r = SharedRateLimiter::create(&p, 50, 1).unwrap();
        r.try_acquire(50).unwrap();
        assert!(r.available() < 2);
        r.reset();
        assert_eq!(r.available(), 50);
    }

    #[test]
    fn disk_persistence_survives_reopen() {
        let p = tmp("disk");
        {
            let r = SharedRateLimiter::create(&p, 50, 1).unwrap();
            r.try_acquire(20).unwrap();
            r.flush().unwrap();
        }
        let r2 = SharedRateLimiter::open(&p, 50, 1).unwrap();
        let avail = r2.available();
        // Should be ~30 plus any time elapsed at rate 1/s (likely 0-1).
        assert!((30..=31).contains(&avail),
            "after reopen available={avail} should be ~30");
    }

    #[test]
    fn acquire_zero_is_noop() {
        let p = tmp("zero");
        let r = SharedRateLimiter::create(&p, 100, 1).unwrap();
        let before = r.available();
        r.try_acquire(0).unwrap();
        let after = r.available();
        // available may have incremented by 0-1 due to elapsed time,
        // but shouldn't have decreased.
        assert!(after >= before);
    }

    /// A bucket that sat at capacity holds only its capacity: drained, it
    /// refuses a second burst until that burst has had time to accrue. At
    /// 100 per second a second burst of 10 accrues 100ms after the drain,
    /// so two calls closer together than that must see it refused.
    #[test]
    fn a_bucket_idle_at_capacity_admits_one_burst() {
        let p = tmp("idle-burst");
        let r = SharedRateLimiter::create(&p, 10, 100).unwrap();
        for _ in 0..5 {
            r.reset();
            thread::sleep(Duration::from_millis(300));
            let drained = Instant::now();
            r.try_acquire(10).unwrap();
            let second = r.try_acquire(10);
            if drained.elapsed() < Duration::from_millis(100) {
                assert!(
                    matches!(second, Err(RateLimiterError::InsufficientTokens { .. })),
                    "a second burst of 10 within 100ms of draining a bucket of 10: {second:?}"
                );
                return;
            }
        }
        panic!("no attempt made both calls within 100ms of each other");
    }

    /// A refill that lands part way through a token keeps that part: the
    /// stamp moves by the time the credited tokens took, not to `now`.
    #[test]
    fn a_refill_carries_the_part_of_a_token_still_accruing() {
        // 2 tokens per second: one every 500,000us.
        assert_eq!(refill(0, 0, 750_000, 0, 10, 2), (1, 500_000));
        // A quarter second later the second token is whole.
        assert_eq!(refill(1, 500_000, 1_000_000, 0, 10, 2), (2, 1_000_000));
        // Stamped at 750,000us instead, it would be a quarter short.
        assert_eq!(refill(1, 750_000, 1_000_000, 0, 10, 2), (1, 750_000));
    }

    /// A refill that reaches capacity holds capacity from `now`, so the
    /// time the bucket sat full is never credited later.
    #[test]
    fn a_refill_that_reaches_capacity_restamps_at_now() {
        assert_eq!(refill(10, 0, 5_000_000, 0, 10, 1), (10, 5_000_000));
        assert_eq!(refill(4, 0, 9_000_000, 0, 10, 1), (10, 9_000_000));
        // The bucket drained at 9,000,000us has nothing to credit a
        // microsecond later.
        assert_eq!(refill(0, 9_000_000, 9_000_001, 0, 10, 1), (0, 9_000_000));
    }

    /// Elapsed time spans the stamp's 71-minute wrap; the widest elapsed
    /// time a stamp tells from one leading the reading, at the highest
    /// rate, does not overflow; and a stamp that leads the reading by no
    /// more than the lead credits nothing.
    #[test]
    fn a_refill_spans_the_stamp_wrap() {
        // Twice Windows' 15.6 ms clock interrupt period.
        let lead = 31_250;
        assert_eq!(refill(0, u32::MAX - 499_999, 500_000, lead, 10, 2), (2, 500_000));
        let widest = u32::MAX - lead;
        assert_eq!(refill(0, 0, widest, lead, u32::MAX, u32::MAX), (u32::MAX, widest));
        assert_eq!(refill(3, 1_000, 999, lead, 10, 5), (3, 1_000));
        assert_eq!(refill(3, 0, u32::MAX - lead + 1, lead, 10, 5), (3, 0));
    }

    /// A bucket that fills is stamped no earlier than the precise clock
    /// read just before the stamp, so the accrual after it never starts
    /// early and the bucket never admits more than its rate allows.
    #[test]
    fn a_filled_bucket_is_never_stamped_before_it_filled() {
        for _ in 0..100_000 {
            let before = now_us_low();
            let stamp = filled_stamp();
            assert!(
                stamp.wrapping_sub(before) < 1 << 31,
                "a filled bucket stamped {}us before the precise clock read {before}",
                before.wrapping_sub(stamp)
            );
        }
    }

    /// The gate passes only while the time since the stamp, widened by
    /// the clock's lag, accrues less than the room left.
    #[test]
    fn the_gate_passes_only_while_the_bucket_cannot_have_filled() {
        // 1000 per second with 50 tokens of room: full 50ms after the stamp.
        assert!(cannot_have_filled(50, 0, 10_000, 30_000, 100, 1000));
        assert!(!cannot_have_filled(50, 0, 20_000, 30_000, 100, 1000));
        assert!(!cannot_have_filled(100, 0, 0, 0, 100, 1000));
        // A reading behind the stamp bounds nothing.
        assert!(!cannot_have_filled(0, 1_000, 999, 0, 100, 1000));
        // Neither does a bound too wide to compute.
        assert!(!cannot_have_filled(0, 0, 1 << 30, u32::MAX, u32::MAX, u32::MAX));
    }

    /// The coarse clock counts what `now_us_low` counts, does not read ahead
    /// of it, and trails it by less than `TRAIL_WINDOW_US`.
    #[test]
    fn the_coarse_clock_trails_the_precise_clock_within_the_window() {
        let read = coarse::read();
        if cfg!(any(windows, target_os = "linux", target_os = "android", target_os = "freebsd")) {
            assert!(read.is_some(), "the coarse clock or its period could not be read");
        }
        if read.is_none() {
            return;
        }
        let window = i64::from(TRAIL_WINDOW_US);
        for _ in 0..100_000 {
            let (coarse_now, _) = coarse::read().unwrap();
            let precise = now_us_low();
            let behind = i64::from(precise.wrapping_sub(coarse_now) as i32);
            assert!(
                (-1_000..window).contains(&behind),
                "the coarse clock reads {behind}us behind the precise clock, past the {window}us window"
            );
        }
    }

    /// Prints, over ten seconds, how far a filled bucket's stamp leads a
    /// coarse reading taken after it on this thread and on another, the
    /// least and the most the coarse clock trails the precise one, and every
    /// step the coarse clock advanced by; asserts each lead and trail is
    /// within `TRAIL_WINDOW_US`.
    #[test]
    #[ignore = "a measurement: run with --ignored --nocapture"]
    fn measure_how_far_a_filled_stamp_leads_the_coarse_clock() {
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
        let Some((first, lag)) = coarse::read() else { return };
        let published = Arc::new(AtomicU32::new(filled_stamp()));
        let done = Arc::new(AtomicBool::new(false));
        let reader = {
            let (published, done) = (Arc::clone(&published), Arc::clone(&done));
            thread::spawn(move || {
                let mut lead_max = i64::MIN;
                while !done.load(Ordering::Relaxed) {
                    let stamp = published.load(Ordering::Acquire);
                    let (now, _) = coarse::read().unwrap();
                    lead_max = lead_max.max(i64::from(stamp.wrapping_sub(now) as i32));
                }
                lead_max
            })
        };
        let (mut lead_max, mut trail_min, mut trail_max) = (i64::MIN, i64::MAX, i64::MIN);
        let mut steps: BTreeMap<i64, u64> = BTreeMap::new();
        let mut last = first;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(10) {
            let (now, _) = coarse::read().unwrap();
            let trail = i64::from(now_us_low().wrapping_sub(now) as i32);
            trail_min = trail_min.min(trail);
            trail_max = trail_max.max(trail);
            if now != last {
                *steps.entry(i64::from(now.wrapping_sub(last) as i32)).or_default() += 1;
                last = now;
            }
            let stamp = filled_stamp();
            published.store(stamp, Ordering::Release);
            let (after, _) = coarse::read().unwrap();
            lead_max = lead_max.max(i64::from(stamp.wrapping_sub(after) as i32));
        }
        done.store(true, Ordering::Relaxed);
        let other_lead_max = reader.join().unwrap();
        println!(
            "=== MEASURE over 10s: lag {lag}us; a filled stamp leads a later coarse reading by at most \
             {lead_max}us on this thread, {other_lead_max}us on another; the coarse clock trails the \
             precise one by {trail_min}us to {trail_max}us ==="
        );
        for (step, count) in &steps {
            println!("=== COARSE STEP {step}us x{count} ===");
        }
        let window = i64::from(TRAIL_WINDOW_US);
        assert!(
            lead_max < window && other_lead_max < window,
            "a filled stamp led a coarse reading by {lead_max}us / {other_lead_max}us, past the {window}us window"
        );
        assert!(trail_max < window, "the coarse clock trailed by {trail_max}us, past the {window}us window");
    }

    /// Prints how many one-token acquires a bucket of the bench's
    /// full-bucket shape (capacity 1,000,000, 1,000,000,000 per second)
    /// admits and refuses over three seconds of back-to-back calls, and the
    /// mean time a call takes.
    #[test]
    #[ignore = "a measurement: run with --ignored --nocapture"]
    fn measure_admissions_in_the_full_bucket_loop() {
        let p = tmp("admissions");
        let r = SharedRateLimiter::create(&p, 1_000_000, 1_000_000_000).unwrap();
        let (mut admitted, mut refused) = (0u64, 0u64);
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(3) {
            for _ in 0..1000 {
                match r.try_acquire(1) {
                    Ok(()) => admitted += 1,
                    Err(RateLimiterError::InsufficientTokens { .. }) => refused += 1,
                    Err(e) => panic!("an acquire failed: {e}"),
                }
            }
        }
        let elapsed = started.elapsed();
        println!(
            "=== ADMISSIONS over {elapsed:?}: {admitted} admitted, {refused} refused, {:.2}ns a call ===",
            elapsed.as_nanos() as f64 / (admitted + refused) as f64
        );
    }

    /// Acquires that take the coarse gate leave the stamp in place, so what
    /// accrues while they run is credited in full.
    #[test]
    fn deductions_through_the_gate_keep_what_has_accrued() {
        let p = tmp("gate-keeps");
        // 1000 per second, capacity 100,000: the gate is open far below
        // capacity.
        let r = SharedRateLimiter::create(&p, 100_000, 1000).unwrap();
        r.try_acquire(60_000).unwrap();
        let before = r.available();
        for _ in 0..1000 {
            r.try_acquire(1).unwrap();
        }
        thread::sleep(Duration::from_millis(30));
        let after = r.available();
        // 1000 taken; at least 30 accrued over the sleep and none lost.
        assert!(
            after + 1000 >= before + 30,
            "{before} before 1000 acquires and a 30ms sleep, {after} after: accrual was lost"
        );
    }
}
