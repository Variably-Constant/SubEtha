---
weight: 60
---

# Rate limits and logical clocks

Two cross-process primitives. Each lifts a classic in-memory shape into
an MMF byte layout so two processes can coordinate without an IPC
channel.

## `SharedRateLimiter`

Token-bucket rate limiter. The bucket state (current tokens,
last refill timestamp, refill rate, capacity) lives in the MMF;
the `try_acquire` call refills based on elapsed wall time and
then attempts a token consumption.

```rust,no_run
pub fn create(
    path: impl AsRef<Path>,
    capacity: u32,
    refill_rate_per_sec: u32,
) -> Result<Self, RateLimiterError>;

pub fn open(path: impl AsRef<Path>, capacity: u32, refill_rate_per_sec: u32) -> Result<Self, RateLimiterError>;

pub fn try_acquire(&self, n: u32) -> Result<(), RateLimiterError>;  // Err when short on tokens
pub fn available(&self) -> u32;
```

The refill calculation is deterministic across processes
because both processes see the same `last_refill_ns` field; the
CAS on the token count is what serializes concurrent
acquisitions. Op kinds: `OP_TRY_ACQUIRE = 1`, `OP_AVAILABLE = 2`.

Canonical doc:
[Shared Rate Limiter](locks/shared-rate-limiter/).

## `SharedFenceClock`

Hybrid Logical Clock (HLC). Each participating process has a
slot in the clock's slot table; the slot carries the process's
local HLC value. `tick` advances the local clock; `merge` takes
an incoming HLC and updates the local clock to
`max(local, incoming) + 1`. `compute_global_fence` reads every slot's
current value to compute the global fence point.

```rust,no_run
pub fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, FenceClockError>;
pub fn open(path: impl AsRef<Path>, expected_capacity: usize) -> Result<Self, FenceClockError>;

pub fn register(&self, pid: u32) -> Result<usize, FenceClockError>;  // claim a slot
pub fn tick(&self, idx: usize) -> Hlc;
pub fn checked_tick(&self, idx: usize) -> Option<Hlc>;
pub fn merge(&self, idx: usize, remote: Hlc) -> Hlc;
pub fn checked_merge(&self, idx: usize, remote: Hlc) -> Option<Hlc>;
pub fn get_local(&self, idx: usize) -> Hlc;
pub fn compute_global_fence(&self) -> Hlc;
pub fn slot_snapshot(&self, idx: usize) -> Option<HlcSlotSnapshot>;
```

The use case is distributed event ordering across processes
without a central coordinator. Each event carries an HLC; the
receiver's `merge` integrates the incoming clock with its local
one. A step from a logical counter already at `u64::MAX` has no
reading after it: `tick` and `merge` panic there, and
`checked_tick` and `checked_merge` answer `None` with the slot left
as it was. Op kinds: `OP_TICK = 1`, `OP_MERGE = 2`,
`OP_GET_LOCAL = 3`, `OP_COMPUTE_FENCE = 4`.

Canonical doc:
[Shared Fence Clock](locks/shared-fence-clock/).

## See also

- [Role-pair selection](../../how-to/role-pair-selection.md) -
  where a rate limit and a logical clock fit.
- [Coordination primitives](coordination.md) - higher-level
  liveness and election primitives.
