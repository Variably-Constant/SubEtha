---
weight: 80
---

# Ownership and configuration

Two primitives that coordinate which process does a job: a leader
election hands one process a role, and a lazy configuration has one
process fetch what the rest read.

## `SharedLeaderElection`

Single-leader election. One process at a time is the elected
leader; the election protocol uses CAS on a leader-id field plus
a heartbeat-driven grace period.

```rust,no_run
pub fn create(path: impl AsRef<Path>) -> Result<Self, LeaderError>;  // attaches if the path exists
pub fn open(path: impl AsRef<Path>) -> Result<Self, LeaderError>;
pub fn reset(path: impl AsRef<Path>) -> Result<Self, LeaderError>;   // truncates; deposes any leader

pub fn try_claim_leadership(&self, my_pid: u32, grace_epochs: u64) -> bool;
pub fn beat_as_leader(&self, my_pid: u32) -> bool;   // renew leadership
pub fn step_down(&self, my_pid: u32) -> bool;
pub fn current_leader(&self) -> Option<u32>;         // leader pid, or None
pub fn am_i_leader(&self, my_pid: u32) -> bool;
```

The leader has implicit authority over the application's collective
state. Use cases include leader-driven background work (only one
process runs the periodic compaction), exclusive write paths in
multi-process services, primary-secondary failover, and exclusive
use of an external resource (a file handle, a network port) when
the holder might crash without stepping down.

`DEFAULT_GRACE_EPOCHS` (= 3) is the default expiration window
in heartbeat epochs. The window is measured in epochs, not wall time,
which keeps the election deterministic across processes that disagree
on the wall clock; the leader renews by calling `beat_as_leader` before
`grace_epochs` elapse.

`create` initializes a leaderless region only when the path does
not yet exist, and otherwise attaches with the sitting leader,
term and epoch intact - racing creators all reach the same
election. `reset` truncates and reinitializes; on Windows it
succeeds only once every process has unmapped the region.

Canonical doc:
[Shared Leader Election](ownership-types/shared-leader-election/).

## `LazyConfig`

Cross-process lazy configuration loader. One process fetches the
config (from a config server, a file, an environment variable);
other processes see the fetched value once it lands. One fetch runs
at a time and one result is published, however many processes call
`get_or_fetch` at once.

```rust,no_run
// LazyConfig<T: Copy + Send + Sync + 'static>
pub fn create(path: impl AsRef<Path>) -> Result<Self, LazyConfigError>;
pub fn open(path: impl AsRef<Path>) -> Result<Self, LazyConfigError>;

pub fn get_or_fetch<F: FnOnce() -> T>(&self, fetcher: F) -> Fetch<T>;
pub fn try_get(&self) -> Option<T>;
pub fn is_loaded(&self) -> bool;
pub fn force_set(&self, value: T) -> bool;
```

`get_or_fetch` runs `fetcher` under `SharedOnceCell`'s one fetch
claim and returns `Fetch::Ready(value)`, or `Fetch::Pending` at once
to a caller that finds a live caller's fetch in flight. `try_get`
returns the published value without fetching, and `force_set`
publishes a value without a fetch, returning false when one is
already published.

Op kinds use the `lazy_config` module: `OP_GET = 1`,
`OP_FETCH = 2`.

Canonical doc:
[Lazy Config](ownership-types/lazy-config/).

## Picking between them

| Need | Primitive |
|---|---|
| Single-leader-many-followers role assignment | `SharedLeaderElection` |
| Exclusive use of a resource whose holder might crash | `SharedLeaderElection` |
| At-most-once cross-process lazy initialization | `LazyConfig` |

## See also

- [Coordination primitives](coordination.md) - heartbeats and
  failover that complement these ownership shapes.
- [Role-pair selection](../../how-to/role-pair-selection.md) -
  where these primitives fit.
