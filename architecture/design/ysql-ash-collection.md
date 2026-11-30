# YSQL Active Session History collection

Active Session History (ASH) samples what every session and background task is waiting on, once
per `yb_ash_sampling_interval_ms`. On the tablet server the samples come from the wait states of
in-flight inbound RPCs and from wait-state trackers, which hold the wait states that no inbound RPC
carries. The PG collector fetches both through `PgClientService::ActiveSessionHistory`.

## Wait-state trackers

`ash::WaitStateTracker` (`src/yb/ash/wait_state.{h,cc}`) holds wait states for collection. The
process has six, each returned by an accessor in `wait_state.h`:

| Accessor | Entries |
| --- | --- |
| `SharedMemoryPgPerformTracker()` | PG requests that arrive over shared memory (Perform and AcquireObjectLock), one per request while its synchronous handler runs |
| `FlushAndCompactionWaitStatesTracker()` | RocksDB flush and compaction jobs |
| `RaftLogWaitStatesTracker()` | each tablet's log appender and background synchronizer, mostly idle |
| `XClusterPollerTracker()` | xCluster pollers |
| `MinRunningHybridTimeTracker()` | the transaction participant's min-running status checks |
| `SharedMemoryPgAcquireObjectLockTracker()` | no users |

The Perform tracker is written twice per shared-memory request, from the exchange workers of every
session. A tracker that took one lock per write would make that lock, and the cache line under it,
shared by every request in the process. Entries therefore live in shards, each with its own lock,
and no lock or atomic is written by every tracking thread.

### Shards

A shard (`WaitStateTrackerShard`, defined in `wait_state.cc`) is cache-line aligned and holds a
`std::mutex`, a vector of slots (`WaitStateInfoPtr`) and a free list of slot indexes. Tracking pops a
free index or appends a slot; untracking clears the slot and pushes its index. In steady state
neither allocates: a shard's vectors grow to the high-water mark of its concurrent entries and stay
there.

`Track` picks the shard:

- **Lane shards.** In lane mode (`LaneModeActive()`) a thread of lane `l` uses lane `l`'s shard, from
  a `LaneSharded<WaitStateTrackerShard>`. The first lane-mode `Track` on a tracker allocates them
  with the topology's lane count; `Track` calls `LaneSharded::Allocate` only while
  `allocated()` is false, because `Allocate` takes the process-wide `LaneShardedAllocateMutex`. The
  lane count is then fixed for the tracker: a thread whose lane is at or above it, like an unlaned
  thread, gets no lane shard (`LaneLocal()` returns null) and uses a hashed shard.
- **Hashed shards.** Lanes off, unlaned threads, and the case above use one of
  `clamp(bit_ceil(NumCPUs() / 8), 8, 64)` hashed shards, allocated when the tracker is built. A
  thread takes an index once from a process-wide counter, keeps it in a `thread_local` and always
  uses that shard, so threads spread round robin and the counter is written once per thread.
  Binding a thread to a shard is safe here, unlike in the client request id allocator, because no
  progress depends on every shard being written.

Lane shards are written by the threads of their lane, with one exception: an entry is untracked
from whatever thread releases its registration. The min-running check untracks in the status
callback, which can run on another lane's thread, and log shutdown untracks from the closing thread.
These writes are correct under the shard lock and rare next to the per-request path.

### Registration

`Track(wait_state)` returns a `WaitStateRegistration` (`src/yb/ash/wait_state_registration.h`):
the entry's shard and slot. It is move-only, and `Reset()` or its destructor untracks the entry
from any thread, at most once; `Reset()` on an empty registration does nothing. The header
forward-declares the shard, so `log.h`, `flush_job.h`, `compaction_job.h` and `xcluster_poller.h`
hold a registration as a member without including `wait_state.h`.

Only a non-null wait state is tracked. With ASH off (`ysql_yb_enable_ash=false`) no wait state is
created, so every call site skips `Track` and allocates nothing for it. `Track(nullptr)` is a
DFATAL; in release builds it returns an empty registration and touches no shard. Where a
callback type must be copyable (`TransactionStatusCallback`), the registration is held in a
`shared_ptr`, created only when there is a wait state; the last copy of the callback untracks the
entry if the callback is dropped without being called.

### Enumeration

`GetWaitStates()` sums the shards' live counts, reserves its result outside any lock, then locks
one shard at a time and copies that shard's non-null pointers: lane shards first, whenever they
exist (even if lane mode has been turned off since), then hashed shards. The result is not a
snapshot across shards, but every entry is in exactly one shard, so an entry tracked before the call
and still tracked when it returns is listed once, and one untracked before the call is not listed.
The live counts are relaxed atomics written under their shard's lock, so reading them takes no lock
and races with nothing.

`AddWaitStatesToResponse` (`pg_client_service.cc`) skips entries whose live `code()` is `kIdle`
before building a `WaitStateInfoPB`, then keeps its check of the protobuf's code. Most raft-log
entries are idle, so most entries cost one atomic read.

### Locks and lifetime

A shard lock is a leaf. Under it a tracker only edits its vectors and copies pointers: no other
lock, callback, RPC, `ToPB` or `WaitStateInfo` destructor. Untracking moves the pointer out of its
slot and drops it after unlocking, since it may be the last reference. `LaneSharded::Allocate`
runs before any shard lock is taken. `Track` and `Reset` may therefore run under any other lock;
the min-running check tracks under the transaction participant's `mutex_`, and the log resets its
background synchronizer's registration under `state_lock_`.

Shards are freed only with their tracker, and the six trackers are `new`-ed function-local statics
that are never destroyed, so a registration released during shutdown, after static destructors
have started, still finds its shard. A tracker DCHECKs on destruction that it holds no entry; only
tests destroy one. A new tracker follows the same accessor pattern and gets an
`AddWaitStatesToResponse` call in `ActiveSessionHistory`, or its entries are never sampled.

### RPC request ids of shared-memory requests

A PG request that arrives over shared memory gets its ASH `rpc_request_id` from
`NextPgSharedMemoryRpcRequestId()`. Each thread reserves blocks of 1024 ids from one process-wide
counter that starts at 0 (`NextRpcRequestId`, which takes the counter, the thread's block and the
block size). The ids are unique but neither dense nor ordered across threads; nothing relies on
order, and `PgAshTest.UniqueRpcRequestId` checks uniqueness. They are a separate id space from
`InboundCall` instance ids, which are the RPC request ids of requests that arrive as RPCs.

### Legacy switch

`--ash_use_legacy_wait_state_tracker` (hidden, not runtime, default false) makes every tracker use
one hashed shard and no lane shards, and makes the shared-memory RPC request ids one increment of
the shared counter per request (a block size of 1). Trackers read it when first used and the id
allocator reads it once, so it takes effect at process start. It exists for a same-build A/B
comparison of ASH tracking overhead on large hosts, together with `wait_state-benchmark`
(`src/yb/ash/wait_state-benchmark.cc`), which sweeps producer threads over the sharded tracker,
its legacy mode and a copy of the single-mutex tracker, with lanes off and on. Remove the switch
once that comparison has been made.
