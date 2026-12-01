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
and no lock or atomic is written by every tracking thread. Sharding covers all six trackers. A
per-session slot would take even the shard lock off the Perform path, but it covers one tracker and
needs each session's requests handled one at a time, which is not established (deferred processing
can run on other threads); it is the fallback if lane shard locks show contention on large hosts.

### Shards

A shard (`WaitStateTrackerShard`, defined in `wait_state.cc`) is cache-line aligned and holds a
`std::mutex`, a vector of slots (`WaitStateInfoPtr`) and a free list of slot indexes. The lock is a
mutex, not a spinlock: a lane has many more exchange threads than CPUs, so a preempted holder would
leave spinning waiters burning CPU. Tracking pops a free index or appends a slot; untracking clears
the slot and pushes its index. In steady state neither allocates: a shard's vectors grow to the
high-water mark of its concurrent entries and stay there.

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
`LOG(DFATAL)`: fatal in debug builds; in release builds it returns an empty registration and touches
no shard. Where a callback type must be copyable (`TransactionStatusCallback`), the registration is
held in a `shared_ptr`, created only when there is a wait state; the last copy of the callback
untracks the entry if the callback is dropped without being called.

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
entries are idle, so most entries cost one atomic read. It applies no other filter:
`ShouldIgnoreCall` sees only inbound calls (see "Inbound RPCs: the reactor walk"). A `Perform` that
arrives over shared memory is therefore sampled from the Perform tracker whatever its code, while
one that arrives as an RPC (shared memory off, or a request too large for the exchange) is dropped,
when the caller sets `ignore_ash_and_perform_calls` as the PG collector always does, unless its code
is in the `Perform` allowlist.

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

## TServer collection

`PgClientServiceImpl::ActiveSessionHistory` (`pg_client_service.cc`) gathers, in this order: the
TServer messenger's inbound RPCs, the Perform, flush/compaction and raft-log trackers, the CQL
messenger's inbound RPCs, then the xCluster and min-running trackers. Reservoir sampling
(`MaybeIncludeSample`) runs on the handler thread over that sequence, with one reservoir and sample
weight for the TServer samples and one for the CQL samples; each kept wait state counts once.

### Inbound RPCs: the reactor walk

`GetRpcsWaitStates` reads a messenger's inbound calls with
`Messenger::VisitInboundCallsOnAllReactors`. It posts one task to every reactor at once, so a
collection waits about as long as the slowest reactor's queue, not the sum over reactors. The
messenger's reactor-list lock (`PerCpuRwSharedLock`) is held only while posting, and the tasks are
posted with `Reactor::ScheduleReactorTask`, which counts a lane handoff from a laned caller. The
caller is in `DumpRunningRpc_WaitOnReactor` from before posting until the walk returns, so a reactor
that visits the caller's own call sees that code.

On its reactor a task walks `server_conns_` only, through `ConnectionContext::VisitCallsInFlight`
(`ConnectionContextWithCallId` for YB RPC and CQL, `ConnectionContextWithQueue` otherwise), in the
order `DumpRunningRpcs` lists the calls. Client connections hold outbound calls, which ASH does not
sample, so they are not walked. For each call the visitor:

1. skips it if it has no wait state;
2. skips it if `ShouldIgnoreCall` rejects the live state: its code, and with
   `ignore_ash_and_perform_calls` its aux method, which `WaitStateInfo::TestAuxMethod` tests under the
   state's spinlock without copying;
3. builds the `WaitStateInfoPB` (`ToPB`) and skips it if `ShouldIgnoreCall` rejects the protobuf;
4. appends the protobuf to its reactor's samples.

Only kept calls get a protobuf. A call is kept only if it passes both checks, so no kept sample
contradicts the filter as its protobuf records it. The two checks read the code at slightly
different moments, so the kept set differs from filtering a single snapshot only for calls whose
code changes between steps 2 and 3. `ShouldIgnoreCall(ignore, code, method)` is the one filter,
with an overload for each form; the `Perform` allowlist lives there.

The handler then samples the visited reactors' outputs in reactor order, and the local calls, which
`Messenger::VisitLocalCalls` visits on the handler thread with the same filter: the messenger's own
tracker, then each lane's.

### Deadline

The TServer and CQL walks of one `ActiveSessionHistory` call wait until one deadline,
`AshCollectionDeadline(client deadline, now)`: the client deadline minus `min(500 ms, 10% of the
remaining time)`, so that a partial response still reaches the client in time to be used. The PG
collector's deadline is its fetch timeout (see "Fetch timeout"). A call without a client deadline
(`CoarseTimePoint::max()`, from a caller that sets no timeout) waits at most
`ysql_yb_ash_tserver_fetch_timeout_ms`, and one whose deadline has passed does not wait.

A reactor that misses the deadline contributes nothing, and neither does one that is shutting down,
whose task fails to post or is aborted; the other reactors and the local calls are still sampled,
and `samples_considered` counts only what was visited. The handler then logs a warning starting with
`ASH collection: incomplete reactors`, at most once a minute, with the visited, total and
shutting-down reactor counts. It says "before the deadline" only if some reactor missed it, which
sets it apart from a walk that races messenger shutdown.

### Lifetime of a walk

A walk's state (a slot per reactor, a mutex and a condition variable) is owned through a
`shared_ptr` by the caller and by every task. The caller's factory builds each reactor's visitor
before posting; the task owns the visitor, and the visitor shares its output with the caller through
a `shared_ptr`. A task finishing after the deadline therefore writes only into its own output and the
walk state, never into the handler's stack, and the last owner frees them. A slot is marked visited
under the walk mutex after its visitor returns, and the caller reads the result under the same mutex,
so it reads only outputs whose writer is done; it never touches the output of a reactor that was not
visited. No visitor runs, and no task is released, under the walk mutex or the reactor-list lock.

`--TEST_ash_reactor_walk_delay_ms` delays every visit without blocking a reactor: the task re-arms
the visit with `Messenger::ScheduleOnReactor`, which, called on a reactor thread, runs it on that
reactor. The collector's own RPC and all other traffic on the reactor keep flowing meanwhile. At
messenger shutdown the delayed visit gets an abort status and completes its slot empty.

### Local calls

Every local call takes its tracker's `lock_` in `Enqueue` and in `CallProcessed`. `VisitCalls` and
`DumpRunningRpcs` therefore hold it only to copy the weak pointers, into a vector reserved from the
map size read under the lock just before; locking the pointers, filtering and dumping happen after
it is released.

### `DumpRunningRpcs`

`Messenger::DumpRunningRpcs` serves `/rpcz`: it dumps outbound connections, traces and every call as
a protobuf, reactor after reactor, and fails as a whole if one reactor fails. ASH needs none of that
and must not wait on reactors one by one, so it has its own walk, and `/rpcz` output is unaffected by
ASH collection.

## PG collector

The collector is the `yb_ash collector` background worker (`YbAshMain`, `yb_ash.c`). It waits
`yb_ash_sampling_interval_ms`, then, if `yb_enable_ash` is on and `yb_ash_sample_size` is positive,
runs one sampling cycle (`YbAshCollectSamples`), and repeats:

1. **Stamp `sample_time`.** Every sample the cycle stores, PG or TServer, carries it. The PG
   samples are selected right after it, so they match their timestamp.
2. **Select PG samples** (`YbSelectPgAshSamples`, in `procarray.c`, where the proc array is
   visible). Under `ProcArrayLock` shared, each proc that has ASH metadata and is not in an idle wait
   goes to `YbAshMaybeIncludeSample`. It reads the wait event once, drops the proc if the event is
   now idle, copies the metadata under the proc's `yb_ash_metadata_lock`, and reservoir-samples
   into a collector-local array: the first `yb_ash_sample_size` procs are kept, then the n-th
   replaces a random kept one with probability `yb_ash_sample_size / n`. Nothing here does I/O.
3. **Read memory.** For each selected sample, `YbPgGetCurRssPssMemUsage` reads the backend's
   memory usage from `/proc`, with no lock held (see "Memory usage"). A backend that exits after
   step 2 is still stored, with `pss_mem_bytes` -1.
4. **Fetch TServer samples** (`YBCFetchTServerAshSamples`), with no lock held, bounded by the fetch
   timeout below. pggate converts the response into a buffer it owns.
5. **Store.** Under the ASH buffer lock (exclusive): the TServer samples
   (`YBCCopyFetchedTServerAshSamples`), then the PG samples, then the PG samples' weight
   (`max(considered, sample_size) / sample_size`), which `YbAshFillSampleWeight` writes into the last
   `min(considered, sample_size)` slots. That is why the PG samples go last.

No LWLock is held across the RPC, a `/proc` read or an `ereport`. A backend that needs
`ProcArrayLock` exclusively therefore waits at most for step 2, and a view reader (the buffer lock,
shared) at most for step 5; both are in-memory copies. A fetch that fails or times out costs the
cycle its TServer samples only: the PG samples are still stored. A cycle takes at most the fetch
timeout plus its local work.

`yb_active_session_history()`, behind the view, keeps the store's wait on readers short too. Under
the buffer lock it fixes the range to return as absolute sample positions (`total_written` counts
every sample stored; sample n is in slot `n % max_entries` until overwritten). It then copies the
range in batches of 4096 samples (512 KiB; the whole ring if smaller), each under the lock, and
builds each batch's rows into the result tuplestore after releasing it. The store therefore waits
for at most one batch copy, and a reader's memory is one batch plus the tuplestore, which spills to
disk beyond `work_mem`; a full ring, up to 1 GiB on large hosts, is never copied at once. The rows
are built in one call, so no lock is held between calls even when a caller stops early, for example
a target-list call under a `LIMIT`. Before each batch the reader skips positions the collector has
overwritten since the range was fixed: the result stays oldest first without duplicates, may lack
samples overwritten during the read, and does not include samples stored after the range was fixed.
Tests shrink the batch with the developer GUC `yb_test_ash_read_batch_size` and pause after each
batch with `yb_test_ash_read_batch_delay_ms` (both `PGC_SUSET`).

The PG sample array lives in a `YB ASH collector` memory context under `TopMemoryContext`. Its
capacity is `min(yb_ash_sample_size, proc array capacity)`, since a cycle cannot select more procs
than the proc array holds, and it is reallocated between cycles when that value changes. The GUC
allows up to `INT_MAX`, so sizing the array from it alone could exceed `MaxAllocSize` and send the
collector into an error-restart loop. pggate's buffer holds at most the request's sample size per
component and keeps its capacity between cycles. It is not thread-safe; only the collector, which
is single-threaded, uses it.

### Memory usage

`YbPgGetCurRssPssMemUsage` (`mcxt.c`), which also fills the memory columns of `pg_stat_activity`,
sums the `Rss:` and `Pss:` lines of `/proc/<pid>/smaps_rollup`, which holds them over all of the
process's memory regions in one block. If that file cannot be opened (a kernel without it), it sums
them over every region of `/proc/<pid>/smaps`. The rollup's `Pss_Anon:`, `Pss_File:`, ... lines are
not added again: the `Pss:` pattern does not match them. A pid that has exited fails both opens, and
with `yb_enable_memory_tracking` off nothing is read; both report -1. Reading either file takes the
target process's memory-map lock for reading, which is why it happens with no LWLock held. Outside
Linux the resident size comes from `proc_pidinfo` and PSS is unavailable. An ASH sample stores PSS
in `pss_mem_bytes`, or RSS when PSS is -1.

### Fetch timeout

`ysql_yb_ash_tserver_fetch_timeout_ms` (runtime, default 5000) is a `kPg` flag, paired with the
`PGC_SIGHUP` GUC `yb_ash_tserver_fetch_timeout_ms`. The collector passes the GUC's value to every
fetch, and pggate sends the RPC with deadline now plus that value (`PrepareController(deadline)`;
the collector has no statement timeout, so that is the RPC's timeout). On the TServer the client
deadline bounds the reactor walk (see "Deadline"), so a handler whose reactors are late still
answers before the collector gives up.

It is a GUC because a gflag that only pggate reads reaches a running postgres process only through
the `FLAGS_*` environment at postmaster start: a runtime change on the TServer would never reach the
collector. For a `kPg` flag, `PgSupervisor::RegisterPgFlagChangeNotifications` rewrites the
postgres config and sends SIGHUP, and the collector picks the new value up in
`HandleMainLoopInterrupts`, before its next cycle.

A handler the collector has given up on keeps its service-pool thread until it returns. Its walk
ends before the client deadline, so this needs a handler delayed elsewhere (queueing, tracker
enumeration, `--TEST_ash_active_session_history_delay_ms`). With handlers taking H each, about
`H / (timeout + interval)` of them run at once on a node.

### Wait events, counters and warnings

`pg_stat_activity` shows the collector in `YbAshMemoryRead` (IO class) during step 3 and in
`YbAshTServerFetch` (IPC class) during step 4, and in `YbAshMain` between cycles. The fetch does not
go through pggate's `DoSyncRPC`, so it sets no pggate RPC wait event.

The ASH shared struct holds three `pg_atomic_uint64` counters, written only by the collector:
`cycles` (cycles completed), `fetch_failures` (failed fetches, timeouts included) and
`fetch_timeouts`. Two warnings report them, each logged the first time and then at most once a
minute; neither is an error, which would restart the collector:

- `ASH collector: TServer fetch failed: <status>`, with the timeout and the counters, when a fetch
  fails or times out;
- `ASH collector: sampling cycle took <n> ms`, with the duration of each step (snapshot for steps 1
  and 2, then memory, fetch and store) and the counters, when a cycle takes more than three sampling
  intervals.

Both are logged after every lock is released. They reach the TServer's log through the postgres
log.
