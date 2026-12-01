# Tablet server CPU lanes

On hosts with many L3 caches (for example AMD EPYC with one L3 per 8-core CCX), a remote write
crosses many thread handoffs inside one yb-tserver, and a handoff between threads on different L3s
costs several times the CPU of one between threads sharing an L3. Lanes partition the tserver's
threads and tablets by L3 domain so that a tablet's request path stays within one domain. Lanes
are off by default (`--tserver_lanes=1`).

How to enable, observe and roll back lanes is in [Operating lanes](#operating-lanes).

## Definitions

- **Domain:** the CPUs sharing one L3 (or one socket, see below). SMT siblings are always in the
  same domain.
- **Lane:** a set of whole domains plus the threads confined to them and the tablets whose
  pipelines run there. `L` is the number of lanes; `LaneId` is one byte, `L <= 254`, and `0xFF`
  (`kNoLane`) means "no lane".
- **Service set:** threads that belong to no lane. They run on `--tserver_service_lane_cpus` if
  set, otherwise anywhere in the process cpuset.
- **Crossing:** a handoff between threads in different lanes.

Lane masks are always whole domains, never single CPUs: pinning threads 1:1 to CPUs costs far more
than it saves.

## Lanes off is today's behaviour

Lane mode is active only when the effective `L > 1` (`LaneTopology::active()`). With
`--tserver_lanes=1` nothing is discovered or logged and no topology is installed. When discovery
yields one domain, or service CPUs leave none, the result is the same inactive topology. Every
lane-related code path must be a no-op for an inactive topology. The one exception is that every YB
RPC receiver drops a leading lane preamble (see [Inbound binding](#inbound-binding)), a check of a
connection's first bytes that changes nothing for a stream without one. The `/lanes` page exists
with lanes off and reports lane mode as inactive.

Correctness never depends on lanes: with lanes on, a tablet's pipeline runs on its lane's pools on
every host, and everything else (connection choice, reactor binding, session placement) is a
locality hint. A lane value received from elsewhere is reduced modulo the local `L`, never used as
an index.

## Topology discovery

`DiscoverCpuDomains` (`util/cpu_topology.h`) groups the process cpuset into domains. The cpuset is
the starting thread's `sched_getaffinity`, so a cgroup cpuset is respected; once an active
topology is installed, a repeated `InitTserverLaneTopology` takes it from that topology instead,
because the calling thread may be confined by then:

- `--tserver_lane_domain=l3`: CPUs sharing the highest cache level present under
  `/sys/devices/system/cpu/cpu*/cache/index*` (`level`, `shared_cpu_list`). If that level is
  private to each core (every group equals the CPU's `thread_siblings_list`, as on some ARM
  servers without a shared L3), it would yield single-core domains, so it is treated as no cache
  info.
- `socket`, and `l3` without usable cache info: CPUs with the same
  `topology/physical_package_id`.
- No package info: one domain covering the cpuset.

Domains are intersected with the cpuset, empty ones dropped, and ordered by lowest CPU. Where a
socket has one L3 (Intel), both modes agree. A sysfs file that exists but does not parse, or
groups that overlap, are discovery errors; the tserver then logs a WARNING and runs with lanes
off rather than failing to start. CPU ids must be below 1024 (`CpuSet::kMaxCpus`): a higher id in a
sysfs list or the cpuset, or a `sched_getaffinity` that fails because the kernel supports more
CPUs, is a discovery error too, and one in `--tserver_service_lane_cpus` fails flag validation.
Non-Linux builds see one domain.

Tests use `--TEST_cpu_topology_sysfs_root` (a fake sysfs tree) and `--TEST_cpu_topology_cpuset`
(a fake cpuset) to describe hosts larger than the test machine without changing any real
affinity.

## Flags

All are tagged `advanced`. All are startup-only except `enable_rpc_lane_preamble`, a runtime
AutoFlag, and `rpc_lane_preamble_peek_timeout_ms`, a runtime flag, both read per connection.

| Flag | Default | Meaning |
| --- | --- | --- |
| `tserver_lanes` | `1` | `1`: lanes off. `0`: one lane per domain, capped at 254. `N` (2-254): exactly `N` lanes. |
| `tserver_lane_domain` | `l3` | `l3` or `socket`, as above. |
| `tserver_lane_cpu_affinity` | `true` | `false` keeps the lane structure without pinning threads. |
| `tserver_service_lane_cpus` | empty | Cpu-list reserved for the service set and removed from every domain. |
| `tserver_lane_reactors` | `0` | Reactors per lane of the tserver messenger, replacing `--num_reactor_threads`. `0`: see [Messenger lanes](#messenger-lanes). |
| `tserver_lane_connections_per_remote` | `2` | Connections per (remote, lane) for calls with a lane hint (`k` below). |
| `tserver_lane_background` | `lane` | `lane` runs a tablet's RocksDB flushes and compactions in its lane, `service` on the service mask. See [Tablet pipelines](#tablet-pipelines). |
| `log_appender_lane_mode_max_wait_ms` | `1` | In lane mode, how long a tablet's log appender keeps its append thread after its queue empties; `0` releases it at once. Replaces `taskstream_queue_max_wait_ms` for the appender. |
| `mem_tracker_lane_batch_bytes` | `65536` | In lane mode, the delta a lane accumulates per lane-batched memory tracker before applying it to the shared value, in [0, 16 MiB]; `0` disables batching. See [Shared state](#shared-state). |
| `enable_rpc_lane_preamble` | AutoFlag `kLocalVolatile`, `false` -> `true` | Laned tablet servers start lane-keyed connections with a lane preamble. See [Inbound binding](#inbound-binding). |
| `rpc_lane_preamble_peek_timeout_ms` | `500` | How long a laned messenger's acceptor waits for an accepted connection's first bytes to show whether they are a lane preamble. |

Mapping `N` lanes onto `D` domains keeps masks whole and contiguous blocks within a socket:

- `N <= D` (including auto mode with more than 254 domains): lane `i` owns domains
  `[floor(i*D/N), floor((i+1)*D/N))`.
- `N > D`: lane `i` uses domain `floor(i*D/N)`, so several lanes share one domain's mask. This also
  lets the lane structure run on small hosts.

Service CPUs outside the process cpuset are dropped with a WARNING. The rest are removed from
every domain before mapping; domains left empty are dropped, and if none remain the tserver runs
with lanes off and a WARNING. The service mask is the service CPUs if any, else the full process
cpuset.

The resulting topology is logged once at INFO at startup ("Lane topology: ...") with its source,
domains, lane-to-domain map, service mask and whether affinity is on.

## Tablet to lane

`LaneOf(tablet_id)` is `HashUtil::MurmurHash2_64(tablet_id, seed 0) % L` (0 when inactive), and
every tablet-to-lane lookup goes through it. Hosts with the same `L` compute the same lane for a
tablet without coordination, so a leader and its followers replicate within one lane on both
ends. This is a cross-host, cross-version contract: the hash and seed are golden-tested in
`util/lanes-test.cc` and must not change (and `std::hash` must never be used). Hosts with
different `L` disagree, which costs locality only.

A tablet server stores the lane on the peer (`TabletPeer::lane()`) when it creates the peer in
`TSTabletManager::CreateAndRegisterTabletPeer`, the one path for tablets opened at startup, new
tablets, split children and remote-bootstrapped replicas, so a split child gets the lane of its own
id, not its parent's. `TserverTabletLane` gives `LaneOf(tablet_id)` in lane mode and `kNoLane`
otherwise (not `LaneOf`'s 0), so with lanes off every peer selects the unlaned pools and sends no
hints. Masters never set a peer lane.

## Process-global topology

`InitTserverLaneTopology()` runs at the start of `TabletServer::Init`, before
`DbServerBase::Init` builds the messenger and before `TSTabletManager::Init` builds the tablet
pools, and installs the topology with `SetLaneTopology`. It cannot run in the `TabletServer`
constructor because `TSTabletManager` is constructed in its initializer list.

The topology is process-wide and immutable once an active one is set. MiniCluster and
`PgMiniTestBase` run several tservers in one process and restart them, so setting an equal
topology again is a no-op; setting a different one is a DFATAL. Consequently all tservers in a
process share one `L`, and masters in the same process see it too: their threads start on the
service mask like every other `yb::Thread`, and their messengers stay unlaned. Only
`TabletServer::SetupMessengerBuilder` lanes a messenger (`SetupTserverLaneMessenger`); the CQL
server, masters, and the xCluster and other clients that build their own messengers never do.
Tests that need tservers with different `L` use ExternalMiniCluster. Unit tests install their own
topology with the scoped `TEST_SetLaneTopology`.

## Thread confinement

Lane state lives on the thread: `ThisThreadLane()` is the lane a thread runs in, `kNoLane` for
the service set. `ApplyLaneToCurrentThread(lane)` sets it and confines the thread to the lane's
whole-domain mask (the service mask for `kNoLane`); repeating the current lane makes no system
call. Lane values from configuration go through `NormalizeLane` (modulo `L`, `kNoLane` when
inactive) and are never used as raw indexes. With `--tserver_lane_cpu_affinity=false` lanes are
assigned and crossings counted, but no mask changes. A failed `sched_setaffinity` logs a
rate-limited WARNING and the thread runs unpinned. Every affinity change goes through
`SetCurrentThreadCpuAffinity`, whose call counter tests use to show that lanes off makes none.

No thread keeps its creator's mask:

- A new `yb::Thread` applies the service mask before running its body (`Thread::SuperviseThread`),
  since it inherits the mask of whatever thread created it, which may be a lane's.
- `YBThreadPool` creates workers lazily on whichever thread submits, so lanes are a pool option
  (`ThreadPoolOptions::lane`, `ThreadPoolBuilder::set_lane`) that each worker applies itself in
  `Worker::Execute`. The check runs per task and costs no system call unless the lane or the
  topology changed, so workers started before the topology was installed are confined from their
  next task.
- `PriorityThreadPool` workers serve every lane: a task's lane (`SetTaskLane`) is applied before it
  runs, switching the mask only when it differs from the worker's current lane; unlaned tasks go
  back to the service mask. RocksDB `Env` pool threads apply their DB's lane per job the same way.
- A reactor applies its lane at the start of `Reactor::RunThread`. A laned messenger assigns its
  reactors' lanes itself (see below); tests can also give an unlaned messenger reactor lanes with
  `MessengerBuilder::set_reactor_lanes`, one per reactor (empty leaves all unlaned; a size other
  than the reactor count fails `Messenger::Init`).

Service CPUs confine threads started after the topology is installed. A `yb::Thread` created
earlier (in the `TabletServer` constructor or by a process-wide singleton, such as the maintenance
manager) that is not a pool worker keeps the full mask, as do threads not created through
`yb::Thread` and the process's main thread.

## Messenger lanes

`MessengerBuilder::set_lane_topology` with an active topology makes a messenger laned
(`Messenger::laned()`, `num_lanes()`). The topology must be the installed process topology,
because reactor and pool threads take their masks and `ThisThreadLane()` from it; a different one
fails `Messenger::Init` with `InvalidArgument`. The messenger copies it and sizes every per-lane
array by its `L`. Lane values from a controller hint or a thread are reduced modulo `L` before
indexing, and `kNoLane` always selects the unlaned state. Rpc reads no tserver flags: the tserver
passes `tserver_lane_reactors` and `tserver_lane_connections_per_remote` through the builder.

**Reactors.** A laned messenger builds `r` reactors per lane, lane by lane
(`Messenger::ReactorsOfLane`), and ignores the reactor count from `--num_reactor_threads`, logging
one INFO line ("Lane mode: L lanes, N reactors (per lane: ...); the configured reactor count ...
is ignored"). With `tserver_lane_reactors=0`, `r = max(1, CPUs in the lane / 4 / lanes sharing
the lane's domains)`, so forcing more lanes than domains splits a domain's reactors rather than
multiplying them. Lanes whose domains lost service CPUs can get fewer reactors, so groups differ in
size.

**Thread names.** Linux keeps the first 15 characters of a thread name, so lane threads start
with the lane as `L` and three digits: reactors `L007_reactor_<i>` (i within the lane), normal
handler workers `L007_rpc_<n>_worker`, high-priority workers `L007_high_<n>_worker`, and tagged
workers `L007_t<tag>_<n>_worker`. Thread categories keep the messenger name
(`TabletServer_reactor`, `TabletServer_L007`, `TabletServer_L007-high-pri`,
`TabletServer_L007_pool_<tag>`). Unlaned messengers and the unlaned pools keep their names.

**Handler pools.** Each lane has a normal pool, a high-priority pool created on first use, and a
`TaggedThreadPools` instance of its own for QoS tags (tag 0 is the lane's normal pool, held by the
messenger and returned without a lookup). Their workers run in the lane and count handoffs as
`rpc_handler`. Limits and cgroups are those of the unlaned pools: `rpc_workers_limit` (the
builder's `workers_limit`) for normal and tagged pools, `rpc_high_priority_workers_limit` for
high-priority ones, the system-medium, system-high and per-tag cgroups. The unlaned pools stay
and serve `kNoLane`: `Messenger::ThreadPool(priority, lane)` and `TaggedThreadPool(tag, lane)`
give a lane's pool and today's pool for `kNoLane`; the signatures without a lane are `kNoLane`.
Looking up a tagged pool takes only that lane's lock, and the process-wide instance is unchanged.

`ServicePool` asks its provider for the pool of `(call->pool_tag(), call->lane())`, and
`RpcServer` maps that through `Messenger::HandlerThreadPool` to the lane's tagged pool for normal
services and the lane's high-priority pool for high-priority ones. `InboundCall::lane()` is the
receiving reactor's lane for calls read from a connection (no `RequestHeader` field), so an
inbound call is handled in the lane that read it; which reactor reads a connection is in
[Inbound binding](#inbound-binding).

QoS thread count: at most `L x (1 normal + 1 high + T tagged)` handler pools for `T` active tags,
next to the unlaned set, each up to the unlaned limit. Idle workers exit after
`default_idle_timeout_ms`, and an idle tagged pool is reclaimed the next time its lane creates a
tagged pool, so idle lanes cost no handler threads.

**Outbound connections.** A call whose controller has a lane hint (`RpcController::set_lane`)
through a laned messenger goes on a connection keyed by `(remote, lane, idx)` (`ConnectionId` has a
separate lane field) and owned by a reactor of that lane, picked by a hash of the remote and `idx`
over the lane's group. `idx` rotates over `k = tserver_lane_connections_per_remote`, so a tserver
opens up to `L x remotes x k` lane-keyed connections next to the unlaned ones. The rotation counter
is per `Proxy` and per submitting thread's lane, one cache line each plus a spare for unlaned
threads, allocated only in a laned messenger, so threads of many lanes calling into one lane through
one cached `Proxy` share no counter (see [Shared state](#shared-state)). Calls without a hint, and
every call through an unlaned messenger, keep today's ids (`kNoLane`, `idx <
num_connections_to_server`) and reactors. A reactor erases a closed client connection by the key it
was registered under.

**Callbacks.** In thread-pool callback modes a call's callback runs in the normal or high-priority
pool of the controller's issuing lane, and in today's pools when that is `kNoLane` or the messenger
is unlaned. The controller records the issuing lane when a call is sent: a send from a reactor
thread keeps the lane an earlier send recorded, so a retry rescheduled by `RpcRetrier` or
`Messenger::ScheduleOnReactor` on any reactor calls back in the original lane; a first send, or a
send from any other thread, records the sending thread's lane, so a controller reused by another
lane follows it. A caller that knows which lane started its command pins it instead
(`RpcController::set_issuing_lane`), and every later send keeps that lane whichever thread sends;
the embedded client does so, see [Sessions and the embedded
client](#sessions-and-the-embedded-client). `Reset()` keeps the issuing lane and the pin and clears
the hint, which callers set per send. `ScheduleOnReactor` from a lane thread picks a reactor of that
lane.

**Local calls.** A local call is handled by the pool of its lane: the controller's hint, or the
issuing lane without one, so un-hinted local calls stay in the caller's lane as they stay on the
caller's thread today. It runs inline iff `allow_local_calls_in_curr_thread` is set, the calling
thread is in the call's lane (always true in an unlaned messenger), and the calling thread is a
worker of the pool the provider returns (`ServicePool::Process`'s `OwnsThisThread` check), which
a thread of another lane never is; otherwise it is queued to that pool. PG sessions never run a
local call inline: their `YBSession`s clear `allow_local_calls_in_curr_thread`, over TCP and
shared memory alike, so every local call of a PG operation is queued to the call's lane's pool, a
same-lane handoff when the session is in the tablet's lane.

## Inbound binding

Without binding, the acceptor assigns an inbound connection to a reactor by a hash over all
reactors, so the lane that handles its calls is random relative to their tablets, and each inbound
tablet RPC crosses into the tablet's pipeline and back. A laned tablet server therefore tells the
receiver the lane of each connection it keys by lane, and a receiver with lanes on binds the
connection to a reactor of that lane.

**Wire format.** A lane preamble is three plaintext bytes, `"YL"` and the lane
(`rpc/lane_preamble.h`), before any other byte of the connection: before the TLS ClientHello, the
compression header (`"YB"` and an algorithm id) and the YB connection header (`"YB\1"`). No YB RPC
stream starts with `"YL"` otherwise. `TcpStream`, the bottom of every stream stack, queues the
preamble as its first block when a client stream starts, ahead of whatever the upper layers send
once connected or queue before the connect completes. The marker is outside TLS because the
reactor has to be chosen before the handshake, after which every byte is encrypted; a wrong or
spoofed lane costs locality only.

**Who sends.** `Reactor::FindOrStartConnection` asks for a preamble iff the messenger is laned, the
connection is keyed by a lane, and `enable_rpc_lane_preamble` is true when the connection is
created; the lane is the connection's, lane(T) of the calls it carries. Only the laned tablet
server messenger keys connections by lane, for calls with a hint (consensus peers and the clients
built on it, never for the sys catalog tablet, see [Messenger lanes](#messenger-lanes) and
[Sessions and the embedded client](#sessions-and-the-embedded-client)). Masters, unlaned calls,
pggate and clients of other universes (xCluster's remote client, external clients) use unlaned
messengers or send no hint, and never send a preamble.

**Acceptor peek.** The acceptor peeks only for a laned messenger whose inbound protocol accepts a
preamble, which in a server is a tablet server with lanes on. After `accept()` it holds the socket
in its own event loop with a read watcher and a timer, never blocking, peeks (`MSG_PEEK`) at up to
three bytes and decides as soon as they allow:

- `"YL"` and a lane byte `b`: it consumes the three bytes and registers the socket on a reactor of
  lane `b % L`. The lane's bound connections take its reactors in turn.
- A first byte other than `'Y'`, or a second other than `'L'` (TLS starts with `0x16`, the other
  headers with `"YB"`): it registers the socket as without lanes, with nothing consumed.
- `"Y"` or `"YL"` alone: it keeps waiting, peeking again every millisecond, since a read watcher
  would fire continuously on bytes left unread.
- EOF, an error, or no decision within `--rpc_lane_preamble_peek_timeout_ms`: it registers the
  socket as without lanes; the reactor then fails or closes it as it would have.

YB senders speak first and write the preamble with the bytes after it, so only silent or very slow
sockets wait. The acceptor holds at most 4096 sockets; one it cannot hold is registered at once,
without lanes. Shutdown closes the held sockets without registering them. The unbound path, and
every unlaned messenger's acceptor, is the assignment without lanes: a hash of the remote endpoint
and the accept count over all reactors.

**Reactor strip.** The server stream of every messenger whose inbound connection context is YB RPC
(`YBInboundConnectionContext`: tablet servers with or without lanes, masters, and the RPC test
servers) checks its first bytes once, before any upper layer sees them, and drops a preamble the
acceptor did not consume: at a receiver that does not peek, or after the acceptor gave up waiting
(the peek timeout, or the cap on held sockets). It waits while the bytes read are `"Y"` or `"YL"`. A
connection whose preamble is dropped here is not bound. The context factory decides
(`ConnectionContextFactory::AcceptsLanePreamble`), so a new YB RPC server gets the strip, and CQL
and Redis messengers, whose clients never send a preamble, neither strip nor peek.

**What is bound.** A connection is bound only if the sender keyed it by lane and the acceptor
consumed its preamble; its calls are handled in that lane, so with equal lane counts on both servers
a follower handles `UpdateConsensus`, and the follower-side prepare and apply it runs inline, in
lane(T) (see below for different lane counts). Calls on every other inbound connection are handled
in the lane of the reactor that read them: connections from older senders, from unlaned clients
(pggate over TCP, masters, external clients), for unhinted calls, created with the AutoFlag off, or
whose preamble the acceptor did not consume. Binding sets which lane handles a connection's calls on
the receiver, not which lane runs the sender's callbacks.

**Compatibility and rollback.** A receiver that predates the preamble rejects a connection that
starts with one: neither its compression or TLS detection nor its YB header check accepts it.
Sending is therefore gated by the AutoFlag `enable_rpc_lane_preamble` (`kLocalVolatile`, like
`enable_rpc_pool_tags`), promoted once every process in the universe runs a version that accepts the
preamble and demoted on rollback. Every receiver of this version accepts it whatever its own flags,
so a promoted universe can mix tablet servers with lanes on and off. The flag is read when a
connection is created: after demotion new connections carry no preamble and existing ones keep
working, and after promotion existing connections stay unbound for their lifetime; nothing recycles
them, and idle ones close by keepalive.

**Different lane counts.** The receiver reduces the lane byte modulo its own `L`. With equal `L` on
both ends that is lane(T) on the receiver too; with different `L` it is not, and binding only
spreads connections over the receiver's lanes, which costs locality, not correctness.

**Metrics.** `rpc_lane_preamble_bound`, `rpc_lane_preamble_absent` (other first bytes, EOF, an
error, or a preamble the acceptor could not read in full) and `rpc_lane_preamble_peek_timeouts` (no
decision within the timeout, or not held because of the cap) count each socket a laned messenger's
acceptor accepts once; `rpc_lane_preamble_stripped_late` counts preambles dropped by a reactor. A
laned messenger instantiates all four; another instantiates `rpc_lane_preamble_stripped_late` when
it first drops a preamble, so the metric output of a server that never receives one is unchanged.

**Tests.** Plain, compressed, TLS and TLS with compression streams are tested in `rpc_lanes-test`:
binding, the first bytes on the wire, the path without a preamble, a late preamble, and the
rejection by a receiver that ignores preambles.

**Alternatives not taken.** A per-call lane field in `RequestHeader` would let the handler pick a
lane but not the reactor, so it only moves the crossing from the reactor to the handler. SNI covers
TLS only and needs ClientHello parsing. Moving a connection to another reactor after its first
call is not possible without a large change: a connection's reactor is fixed for its life, and a
live TLS session would have to move. A port per lane adds registration, firewall and monitoring
changes.

## Tablet pipelines

**Pools.** The `TSTabletManager` constructor builds one unlaned set of pipeline pools (`prepare`,
`append`, `consensus`, `raft_notifications`, `log-sync`, `log-alloc`) as without lanes; it runs in
the `TabletServer` constructor, before the topology is installed. In lane mode
`TSTabletManager::Init` builds one more set per lane, before the cgroup setup, with the same limits
(unlimited, since their tasks block on IO; min 1), the lane, and the `tablet_pipeline` crossing
category. The persistent worker is kept in lane pools too: a pool with no live worker whose first
worker fails to start (thread exhaustion) terminates the process, while one with a persistent worker
queues the task, so an idle lane holds five idle pipeline threads (`raft_notifications` has none).
They wait on the service mask until their first task. Lane pools are named `<pool>_L007` (the
`/threadz` category) and their workers `L007_prepare_<n>_worker`, `L007_append_...`,
`L007_raft_...`, `L007_notif_...`, `L007_logsync_...` and `L007_logalloc_...`.
`TSTabletManager::pipeline_pools(lane)` selects a set (`lane % L`; the unlaned set for `kNoLane` or
with lanes off), and `ForEachPipelinePools` visits the unlaned set and every lane's, so the
`@system-high` cgroup assignment (consensus system mode) and shutdown cover all of them. In per-DB
cgroup mode per-task cgroups are set on each tablet's tokens, which come from its lane's pools.

`OpenTablet` gives a tablet its lane's append, allocation and log-sync pools for the log, its Raft,
notification and prepare pools for consensus and the preparer, its Raft pool for intent cleanup, and
`Messenger::TaggedThreadPool(PoolTagForTablet(tablet), lane)` for the service strand. On the leader,
op apply runs on the Raft notification strand, so it follows the tablet without a pool of its own. A
follower prepares and applies follower-side operations inline in its `UpdateConsensus` handler, so
that work runs in the handler's lane: lane(T) when the leader's connection is bound by its lane
preamble and both servers have the same lane count, the lane of whichever reactor read the call
otherwise (see [Inbound binding](#inbound-binding)). The other tablet-manager pools (`apply` for
split and clone, `snapshot-cleanup`, `tablet-bootstrap`, `flush-retryable-requests`,
`read-parallel`, `admin-compaction`, `full-compaction`, `wait-queue`, vector index pools) stay in
the service set. With lanes on the unlaned pipeline set serves only work that belongs to no tablet,
such as `StepDownLocalLeaders` on the Raft pool; it runs on the service mask, and its pools hold
only their one idle persistent worker each.

**Log appender park.** A tablet's log appender drains its `TaskStream` on an append worker and,
once the queue is empty, keeps that worker waiting for more entries for up to
`taskstream_queue_max_wait_ms` (1000 ms). Every tablet written to within that time thus holds an
append thread, which a lane hosting many tablets cannot afford, so in lane mode the appender waits
`log_appender_lane_mode_max_wait_ms` (1 ms) instead; 0 releases the worker as soon as the queue is
empty. Released workers stay idle in the pool until `default_idle_timeout_ms`. Masters in a process
with an active topology (tests) also use it.

**Background jobs.** Flushes and compactions keep their shared pools so that priority ordering
across tablets is kept: compactions, and flushes with `use_priority_thread_pool_for_flushes`, run on
the global `PriorityThreadPool`, other flushes on the RocksDB `Env` high-priority pool. A tablet
passes its lane to every open of its regular and intents DBs, including re-opens
(`rocksdb::DBOptions::task_lane`, from `TabletInitData::rocksdb_task_lane`), so jobs scheduled while
a DB opens already have it: priority pool tasks carry it and `Env` pool threads apply it per job, so
a job runs in its tablet's lane and an unlaned one on the service mask, with an affinity call only
when consecutive jobs differ. `TSTabletManager` sets the field to the tablet's lane, or to `kNoLane`
with `--tserver_lane_background=service`; `tablet` reads no tserver flag, and masters leave it
`kNoLane`. `lane` is the default; `service` is for workloads whose compaction volume would crowd a
lane's CPUs.

**Consensus hints.** A replica's `RpcPeerProxyFactory` takes the peer's lane
(`ConsensusOptions::lane`) when the server's messenger is laned, and `RpcPeerProxy` sets it as the
controller's hint on every `UpdateConsensus`, `RequestConsensusVote`, `RunLeaderElection`,
`LeaderElectionLost` and `StartRemoteBootstrap` call, since `RpcController::Reset()` clears it. Raft
calls thus go on `(follower, lane(T))` connections owned by lane(T)'s reactors on the sender. A
callback runs in the pool of the lane that sent the call. A leader sends `UpdateConsensus` and
remote bootstrap requests only from lane(T)'s threads (its Raft pool token, and the callback that
sends the next request), so those callbacks run in lane(T). `RequestConsensusVote` and
`RunLeaderElection` are sent from the thread that starts the election (the Raft pool token after a
failure detection, or the handler of a requested election or step-down), and `LeaderElectionLost`
from the election's completion (`DoElectionCallback`, on the Raft pool token); each calls back in
the lane of the thread that sent it. Masters replicate their sys catalog with the same code but
never send a hint: their peers have no lane and their messengers are unlaned. Multi-tablet
heartbeats (`enable_multi_raft_heartbeat_batcher`, default off) span tablets of many lanes, so they
carry no hint and use unlaned connections; this costs locality only.

## Sessions and the embedded client

**Session lane.** `PgClientServiceImpl` gives each PG session a lane in the `Heartbeat` call that
creates it: `session_id % L` of the server messenger, which is round-robin since session ids are
sequential, or `kNoLane` when the messenger is unlaned (lanes off, and the PgClientService of a
master). For a shared-memory session the lane says where its operations run: their exchange, client
work and completions (see below for the exceptions). A TCP session's calls run in the lane that
handled them, so its lane governs only its deferred processing and its count. Backends float. The
service counts live sessions per lane (`PgClientServiceImpl::SessionsPerLane`) when a session is
registered and when it expires, never per operation.

**Exchange pools.** A shared-memory session's exchange is a long-running task, one worker per
session, that polls the session's shared memory and processes each request on that worker. An
unlaned messenger has one pool, `shmem_exchange`, as without lanes: at least one worker, no limit
and no queue, idle timeout `shmem_exchange_idle_timeout_ms`. A laned messenger has one pool per
lane, all created on the first shared-memory session: `shmem_exchange_L007` with workers
`L007_shmem_<n>_worker`, the same limits, timeout and persistent worker. The persistent worker keeps
a lane whose sessions have all ended from needing a new thread for its next session: a pool with no
live worker whose first worker fails to start (thread exhaustion) terminates the process, while with
one a failed start makes the session fall back to RPCs, as with lanes off. It costs one idle thread
per lane. A session's exchange runs in its lane's pool. Starting it is one handoff from the
`Heartbeat` handler, a crossing counted as `other` when that handler is in another lane.

**TCP calls.** PgClientService calls that arrive over TCP (`Perform` without shared memory,
`Heartbeat`, `OpenTable`, ...) carry no lane: they are handled in the lane of the reactor that read
them, like any inbound call, and the client work they start, with its completions, runs there.

**Follow-up work.** A session's deferred processing of pending requests, which runs when its lock is
released on another thread and so can run per operation, goes to the normal handler pool of the
session's lane (`Messenger::ThreadPool(kNormal, lane)`). The drain of an expired session and the
table cache's loads stay on the unlaned pool. A `Perform` that has to wait for a table-cache load (a
table the backend uses before the service has loaded it, such as after DDL invalidates the cache)
continues on that unlaned pool, so that operation's tablet RPCs are issued, and call back, in the
service set. This happens once per table load, not per operation; a backend usually loads the table
through `OpenTable` first, in which case its operations find it cached.

**Hints.** Two clients of a tablet server are built on the server messenger: the embedded `YBClient`
(the server client) and the metrics snapshotter's (`--tserver_enable_metrics_snapshotter`, which
writes the metrics table). The auto-flags manager also builds short-lived clients on it, but they
only call the master. When that messenger is laned, `TabletInvoker::Execute` sets
`LaneOf(tablet_id)` (with the messenger's `L`) as the hint right before every send, since
`RpcController::Reset()` before a retry clears it, and recomputes it when the invoker's tablet
changes. It sets none for the master's sys catalog tablet: YSQL catalog reads are tablet RPCs to the
master, and lane hints are for tablet servers of this universe. Masters build their clients on
unlaned messengers and never hint, and so do clients of other universes, which build their own
messengers: xCluster's `XClusterRemoteClientHolder` (`xcluster-remote`) and external clients. The
hint covers every RPC the server client sends through `TabletInvoker`, all to tablets of this
universe: PG sessions' reads and writes, `WaitForAsyncWriteRpc`, transaction status and participant
RPCs (`TransactionRpc`), CDC `GetChanges` calls the CDC service proxies to a tablet leader, and the
xCluster consumer's writes and schema-version lookups on its local tablets (`XClusterWriteRpc`,
`GetCompatibleSchemaVersionRpc`); the consumer's `GetChanges` to the source universe goes through
the remote client. The metrics snapshotter's writes are hinted the same way. Calls that bypass
`TabletInvoker` carry no hint: master RPCs (lookups, DDL) by design, and calls through a
`RemoteTabletServer`'s proxy, such as the PgClientService fan-out to every tablet server (tablet and
transaction status, lock status, cancellation, `yb_servers_metrics`, remote exec, snapshot import),
which is not per-operation. Un-hinted calls keep the unlaned connections and all reactors, so from a
lane thread they reach another lane's reactor `(L-1)/L` of the time and call back across. They are
not routed to a reactor of the caller's lane: that needs connections keyed by the caller's lane,
up to `L` times as many to every master, for calls that are made when a connection starts, at a
tablet's first use and for DDL, not per operation.

**Issuing lane.** A command's callbacks run in the lane of the thread that started it.
`TabletInvoker` takes that lane from the thread that constructs it, or from its owner: a `Batcher`
records the lane of the thread that flushes it and passes it to its RPCs. The invoker pins the lane
on the controller for every send (`RpcController::set_issuing_lane`), because a send can run on
another lane's thread: tablet lookups for many callers share one master RPC, whose completion runs
every waiter's continuation on the thread that completed it, and a `Batcher` creates and sends its
RPCs on the thread that completes its last lookup or makes its transaction ready. An owner that
constructs its invoker on another thread than the one that started its command calls back in that
thread's lane instead. For example, a `YBTransaction` whose status tablet is not cached builds its
first heartbeat on the thread that completes the lookup, which is another lane's when the lookup
was started by a caller in that lane; the batchers waiting for the transaction keep their own lanes.
Later heartbeats are sent from the messenger's scheduler, an unlaned thread, and call back in the
unlaned pools.

**Callbacks.** The server client has no callback pool (no `set_callback_threadpool_size`, and
`TEST_yb_client_num_callback_threads` defaults to 0), so `Batcher::RunCallback` runs the flush
callback inline on the RPC callback thread, a worker of the issuing lane's pool: a shared-memory
session's completions, including the response it writes for its backend, run in its lane, and a TCP
call's in the lane that handled it. A configured callback pool would move them onto that unlaned
pool, in the service set.

**Crossings.** A session's tablet RPC crosses twice on the client side when the session is in
another lane than the tablet, and not at all in the tablet's lane; starting a session's exchange
crosses once (`other`) when the `Heartbeat` handler is in another lane than the session. Every
handoff of a write is listed in [Crossing accounting](#crossing-accounting). Which per-operation
state on this path is sharded by lane (the `exchange_response_size` metric, the client's `Rpcs`
registries) and which is still shared (the request id allocator, the meta cache lock, the session
registry lock) is listed in [Shared state](#shared-state).

## Service set and the postmaster

The service mask is `--tserver_service_lane_cpus` if set, otherwise the full process cpuset. The
postmaster and its backends must float over every CPU even when service CPUs are set, but Linux
`Subprocess::Start` uses `posix_spawn`, which has no affinity attribute or pre-exec hook, and the
child inherits the spawning thread's mask. `PgWrapper::Start` therefore spawns inside
`ScopedThreadAffinity(full_process_cpuset())`, which restores the thread's mask afterwards. The
first start and supervisor restarts (`ProcessSupervisor::StartProcessUnlocked`) both go through it.
The spawning threads are service-set threads: the supervisor's own `yb::Thread` runs restarts, and
also the first start when it waits for the YSQL lease. initdb and odyssey keep the spawning thread's
mask, the service set. `ScopedThreadAffinity` is a no-op with lanes off, with affinity disabled, or
with an empty mask.

## Relation to QoS cgroups

Lanes and QoS are independent. QoS moves threads between cgroup-v2 cpu-controller groups without
a cpuset (`util/cgroups.cc`); lanes set per-thread masks with `sched_setaffinity`. QoS tagged
handler pools are per (lane, tag), see [Messenger lanes](#messenger-lanes). A pool's
`cgroup` and `lane` options are applied side by side in `Worker::Execute`, and per-task cgroups
are unchanged. Lane pipeline pools get the cgroups of the unlaned pipeline pools, see
[Tablet pipelines](#tablet-pipelines). A cpuset imposed on the process from outside is honoured
through discovery.

## Crossing accounting

A handoff records the submitting thread's lane in one byte when it is queued and compares it with
the executing thread's lane when it runs. If both are laned and differ it counts a crossing for
the executor's category; if only the executor is laned it counts an entry from unlaned, except
for handoffs into reactors (see below). Categories are reactor, rpc handler, tablet pipeline,
callback and other, set per pool with `ThreadPoolOptions::crossing_category` (default other); an
item can override its pool's category (`LaneHandoff::SetCategory`), as RPC callbacks do, since
they share the handler pools. Counted handoffs:

| Primitive | Counted when | Category |
| --- | --- | --- |
| `YBThreadPool` task (also `ThreadSubPool`, CONCURRENT tokens) | the worker starts it | the pool's |
| `Strand` item (SERIAL tokens, the raft-notifications strand) | the drain loop runs it | the strand's pool's |
| `TaskStream` item, including items taken by a running stream | it is processed | the stream's pool's |
| Leader-side operation queued on a tablet's preparer (`PreparerImpl::Submit`) | the drain loop takes it | the prepare pool's |
| Reactor task (`Reactor::ScheduleReactorTask`) | it is scheduled | reactor |
| Outbound call (`Reactor::QueueOutboundCall`), response or other outbound data from another thread (`Connection::QueueOutboundData`), Redis reply (`ConnectionContextWithQueue::QueueResponse`) | it is queued | reactor |
| Inbound or local call queued to a lane's handler pool (`ServicePool::Process`) | a handler starts it | rpc handler |
| RPC callback queued to the issuing lane's pool (`OutboundCall::InvokeCallback`) | the callback starts | callback |

Many primitives queue items privately and wake their executor once per batch. Their items are
counted, and the wrapper task that only drains them is not, so each handoff counts once whether or
not the executor was already running: `Strand`'s pool task and the task that starts a `TaskStream`
draining are submitted uncounted (`ThreadPoolToken::SubmitDrainFunc`), and reactor queues count each
item with `Reactor::CountLaneHandoff` and schedule the drain with `ScheduleDrainTask`. The
end-of-group call with no item is not counted. A reactor's lane is fixed, so its handoffs are
counted on the submitting side, and only by laned submitters: an unlaned thread's only counter slot
is the spare one all unlaned threads share, and every call it hands to a laned reactor would write
it. No per-operation path hands work from an unlaned thread to a laned reactor: PG sessions, their
follow-up work and the embedded client's completions run in lanes, and what remains (heartbeats,
`rpc::Scheduler` timers, background tasks) is periodic, and the acceptor hands a reactor one task
per accepted connection. A handoff from an unlaned thread to a laned pool is counted in the
executor's slot, as an entry from unlaned.

**Write path.** Every handoff of a YSQL single-row write over a shared-memory session in lane `s` on
tablet server A, for a tablet `T` led by tablet server B (A itself for a local leader), with B's
followers. The list comes from the counted primitives above, the session paths of [Sessions and the
embedded client](#sessions-and-the-embedded-client) and the clients built on the server messenger.
"Bound to lane(T)" means the connection from A to B, or from B to a follower, is bound by its lane
preamble and both servers have the same lane count, so the preamble's lane is lane(T) on the
receiver too (see [Inbound binding](#inbound-binding)).

| Handoff | Primitive | Category | Crosses when | Why acceptable |
| --- | --- | --- | --- | --- |
| A: backend request into the session's exchange worker | shared memory | not counted | backends float | pinning backends measured slower |
| A: exchange worker to lane(T)'s reactor (remote leader) | outbound call | reactor | `s != lane(T)` | the client side's first crossing |
| A: exchange worker to lane(T)'s handler pool (local leader) | local call | rpc handler | `s != lane(T)` | the client side's first crossing |
| B: reactor to the write handler | inbound call | rpc handler | never: the pool is the reactor's lane | |
| B: write handler to the tablet's preparer | preparer queue | tablet pipeline | not bound to lane(T) | |
| B: preparer to log append, log sync and the Raft pool | task stream, pool tasks | tablet pipeline | never: all are lane(T)'s pools | |
| B: Raft pool to the follower's connection | outbound call | reactor | never: hinted lane(T), owned by a lane(T) reactor | |
| Follower: reactor to the `UpdateConsensus` handler | inbound call | rpc handler | never: the pool is the reactor's lane | |
| Follower: handler to log append (prepare and apply run inline) | task stream, pool tasks | tablet pipeline | not bound to lane(T) | |
| Follower: `UpdateConsensus` response to the connection's reactor | outbound data | reactor | never: the handler is in the reactor's lane | |
| B: follower response to the Raft callback | RPC callback | callback | never: issued from lane(T) | |
| B: commit to the notification strand, apply | strand | tablet pipeline | never | |
| B: write response to the connection's reactor (remote leader) | outbound data | reactor | not bound to lane(T) | |
| A: response, from lane(T)'s reactor or the local handler, to `s`'s callback pool | RPC callback | callback | `s != lane(T)` | the client side's second crossing |
| A: response through shared memory to the backend | shared memory | not counted | backends float | |

So with connections bound to lane(T) a write crosses twice on the client side when its session is in
another lane than its tablet and not at all otherwise, `2(L-1)/L` on average with uniform tablets,
plus the backend's two uncounted hops, and nothing on the leader's and the followers' receive
paths. `PgLanesClusterTest.WriteCrossingBudget` and its TLS variant assert the bound on each tablet
server of an RF3 cluster: about 0 on the receive paths and at most 2 per write on the client side.
Exceptions:

- A TCP session's calls are handled in the lane of the reactor that read them (pggate's connection
  is not bound), which plays the part of `s`.
- On a connection not bound to lane(T), the call is handled in the reading reactor's lane. That is
  a connection that is not bound (sender with lanes off, AutoFlag off or an older version, a
  preamble the acceptor did not consume, unlaned clients such as external YCQL clients and
  xCluster), or one bound to the preamble's lane modulo a different lane count: the leader's write
  handler crosses into the pipeline at the preparer and the response crosses back to the reactor,
  and a follower's `UpdateConsensus` handler crosses into the pipeline for the log append and the
  other tasks it submits.
- A `Perform` that waits for a table-cache load continues on the unlaned pool, so that operation's
  tablet RPCs are issued, and call back, in the service set: once per table load.
- A transaction's first heartbeat can call back in another lane than its session's once, see
  [Sessions and the embedded client](#sessions-and-the-embedded-client); later heartbeats run in
  the service set. Distributed transactions add status and participant RPCs, hinted like writes.
- Un-hinted calls (master RPCs for tablet lookups and DDL, admin fan-outs) cross into another lane's
  reactor `(L-1)/L` of the time and back. They are made at connection setup and a tablet's first
  use, not per operation.
- Starting a session's exchange crosses once (`other`) when the `Heartbeat` handler is in another
  lane, and a session's deferred processing of pending requests once (`rpc handler`) when it is
  triggered from another lane.

Not counted: work handed to a reactor by an unlaned thread (see above), `PriorityThreadPool` tasks
and `Env` pool jobs (flush and compaction), `rpc::Scheduler` and other io-service
timers, `CompletedCallQueue`, futures, promises and `Synchronizer` wakeups, raw
`std::condition_variable` or `BlockingQueue` handoffs outside `TaskStream`, lock wait queues, and
a PG backend's requests and responses through its session's shared memory.
Wakeups that coalesce signals rather than carry items count one handoff per task, not per signal:
Raft peer request signals (`Peer::SignalRequest`), the log's background sync task, and a PG
session's deferred processing of pending requests. Crossings through these do not show, or show once
per batch, in the metrics.

Counters are sharded per lane, one cache line per lane plus one for unlaned threads, each written
only by threads of its lane (the executing thread, or the submitter for reactors), and summed on
read (`LaneShardedCounters` in `util/lanes.h`). With lanes on the tserver exposes them as counters
`lane_crossings_reactor`, `lane_crossings_rpc_handler`, `lane_crossings_tablet_pipeline`,
`lane_crossings_callback`, `lane_crossings_other` and `lane_entries_from_unlaned`; with lanes off
they are not registered and nothing is counted. `lane_entries_from_unlaned` covers laned pools,
strands and task streams only, not work unlaned threads hand to reactors. The values are
process-wide, so tservers sharing a process report the same totals. `LaneCrossingCountOfLane` and
`LaneEntriesFromUnlanedCountOfLane` read a single lane's slot, for the `/lanes` page (see [Operating
lanes](#operating-lanes)).

## Shared state

An atomic or lock that threads of every lane write per operation moves a cache line between L3s on
each write. With lanes on, the state the write path updates per operation is sharded by lane or
batched, as below; the rest is listed with the reason, as the starting point for profiling on
multi-L3 hardware. A new cross-lane write on the write path is a bug: shard it, or list it here with
the reason. With lanes off none of this allocates anything: each sharded object checks one
pointer, lane count or batch size and takes its unsharded path. The ASH wait-state trackers are the
exception: their hashed shards also serve lanes off, so they exist from when the tracker is built.

**Mechanism.** `LaneSharded<T>` (`util/lanes.h`) holds one cache-line-aligned slot per lane plus a
spare, sized by the lane count when its owner allocates it, which the owner does only in lane mode,
possibly while the object is in use (the root memory tracker exists before the topology is
installed). `LaneLocal()` gives a thread of lane `l < L` slot `l` and every other thread nothing, so
state updated per operation keeps its unsharded path for unlaned threads (masters, the service set)
rather than sharing the spare slot among all of them. The exception is `PreAggregatedValue`, a
table's value of a metric pre-aggregated for Prometheus: once its cells exist, unlaned threads add
to the spare slot, so its shared word, which is unpadded because there is one per metric per table,
stays off the per-operation path. A lane value never indexes past the array:
`kNoLane` and a thread lane left over from an earlier topology select the spare slot or nothing.
Where a count is raised and lowered on different threads, either the slot is chosen by the object
that owns the count and stored with it (service queue counts by the call's lane), or slots hold
signed deltas that are only ever summed (memory trackers, gauges).

**Memory trackers.** A tracker is lane-batched (`MemTracker::EnableLaneBatching`) when threads of
several lanes update it per operation. A lane thread adds its `Consume`, `Release` and `TryConsume`
deltas to its lane's slot of each batched tracker on its path and applies the slot to the shared
value, and to the tracker's metric, only when the slot's absolute value exceeds
`--mem_tracker_lane_batch_bytes`; a delta larger than that goes to the shared value directly. The
tablet server enables it in lane mode (`EnableTserverLaneMemTrackerBatching`, right after it
installs the topology) for:

- the root and the server tracker, which every tracker below adds to;
- every child of the server tracker, existing or created later: the RPC `Read Buffer` and `Call`
  trackers, `Tablets_overhead` (parent of all `tablet-<id>` trackers), the global log cache tracker
  (parent of all per-tablet log caches), `BlockBasedTable`, `Log Reader Memory`, `PgResponseCache`,
  `Allocated Big Shared Memory` and the others the server creates;
- the `Read Buffer` and `Call` subtrees, existing or created later: each messenger's tracker below
  them and the `Allocated`, `Used`, `Mandatory`, `Reading`, `Sending` and `Queueing` trackers below
  those, which every lane's reactors and handlers update per call;
- `Tablets_overhead`'s `Transactions` tracker, parent of every tablet's participant tracker, batched
  because its parent is.

Per-tablet trackers (`tablet-<id>`, its RocksDB, operation tracker, participant and log cache
trackers) are not batched: only their tablet's lane updates them, apart from follower-side
operations whose `UpdateConsensus` arrives on a connection not bound to the tablet's lane (see
[Inbound binding](#inbound-binding)). Masters never enable batching.

`consumption()`, `peak_consumption()`, the `mem_tracker_*` metrics, `/mem-trackers` and every limit
check use the shared value, which differs from the tracked total by at most L x batch per tracker
(1.5 MiB at L = 24, about 16 MiB at L = 254, with the default batch) and can be below zero by as
much when one lane releases memory another lane's slot still holds. Limits stay process-wide; no
lane has a limit of its own. `TryConsume` on a batched limited tracker admits into the lane's slot
only while the shared value plus that slot plus the bytes stays within the limit and the slot within
the batch; otherwise it applies the slot and checks the shared value exactly, so the tracked total
exceeds the limit by at most L x batch plus the bytes of calls racing with one check. The soft and
hard limits (`AnySoftLimitExceeded` per write, `ShouldThrottleRpc` per call, the maintenance manager
and the tablet memory manager) read the shared values; the limits they compare with are hundreds of
megabytes or more, so the bound is small next to them. The memory released since the last tcmalloc
GC is batched the same way once the root is, so a GC runs no later than
`mem_tracker_tcmalloc_gc_release_bytes` + L x batch. The root tracker is tcmalloc-backed: each
update from tcmalloc overwrites its shared value and drops its unflushed slots, since tcmalloc's
figure already includes the memory they stand for; between updates the root follows its batched
deltas as other trackers do, and the forced update when it drifts by more than
`mem_tracker_external_consumption_accuracy_percentage` reacts up to L x batch late. A destroyed
tracker applies its slots before releasing its consumption to its parent. When lane mode is turned
off, which only tests do, slots keep their content until `FlushLaneBatches()`.

**Service queues.** A `ServicePool` of a laned messenger keeps its queued-call count and its timeout
pre-check queue per lane, plus a spare for calls without a lane, chosen by the call's lane and
stored on the call (`InboundCall::queued_lane_`), so `CallQueued` on the queuing thread and
`CallDequeued` on the handler thread use one slot. A local call queued from another lane writes the
slot of its own lane, along with the handoff into that lane's pool that it makes anyway. With
`limit` the service's queue length and `share = ceil(limit / L)`, a call is admitted without a
shared write while its lane slot is below `share` and no slot is above its share. Otherwise, which
happens only near overload, the slots are summed (a read-only walk) and the call admitted while the
sum, itself included, stays within `limit`. The spare slot's share is 0: a call without a lane (a
local call from an unlaned thread without a hint) always takes the sum, and while the spare holds a
call so does every lane. A hot lane can therefore fill the whole queue while the others are idle,
an idle lane cannot add to a full queue, and the queue never holds more than
`max(limit, L x share) <= limit + L - 1` calls, since calls are admitted without the sum only while
every lane slot is at most its share and the spare is empty. A shared count of slots above their
share is written only when a slot crosses its share: for a lane near overload, for the spare on
each call without a lane that finds it empty. The overflow log line reports the queue's total,
and `rpcs_queue_overflow` counts every refused call. `InboundCall::GetRpcQueuePosition` is the
call's lane slot count (only CQL reads it, and its messenger is unlaned). `CheckTimeout` and
shutdown drain all queues through one helper; the time of the next scheduled check stays shared,
since it is written only when a call's deadline is earlier than the scheduled check, about once per
check. Unlaned messengers, including CQL with its per-call queue limit, keep one count and one
queue.

**RPC calls.** A laned messenger takes the per-call operation counter of `Messenger::Handle` from
the calling thread's lane (`RpcServicesCounter`), and tracks local calls in their lane's
`LocalYBInboundCallTracker`; unlaned threads and calls keep the messenger's own. Shutdown disables
and drains every counter before shutting services down, and `DumpRunningRpcs` and `VisitLocalCalls`
(ASH collection) list the local calls of every tracker.

**Client RPC registries.** `rpc::LaneShardedRpcs` gives the client (`YBClient::Data::rpcs_`: master
RPCs and meta cache lookups) and the transaction manager (heartbeat, commit and abort RPCs) one
`Rpcs` registry per lane plus one for unlaned threads. A caller registers in its lane's registry and
keeps that registry for the handle, whichever thread later unregisters or aborts it: a
`ClientMasterRpcBase` picks it when constructed, a `YBTransaction` for all its RPCs when it is
created, and the leader master determination uses the unlaned one. Shutdown and abort walk every
registry. Tablet-side registries (a tablet's transaction participant and coordinator) belong to one
tablet and stay as they are; the single-shard write path registers in none.

**ASH wait-state trackers.** Each `ash::WaitStateTracker` has a shard per lane, allocated by its
first lane-mode `Track`, plus fixed hashed shards for unlaned threads, lanes beyond that count and
lanes off. The shared-memory Perform tracker, written twice per request by the session's exchange
worker, thus takes only its lane's shard lock. An entry is untracked by whichever thread releases
its registration; for the min-running check's status callback and for log shutdown that can be
another lane's thread, which is rare and correct under the shard lock. The ASH RPC request ids of
shared-memory requests, a separate id space from inbound call instance ids, come from per-thread
blocks of 1024, so their shared counter is written once per block. See
[Wait-state trackers](ysql-ash-collection.md#wait-state-trackers).

**Metrics.** Server-level metrics updated per operation on the write path get per-lane cells
(`EnableLaneCells`) in lane mode; a thread with a lane writes its lane's cell and readers combine
cells and the shared value, so names, types, JSON and Prometheus output are what one unsharded
metric with the same values gives (histogram bucket counts add, minima and maxima combine). Only
server-level metrics take cells; they are never pre-aggregated for Prometheus. Masters in a process
with an active topology (tests) get cells for their per-method histograms and session metrics too;
their threads have no lane and write the shared values. Instances:

| Metric | Type | Written by | Cells |
| --- | --- | --- | --- |
| `handler_latency_<service>_<method>` | Histogram | handler, per call | one HdrHistogram per lane that calls the method, created on first use |
| `handler_latency_outbound_transfer` | Histogram | reactor, per transfer | as above |
| `rpc_incoming_queue_time` | EventStats | handler, per call | per lane |
| `handler_latency_outbound_call_{queue_time,send_time,time_to_response}` | EventStats | caller and reactor, per call | per lane |
| `pg_client_exchange_response_size` | EventStats | session, per exchange | per lane |
| `rpcs_in_queue_<service>` | gauge | queuing and handler threads | per lane, signed deltas |
| `rpc_inbound_calls_alive`, `rpc_outbound_calls_alive`, `rpc_busy_reactors` | gauge | reactor, handler, caller | per lane, signed deltas |

**Memory.** Per sharded object: a batched tracker (L + 1) x 64 bytes; a laned `ServicePool` (L + 1)
x 64 bytes; a gauge (L + 1) x 64 bytes; event stats (L + 1) x 128 bytes; a histogram 8 x L bytes for
its cell pointers, plus one HdrHistogram per lane that records (about 20 KiB for the 60 s, two-digit
handler latency histograms); a laned messenger one operation counter and local call tracker per
lane; `LaneShardedRpcs` (L + 2) registries; a `Proxy` (L + 1) x 64 bytes. At L = 24 the per-object
sizes are 1.6 KiB (3.2 KiB for event stats, 192 bytes of histogram pointers); at L = 254, 16 KiB (32
KiB, 2 KiB). Batched trackers and laned pools number a few dozen per server. Histogram pointers
exist for every RPC method of every service, but cells only for the methods lanes call: the
per-operation ones (`Write`, `Read`, `UpdateConsensus`, `Perform`, transaction status and update
calls) cost about 20 KiB x L each.

**Not sharded.** Shared state still written per operation from every lane, for profiling:

- `TSTabletManager::mutex_`, an `RWMutex` taken shared by every tablet lookup (`Write`, `Read`,
  `UpdateConsensus`): each shared acquisition writes the lock's reader count. It is first on the
  list because every remote and local tablet RPC takes it; sharding it means a per-lane tablet map
  or a read-copy-update map, which changes tablet registration.
- The hybrid clock: `Now()` and `Update()` advance one process-wide hybrid time, the monotonic
  source every tablet's hybrid times come from, so a per-lane clock would break the order between
  tablets.
- The client request id allocator (`client/request_id_allocator.cc`): already sharded, NumCPUs/8
  shards walked round robin per thread. A thread is deliberately not bound to a shard, because a
  shard whose threads stop writing to a tablet would never advance its `min_running`; a lane-bound
  shard has the same problem when a lane stops writing to a tablet.
- The meta cache `mutex_`, a shared lock taken per lookup (reader count write); the meta cache is
  read-mostly, as the design asks, and lookups are per tablet RPC on the client.
- The PG session registry `rw_spinlock`, taken per TCP PgClientService call.
- `Counter` metrics (`LongAdder`), such as the per-method request and response byte counters and
  `rpc_inbound_calls_created`: a `LongAdder` writes one shared base until a CAS on it fails, then
  per-thread hashed cells (a power of two at least the CPU count), and moves a thread to another
  cell only after a failed CAS. So two threads of different lanes can share a cell, and move its
  cache line on each write, until they collide; nothing keeps cells within lanes.
- The inbound call instance id (`InboundCall::NextInstanceId`) and the outbound call id
  (`NextCallId`), one `fetch_add` each per call: the instance id is ASH's RPC request id and the
  local call trackers' key, and call ids must stay unique on a connection that carries calls of
  every lane; splitting either into per-lane ranges changes those ids and shortens their reuse
  period.
- Writes made only near overload, per connection, or by unlaned threads, not per lane operation: the
  service pool's over-share count (also written by calls without a lane, which unlaned threads
  queue) and its last backpressure time, the queue timeout and overflow counters,
  `rpc_connections_alive`, and `Available Big Shared Memory` (updated per large response).

## Operating lanes

**Enabling.** Set `--tserver_lanes=0` (one lane per domain) or `N`, and optionally
`--tserver_service_lane_cpus`, on every tablet server, and restart the tablet servers one at a time.
Use the same lane count on every tablet server: binding and `LaneOf` match lanes by number, so
different counts stay correct but lose locality between servers. The "Lane topology: ..." line in
the tablet server log shows what discovery found. Binding also needs the AutoFlag
`enable_rpc_lane_preamble`, which the AutoFlags framework promotes once every process runs a version
that accepts the preamble; while it is not promoted, inbound tablet server connections are not
bound.

**Host prerequisite.** Spread the NIC's interrupt vectors over the domains and persist the setting
(a udev rule or a systemd unit). The kernel processes received packets on the CPUs that take the
interrupts, so with every vector on one domain that domain's L3 handles the network wakeups of all
lanes; in measurement this capped a one-tablet-server-per-domain layout at under 40% of its
throughput with spread vectors.

**Observing.** The tablet server's `/lanes` page (`/api/v1/lanes` as JSON) shows the topology (the
startup summary, domains, lane CPUs, service CPUs, whether affinity is on) and, per lane, the tablet
replicas and leaders, PG sessions, reactors and their client and server connections, live handler,
pipeline and shared memory exchange threads, and calls queued in service queues, next to the same
for the unlaned pools; then the crossing counters, the number of service queue lane slots above
their share of the queue limit (which includes the slot of calls without a lane while it holds any,
since that slot's share is 0), and the lane preamble counters. With lanes off it says lane mode is
inactive and why. Reading it creates no pool and runs one task per reactor for its connection
counts. Tablet and session counts show lane balance; `rpc_lane_preamble_bound` against `_absent` and
`_peek_timeouts` shows how many inbound connections were bound, and `_stripped_late` counts
preambles a receiver dropped without binding. A lane's crossing row holds the handoffs its threads
counted, as the executor for pools, strands and task streams and as the submitter for reactors, so
it is not the number of crossings into that lane. Crossings per operation are a crossing counter's
rate divided by the operation rate: on a tablet server whose PG sessions write to tablets of other
lanes, up to 2 per write (reactor or rpc handler, then callback), and close to 0 on a server that
only serves leader and follower requests. `lane_crossings_tablet_pipeline` growing with the write
rate means inbound calls on connections not bound to their tablets' lanes: connections that are not
bound (see the preamble counters), or bound connections from servers with a different lane count.

**Rollback.** In this order, each step only as far as needed:

1. Turn lanes off: set `--tserver_lanes=1` and restart the tablet servers one at a time. Each
   restarted server drops its lane threads, CPU masks, lane-keyed connections, lane metrics and
   preamble sending; it still accepts and drops preambles from servers that keep lanes on. Once all
   have restarted, no process sends a preamble.
2. Before rolling binaries back to a version that predates the preamble, whose receivers reject a
   connection that starts with one, demote `enable_rpc_lane_preamble` on every process. It is read
   when a connection is created: new connections carry no preamble and existing ones keep working
   until they close, so after step 1, or once the existing connections have closed or the processes
   restarted, no older receiver sees a preamble.

**Provisional defaults.** These defaults come from reasoning and await measurement on multi-L3 hosts
at production tablet density: the reactors per lane (`tserver_lane_reactors=0`),
`rpc_lane_preamble_peek_timeout_ms` (500), the log appender park
`log_appender_lane_mode_max_wait_ms` (1), `tserver_lane_connections_per_remote` (2),
`mem_tracker_lane_batch_bytes` (64 KiB) and `tserver_lane_background` (`lane`). So do thread counts
with QoS on and the real database count. Performance acceptance (throughput, latency, crossings per
write on multi-L3 hardware) is a manual test outside this repository.

## Not in this version

- **Lane-aware placement.** `LaneOf` is the one tablet-to-lane function. Moving tablets or leaders
  between lanes by per-lane load replaces its hash with a map that every host serving a tablet must
  agree on, so that leader and followers keep using one lane.
- **Backend affinity**: placing a PG session in its backend's lane, or pinning backends.
- **Advertising `L`**, so that a sender can compute a receiver's lane when the lane counts differ.
- **`--tserver_lane_domain=cores:N`** for hosts without L3 partitioning.
- **NUMA-aware allocation.** First touch is not relied on: per-CPU allocator caches move memory
  between sockets.
- **Weighted dequeue per database** within a lane's handler pool (QoS).
