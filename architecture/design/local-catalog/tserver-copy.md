# Tserver-local catalog, step 2: the tserver keeps a copy of the sys catalog tablet

Builds on [master-push.md](master-push.md). Everything stays behind `enable_local_tserver_catalog`
(non-runtime, default false).

Out of scope:
- the lease bound and the reseed-on-old-position state machine (issue 5);
- converting native intents of a fresh copy (issue 9a);
- checkpoints around schema-change records (issue 15);
- fault handling and re-seed on corruption (issue 18);
- serving reads to PG (issue 3);
- release integration (issue 4);
- memstore-pressure flushing, the mem tracker and `external_intent_cleanup_secs` (issue 29).

Trackers: yugabyte/yugabyte-db#38473 (PR a), #38474 (PR b), #38475 (PR c).

## 1. Problem

Step 1 pushes the sys catalog WAL to every leased tserver, but the receiver is a stub. Without
`TEST_local_catalog_record_pushes` it answers NO_COPY to every push
(`tserver/local_catalog_service.cc:51-106`). The master therefore counts every tserver as having no
copy, and nothing is applied.

Issue 3 needs each tserver to hold a durable copy of the catalog at a known (S, E). That copy must
survive a tserver restart without asking the master for a new one.

## 2. How the code works today

**Push protocol (issue 1).**

- `PushCatalogChangesRequestPB` has `from_op_id`, `to_op_id`, `records` (`cdc.CDCRecordPB`),
  `safe_time` and `reseed_required`. The response has `code` (OK/GAP/NO_COPY), `applied_op_id` and
  `safe_time` (`tserver/local_catalog.proto`).
- A probe has `from == to` with term -1. A copy answers OK if its position's index is at or past
  `to.index` and GAP otherwise, with its position either way (`local_catalog.proto:28-31`).
- `CDCRecordPB` carries a hybrid time per record but no op id (`cdc/cdc_service.proto:421-465`).
- The master starts each batch at the target's last reported position (`CycleState::From`,
  `master/sys_catalog_pusher.cc:407-409`). It trusts `applied_op_id`, not the code.
- `BuildBatch` (`sys_catalog_pusher.cc:1072-1200`) sends `reseed_required` when:
  - the position's term is unknown and the position is behind E;
  - the position's entry differs from, or is missing from, the master's log;
  - the index is 0;
  - the log is gone, or the next entry is a `RESTORE_SYS_CATALOG`.
- A batch ends at E, after a CHANGE_METADATA entry, or at the size limit (1190-1196). The end is
  checked after each converted entry (1176-1196), so a batch that ends at a CHANGE_METADATA can hold
  write records of earlier entries before it, and no record says which entry it came from.
- One RPC is in flight per target (master-push.md, "The send loop").
- A NO_COPY answer marks the target `no_copy`.
- Within a cycle, targets at the same position share one batch through a slot keyed by
  `from_op_id` (`CycleState::slots`, `sys_catalog_pusher.cc:379-421`).
- Timer cycles (`local_catalog_push_interval_ms`, default 60000, `sys_catalog_pusher.cc:62`) are
  skipped only when every target is caught up or has no copy (`sys_catalog_pusher.cc:795`).

**What the pusher sends.** `BuildBatch` converts each entry with `cdc::PopulateXClusterRecords`
(`sys_catalog_pusher.cc:1182-1183`), which handles only UPDATE_TRANSACTION_OP, WRITE_OP, SPLIT_OP
and CHANGE_METADATA_OP and skips every other op type (`cdc/xcluster_producer.cc:303-334`).

- An UPDATE_TRANSACTION_OP becomes an APPLY record only when its status is APPLYING
  (`xcluster_producer.cc:185-195`).
- A transactional write record carries its transaction id (`xcluster_producer.cc:153-158`).

**Remote bootstrap source.**

- The master registers `RemoteBootstrapServiceImpl` (`master/master.cc:348-352`).
- `CatalogManager::GetServingTablet` returns the sys catalog tablet on any master, with no
  leadership check, and NotFound in shell mode (`catalog_manager.cc:12035-12061`).
- `CreateRemoteSession` calls `CheckReadyAsRbsSource` before `InitBootstrapSession`
  (`remote_bootstrap_service.cc:585-627`). It fails only on a pending split.
- The session ships a RocksDB checkpoint and the log segments from the earliest needed index
  through the active segment (`remote_bootstrap_session.cc:321-324`). The active segment can end
  with entries the source has appended but not committed.
- `EndRemoteBootstrapSession` removes the session at once unless `keep_session` is set
  (`remote_bootstrap_service.cc:370-374`). The client sets `keep_session = succeeded_`
  (`remote_client_base.cc:102`).
- `remote_bootstrap_rate_limit_bytes_per_sec` (256 MB, `remote_bootstrap_file_downloader.cc:55`) is
  one budget per process. Each serving session gets the flag divided by `nsessions_serving_data_`
  (`remote_bootstrap_session.cc:876-895`), which counts every session in its data phase,
  master-to-master included (`remote_bootstrap_service.cc:518-521, 590-597`).

**Remote bootstrap client.**

- `RemoteBootstrapClient(tablet_id, fs_manager)` sends `tablet_id_` as the source tablet and uses
  the same id for the local superblock, cmeta and dirs (`remote_bootstrap_client.cc:191-420`).
- The client copies the source superblock and rewrites only `wal_dir`, `rocksdb_dir` and
  `tier_paths`.
- `Finish` writes cmeta, then calls `ReplaceSuperBlock(new_superblock_)`, then ends the session. It
  does not change the Raft role.
  - `ReplaceSuperBlock` saves the superblock, then loads it (`tablet_metadata.cc:1564-1574`).
  - The load fails with `Corruption` on a `raft_group_id` mismatch (1408-1413).
  - The load takes `kv_store_id` from the PB (639).
- The constructor always adds the snapshots component (`remote_bootstrap_client.cc:173`).
- The client downloads the retryable-requests file only when `enable_flush_retryable_requests` is
  set and the source flushed one (`remote_bootstrap_client.cc:274-275`).
- An `is_cancelled` predicate, passed to the constructor, is polled on every FetchData retry and
  ends the download with `ShutdownInProgress` (`remote_bootstrap_file_downloader.cc:203-207`). A
  FetchData RPC already in flight runs to its timeout.
- The receiver's rate limit is `remote_bootstrap_rate_limit_bytes_per_sec` divided by every remote
  client started in the process (`remote_bootstrap_file_downloader.cc:187-198`,
  `remote_client_base.cc:148-157`).

**Tablet bootstrap of a downloaded tablet** (`tablet/tablet_bootstrap.cc`).

- Ops flushed to both DBs are skipped (1238-1245). Other writes replay above the regular flushed op
  id (1268-1271). A transactional external WRITE_OP's apply is gated per storage on that storage's
  flushed op id, because writing an already-flushed external write to the regular DB again can
  shadow a repacked row (GH#31899) (1247-1266).
- With retryable requests to rebuild, replay starts from the earliest retained segment rather
  than from the flushed op id.
- `PlayChangeConfigRequest` overwrites the cmeta config (1990-2016).
- `PlayChangeAutoFlagsConfigRequest` DFATALs on a non-sys-catalog tablet (1125-1131). On a
  sys-catalog tablet with no manager, `ProcessAutoFlagsConfigOperation` DFATALs and returns an error
  (`tablet.cc:7454-7466`).
- The master SNAPSHOT ops fail without a coordinator (`snapshot_operation.cc:108-128`).
- Replicated entries above the last committed op id that replay finds are returned as
  `orphaned_replicates`, with `last_id` the last entry and `last_committed_id` the committed op id
  replay knows of (1803-1830). That committed op id is conservative: it is the last one the log
  recorded, which can trail what the source had committed.
- `RaftConsensus::Start` turns every orphaned replicate into a pending op and then sets the
  committed op id to `last_committed_id` (`consensus/raft_consensus.cc:568-575`). A leader commits
  pending ops once a majority has them.

**Encryption at rest on the tserver.** With `allow_encryption_at_rest`, `TabletServer` builds a
universe key manager (`tablet_server.cc:690, 728-733`). It then:

- sets `rocksdb_env_`, returned by `GetRocksDBEnv`;
- installs an encrypted env on its FsManager (`fs/fs_manager.h:291-297`).

Superblocks and cmeta are saved and read through `fs_manager_->encrypted_env()`
(`tablet_metadata.cc:1588-1589, 1612`; `consensus/consensus_meta.cc:119, 353`). A tablet's log
writes through `tablet_options.env`, which `TSTabletManager` sets to `GetEnv()`, the encrypted env.

- The yb encrypted env encrypts a new file only through `NewTempWritableFile`. Log segments are
  created that way (`consensus/log.cc:2688-2694`).
- The RocksDB encrypted env encrypts every `NewWritableFile`
  (`rocksutil/rocksdb_encrypted_file_factory.cc:133-139`).
- Both read a file with or without the header (`encryption/encryption_util.cc:163-174`).

**Remote bootstrap and encryption.** RBS copies bytes. The client writes RocksDB files through
`fs_manager().env()` (`remote_bootstrap_file_downloader.cc:107-137`) and WAL segments through
`env().NewWritableFile` and a rename (`remote_bootstrap_client.cc:766-798`). Between tservers that
is enough, because the source's files are already encrypted. The master's sys catalog is not:
`SysCatalogTable` opens it with `TabletOptions`, whose `env` defaults to `Env::Default()`
(`master/sys_catalog.cc:676-690`, `tablet/tablet_options.h:65-66`). So the copy's downloaded SSTs
and log segments stay plaintext on an encrypted tserver.

**Transactions on the sys catalog.**

- `ApplyIntents` writes only the regular DB (`tablet.cc:3054`). `RemoveIntentsImpl` writes the
  intents DB (3078), later, from `RemoveIntentsTask`.
- A commit reaches a participant as an UPDATE_TRANSACTION_OP with status APPLYING
  (`transaction_participant.cc:876-897, 2479-2499`).
- The loader loads every `kTransactionId` metadata record from the intents DB at start
  (`transaction_loader.cc:145-170, 276-330`).
- External intents are keyed by `kExternalTransactionId` (`rocksdb_writer.cc:1409`), so the loader
  never sees them, and a transactional write applied as external intents never overwrites the
  native intents of the same write. An external APPLY applies only external intents.

**What a sys catalog restore writes.** `RestoreSysCatalogFastPitr` writes the restored rows to the
regular DB only, stamped with the restore op's id (`catalog_manager_ext.cc:3293-3294`). For a YSQL
restore it first sets a per-database hybrid-time filter on the largest frontier of every regular SST
newer than the restore time, by patching the MANIFEST (`catalog_manager_ext.cc:3268-3285`). A
remote bootstrap copies the MANIFEST as it is, filter included.

**Master log GC.**

- The floor is the minimum of the latest entry, the anchors, pending ops, retryable requests, the
  committed, majority-replicated and progressing-PRE_VOTER op ids, and each storage's flushed op id
  (`tablet_peer.cc:1211-1345`).
- GC never deletes the active segment, keeps the last `log_min_segments_to_retain` (2), and keeps
  a segment until `log_min_seconds_to_retain` (900 s) after it closed (`log.cc:1680-1694,
  1729-1750`).
- The pusher needs the entry at `P` itself: `BuildBatch` reseeds when `LookupOpId(P.index)` is
  NotFound or Incomplete, or differs from `P` (`sys_catalog_pusher.cc:1088-1101`).

**Sys-catalog behavior of a tablet.**

- `IsSysCatalog` is decided by `primary_table_id` (`tablet_metadata.cc:2268`). The tablet's
  `is_sys_catalog` init flag is separate.
- A participant and an intents DB exist only for sys-catalog or transactional tablets
  (`tablet.cc:898-900, 1536-1538`).
- `auto_flags_manager` is set only on the master (`tablet.cc:954`).
- `restoration_hybrid_time` is set by a sys catalog restore. Its only use at open is
  `participant->IgnoreAllTransactionsStartedBefore` (`tablet.cc:948-950`).
- `kSysCatalogTabletId` (`master/sys_catalog_constants.h:39`) is special-cased in
  `raft_consensus.cc:2834`, `ts_tablet_manager.cc:2057`, `read_query.cc:475` and
  `pg_client_service.cc:1504/1997/2184`.

**Where the sys catalog gets CHANGE_METADATA.**

- `add_table`/`add_multiple_tables` come from `CopyPgsqlSysTables`, which runs for CREATE DATABASE
  (`catalog_manager.cc:4509-4590`).
- `CreateYsqlSysTable` is called from `CreateTable` for a new YSQL system table, as in initdb or an
  upgrade migration (`catalog_manager.cc:4309-4378, 4871`).
- `remove_table_id` comes from `DeleteYsqlSystemTable`, called by `DeleteYsqlDBTables` for DROP
  DATABASE and for major-upgrade cleanup (`sys_catalog.cc:2123-2127`, `catalog_manager.cc:11077-11174`).
- `DeleteTableInternal` sends `remove_table_id` for the YSQL system tables of a dropped table
  (`catalog_manager.cc:8105-8115`). `MakeYsqlSysCatalogTablesTransactional` sends `add_table` for an
  existing table (`master/sys_catalog_initialization.cc:322-334`).
- All are idempotent. `AddTable` on an existing table returns it (`tablet_metadata.cc:1879-1960`),
  and `RemoveTable` of a missing table only records the op id (1962-1976).
- A write to a cotable missing from the metadata passes `CheckCotablePacking`, which accepts
  NotFound (`tablet_metadata.cc:2524-2533`).
- Re-applying a schema at or below the current version is a no-op (`tablet.cc:3724-3728`,
  `change_metadata_operation.cc:202, 247-248`).

**Superblock** (`tablet/metadata.proto`). The fields the private-copy rewrite decides on:
`raft_group_id`, `kv_store.kv_store_id`, `kv_store.snapshot_schedules`, `restoration_hybrid_time`,
`active_restorations`, `cdc_min_replicated_index`, `cdc_sdk_min_checkpoint_op_id`,
`cdc_sdk_safe_time`, `is_under_cdc_sdk_replication`, `is_under_xcluster_replication`,
`hosted_stateful_services`, and per table `wal_retention_secs` and
`cdcsdk_schema_version_boundaries`.

**Tserver plumbing.**

- `TSTabletManager::Init` opens every tablet id its FsManager lists (`ts_tablet_manager.cc:769-1125`).
- Every tablet in `tablet_map_` is in the heartbeat tablet report. Master's report processing
  treats a tserver replica of its sys catalog tablet as stray and orders it deleted.
- A tablet's files are in four FsManager dirs: `wals/<table>/<tablet>`, `tablet-meta/<tablet>`,
  `data/rocksdb/<table>/<tablet>` and `consensus-meta/<tablet>` (`fs_manager.h:119-127`).
- `TabletPeer::RegisterMaintenanceOps` registers `LogGCOp` and `ResetStaleRetentionBarriersOp`.
  `Shutdown` unregisters them (`tablet_peer.cc:1895-1933`).
- `LocalCatalogServiceImpl` is registered with its own service queue (`tablet_server.cc:1007-1010`).
- `TabletServer::Shutdown`, in order: shuts down the maintenance manager; starts the RBS service's
  shutdown; calls `TSTabletManager::StartShutdown`; shuts down the messenger, which stops the
  services and fails outbound calls (`RpcAndWebServerBase::Shutdown`); calls
  `TSTabletManager::CompleteShutdown`, which completes peer shutdown and then shuts down the
  tablet pools.

**Retention.** With `enable_history_cutoff_propagation` false, its default
(`tablet_retention_policy.cc:53`), compaction uses `EffectiveHistoryCutoff` (108-124). That is
`now - timestamp_history_retention_interval_sec` (900 s, `common/common_flags.cc:420`) for both
cutoffs, lowered to the provider's cutoff and to the oldest active reader (247-262).
`timestamp_syscatalog_history_retention_interval_sec` (4 h) is what master applies to its sys
catalog.

**xCluster apply.**

- `XClusterWriteImplementation` builds one `WriteRequestMsg` per tablet
  (`xcluster_write_implementations.cc:~200-410`):
  - APPLY records go to `apply_external_transactions`;
  - transactional writes go through `CombineExternalIntents`;
  - non-transactional writes carry a per-pair `external_hybrid_time`.
- A pair without that field is written at the operation's time (`rocksdb_writer.cc:234-237`).
- The xCluster consumer keeps the source op id only in memory (`xcluster_poller.cc:141, 474-482, 732`).

**Log durability.** `durable_wal_write` defaults to false. Without it the log fsyncs every
`interval_durable_wal_write_ms` (1000) or every `bytes_durable_wal_write_mb` (1)
(`log_util.cc:87-100`). A flush never gets ahead of the fsynced WAL
(`Tablet::WalAllowsPersist`, `tablet.cc:1107-1135`).

## 3. Proposed design

### Overview

```
tserver start (flag on)
  LocalCatalogCopy::Start -> copy's thread
    wait for initdb; find the master leader
    OpenOrCreateLocalCatalogTablet(force_reseed = true)            [PR a]
      RBS of the sys catalog tablet, data and WAL, private-copy rewrites
      tablet bootstrap replays the copied WAL; uncommitted tail dropped
    P := last committed op id; elect the copy leader; kOpen
    (force_reseed = false: reopen the copy on disk)                [PR c]
  PushCatalogChanges -> LocalCatalogCopy::HandlePush -> serial apply token   [PR b]
```

`tserver/local_catalog_copy.{h,cc}` owns the copy. `LocalCatalogServiceImpl` forwards pushes to it.
The recording stub under `TEST_local_catalog_record_pushes` stays for the issue-1 tests.

The copy is an ordinary remote bootstrap of the master leader's sys catalog tablet into the
tserver's own tablet manager, under a different tablet id and as a single-voter Raft group. The
copied WAL is replayed, so the copy opens at a consistent committed state of the master's tablet,
and master pushes from that point.

### Storage (PR a)

The copy is a tablet of the tserver's own FsManager and `TSTabletManager`: the same data and WAL
roots, and the same encrypted env for superblock, cmeta and log. Files the copy writes itself are
encrypted; the downloaded SSTs and log segments are not (see Known gaps). Its tablet id is the fixed
`kLocalCatalogTabletId` (`common/constants.h:46`), distinct from `kSysCatalogTabletId`, so none of
the special cases in section 2 apply to it, and nothing on the tserver resolves a request for
master's tablet to the copy.

The copy is not in `tablet_map_`. Every tablet there is reported to master, and master would treat
a tserver replica of its sys catalog tablet as stray and delete it (section 2). The only handle on
the copy is the peer `LocalCatalogCopy` holds. `TSTabletManager::Init` erases
`kLocalCatalogTabletId` from the tablet ids it opens (`ts_tablet_manager.cc:944`), so the copy on
disk is opened only by `LocalCatalogCopy`. Since the copy is never listed or reported, it is never
split, moved or load balanced.

`TSTabletManager` gains three methods for it:

- `OpenOrCreateLocalCatalogTablet(local_id, source_id, source_uuid, source_addr, force_reseed,
  &committed_op_id)`
  (`ts_tablet_manager.cc:3066`). If the copy's metadata exists, the copy is reopened when
  `force_reseed` is false and the data state can serve; otherwise its data is deleted. Without a
  copy to reopen, it runs a remote bootstrap from `source_addr`, then opens the peer
  (`OpenTabletPeer` with `private_copy = true`) and waits until consensus runs. It returns `P`
  through `committed_op_id`. On any failure after it created the peer, it shuts the peer down
  before returning.
- `MakeLocalCatalogTabletLeader(peer)` (3131) starts an election. The copy is the only voter, so
  the election is decided locally. The failure detector can elect the copy before this call;
  both orders are fine, because `P` was taken before consensus started.
- `DeleteLocalCatalogTablet(local_id, peer)` (3146) shuts the peer down and deletes its data, WAL,
  cmeta and superblock.

### Bootstrap (PR a)

Bootstrap runs on the copy's thread (`LocalCatalogCopy::DoBootstrapAndOpen`):

1. Set the state to kBootstrapping.
2. Wait until initdb is done: poll `IsInitDbDone` on the master leader. A copy of a sys catalog
   that initdb is still writing would miss the rest of initdb and the initial snapshot restore,
   which replaces the tablet's files.
3. Find the master leader (`MasterLeaderFinder::UpdateMasterLeaderHostPort`) and its uuid
   (`GetStatus`). The source is the leader, because master pushes from the leader's log.
4. `OpenOrCreateLocalCatalogTablet(kLocalCatalogTabletId, kSysCatalogTabletId, leader_uuid,
   leader, force_reseed = true)`. PR a re-bootstraps on every tserver start; reuse across a
   restart is PR c. The remote bootstrap downloads data and WAL, with the private-copy rewrites in
   the client (below). Tablet bootstrap then replays the copied WAL.
5. Record `P` (below), then elect the copy leader, and set the state to kOpen.

Each master RPC uses `local_catalog_master_rpc_timeout_ms` (30000). A failed attempt retries after
a jittered backoff that starts at 500 ms and doubles up to
`local_catalog_bootstrap_retry_max_backoff_ms` (30000). An attempt that failed after it opened a
peer deletes the copy (`DeleteLocalCatalogTablet`) before it retries. An attempt that failed
before that leaves at most partial files, which the next attempt's `force_reseed` deletes.

**Private-copy rewrites in the RBS client.** `RemoteBootstrapClient::SetPrivateCopyOfSourceTablet
(source_tablet_id, local_peer_pb)` (`remote_bootstrap_client.cc:215`), called before `Start`:

- The Begin request names `source_tablet_id`; everything local uses the local id.
- On the received superblock, before it is loaded or saved (297): `raft_group_id` and
  `kv_store.kv_store_id` are set to the local id, since the load refuses a foreign
  `raft_group_id` (section 2). `ResetPrivateCopySuperBlock` (153) clears active restorations,
  snapshot schedule, CDC, xCluster, `wal_retention_secs` and stateful service state: none of it
  applies to a tablet the source's master does not know about, and kept, the schedules and
  retention would pin the copy's history and WAL. Active restorations would also install the
  restore operation filter (`tablet.cc:7268`), which only master's snapshot coordinator lifts. It
  keeps `restoration_hybrid_time`, as the prototype does, so after a completed restore the copy's
  participant ignores the same transactions as master's (`IgnoreAllTransactionsStartedBefore`).
- `WriteConsensusMetadata` (836) writes a committed config holding this tserver alone, as a voter,
  and keeps the source's `current_term`, so the replayed entries are not from a future term.

Everything else in the superblock is kept: `primary_table_id`, `partition`, `colocated` and
`kv_store.tables`, which make the copy a sys catalog tablet, and the MANIFESTs as downloaded, so a
restore's per-database hybrid-time filter hides the same rows on the copy as on the source.

### Open (PR a)

`OpenTablet` is split into `OpenTabletPeer(meta, peer, deleter, private_copy)`
(`ts_tablet_manager.cc:2673`), so the copy is opened by the same code as any tablet. With
`private_copy`:

- `is_sys_catalog = true` (2836). That gives the copy a transaction participant: its primary table
  is not declared transactional, but its log and the pushed records carry catalog transactions.
  There is no snapshot coordinator and no auto flags manager.
- No retryable requests bootstrap (2720). The copy takes no client requests, and asking for them
  would make replay start from the earliest retained segment instead of the flushed op id, which
  for the sys catalog means replaying initdb's WAL.
- After replay, the cmeta config is forced back to this tserver alone and the pending config is
  cleared (2914-2932). Replay of the source's CHANGE_CONFIG ops installs the source's peers
  (section 2), and consensus would otherwise replicate to them.
- The uncommitted tail is dropped (below).
- Not registered with the CDC service for the xCluster min index, not blocked from the load
  balancer, not validated by the metadata validator, and not woken in the tier reconciler (2870,
  3010, 3044-3060). The validator would ask master about tables master does not associate with
  this tablet.

The peer's maintenance ops (WAL GC, stale-barrier reset) are registered as for any tablet (3015),
and its state-change callback does nothing, since the copy is never reported.

**The uncommitted tail.** The copied log can end with entries the source never committed: the
session ships the active segment (section 2). Replay knows `last_committed_id` only
conservatively. The entries above it are orphaned replicates that `RaftConsensus::Start` would turn
into pending ops, and as the only voter the copy would commit them. For the private copy,
`OpenTabletPeer` drops the orphaned replicates and sets `last_id = last_committed_id`
(2934-2947), so consensus starts from the last committed entry. The copy's first own entry, the
election's no-op, then overwrites the tail at a lower index in a higher term. Master pushes from
`P`, so anything in the tail that master did commit still arrives.

**The initial position.** `P`, the master op id the copy holds every change up to, is the
replay's `last_committed_id`, taken in `OpenTabletPeer` before consensus starts. It cannot be read
from consensus after open: the failure detector is armed when consensus starts, and as the only
voter the copy can elect itself and commit its own no-op before any later read. It is exposed as
`LocalCatalogCopy::applied_op_id()`. Every entry at or below it is a committed master entry,
applied by replay, and every entry above it was dropped. So the copy holds exactly the master's
tablet at `P`.

**Not handled: a DDL open at download time.** A DDL transaction open on the source when the files
are downloaded leaves native intents in the copy. Its APPLY can arrive only as a pushed external
APPLY record (PR b), which applies external intents and not native ones (section 2), so the
transaction's rows before `P` would be lost. A TODO in `DoBootstrapAndOpen` marks it; it must be
handled before PR b applies pushes (section 8).

### Answers (PR a: BOOTSTRAPPING; PR b: the rest)

| State | Answer |
|---|---|
| kAbsent, kBootstrapping | BOOTSTRAPPING with `applied_op_id = {0,0}` |
| kOpen, PR a | NO_COPY (nothing is applied yet) |
| kOpen, PR b | the rules below |
| kStopped | `ServiceUnavailable` |

The master treats a BOOTSTRAPPING target as not caught up. It sends it no reseed and nothing else in
that cycle, and counts it in `local_catalog_push_targets_bootstrapping`
(`sys_catalog_pusher.cc:932-938`). Such a target keeps timer cycles from being skipped. The first
push after open therefore waits up to one timer cycle, 60 s by default; issue 8's floor request is
the general fix.

PR b rules, checked in this order. `P` is the position, `S_c` the copy's safe time, and `T` the
highest `leader_term` the copy has seen (in memory).

| Request | Action | Answer |
|---|---|---|
| probe (`from == to`, term -1) | none | OK if `P.index >= to.index`, else GAP |
| `reseed_required`, `leader_term < T` | none | OK |
| `reseed_required`, `from == P` | Bootstrap | BOOTSTRAPPING |
| `reseed_required`, `from != P` | none | OK |
| `from == P`, a CHANGE_METADATA record with other records in the batch | none | GAP |
| `from == P` | apply, `P = to` | OK |
| `to <= P` | none | OK |
| otherwise | none | GAP |

Every answer carries `P` and `S_c`.

Every push raises `T` to its `leader_term`. Any batch that carries `safe_time` and is accepted, or
has `to <= P`, raises `S_c`. That is safe because S certifies that every commit at or before S is at
or before `to <= P`.

After a restart `T` is unset, so any reseed is accepted. `S_c` is unset until the first push that
carries a safe time.

**Reseed (PR b).** A reseed is decided inside an apply-token task. That task must not run Bootstrap:
Bootstrap drains the token, and the task is on it, so it would wait for itself. The task sets the
state to kBootstrapping under `mutex_`, signals the copy's thread, answers BOOTSTRAPPING and returns.
The push handler reads the state under `mutex_` before it submits, so later pushes answer
BOOTSTRAPPING without queueing, and a task already queued checks the state and answers
BOOTSTRAPPING without applying. The copy's thread drains the token, takes the peer, deletes the
copy (`DeleteLocalCatalogTablet`) and runs Bootstrap.

### Apply (PR b)

Pushes are applied in order on one serial `ThreadPoolToken` of the copy's own apply pool
(Lifecycle and shutdown). The RPC handler submits and returns; the task answers.

1. Update the local hybrid clock to the batch's max record time and to `safe_time`.
2. Feed the records to an `XClusterWriteImplementation`. Take the request for the source tablet,
   set `tablet_id = kLocalCatalogTabletId`, and add the **position row**:
   - a write pair under a reserved key in the sys.catalog primary table (a reserved entry type);
   - value `{P = to, S = safe_time or the previous S}`;
   - `external_hybrid_time` set to the local clock's now, so a later row always wins.
3. Submit the request as one `WriteQuery` to the copy's peer and wait for it to apply. A batch with
   no records is a write of the position row alone.
4. A CHANGE_METADATA record is applied as its own `ChangeMetadataOperation`, built from
   `change_metadata_request` with the tablet id rewritten. A write of the position row alone
   follows it. The pusher sends such a record alone in its batch (Master side), so a batch's
   writes and a CHANGE_METADATA are never split across two local ops under one `to`.
   - Without that, a batch of writes followed by a CHANGE_METADATA needs two local ops, and records
     carry no op ids (section 2), so no position between them can be recorded. A crash between the
     ops would either lose the CHANGE_METADATA (the position row with the writes says `to`) or
     re-apply the writes (it says `from`), which can shadow a repacked row (GH#31899, section 2).
5. Under `mutex_`, set `P = to` and raise `S_c`.

The rows and the position row are in one local Raft op, so they are durable together.
`durable_wal_write` is not needed: a flush never gets ahead of the fsynced WAL (section 2). A power
loss drops a WAL tail together with its position rows, and the master re-sends from the recovered P.

### Restart (PR c)

On start, the copy's thread calls `OpenOrCreateLocalCatalogTablet` with `force_reseed = false`,
which reopens the copy on disk through the tablet manager's reuse path without contacting the
source. Replay restores every committed local op; the orphaned-replicate drop at open discards
only local entries that never committed, together with their position rows, and the master
re-sends them. The copy sets `P` from the newest position row. With no position row (no push was
ever applied) it re-bootstraps with `force_reseed = true`, since its committed op id is then a
local op id, not a master one. `S_c` and `T` stay unset. The new lease epoch makes the pusher probe
the copy.

Replay leaves both DBs holding every committed op in the local WAL. The position row lives in the
regular DB in the same op as the rows, so the recovered P is exact.

One thing can be re-applied. A CHANGE_METADATA op and the position-row write after it are two local
ops. A crash between them makes the master re-send the CHANGE_METADATA. That is harmless, because
add-table and remove-table are idempotent (`tablet_metadata.cc:1879-1976`).

### Lifecycle and shutdown (PR a; the apply pool in PR b)

`TabletServer` owns `LocalCatalogCopy`. It is created in `TabletServer::Init` after
`TSTabletManager::Init`, when the flag is on and `TEST_local_catalog_skip_copy` is not
(`tablet_server.cc:771`), and passed to the local catalog service. `Start` runs after
`TSTabletManager::Start` (1081-1082) and creates the copy's thread and its `MasterLeaderFinder`.

| Resource | Owner | Ends |
|---|---|---|
| the copy's thread | copy | joined in `CompleteShutdown` |
| the `MasterLeaderFinder` | copy | shut down in `StartShutdown` |
| the apply pool (one thread) and its serial token (PR b) | copy | drained in `StartShutdown`, shut down in `CompleteShutdown` |
| the copy's peer | copy | shutdown started in `StartShutdown`, completed in `CompleteShutdown` |
| the pools the peer runs on | `TSTabletManager` | its `CompleteShutdown`, after the copy's |
| the peer's maintenance ops | the tserver's maintenance manager | unregistered by `TabletPeer::Shutdown` |

**`StartShutdown`**, called from `TabletServer::Shutdown` after the RBS service's shutdown starts
and before `TSTabletManager::StartShutdown` (1183-1184):

1. Under `mutex_`, set the state to kStopped and the stop flag, and take the peer; notify the
   condition variable that the copy's waits use. New pushes answer `ServiceUnavailable`.
2. Shut down the finder, so a leader lookup in flight ends.
3. (PR b) Drain the apply token. At most one task is applying; it finishes its batch on a live peer
   and answers while the messenger still runs. Queued tasks answer `ServiceUnavailable`.
4. Start the peer's shutdown, aborting pending ops.

**`CompleteShutdown`**, called after `RpcAndWebServerBase::Shutdown` and before
`TSTabletManager::CompleteShutdown` (1201-1202):

5. Join the copy's thread. Its waits (initdb poll, backoff, test pauses) wake on the stop flag, and
   it checks the flag before the download and before the election. A master RPC in flight has
   failed with the messenger. The RBS client's `is_cancelled` is the tablet manager's
   `IsShutdownStarted`, so `FetchAll` ends at its next retry.
6. Complete the shutdown of the peer from step 4, and shut down a peer the thread opened after it.
   (PR b) Shut down the apply pool.

Why two halves: step 3 needs the messenger to answer the push, and step 5 needs it gone to end an
RPC in flight.

### Retention (PR a)

`TSTabletManager::AllowedHistoryCutoff` returns `LocalCatalogAllowedHistoryCutoff()` for the copy
(`ts_tablet_manager.cc:4687-4700`): `now - timestamp_syscatalog_history_retention_interval_sec`
for both the primary and the cotables cutoff, or no bound when the flag is 0 or below. The copy
holds master's sys catalog, so it follows the retention master applies to that data, not user
tablet retention. Compaction takes the minimum of it and
`now - timestamp_history_retention_interval_sec` (section 2), so at the defaults both are
`now - 4h`.

### Master side (PR a, PR b and PR c)

- **BOOTSTRAPPING (PR a).** The pusher marks a target that answers it `bootstrapping`, clears its
  state, sends it nothing more in the cycle, and reports it in
  `local_catalog_push_targets_bootstrapping` (`sys_catalog_pusher.cc:804-818, 932-938`). Any other
  answer clears the mark.
- **A CHANGE_METADATA alone in its batch (PR b).** When the next entry is a CHANGE_METADATA and the
  batch already holds records, `BuildBatch` ends the batch at the previous entry without converting
  it. The next batch then starts at the CHANGE_METADATA and ends
  after it. Entries that convert to no record (other op types, section 2) may precede it in either
  batch. The copy needs this for a crash-safe apply (Apply, step 4).
- **The session cap (PR c).** `local_catalog_max_concurrent_rbs_sessions` (default 16) caps copy
  sessions on the master leader. A refused copy backs off and retries. A master that is the source
  of a master-to-master session refuses new copy sessions, and while such a session is serving
  data, copy sessions together get at most `local_catalog_copy_sessions_rate_share_pct` (25) of the
  rate budget (section 2). How the master tells a copy session from a master-to-master one is open
  (section 8).

**Source cost (PR a).** One copy costs the leader one ordinary RBS session: a checkpoint dir of hard
links, a log anchor, and the transfer at its rate share, all dropped when `Finish` ends the session
(`keep_session` follows success). PR a re-bootstraps on every tserver start, so a rolling restart of
N tservers runs N sessions on the leader. Expected sys catalog size is roughly 12 MB of catalog
rows per database plus the master's own metadata, extrapolated from the broader design (5.6, 10.2),
not measured. With 16 sessions each gets 16 MB/s of the 256 MB/s budget, so a 1 GB catalog takes
about 64 s per copy. PR c removes the per-restart download.

### Metrics (tserver, server entity)

- PR a:
  - gauge `local_catalog_copy_state`: 0 absent, 1 bootstrapping, 2 open, 3 stopped;
  - counter `local_catalog_bootstraps`: copies downloaded, opened and set to kOpen;
  - counter `local_catalog_bootstrap_attempts`: downloads started.
- PR b:
  - gauges `local_catalog_applied_index` and `local_catalog_safe_time_lag_ms`;
  - counters `local_catalog_pushes_applied`, `_duplicate` and `_gap`, and
    `local_catalog_reseeds_refused_stale_term`;
  - histogram `local_catalog_apply_latency_us`.

Master: gauge `local_catalog_push_targets_bootstrapping` (PR a); counter
`local_catalog_copy_sessions_refused` (PR c).

### PR split

**PR a (#38473): bootstrap and open.**
- Work:
  - `kLocalCatalogTabletId`;
  - the RBS client's private-copy mode: source tablet id, superblock id rewrite and reset,
    single-voter cmeta;
  - `OpenTabletPeer` with `private_copy`, `OpenOrCreateLocalCatalogTablet`,
    `MakeLocalCatalogTabletLeader`, `DeleteLocalCatalogTablet`, the skip in `Init`, and the history
    cutoff;
  - `LocalCatalogCopy`: the thread, initdb wait, leader lookup, retry with backoff, `P`, states,
    metrics, and `StartShutdown` / `CompleteShutdown` with their calls from `TabletServer`;
  - BOOTSTRAPPING answers, plus the pusher's handling and gauge.
- Restart always re-bootstraps in this PR.
- Tests: `CopyIsInvisible`, `BootstrapResetsMasterState`, `BootstrappedCopyMatchesMasterCatalog`,
  `BootstrapUsesLeader`, `BootstrappingAnswersDoNotReseed`, `UncommittedTailIsNotApplied`,
  `CopyIsNotOpenedWithFlagOff`.

**PR b (#38474): apply.**
- Work:
  - handling a DDL open at download time (section 8), before any push is applied;
  - push rules, with probes and `leader_term`;
  - the position row;
  - CHANGE_METADATA;
  - reseed, handed off from the apply task to the copy's thread;
  - the pusher's batch end before a CHANGE_METADATA, and the copy's GAP for a mixed batch;
  - the copy's apply pool and its drain at shutdown;
  - the PR b gauges, counters and histogram.
- Tests: `CopyMatchesMaster`, `OpenDdlIsStagedNotVisible`, `SkippedBatchIsRefused`,
  `DuplicateBatchIsAcked`, `ProbeAnswersFollowTheProto`, `SafeTimeAdvancesWhileIdle`,
  `StaleTermReseedIsRefused`, `LeaderFailoverDuringBootstrap`, `CreateDatabaseReachesCopy`,
  `PitrRestoreReseedsCopy`, `CopyWalIsGarbageCollected`, `ChangeMetadataBatchIsAlone`,
  `ShutdownWithPushInFlight`.

**PR c (#38475): restart and the session cap.**
- Work:
  - restart through `force_reseed = false` and the position row;
  - `local_catalog_delete_copy_when_disabled`;
  - the cap, the yield to master RBS and the rate share.
- Tests: `RestartReusesTheCopyWithoutAskingMaster`, `RestartSetsSafeTimeWithoutDdl`,
  `CrashAfterApplyRecoversExactPosition`, `CreateDatabaseReachesCopyAcrossRestart`,
  `CrashAroundChangeMetadataBatch`, `FlagOffLeavesCopyUnopened`, `TserverOnMasterOff`,
  `RbsSessionCapRefusesExtra`, `CopySessionsYieldToMasterRbs`, `MasterRbsKeepsRateShare`.

## 4. Alternatives rejected

- **Downloading without the WAL, from a checkpoint at captured flushed frontiers.** The intents and
  regular checkpoints end at different op ids, so the copy would have to capture both frontiers
  exactly, re-apply the ops between them to one DB only, and stop the source's checkpoint from
  racing snapshots and restores. That needs RocksDB and checkpoint-locking changes on the source.
  Downloading the WAL lets replay produce a consistent committed state with no source change.
- **A private FsManager for the copy.** It duplicates the env, encryption and directory handling the
  tserver's own FsManager and tablet manager already have.
- **A follower master as the source.** Master pushes from the leader's log, and a follower can lag
  the leader's GC floor. Taking the copy from the leader keeps one source of truth.
- **Taking `P` from the last log entry.** The tail can hold entries the source never committed;
  `P` is the last committed op id.
- **Committing the copied tail.** As the only voter the copy would commit entries the master may
  never commit. Dropping it costs nothing: master re-pushes whatever it did commit.
- **Registering the copy in `tablet_map_`.** It would be in the tablet report, and master would
  delete it as a stray replica of its sys catalog tablet. It would also need exclusions everywhere
  the map is walked.
- **Keeping the id `kSysCatalogTabletId`.** It collides in metrics and logs, and brings in the
  special cases listed in section 2.
- **Answering NO_COPY or GAP `{0,0}` while bootstrapping.** NO_COPY lets timer cycles be skipped.
  GAP at `{0,0}` makes every cycle send a reseed. BOOTSTRAPPING does neither.
- **A checkpoint file and a checkpointer thread** (issue text and design 5.5, "about once a second
  and at shutdown"). The checkpoint must never get ahead of durable data, so it needs fsynced WAL
  writes, and a checkpointer racing a reseed can write an old P into a freshly created copy. The
  position row is atomic with the rows through existing replay and flush gating.
- **The master position as a `ConsensusFrontierPB` field.** That PB is in every tablet's SST
  manifest (`docdb.proto:137-167`), and needs new merge rules. Replay would also need the position
  from the WAL entry, which means a second format change.
- **The master position as a field on the write request or `ChangeMetadataRequestPB`.** Both are in
  every tablet's WAL format, and nothing in this tree already carries a source op id
  (`docdb.proto:67-127`; the xCluster consumer keeps it in memory, `xcluster_poller.cc:141, 732`).
- **Recording a position between a batch's writes and its CHANGE_METADATA.** Records carry no op
  id, so the copy cannot know the entry before the CHANGE_METADATA; a new request field would give
  it, but that is a larger master change than ending the batch.
- **Writes and CHANGE_METADATA in one local op.** `ChangeMetadataOperation` carries no write batch,
  and a combined op would be a new entry type in every tablet's WAL.
- **Running Bootstrap inside the apply task.** It drains the token the task is on.
- **The apply token on a `TSTabletManager` pool.** Its lifetime would end in that manager's
  `CompleteShutdown`, and the drain would depend on the manager's order. A pool the copy owns is
  drained and shut down by the copy.
- **One shutdown step.** Before the messenger stops, an RPC in flight can hold the copy's thread.
  After it stops, the apply task in flight cannot answer.

**Departures from the broader design** (`local_catalog_docdb_design.md`).

| Broader design | This design | Why |
|---|---|---|
| Checkpointed position on disk, about 1/s (5.5, 13) | Position row in the data | See the checkpoint-file alternative. The support bundle (13) takes a dump of the position row instead |
| Convert copied intents (7.1a) | Not handled yet (section 8) | Issue 9 owns the conversion |
| Copy reports its position in heartbeats; the new leader learns positions from them (5.5, 5.10) | Unchanged; the pusher probes | Heartbeat reporting is a later issue and reads the in-memory P |

## 5. Failure and concurrency cases

| Case | Behavior | PR |
|---|---|---|
| initdb not done | The copy polls `IsInitDbDone` every second; a reported initdb error fails the attempt, which retries. | a |
| YSQL disabled (`enable_ysql` false) | No copy is created, since initdb never runs; pushes are answered NO_COPY. | a |
| Master addresses change | Each leader lookup takes the tserver's current master addresses. | a |
| Master leader unknown or unreachable | The lookup or `GetStatus` fails; retry after backoff. | a |
| Master leader change during the download | The download does not fail: there is no leadership check in `CreateRemoteSession` or `GetServingTablet`. `P` is the copied log's committed op id, so it is committed on the master and in the new leader's log, and the new leader's pushes start from it. | a, b |
| Source dies mid-transfer | `FetchAll` fails. No peer was opened; the next attempt finds the new leader and deletes any partial copy through `force_reseed`. | a |
| Copied log ends with uncommitted entries | Dropped at open; the copy's first own entry replaces them (Open). | a |
| Failure while opening the peer (bootstrap, consensus start) | `OpenOrCreateLocalCatalogTablet` shuts the peer down; the next attempt's `force_reseed` deletes the files. | a |
| Failure after the peer opened (election) | The copy is deleted and the attempt retries. | a |
| Push during bootstrap | BOOTSTRAPPING. No reseed. | a |
| Push to an open copy | NO_COPY in PR a; the push rules in PR b. | a, b |
| Tserver shutdown during the download, the initdb wait or a backoff | The stop flag wakes the waits; `is_cancelled` ends `FetchAll`; the messenger's shutdown fails an RPC in flight before the thread is joined. `TSTabletManager::StartShutdown` waits for an open in progress to return before it shuts down what the open uses, and an open that has not reached `OpenTabletPeer` fails. A peer opened late is shut down in `CompleteShutdown`. | a |
| Tserver restart | PR a: the copy is deleted and bootstrapped again. PR c: reopened from disk, P from the position row. | a, c |
| DDL open on the source at download time | Not handled (section 8). | b |
| Tserver shutdown with a push applying | `StartShutdown` drains the token: the applying batch finishes and answers, queued ones answer `ServiceUnavailable`. | b |
| Reseed decided in an apply task | The task hands off to the copy's thread and returns; queued and later pushes answer BOOTSTRAPPING; the thread drains, deletes and bootstraps. | b |
| Duplicate, skipped or out-of-order push | The push rules; the answer carries P. | b |
| Write failure mid-batch | P does not move. OK at the old P, and the master re-sends. Repeated failures are issue 18. | b |
| Master leader change while serving | The new leader probes. P is a committed master op, present at the same term unless GC'd, in which case the master reseeds. A reseed from a deposed leader's lower term is refused (OK with P). | b |
| PITR restore on the master | The pusher reseeds at the `RESTORE_SYS_CATALOG` entry. | b |
| Batch of writes ending in a CHANGE_METADATA | Not built: the pusher ends the batch before the CHANGE_METADATA. One that arrives anyway is answered GAP and not applied. | b |
| Crash between a CHANGE_METADATA op and its position row | The master re-sends the CHANGE_METADATA. Add-table and remove-table are idempotent. | c |
| Power loss after an apply | The WAL tail and its position rows are lost together. P is recovered exactly, and the master re-sends. | c |
| Restart with no position row | Re-bootstrap. | c |
| Tablet split | The sys catalog never splits, and the copy is not in the tablet map. | none |
| Master flag off, tserver flag on | The copy bootstraps (the RBS service is always registered), stays open, and is never pushed. No crash loop. | a |

## 6. Upgrade and rollback

**Proto changes.**

| Change | Proto | PR |
|---|---|---|
| `BOOTSTRAPPING = 3` in `PushCatalogChangesResponsePB.Code` | `local_catalog.proto` | a |
| `PushCatalogChangesRequestPB.leader_term` | `local_catalog.proto` | b |

PR a changes nothing on the source: the copy is an ordinary remote bootstrap session, and the
private-copy rewrites are all in the client. A master of any version serves it.

The local catalog protos ship together with the pusher behind the same flag. A master that predates
PR a does not know BOOTSTRAPPING and handles it as an unknown code; issue 1 alone is not a deployed
configuration. A master predating issue 1 has no pusher at all.

A copy on PR b answers GAP to a batch with writes before a CHANGE_METADATA, so a master that pushes
without PR b never gets such a batch applied. That configuration is not deployed, for the reason
above.

**Rollback.** The copy is in the tserver's own dirs under `kLocalCatalogTabletId`.

- With the flag off, a new binary's `TSTabletManager::Init` still skips it, so it stays on disk
  unopened. `local_catalog_delete_copy_when_disabled` (PR c) deletes it.
- A binary without PR a lists and opens it as an ordinary tablet and reports it. Its replay
  reinstalls the master peers from the copied CHANGE_CONFIG ops, so its consensus can contact the
  masters about a tablet they do not host. Master never registered the id, and with
  `master_enable_deletion_check_for_orphaned_tablets` (default true) it skips deleting it
  (`master_heartbeat_service.cc:705-721`). So before rolling back to such a binary, turn the flag
  off and delete the copy's tablet dirs; the PR's Upgrade/Rollback section says so (section 8).
  The prototype does the same: nothing on disk stops an old binary from opening the copy.

**On disk.** New: the copy tablet and, in PR b, the position row, which is ordinary data in the
copy's RocksDB. No format shared with ordinary tablets changes.

**Flags.** None are AUTO.

| Flag | Kind | Default | PR |
|---|---|---|---|
| `local_catalog_bootstrap_retry_max_backoff_ms` | runtime | 30000 | a |
| `local_catalog_master_rpc_timeout_ms` | runtime | 30000 | a |
| `TEST_local_catalog_skip_copy` (the tserver creates no copy) | test | | a |
| `TEST_local_catalog_pause_before_download` (after the leader is found) | test | | a |
| `TEST_local_catalog_pause_before_leader` (after open, before the election) | test | | a |
| `TEST_local_catalog_pause_apply` | test | | b |
| `TEST_local_catalog_end_batch_after_change_metadata` (master; the issue-1 batch end) | test | | b |
| `local_catalog_delete_copy_when_disabled` | non-runtime | false | c |
| `local_catalog_max_concurrent_rbs_sessions` (master) | runtime | 16 | c |
| `local_catalog_copy_sessions_rate_share_pct` (master) | runtime | 25 | c |
| `TEST_local_catalog_crash_after_change_metadata_op` (before its position row) | test | | c |

## 7. Test plan

All tests go in `yql/pgwrapper/pg_local_catalog-test.cc`, using the issue-1 fixtures and none of
GoIntoShellMode. `PgLocalCatalogCopyTest` runs 2 tservers with the copy on and waits for every copy
to open in `SetUp`; `PgLocalCatalogCopyFailoverTest` adds 3 masters. The existing
`PgLocalCatalogTest` fixtures set `TEST_local_catalog_skip_copy`. Each test reads the copy through
`TabletServer::TEST_GetLocalCatalogCopy()`, and forces a fresh bootstrap by restarting the
tserver. Time bounds scale with the build's time multiplier.

**PR a**

| Test | Proves |
|---|---|
| `CopyIsInvisible` | The copy is absent from `GetTabletPeers`, `GetTablet` and `ListTablets`, and after three heartbeats master has processed, it has no tablet info for `kLocalCatalogTabletId`. |
| `CopyIsNotOpenedWithFlagOff` | A tserver restarted with `enable_local_tserver_catalog` off creates no copy and does not open it: the copy is absent from `GetTabletPeers` and `GetTablet`, and its metadata is still on disk after three heartbeats master has processed. |
| `BootstrapResetsMasterState` | From a master with a snapshot schedule in its superblock, the copy's superblock has the local id as `raft_group_id` and `kv_store_id`, the sys catalog table as primary table, tables, no snapshot schedules; its committed config is this tserver alone; one bootstrap is counted. The restoration, CDC, xCluster and stateful-service resets are not asserted, since none can be set on the sys catalog here. |
| `BootstrappedCopyMatchesMasterCatalog` | With RocksDB compactions disabled, after CREATE DATABASE, a schema and three tables, and a re-bootstrap, `P` is valid and at or below the master's committed op id, and every raw regular-DB key-value pair of the copy equals the master's pairs written no later than the copy's newest pair. |
| `BootstrapUsesLeader` | On 3 masters, the one download is from the master leader. |
| `BootstrappingAnswersDoNotReseed` | A copy held after open, before it is set to kOpen (`TEST_local_catalog_pause_before_leader`; the copy can still elect itself during the hold), stays in kBootstrapping and is counted in `local_catalog_push_targets_bootstrapping` over several cycles. Once open it is counted without a copy, and the reseed count is unchanged throughout. |
| `UncommittedTailIsNotApplied` | On 3 masters, with the leader replicating but not committing (`TEST_pause_update_majority_replicated`) while a namespace is created, the copy downloads a log with an uncommitted tail. At open it logs the drop once, and `P` is at or below the leader's committed op id. After the election the copy's first committed entry is at `P.index + 1` in a higher term. |

**PR b**

| Test | Proves |
|---|---|
| `CopyMatchesMaster` | After a DDL, rows of `pg_class`, `pg_attribute` and `pg_yb_catalog_version` on the copy at `S_c` equal the master's. **Fails without the change:** an open copy answers NO_COPY, and the wait for `applied_index >= E` times out. |
| `OpenDdlIsStagedNotVisible` | A paused DDL's rows are staged and invisible at `S_c`; visible after commit. |
| `SkippedBatchIsRefused`, `DuplicateBatchIsAcked` | GAP at P for `from > P`; OK with no write for `to <= P`. |
| `ProbeAnswersFollowTheProto` | A probe above P gets GAP; at or below P gets OK; both carry P. |
| `SafeTimeAdvancesWhileIdle` | `S_c` rises across two idle timer cycles. |
| `StaleTermReseedIsRefused` | A copy that has seen term T, sent a reseed with T-1 and `from == P`, does not bootstrap and answers OK with P. |
| `LeaderFailoverDuringBootstrap` | Stepping down the leader mid-`FetchAll` does not stop the bootstrap; the new leader's pushes bring the copy to E with matching rows. |
| `CreateDatabaseReachesCopy` | CREATE DATABASE (add-table CHANGE_METADATA) and DROP DATABASE (remove-table) apply; the copy's table list and rows match. |
| `PitrRestoreReseedsCopy` | Restoring a database reseeds the copy exactly once; it reopens and matches. |
| `ChangeMetadataBatchIsAlone` | CREATE DATABASE, then DROP DATABASE. Every batch the copy receives that holds a CHANGE_METADATA holds nothing else, and the copy reaches E with matching rows and table list. A unit test on `BuildBatch` checks the same for writes followed by a CHANGE_METADATA in one read. **Fails without the pusher change:** with `TEST_local_catalog_end_batch_after_change_metadata`, the copy answers GAP to the mixed batch and never reaches E. |
| `ShutdownWithPushInFlight` | Hold a batch in its apply with `TEST_local_catalog_pause_apply`, which wakes on the stop flag, and queue a second push. Shut the tserver down: it completes within 15 s, the held push is answered, the queued one is answered `ServiceUnavailable`, and nothing DFATALs. |
| `CopyWalIsGarbageCollected` | The copy's WAL segment count drops after DDLs and a flush. |

**PR c**

| Test | Proves |
|---|---|
| `RestartReusesTheCopyWithoutAskingMaster` | No new source session; `local_catalog_bootstraps` is unchanged; the copy reaches E. |
| `RestartSetsSafeTimeWithoutDdl` | After a restart, `S_c` becomes set at the next timer cycle with no DDL. |
| `CrashAfterApplyRecoversExactPosition` | Killing the tserver after applies (no flush): the recovered P equals the last applied `to`, and the rows match with no duplicates. |
| `CrashAroundChangeMetadataBatch` | CREATE DATABASE. Kill the tserver at `TEST_local_catalog_crash_after_change_metadata_op`, after the CHANGE_METADATA op and before its position row. On restart the master re-sends that batch alone; the table list and rows match the master after compacting both sides, so no write of the earlier batch was applied twice. Repeat with the kill between the write batch and the CHANGE_METADATA batch. |
| `CreateDatabaseReachesCopyAcrossRestart` | CREATE DATABASE, restart, then a DDL in the new database: the copy matches. |
| `FlagOffLeavesCopyUnopened` | A restart with the flag off leaves the copy unopened, with listings and heartbeats unchanged. Flag back on: the copy resumes at P, or reseeds after the master's log GC. |
| `TserverOnMasterOff` (`PgLocalCatalogMasterOffTest`) | Exactly one bootstrap; no crash loop; no further remote bootstrap sessions. |
| `RbsSessionCapRefusesExtra` | With a cap of 1, copy A's transfer is held while copy B bootstraps. B is refused while A is held: the refusal counter rises, and the source never has more than one copy session. Once A is released, both converge. |
| `CopySessionsYieldToMasterRbs` | While a master is the source of a master-to-master remote bootstrap, copy sessions are refused there. |
| `MasterRbsKeepsRateShare` | With a low `remote_bootstrap_rate_limit_bytes_per_sec`, four copy transfers held running and a master-to-master RBS started: the master RBS moves at least 70% of the budget. **Fails without the share:** it gets about a fifth. |

Unit tests in `tserver/local_catalog_copy-test.cc` (PR b) cover the push rule table.

## 8. Open questions

**Bootstrap and open**

1. **Not handled: a DDL open at download time.** Its native intents are in the copy and its APPLY
   arrives only as a pushed external record, which does not apply native intents (section 3). PR b
   must handle it before it applies pushes, for example by converting the native intents (issue
   9a) or by re-bootstrapping when a pushed APPLY names a transaction the copy loaded.
2. **Not verified: master-only ops in the replayed range.** Replay covers ops above the downloaded
   flushed frontiers. A master SNAPSHOT op there (for example from a PITR schedule) fails without
   a coordinator (`snapshot_operation.cc:108-128`), and a CHANGE_AUTO_FLAGS op DFATALs with no
   auto flags manager (`tablet.cc:7454-7466`). I have not traced whether replay hits either in
   practice; `BootstrapResetsMasterState` downloads from a master with a schedule and opens.
3. **Not verified: the participant's status resolution on the copy.** The copy's participant is an
   ordinary sys catalog participant with the copy's peer as its coordinator context
   (`ts_tablet_manager.cc:2832-2836`). I have not checked what it contacts when it resolves a
   loaded transaction whose status tablet is master's.
4. **Known gap: downloaded files are not encrypted.** RBS writes the master's plaintext SSTs and
   log segments as they are (section 2), so on a tserver with encryption at rest the copy holds
   catalog data, including role password hashes, unencrypted until compaction and log GC replace
   those files. Not handled in PR a.
5. **Known gap: master's snapshots are copied.** The client always adds the snapshots component
   (`remote_bootstrap_client.cc:173`), so the copy keeps the master's sys catalog snapshot files,
   which nothing on the tserver uses or deletes. Not handled in PR a.
6. **Not verified: the reserved tablet id.** Non-collision of `kLocalCatalogTabletId` with
   generated ids has not been checked.
7. **Assumption: the sys catalog size.** The estimate in section 3 comes from the broader design,
   not a measurement. PR a downloads it on every tserver start, from the leader.
8. **Not verified: rollback with a binary without PR a.** It opens and reports the copy as an
   ordinary tablet (section 6); I have not run it.

**Position row**

9. **Assumption: the position row stays out of everyone's way.** It is a row in the sys.catalog
   primary table under a reserved entry type. I assume it is invisible to issue-3 readers (PG reads
   cotables, not the primary table) and valid for the compaction filter, and that issue 26's
   master-only record handling does not touch rows written locally.
10. **Assumption: the position row's hybrid time.** Each row sets `external_hybrid_time` to the
    local clock's now. I have not verified that the external write path (`write_query.cc:533-535`)
    accepts a pair with a time unrelated to the request's `external_hybrid_time`.
11. **Assumption, for issue 5:** an acknowledged position does not survive a power loss, because
    the WAL is not fsynced per batch. Issue 5 must not rely on it.
12. **Not decided: who reads S in the position row.** It is written but not used after a restart.
13. **Assumption: external writes and the local clock.** Updating the local clock to record times
    keeps the copy's MVCC safe time at or above every external hybrid time, which issue-3 reads at
    a master S rely on.
14. **Assumption: an answer after `StartShutdown` reaches the master.** The drain runs before the
    messenger stops, so I assume the held push's response is sent.

**Master side**

15. **Not decided: identifying copy sessions for the cap (PR c).** A copy session is an ordinary
    RBS session for the sys catalog tablet. The master could tell it apart by its requestor not
    being a master peer; nothing does that yet.

**What later issues in the broader design rely on, and what this design makes harder**

16. **PITR in place (design 7.7).** A global restore filter (`consensus_frontier.h`, "the global
    filter can be set") would hide position rows written after the restore time, and the
    recovered P would be wrong. The in-place restore issue must exempt the position row or rewrite
    it.
17. **Inline pages in the lock release (design 5.6).** The release handler must apply through the
    same serial token, and "the handler never waits" conflicts with a synchronous Raft write per
    batch. Issue 4 decides.
18. **Issue 5 and 18 (design 5.10).** Their reseed and fault paths must go through the same
    hand-off to the copy's thread. Their states extend kAbsent/kBootstrapping/kOpen/kStopped.
