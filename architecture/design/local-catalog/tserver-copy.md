# Tserver-local catalog, step 2: the tserver keeps a copy of the sys catalog tablet

Builds on [master-push.md](master-push.md). Everything stays behind `enable_local_tserver_catalog`
(non-runtime, default false).

Out of scope:
- the lease bound and the reseed-on-old-position state machine (issue 5);
- converting native intents of a fresh copy (issue 9a); this step re-asks the source and, on a
  commit, bootstraps again instead;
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
  `from_op_id` alone (`CycleState::slots`, `sys_catalog_pusher.cc:379-421`).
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
  (`remote_bootstrap_service.cc:585-627`). It fails only on a pending split, and it takes
  `state_->LockForRead()` (`raft_consensus.cc:3936-3949`).
- An op's apply runs under that lock: `ReplicaState::ApplyPendingOperationsUnlocked` calls
  `NotifyReplicationFinishedUnlocked` (`consensus/replica_state.cc:938, 1018`), and
  `OperationDriver::ReplicationFinished` runs `ApplyTask` inline
  (`tablet/operations/operation_driver.cc:379`). So while an apply is inside
  `RestoreSysCatalogFastPitr`, or a snapshot op's apply waits for `create_checkpoint_lock` (below),
  every Begin blocks in `CheckReadyAsRbsSource` until that apply returns.
- The session id is `<requestor_uuid>-<tablet_id>-<now>`. The session enters `sessions_` before
  `InitBootstrapSession` runs (`remote_bootstrap_service.cc:465, 512-520`). A failed init answers
  `UNKNOWN_ERROR` and leaves the session in `sessions_` (222-224).
- Before adding a session, `PruneStaleRemoteBootstrapSessionsUnlocked` evicts older sessions with
  the same requestor uuid and tablet id, and no others (`remote_bootstrap_service.cc:512, 857-893`).
- Otherwise a session that has not ended expires after `remote_bootstrap_idle_timeout_ms`, an
  AUTO flag that starts at 2 h and is promoted to 3 min (`remote_bootstrap_service.cc:88-93`). The
  session's destructor drops its log anchors and deletes its checkpoint dir
  (`remote_bootstrap_session.cc:114-121`).
- There is no session limit (`remote_bootstrap_service.cc:88-132`).
- `EndRemoteBootstrapSession` removes the session at once unless `keep_session` is set
  (`remote_bootstrap_service.cc:370-374`). The client sets `keep_session = succeeded_`
  (`remote_client_base.cc:102`).
- `RemoteBootstrapSession::CreateSnapshot` (`remote_bootstrap_session.cc:145-205`):
  - reads the superblock (147), then `last_logged_opid` (158);
  - returns `ShutdownInProgress` once the tablet is shutting down (166-168);
  - takes the checkpoint with `UseTryLock::kTrue` (181-184), with no flush beforehand.
- Superblock re-read (186-197). After the checkpoint it reads the superblock again. If it changed,
  it returns `TryAgain`, or `IllegalState` once `retry` reaches `rbs_init_max_number_of_retries`
  (default 5, line 76). `InitBootstrapSession` repeats `CreateSnapshot` only on `TryAgain`
  (269-279). With the flag at 0 the re-read is skipped (187).
- `TabletSnapshots::CreateCheckpoint` holds a `pending_op_counter_` read operation and
  `create_checkpoint_lock` for the whole checkpoint (`tablet_snapshots.cc:1343, 1349`).
  - A failed try-lock returns `InternalError` directly (1353).
  - Only `DoCreateCheckpoint` errors are wrapped as `IllegalState` (1375).
- `BeginRemoteBootstrapSessionRequestPB` uses fields 1-3 with 4 reserved, and the response uses 1-8
  (`remote_bootstrap.proto:154-196`).
- `DoCreateCheckpoint` checkpoints the intents DB first and the regular DB second
  (`tablet/tablet_snapshots.cc:1384-1393`). Each checkpoint flushes its own memtable
  (`checkpoint.cc:84`, `db_filesnapshot.cc:103-112`), and writes continue between the two
  (`tablet_snapshots.cc:1366-1367`).
- `TabletSnapshots::Create`, the snapshot op's apply, flushes both DBs first (417-423). It then
  takes the checkpoint with the blocking lock (487; the default is `UseTryLock::kFalse`,
  `tablet_snapshots.h:119`).
- Begin runs `InitBootstrapSession` on the RPC service thread (`remote_bootstrap_service.cc:216-224`).
  Besides the checkpoint, the init:
  - registers a log anchor at the earliest needed index (`remote_bootstrap_session.cc:260-261`);
  - on a follower source, asks the leader for a remote log anchor (`RegisterRemoteLogAnchorUnlocked`,
    285, 904-912);
  - with `enable_flush_retryable_requests`, flushes the retryable-requests file
    (`FlushBootstrapState`, 288-300).
- On the master, the apply of a snapshot CREATE_ON_MASTER write calls `snapshots().Create`
  (`master/master_snapshot_coordinator.cc:384-390`). A held `create_checkpoint_lock` therefore
  stalls the master's Raft apply until it is released.
- `RestoreSysCatalogFastPitr` runs on the Raft apply path (`catalog_manager_ext.cc:3250-3255`).
  For a YSQL restore, after `RestoreSysCatalogCommon` (3264), it calls
  `StartShutdownStorages(kFalse, kTrue)` and then takes `create_checkpoint_lock` (3269-3272).
  - `StartShutdownStorages` first flushes all DBs synchronously, then pauses the blocking
    pending-op counter with no deadline (`tablet/tablet.cc:2068-2090, 4844-4853`). New ops on the
    counter fail, and the pause waits for those already held.
  - `CreateCheckpoint` takes a read op on that counter before its try-lock
    (`tablet_snapshots.cc:1343-1344`). During the pause the op fails with `TryAgain`, because the
    counter is disabled and not stopped (`util/operation_counter.cc:325-332`). So a checkpoint
    holding the op delays the restore's pause, and one begun during the pause gets `TryAgain`.
  - `CreateSnapshot` returns `ShutdownInProgress` only once tablet shutdown is requested
    (`remote_bootstrap_session.cc:166-168`), and `InitBootstrapSession` retries every `TryAgain`
    without a bound (269-279). An RBS session already in `InitBootstrapSession` when the pause
    starts spins in the Begin handler until the pause ends.
- `remote_bootstrap_rate_limit_bytes_per_sec` (256 MB, `remote_bootstrap_file_downloader.cc:55`) is
  one budget per process. Each serving session gets the flag divided by `nsessions_serving_data_`
  (`remote_bootstrap_session.cc:876-895`), which counts every session in its data phase,
  master-to-master included (`remote_bootstrap_service.cc:518-521, 590-597`).

**A checkpoint's frontiers.**

- `DBImpl::GetLiveFiles` lists the live SSTs and records the manifest size under the DB mutex
  (`db_filesnapshot.cc:130-163`). The checkpoint copies the manifest only up to that size
  (`checkpoint.cc:84-140`).
- `LogAndApply` sets the manifest size and the flushed frontier together
  (`version_set.cc:2824-2831`). `GetFrontiers` reads the frontier under the same mutex
  (`db_impl.cc:6859-6863`).
- `RegularDbFlushFilter` and `IntentsDbFlushFilter` skip a memtable whose ops are not yet fsynced
  in the log (`Tablet::WalAllowsPersist`, `tablet.cc:1107-1135, 1227-1234`). So a checkpoint can
  leave applied ops out, and its frontier can be behind the last applied op.
- A `ConsensusFrontier` carries an op id and a hybrid time (`docdb/consensus_frontier.h:82`).

**WAL a session ships.** The floor is `GetEarliestNeededLogIndex` (`remote_bootstrap_session.cc:244-247`).
Its storage term reads `GetPersistentState(invalid_if_no_new_data = true)` and skips an invalid op
id (`tablet.cc:5039-5053`), so on an idle tablet the floor comes from the majority-replicated op and
the anchors (`tablet_peer.cc:1320-1333`). Leading segments below the floor that have aged out of
time retention are not shipped, except the last `log_min_segments_to_retain` (2, `log.cc:106`)
(`remote_bootstrap_session.cc:388-399, 416-423`). So the downloaded WAL need not hold the entry at a
flushed frontier.

**Flush order.**

- The intents filter passes a memtable whose largest op is M in two cases (`tablet.cc:1160-1234`):
  - every regular storage has flushed through M: `LargestFlushedOpIndex`, the flushed op id clamped
    below the smallest op still in memory, is at least M (1058-1068, 1188-1197);
  - no regular storage has data in memory: no immutable memtable and an empty active one
    (`HasNewData`, 1081-1089; `DBImpl::GetFlushAbility`, `rocksdb/db/db_impl.cc:3565-3572`). It
    then also needs the WAL fsynced through M (1227-1234).

  Otherwise it skips the flush, and forces a regular flush only after `intents_flush_max_delay_ms`
  (2000, `tablet.cc:161`, 1236-1255).
- The comment "We allow to flush intents DB only after regular DB" (1172-1174) covers the first case
  only. In the second the intents DB flushes alone, and its flushed op id can pass the regular one.
  Bootstrap's replay notes that this order can be violated (`tablet_bootstrap.cc:1233-1234`).
- A write op writes the regular DB before the intents DB (`ApplyKeyValueRowOperations`,
  `tablet.cc:2422, 2446`). A transactional write writes only the intents DB (2323, 2375).
- `Tablet::Flush` with both flags starts the intents flush first, without waiting
  (`tablet.cc:2961-2979`).

**Apply order and the committed op id.**

- `ApplyPendingOperationsUnlocked` applies pending ops in index order (`CheckOpInSequence`,
  `consensus/replica_state.cc:965`). Each apply is synchronous inside the loop
  (`tablet/operations/operation_driver.cc:332-382, 404-429`). The committed op id is set to the last
  op applied only after the loop (`replica_state.cc:1018-1021`, `SetLastCommittedIndexUnlocked`
  856-868), including when the loop stops early on a write delay (977-981).
- The loop runs under `update_lock_` (DCHECK at 941). `GetLastCommittedOpId` takes the same mutex
  (`raft_consensus.cc:3905-3908`; `LockForRead` is a `UniqueLock` on it, `replica_state.cc:147-151`).
  So every op at or below a committed op id that a reader sees has been applied, as
  `replica_state.h:541-543` states. The other setter, `InitCommittedOpIdUnlocked`, applies pending
  ops first (870-887).
- Intent removal stamps its intents-DB writes with that committed op id (`GetLastReplicatedData`,
  `tablet_peer.cc:858-876`, called from `remove_intents_task.cc:46-47`, `cleanup_aborts_task.cc:84-85`
  and `cleanup_intents_task.cc:35-36`; `InitFrontiers`, `tablet.cc:575-594`). The stamp is therefore
  an applied op.
- Two writes fall outside that order:
  - An async write applies with no op id when it is queued to the leader (`write_operation.cc:79-93`),
    and gets its op id at its apply (`UpdateOpIdForOperation`, `tablet.cc:2264-2271`). It adds data
    to a memtable without raising its frontier.
  - A large apply keeps writing the regular DB after its APPLY op has applied.
    `UpdateAppliedTransaction` sets the transaction's apply op id while that continues
    (`transaction_participant.cc:1081-1100`).

**Transactions on the sys catalog.**

- `ApplyIntents` writes only the regular DB (`tablet.cc:3054`). `RemoveIntentsImpl` writes the
  intents DB (3078). It runs later, from `RemoveIntentsTask`, scheduled after commit or abort
  (`running_transaction.cc:231-236`, `transaction_participant.cc:2121`).
- A commit reaches a participant as an UPDATE_TRANSACTION_OP with status APPLYING
  (`transaction_participant.cc:876-897, 2479-2499`).
- Abort cleanup is local. `HandleCleanup` (IMMEDIATE_CLEANUP or GRACEFUL_CLEANUP) calls
  `ProcessCleanup` without replicating anything (2440-2467).
  - `ProcessCleanup` sets the transaction's apply op id to the request's empty op id (1189-1191).
  - It queues a graceful cleanup until a safe time (1200-1207).
- `RemoveUnlocked` keeps a transaction in the map while `running_requests_` is non-empty
  (2140-2170). So an aborted transaction can stay in the map with an empty apply op id.
- `TransactionCleanup` sends the cleanup to every replica of the tablet, failed ones included
  (`client/transaction_cleanup.cc:69-105`), and a follower handles it: `UpdateTransaction` takes any
  peer, not only the leader, for a cleanup (`tserver/tablet_service.cc:1586-1592`). A replica the
  cleanup misses keeps the transaction until its own abort check, every
  `transaction_abort_check_interval_ms` (5000, `running_transaction.cc:39`), and then until safe
  time passes the time it queued the removal (`transaction_participant.cc:2025-2042`).
- `WriteTransactionalBatch` adds a transaction to the participant on its first batch
  (`tablet.cc:2337-2345`). `RunningTransaction` keeps the op id of its APPLY but not of its first
  write (`running_transaction.h:137-140, 233`).
- `WasAborted` is not final. `SetLocalCommitData` turns an ABORTED status into COMMITTED
  (`running_transaction.cc:102-111, 169-171`), and `ReplicatedAborted` marks a transaction aborted
  with "TODO(dtxn) store this fact to rocksdb" (`transaction_participant.cc:2501-2525`).
- `CleanupAbortsTask` removes intents of transactions the participant no longer tracks. Its comment
  notes that such a transaction "may in fact have committed" (`cleanup_aborts_task.cc:90-97`).
- The loader loads every `kTransactionId` metadata record, whatever the transaction's outcome, and
  adds a status resolver for each (`transaction_loader.cc:145-170, 276-330`). Its state is
  queryable (`transaction_loader.h:80-91`).
- A large apply in progress keeps its state, with the commit time, under `kTransactionApplyState` in
  the regular DB. The loader reads it as a pending apply (`transaction_loader.cc:180-238`).
- External intents are keyed by `kExternalTransactionId` (`rocksdb_writer.cc:1409`), so the loader
  never sees them, and a transactional write applied as external intents never overwrites the
  native intents of the same write. The intents compaction filter drops them after
  `external_intent_cleanup_secs` (24 h, `docdb_compaction_filter_intents.cc:47, 237`).

**What a sys catalog restore writes.**

- `RestoreSysCatalogFastPitr` writes the restored rows to the regular DB only, stamped with the
  restore op's id (`catalog_manager_ext.cc:3293-3294`; `tablet/restore_util.cc:346-365`, which calls
  `Tablet::WriteToRocksDB` with `kRegular`). The intents flushed op id moves past the restore only
  through an intents flush or `MayModifyIntentsDbFlushedOpId` (Intents flushed op id, below).
- For a YSQL restore it first sets a per-database hybrid-time filter on the largest frontier of every
  regular SST newer than the restore time, by patching the MANIFEST (`catalog_manager_ext.cc:3268-3285`,
  `RocksDBPatcher::SetHybridTimeFilter`, `docdb/docdb_rocksdb_util.cc:946-976`). It then reopens the
  DBs (`OpenKeyValueTablet`, 3283).
- That reopen calls the participant's `SetDB` a second time, which clears the transaction map
  without reloading it (`transaction_participant.cc:1241-1249`). `Truncate` does the same
  (`tablet.cc:4942-4966`). The first `SetDB` of a participant starts the loader instead (1222-1239).

**Remote bootstrap client.**

- `RemoteBootstrapClient(tablet_id, fs_manager)` sends `tablet_id_` as the source tablet. It uses
  the same id for the local superblock, cmeta and dirs (`remote_bootstrap_client.cc:191-420`).
- The requestor uuid is the FsManager's uuid (`remote_client_base.cc:166`,
  `remote_bootstrap_client.cc:211`).
  - `FsManager::CreateInitialFileSystemLayout` generates a new uuid unless
    `instance_uuid_override` is set (`fs_manager.cc:652, 737-741`).
  - The Begin RPC times out after `remote_bootstrap_begin_session_timeout_ms` (5000,
    `remote_client_base.cc:45`, `remote_bootstrap_client.cc:224-225`).
- The client copies the source superblock (293). It rewrites only:
  - `wal_dir` (298, 447);
  - `rocksdb_dir` and `tier_paths` (`FetchAll`, 471-488).
- `Finish` writes cmeta, then calls `ReplaceSuperBlock(new_superblock_)` (533), then ends the
  session (546-548). It does not change the Raft role.
  - `ReplaceSuperBlock` saves the superblock, then loads it (`tablet_metadata.cc:1564-1574`).
  - The load fails with `Corruption` on a `raft_group_id` mismatch (1408-1413).
  - The load takes `kv_store_id` from the PB (639). A fresh metadata derives it from the raft group
    id (2630).
- The constructor always adds the snapshots component (`remote_bootstrap_client.cc:150`).
- The client downloads the retryable-requests file whenever the source flushed one
  (`remote_bootstrap_client.cc:244-245, 498`).
- `DownloadWALs` recreates the WAL dir and fsyncs its parents, writes a shipped marker, downloads the
  segments, and sets `downloaded_wal_` (`remote_bootstrap_client.cc:604-689`). `Finish` CHECKs that
  flag (518).
- The client takes its FetchData RPC timeout and retry deadline from the session idle timeout in the
  Begin response (`remote_bootstrap_client.cc:290`, `remote_bootstrap_file_downloader.cc:186, 198`),
  which is the source's `remote_bootstrap_idle_timeout_ms` (`remote_bootstrap_service.cc:228`).
- An `is_cancelled` predicate, passed to the constructor, is polled on every FetchData retry and
  ends the download with `ShutdownInProgress` (`remote_bootstrap_client.h:62, 94-100`,
  `remote_bootstrap_file_downloader.cc:203-207`). A FetchData RPC already in flight runs to its
  timeout.
- `DownloadFile` syncs each file at its end, and every `bytes_remote_bootstrap_durable_write_mb`
  while it writes (`remote_bootstrap_file_downloader.cc:276-282, 291`).
- The receiver's rate limit is `remote_bootstrap_rate_limit_bytes_per_sec` divided by
  `RemoteClientBase::StartedClientsCount()`, every remote client started in the process
  (`remote_bootstrap_file_downloader.cc:187-198`, `remote_client_base.cc:148-157`). A copy download
  is one of them, so it shares the budget with user-tablet RBS on the same tserver: while it
  runs, each of n user-tablet downloads gets 1/(n+1) of the flag instead of 1/n.
- `SetupTabletPeer` is a `SysCatalogTable` method (`master/sys_catalog.cc:608`), not part of the
  client.

**Encryption at rest on the tserver.** With `allow_encryption_at_rest`, `TabletServer` builds a
universe key manager (`tablet_server.cc:690, 728-733`). It then:

- sets `rocksdb_env_`, returned by `GetRocksDBEnv` (1406-1408);
- installs an encrypted env on its FsManager (`fs/fs_manager.h:291-297`).

Superblocks and cmeta are saved and read through `fs_manager_->encrypted_env()`
(`tablet_metadata.cc:1588-1589, 1612`; `consensus/consensus_meta.cc:119, 353`). A tablet's log
writes through `tablet_options.env` (`tablet_bootstrap.cc:873-876, 2091-2096`), which
`TSTabletManager` sets to `GetEnv()`, the encrypted env (`ts_tablet_manager.cc:798`,
`tablet_server.cc:1402-1404`).

- The yb encrypted env encrypts a new file only through `NewTempWritableFile`.
  `NewWritableFile` encrypts only when reopening an existing file for WAL reuse
  (`encryption/encrypted_file_factory.cc:104-145`). Log segments are created through
  `NewTempWritableFile` (`consensus/log.cc:2688-2694`).
- The RocksDB encrypted env encrypts every `NewWritableFile`
  (`rocksutil/rocksdb_encrypted_file_factory.cc:133-139`).
- Both read a file with or without the header: the header size is 0 when the prefix is not
  encrypted (`encryption/encryption_util.cc:163-174`).

**Remote bootstrap and encryption.** RBS copies bytes; it does not encrypt.

- The source reads checkpoint files through the plain `fs_manager()->env()`
  (`remote_bootstrap_session.cc:588-589, 692`). The client writes through the plain env too:
  RocksDB files, MANIFEST and CURRENT included, through `DownloadFile`
  (`remote_bootstrap_client.cc:709-725`; `remote_bootstrap_session.cc:201` lists every file in the
  checkpoint dir), which links a file it already has by inode or calls `NewWritableFile`
  (`remote_bootstrap_file_downloader.cc:107-137`). WAL segments go through `NewWritableFile`
  and a rename (`remote_bootstrap_client.cc:754-761`), and a shipped marker through the plain env
  (630-632).
- Between tservers that is enough, because the source's files are already encrypted. The master's
  sys catalog is not: `SysCatalogTable` opens it with `TabletOptions`, whose `env` defaults to
  `Env::Default()` (`master/sys_catalog.cc:676-690`, `tablet/tablet_options.h:65-66`). An
  unmodified client would land the copy's SSTs, MANIFEST and WAL as plaintext.

**What replaying the master's WAL on a non-master tablet would hit** (`tablet/tablet_bootstrap.cc`):

- `PlayChangeConfigRequest` overwrites the cmeta config (1990-2016).
- `PlayChangeAutoFlagsConfigRequest` DFATALs on a non-sys-catalog tablet (1125-1131). On a
  sys-catalog tablet with no manager, `ProcessAutoFlagsConfigOperation` DFATALs and returns an error
  (`tablet.cc:7268-7275`).
- The master SNAPSHOT ops fail without a coordinator (`snapshot_operation.cc:108-128`).
- A tablet with SST files but no log segments is refused (599-601).

**Replay gating.**

- Ops flushed to both DBs are skipped (`tablet_bootstrap.cc:1238-1245`).
- A transactional external WRITE_OP replays while the intents DB lacks it. Its apply is gated per
  storage on that storage's flushed op id, because writing an already-flushed external write to the
  regular DB again can shadow a repacked row and drop a column update (GH#31899)
  (`tablet_bootstrap.cc:1247-1266`).
- Other writes replay above the regular flushed op id (1268-1271).

**Intents flushed op id.**

- `MayModifyIntentsDbFlushedOpId` raises the intents flushed op id to the regular one, but only while
  `can_advance_intents_flush_op_id_` is true (`tablet.cc:5163-5215`).
- The flag starts true (`tablet.h:1722`). It is cleared by the first external-intents write
  (`rocksdb_writer.cc:1530-1532`), and nothing sets it back. The master never writes external
  intents, so on its sys catalog it stays true.
- It runs after every regular-DB flush (`RegularRocksDbListener::OnFlushCompleted`,
  `tablet.cc:721-733`). It advances only when the intents DB has nothing unflushed and
  `advance_intents_flushed_op_id_to_match_regular` (runtime, default true, `tablet.cc:382`) is set
  (5201-5204).

**Master log GC.**

- The sys catalog peer registers the log GC maintenance op (`master/sys_catalog.cc:763`,
  `tablet_peer_mm_ops.cc:102`).
- The floor is the minimum of the latest entry, the anchors, pending ops, retryable requests, the
  committed, majority-replicated and progressing-PRE_VOTER op ids, and each storage's flushed op id
  (`tablet_peer.cc:1211-1345`). A voter that lags the majority is not a factor
  (`raft_consensus.cc:3910-3920`).
- A storage counts only while it has unflushed data (`invalid_if_no_new_data`,
  `tablet.cc:5039-5053`; `docdb/consensus_frontier.h:246-256`). An idle intents DB does not hold
  the log at its flushed op id.
- GC never deletes the active segment (`log.cc:1765-1766`), keeps the last `log_min_segments_to_retain` (2), and keeps
  a segment until `log_min_seconds_to_retain` (900 s) after it closed, measured from its footer's
  close time (`log.cc:1680-1694, 1729-1750`).
- On the master a segment closes only when it fills. The rollover at flush is requested only by
  the tserver's memory manager (`tserver/tablet_memory_manager.cc:388`, `log.cc:1107-1126`).
  Segments start near `initial_log_segment_size_bytes` (1 MB) and grow
  (`log_util.cc:78-82`, `log.cc:954`).
- The pusher needs the entry at `P` itself: `BuildBatch` reseeds when `LookupOpId(P.index)` is
  NotFound or Incomplete, or differs from `P` (`sys_catalog_pusher.cc:1088-1101`).

**Quiescent marker.**

- `QuiescentMarkerPB` holds `tablet_id`, `op_id`, `hybrid_time`, `monotonic_counter`, `entry_time`
  and `last_segment_sequence_number`. Its contract: every op up to `op_id` is durable in all tablet
  storages, so segments holding only such ops may be absent (`consensus/log.proto:100-115`).
- The log refuses a marker whose `tablet_id` differs from its own (`log.cc:2394-2396`).
- Bootstrap with a marker does not rewrite the WAL (`tablet_bootstrap.cc:568-576`).
- `ApplyQuiescentMarker` raises both persistent op ids and the committed op id to the marker
  (1853-1868).
- `Log::WriteQuiescentMarkerFile` is a static, so it needs no open log (`log.h:470`).

**Sys-catalog behavior of a tablet.**

- `IsSysCatalog` is decided by `primary_table_id` (`tablet_metadata.cc:2268`).
- A participant and an intents DB exist only for sys-catalog or transactional tablets
  (`tablet.cc:898-900, 1536-1538`).
- `auto_flags_manager` is set only on the master (`tablet.cc:954`).
- `restoration_hybrid_time` is set by a sys catalog restore (`tablet_snapshots.cc:1440`,
  `tablet.cc:7115-7120`). Its only use at open is
  `participant->IgnoreAllTransactionsStartedBefore` (`tablet.cc:948-950`).
- The participant loads transactions from the intents DB at start
  (`transaction_participant.cc:1233-1241`) and runs status resolvers (`378-384`).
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
- All are idempotent. `AddTable` on an existing table returns it, including the transactional-DDL
  migration case (`tablet_metadata.cc:1879-1960, 1935-1940`), and `RemoveTable` of a missing table
  only records the op id (1962-1976).
- A write to a cotable missing from the metadata passes `CheckCotablePacking`, which accepts
  NotFound (`tablet_metadata.cc:2524-2533`). So a pushed write to a removed cotable does not wedge
  the copy.
- Re-applying a schema at or below the current version is a no-op (`tablet.cc:3724-3728`,
  `change_metadata_operation.cc:202, 247-248`).

**Superblock** (`tablet/metadata.proto`). These are the fields the fix-up table below decides on:

- `RaftGroupReplicaSuperBlockPB` (186-267): `primary_table_id`, `raft_group_id`, `partition`,
  `tablet_data_state`, `wal_dir`, `kv_store`, `colocated`, `cdc_min_replicated_index`,
  `is_under_xcluster_replication`, `hidden`, `restoration_hybrid_time`, `split_op_id`,
  `split_child_tablet_ids`, `active_restorations`, `cdc_sdk_min_checkpoint_op_id`,
  `cdc_sdk_safe_time`, `hosted_stateful_services`, `is_under_cdc_sdk_replication`,
  `last_flushed_change_metadata_op_id`, `last_attempted_clone_seq_no`.
- `KvStoreInfoPB.kv_store_id` and `KvStoreInfoPB.snapshot_schedules` (147).
- In `TableInfoPB`: `wal_retention_secs` (100) and `cdcsdk_schema_version_boundaries` (97).

**Tserver plumbing.**

- `TSTabletManager::Init` opens every tablet id its FsManager lists (`ts_tablet_manager.cc:769-1125`).
- `FsManagerOpts.server_type` is a path component (`fs_manager.h:107-109`).
- A tablet's files are in four FsManager dirs: `wals/<table>/<tablet>`, `tablet-meta/<tablet>`,
  `data/rocksdb/<table>/<tablet>` and `consensus-meta/<tablet>` (`fs_manager.h:119-127`). The WAL
  dir is under a WAL root, which can be a different filesystem from the data root.
- RocksDB opens with `create_if_missing` (`docdb/docdb_rocksdb_util.cc:665`). Bootstrap of a tablet
  with no SST files and no log segments opens it as a new, empty tablet
  (`tablet_bootstrap.cc:580-590`).
- `TabletPeer::RegisterMaintenanceOps` registers `LogGCOp` and `ResetStaleRetentionBarriersOp`.
  `Shutdown` unregisters them (`tablet_peer.cc:1895-1933`).
- `LocalCatalogServiceImpl` is registered with its own service queue (`tablet_server.cc:1007-1010`).
- `TabletServer::Shutdown` (`tablet_server.cc:1101-1181`), in order:
  - shuts down the maintenance manager (1132);
  - starts the RBS service's shutdown (1160-1162);
  - calls `TSTabletManager::StartShutdown` (1169);
  - shuts down the messenger, which stops the services and fails outbound calls
    (`RpcAndWebServerBase::Shutdown`, 1177; `server/server_base.cc:480-493`);
  - calls `TSTabletManager::CompleteShutdown` (1178). That completes peer shutdown, then shuts down
    the apply, raft, log-sync, flush-bootstrap-state, prepare and append pools
    (`ts_tablet_manager.cc:3101-3145`).

**Retention.** With `enable_history_cutoff_propagation` false, its default
(`tablet_retention_policy.cc:53`), compaction uses `EffectiveHistoryCutoff` (108-124). That is
`now - timestamp_history_retention_interval_sec` (900 s, `common/common_flags.cc:420`) for both
cutoffs (72-75, 242-245), lowered to the provider's cutoff and to the oldest active reader
(247-262).

- With no provider, or a provider whose `cotables_cutoff_ht` is invalid, the cotables cutoff is
  invalid (263-266), and compaction uses the primary cutoff for cotables too
  (`docdb/docdb_compaction_context.cc:1870-1878`).
- `timestamp_syscatalog_history_retention_interval_sec` (4h, 47) is read only in
  `ProposedHistoryCutoff` (130-151), which serves statistics, not compaction.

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
(`log_util.cc:87-100`).

## 3. Proposed design

### Overview

```
tserver start (flag on)
  LocalCatalogCopy::Start
    done file present  -> Open, P := position row (or F_i from the done file)   [PR c]
    otherwise          -> wipe the copy's files, Bootstrap                      [PR a]
  PushCatalogChanges -> LocalCatalogCopy::HandlePush -> serial apply token                [PR b]
```

New `tserver/local_catalog_copy.{h,cc}` owns the copy. `LocalCatalogServiceImpl` forwards pushes to
it. The recording stub under `TEST_local_catalog_record_pushes` stays for the issue-1 tests.

The bootstrap takes an ordinary remote bootstrap checkpoint, which does not give one consistent op
id: the intents DB is complete through `F_i` and the regular DB through `F_r`, in either order. The
copy starts at `P = F_i`. When `F_i < F_r` it applies `(F_i, F_r]` to the intents DB only; otherwise
there is no window. Native transactions in the downloaded intents DB are classified by the source,
re-checked with it while any is open, and settled by the pushes (below).

### Storage: a private FsManager (PR a)

The copy has its own `FsManager` with `server_type = "tserver_local_catalog"`, rooted at the first
data root and the first WAL root.

- It is created once. Its instance files, and so its uuid, survive re-bootstraps. A re-bootstrap
  wipes only the copy's files (Bootstrap step 2): the tablet's four dirs, the done file and the
  settle file. The uuid is the requestor uuid that the source prunes stale sessions by (section 2).
- The done file and the settle file sit in the FsManager's root on the data root, outside the
  tablet's dirs.
- With encryption at rest, it gets the tserver's encrypted env (`SetEncryptedEnv` with
  `NewEncryptedEnv` over the tserver's universe key manager, as `tablet_server.cc:738-740` does).
  The copy holds role password hashes, so it must be encrypted whenever the tserver's own tablets
  are. The master's files arrive as plaintext (section 2), so the copy encrypts them as it writes
  them (`download_env` below). Every file the copy has on disk is then written through an
  encrypted env:
  - downloaded RocksDB files, MANIFEST and CURRENT: `download_env`;
  - superblock and cmeta: the FsManager's encrypted env (section 2);
  - the marker, the done file and the settle file: written by the copy through the same env;
  - the copy's WAL and RocksDB's own writes: `tablet_options.env` and `rocksdb_env` (Open).
  No master WAL segment is downloaded (`download_wal`).

Neither `TSTabletManager` nor an old binary lists it. So the copy is never reported, split, moved or
swept, and after a rollback no old binary opens a sys-catalog tablet as a user tablet.

The local tablet id is a reserved `kLocalCatalogTabletId`, distinct from `kSysCatalogTabletId`, so
none of the special cases in section 2 apply to it.

`RemoteBootstrapClient` gains `RemoteBootstrapClientOptions`:

| Option | Copy | Default (existing callers) |
|---|---|---|
| `source_tablet_id` | `kSysCatalogTabletId`, sent in the request; `tablet_id_` stays the local id. When it differs from `tablet_id_`, `Finish` sets `raft_group_id` and `kv_store.kv_store_id` in `new_superblock_` to the local id before `ReplaceSuperBlock`, whose load would otherwise fail with `Corruption` | same as `tablet_id` |
| `keep_session` | false: the source drops the session and its log anchor when `Finish` ends it | `succeeded_` (`remote_client_base.cc:102`) |
| `download_retryable_requests` | false | as today (`remote_bootstrap_client.cc:255-257`) |
| `download_snapshots` | false: the snapshots component is not added | true (`remote_bootstrap_client.cc:156-158`) |
| `begin_session_timeout` | `local_catalog_begin_session_timeout_ms` (30000), since a copy session flushes before it checkpoints | `remote_bootstrap_begin_session_timeout_ms` |
| `for_local_catalog_copy` | true, sent in the request | false |
| `download_env` | the copy FsManager's `encrypted_env()` | unset: `DownloadFile` writes through `fs_manager().env()` as today |
| `download_wal` | false: no segment is fetched, and the WAL dir is created empty | true |
| `max_session_idle_timeout` | `local_catalog_fetch_idle_timeout_ms` (180000): the client uses the smaller of this and the response's idle timeout for its FetchData timeout and deadline | unset: the response's value (`remote_bootstrap_client.cc:317-319`) |
| `is_cancelled` (constructor) | the copy's stop flag (Lifecycle and shutdown) | unset |
| `data_root_dir`, `wal_root_dir` | the copy FsManager's first data dir and first WAL dir, used when `ts_manager` is null | unset: empty, as today |

The copy calls `Start` with `ts_manager = nullptr`, since `TSTabletManager` does not own it. No
root is then assigned (`remote_bootstrap_client.cc:368-369, 416-422`), and the existing fallbacks
still put the tablet in the copy's FsManager:

- `SetTabletPathByDataPath` with an empty path uses `GetDefaultRootDir`, the server-type dir of the
  first data root (`fs/fs_manager.cc:313-314, 926-927, 1231-1234`), which is the parent of the
  first data dir.
- `CreateNew` with empty roots uses the first data dir and the first WAL dir
  (`tablet/tablet_metadata.cc:1006-1020`).

The WAL disk-space check is lost: `CheckDiskSpace` gets an empty WAL root
(`remote_bootstrap_client.cc:439`), and a `DiskSpaceChecker` with an empty path always reports
enough space (`util/disk_space_checker.cc:68`). The two options pass the roots explicitly, so both
checks run and the paths are the same.

With `download_env` set, `DownloadFile` writes each file to a temp file created by
`download_env->NewTempWritableFile` in the target dir, syncs and closes it, and renames it over the
target. `DownloadFile` already syncs each file before it returns (section 2). The yb encrypted env
encrypts only that kind of new file (section 2), so `NewWritableFile` on the encrypted env would
still write plaintext. A file linked by inode
(`remote_bootstrap_file_downloader.cc:117-129`) is a second name for a file already written this
way. The intents files reach their dir by rename (`MoveChildren`,
`remote_bootstrap_client.cc:776-777`), which keeps them encrypted.

With `download_wal = false`, `DownloadWALs` still recreates the WAL dir and fsyncs its parents
(`remote_bootstrap_client.cc:646-669`), skips the shipped marker and both segment loops, and sets
`downloaded_wal_` as it does after the loops (735). `Finish`'s `CHECK(downloaded_wal_)` (555) then
holds unchanged: the CHECK means the WAL step ran, and with the option it ran and fetched nothing.

### Copy sessions on the source (PR a)

The copy sets `BeginRemoteBootstrapSessionRequestPB.for_local_catalog_copy`. The source honors it
whatever its `enable_local_tserver_catalog` value. For such a session, `CreateSnapshot` does the
following, in order:

1. Refuse if `local_catalog_serve_copy_sessions` is false. Refuse if the participant's loader is
   not complete, because a transaction not yet loaded looks finished (below). Refuse if the
   restore-pending count is non-zero (The checkpoint and a sys catalog restore, below).
2. Flush both DBs synchronously, as `TabletSnapshots::Create` does (`tablet_snapshots.cc:438-444`),
   unless another copy pre-flush started on this master in the last
   `local_catalog_copy_preflush_min_interval_ms` (10000). A pre-flush reserves the interval when it
   starts, and the reservation is rolled back if the flush fails. So a failed pre-flush does not
   suppress the next one, but a concurrent session skips its own pre-flush while one is in flight
   (`remote_bootstrap_session.cc:214-239`).
   This only shrinks `(F_i, F_r]`; correctness does not depend on it.
3. Read the superblock and `last_logged_opid`, and take the checkpoint with the try-lock, as today.
   - `rocksdb::checkpoint::CreateCheckpoint` and `GetLiveFiles` gain an optional out-parameter for
     the flushed frontier. `GetLiveFiles` reads it under the same DB mutex hold that lists the
     files and fixes the manifest size, so it is the frontier recorded in the checkpoint's
     manifest. `DoCreateCheckpoint` returns `F_i` from the intents checkpoint and `F_r` from the
     regular one.
   - Neither is the last applied op nor the live frontier: the flush filter can leave applied ops
     out of a checkpoint (section 2), and a flush can finish after the file list is taken.
   - Before its try-lock, and again after it succeeds, the session checks the snapshot-wait count
     and the restore-pending count (below).
   - A `TryAgain` from `CreateCheckpoint`, which only its read op returns
     (`tablet_snapshots.cc:1456-1457`), becomes a refusal, so `InitBootstrapSession` does not retry
     it. The only `TryAgain` a copy session retries is step 4's superblock change, bounded by
     `rbs_init_max_number_of_retries` (`remote_bootstrap_session.cc:367-376`).
4. Re-read the superblock as today (`remote_bootstrap_session.cc:367-381`). For a copy session the
   re-read runs even when `rbs_init_max_number_of_retries` is 0.
   - The re-read keeps the superblock consistent with the checkpoint. A CHANGE_METADATA applied
     between the first read and the checkpoint changes the superblock and forces a retry.
   - So the superblock holds every CHANGE_METADATA at or below `F_r`.
5. Refuse if `F_i` or `F_r` is unset: a DB that has never recorded a frontier could hold
   unflushed writes of any age, so no start position is safe. The refusal answers
   `LOCAL_CATALOG_COPY_RETRY`, so the copy does not take the source for one that predates PR a
   (`remote_bootstrap_session.cc:241-253`). Then refuse if the restore-pending or snapshot-wait
   count is non-zero (256-266), before the reads of the Raft state below. Also refuse if the
   source's own log does not hold the entry at `F_i`: `consensus->LookupOpId(F_i.index)` fails or
   differs from `F_i`, the pusher's own test (section 2). See "Is `P` in the leader's log?" below.
6. Under the participant's mutex, collect the **open set**: every transaction in the map whose apply
   op id is empty. Then read `R = GetLastAppliedOpId()`, which returns the committed op id
   (`raft_consensus.cc:3922-3925`, `consensus/replica_state.h:312-316`).
7. Answer with `F_i`, `F_r`, `R`, the open set and the source's `NodeInstancePB` (section 6).

The copy session skips two steps of `InitBootstrapSession` that serve only a peer that replays the
shipped WAL or retryable requests (section 2): the remote log anchor on the leader, which sits at
the source's last logged op and so does not hold `F_i` anyway, and `FlushBootstrapState`. It keeps
the local anchor, which costs no I/O and ends with the session.

When `F_i < F_r`, `(F_i, F_r]` is the ops applied between the intents flush and the regular flush
that the checkpoints record; after step 2, about one fsync interval of DDL. `F_i > F_r` happens when
the intents DB flushes alone (section 2), for example after a DDL aborts on an otherwise idle
catalog.

**Refusals.** These all answer the new `RemoteBootstrapErrorPB` code `LOCAL_CATALOG_COPY_RETRY`
instead of `UNKNOWN_ERROR` (`remote_bootstrap_service.cc:282-284`):

- step 1 or step 5;
- a closing RBS service;
- a waiting snapshot op, seen in `CreateRemoteSession`, around the try-lock or at step 5 (below);
- a pending sys catalog restore, seen in `CreateRemoteSession`, at step 1, around the try-lock or
  at step 5,
  or `TryAgain` from `CreateCheckpoint`'s read op (below);
- a failed try-lock (`InternalError`, `tablet_snapshots.cc:1472`);
- `ShutdownInProgress` (`remote_bootstrap_session.cc:314-316`);
- `IllegalState` from exhausted superblock retries (374-376) or from `DoCreateCheckpoint`
  (`tablet_snapshots.cc:1524`).

The copy backs off and tries another master. On any init failure of a copy session, the service
erases the session from `sessions_` by id before it answers, so the failure leaves no session or
log anchor behind. Today such a session stays until it is pruned or expires. A session that a
retry already pruned is absent, and the erase is then a no-op (section 5).

**Sessions the copy abandons.** If the copy's Begin RPC times out, the source can still finish the
init and keep the session, with its checkpoint dir and log anchor, for up to
`remote_bootstrap_idle_timeout_ms`. Three things bound this:

- The requestor uuid is stable across retries (Storage above). After a `TimedOut` Begin the copy
  tries the same master exactly once more, unless it is unreachable. That master's
  `PruneStaleRemoteBootstrapSessionsUnlocked` then evicts the old session. After that, and after
  any other failed attempt, the copy avoids that source for twice
  `local_catalog_bootstrap_retry_max_backoff_ms` and tries another master (Bootstrap, step 4).
- When the copy avoids the master after the retry, it sends that master a best-effort End:
  fire and forget, with a 2 s deadline and no retry (`EndSessionsOnSource`, called from
  `AttemptFailed`, `local_catalog_copy.cc:545-598`, condition at 561). The retry may have been
  refused before `CreateRemoteSession` ran, so its Begin never evicted the first session; or
  its Begin may have timed out again, leaving a second session. The End covers both.
  - The Begin returned no session id, so the End names the session by requestor and tablet:
    `EndRemoteBootstrapSessionRequestPB` gains optional `requestor_uuid` (5) and `tablet_id` (6)
    (`remote_bootstrap.proto:354-355`), and the copy sends an empty `session_id`.
  - If no session has that id and both fields are set, the master ends every session that
    requestor holds on that tablet, through `PruneStaleRemoteBootstrapSessionsUnlocked`
    (`remote_bootstrap_service.cc:506-520`). A request without the fields behaves as before.
  - Accepted residual: an End that reaches the master before the timed-out Begin has registered
    its session ends nothing, and that session lasts until `remote_bootstrap_idle_timeout_ms`.
- The copy's Begin timeout is `local_catalog_begin_session_timeout_ms`, so a slow checkpoint
  rarely trips it.

If the master is unreachable, the stale session ends at idle expiry. Until then it counts against
the session cap (PR c).

**The checkpoint lock and master-to-master RBS.** A copy checkpoint marks itself as the holder of
`create_checkpoint_lock`. It sets an atomic on `TabletSnapshots` after the try-lock succeeds and
clears it before unlocking.

- If a non-copy session's try-lock fails while the holder is a copy checkpoint, it waits on a
  condition variable on `TabletSnapshots`, which the copy checkpoint notifies when it clears the
  holder mark, then tries again. It retries until its deadline, across any number of copy holders:
  at most `local_catalog_noncopy_checkpoint_wait_ms` (2000), and never past 500 ms before its RPC
  deadline. Only a set copy mark makes it wait that long.
- If the lock is held and no copy mark is set, it retries the try-lock every
  `kCopyHolderMarkPollInterval` (5 ms) for `kCopyHolderMarkGracePeriod` (50 ms), which covers a
  copy between its try-lock and its mark. If the mark is still unset after that, the holder is not
  a copy, and the session fails as today. Each wait on a set mark starts a new grace period, since
  another copy can take the lock first (`tablet_snapshots.cc:1404-1450`).
- The waiting thread is the Begin handler's RPC service thread, which already runs the whole
  checkpoint synchronously (section 2), so the wait adds at most 2 s to a thread that a checkpoint
  holds anyway. Nothing polls.
- A copy therefore delays a master-to-master RBS by at most the wait. It fails one only if copy
  checkpoints hold the lock for longer than that. Today any overlap fails it at once.
- With try-lock there is no queue behind the lock. The cap (PR c) bounds concurrent transfers,
  meaning disk reads, checkpoint dirs and log anchors, not waiters.

**The checkpoint lock and snapshot ops.** A snapshot op's apply waits for the lock inside the Raft
apply (section 2). A copy checkpoint therefore delays it, and on the leader it also delays every op
applied after it.

- `TabletSnapshots` gains an atomic count of snapshot ops waiting for or holding the lock, read by
  `SnapshotCreationWaiting()` (`tablet_snapshots.cc:1378-1380`). Despite the name, `Create`,
  `Delete` and the snapshot-dir tombstone all raise it before they lock and lower it after they
  unlock (509, 1328, 974).
- A copy Begin checks the count in `CreateRemoteSession`, before `CheckReadyAsRbsSource`, next to
  the restore check, and refuses with `LOCAL_CATALOG_COPY_RETRY` if it is non-zero, counting
  `local_catalog_copy_sessions_refused_for_snapshot`. The waiting apply holds the lock
  `CheckReadyAsRbsSource` takes (section 2), so a later check would wait for the copy checkpoint.
- A copy session already past `CreateRemoteSession` refuses if the count is non-zero before its
  try-lock. It checks again after the try-lock succeeds, and if the count is then non-zero it
  unlocks at once and refuses.
- So a snapshot apply waits for at most one copy checkpoint: the one that held the lock before the
  count rose. Without the count, try-locks are not ordered behind a blocked `lock()`, and copies
  retrying one after another could keep it waiting.
- Time under the lock is the two in-lock memtable flushes (`checkpoint.cc:84`) of what was written
  after the step-2 pre-flush, the SST hard links and the manifest copy. A copy checkpoint's locked
  section runs under a `LongOperationTracker` at 1 s; other checkpoints get none
  (`tablet_snapshots.cc:1500-1503`). I have not measured it (section 8).

**The checkpoint and a sys catalog restore.** A restore's pause waits for every read op on the
blocking counter, and while it holds, a checkpoint's read op fails with `TryAgain` (section 2).

- `TabletSnapshots` gains an atomic restore-pending count. `RestoreSysCatalogFastPitr` raises it on
  entry, before `RestoreSysCatalogCommon` and so before the restore's flush and pause, and lowers it
  through a scope guard on return. A copy session sees the restore through the count before the
  pause starts.
- A copy Begin checks the count in `CreateRemoteSession`, before `CheckReadyAsRbsSource`, and
  refuses with `LOCAL_CATALOG_COPY_RETRY` if it is non-zero, counting
  `local_catalog_copy_sessions_refused_for_restore`. The restore runs inside its op's apply, under
  the lock `CheckReadyAsRbsSource` takes (section 2), so a later check would wait for the whole
  restore. A Begin that checks just before the count rises waits there until that restore returns.
- A copy session already past `CreateRemoteSession` refuses if the count is non-zero at step 1 and
  before its try-lock. After the
  try-lock succeeds it checks again; if the count is then non-zero, it unlocks, drops its read op
  and refuses.
- The session checks the count once more at step 5. A restore that begins after that check is not
  seen: the session's reads of the Raft state wait for the restore's apply
  (`remote_bootstrap_session.cc:255`), so the Begin can block until its RPC timeout. This window is
  accepted (section 8).
- So the restore's pause waits for at most one copy checkpoint: the one that passed the second check
  before the count rose. Any other copy session holds the read op only until its try-lock fails or
  its check sees the count.
- A copy session that reaches `CreateCheckpoint` during the pause gets `TryAgain` from the read op
  and refuses at once (step 3) instead of spinning. Master-to-master RBS keeps today's behavior.

**Leader as the source.** A copy session on the leader is an ordinary RBS checkpoint plus one
synchronous flush. It does not hold back Raft replication, but a snapshot op applied during its
checkpoint waits for it, and the leader's apply waits with it (above). The leader is the source only
when no follower is reachable, which includes a single-master cluster.

**Against a master that predates PR a.** Such a master ignores `for_local_catalog_copy`. It
checkpoints, anchors its log and answers without `F_i`, `F_r`, `R` or the open set.

- The frontiers could be read from the downloaded manifests, but `R` and the open set exist only on
  the source. So the copy cannot bootstrap from such a master: it ends the session at once.
- The copy retries that master only after `local_catalog_bootstrap_old_master_backoff_ms`
  (600000). At that rate 1000 tservers cause about 1.7 checkpoints per second across the masters;
  at the ordinary 30 s cap it would be about 33.

### Bootstrap (PR a)

Bootstrap runs on the copy's thread. It starts when the copy starts without a done file. It also
starts on a reseed accepted by the push rules (PR b), and on the open-check, re-ask and settle
failures (below).

**Who runs it.** A reseed and a settle re-bootstrap are decided inside an apply-token task (Apply,
PR b). That task must not run Bootstrap: step 1 drains the token, and the task is on it, so it
would wait for itself. The task instead sets the state to kBootstrapping and `bootstrap_requested_`
under `mutex_`, signals the copy's thread, answers BOOTSTRAPPING and returns.

- The push handler reads the state under `mutex_` before it submits to the token, so later pushes
  answer BOOTSTRAPPING without queueing.
- A task already queued checks the state first, and answers BOOTSTRAPPING without applying.
- The copy's thread runs the steps below; its drain in step 1 returns once the tasks that were
  queued have returned. The open-check and re-ask failures happen on the copy's thread, which runs
  the steps directly.

Steps, in order:

1. If the copy is open, quiesce it. Set the state to kBootstrapping under `mutex_`, unless a task
   already did, so new pushes answer BOOTSTRAPPING. Drain the apply token. Unregister the
   maintenance ops. Shut down the tablet
   peer, which also shuts down its log and RocksDB.
2. Wipe, in this order:
   1. Delete the done file and fsync the FsManager root. Delete the settle file.
   2. Rename each of the tablet's six paths (four dirs, the superblock file, and the cmeta
      file) to `<path>.trash.<n>`, fsync each parent, and delete the trash inline.

   The done file goes first, so a crash at any point of the wipe leaves no done file, and the next
   start bootstraps. A start without a done file wipes any of the six paths it finds; leftover
   trash dirs are deleted in PR c's `Init`.
3. Wait for `IsInitDbDone`, through the master admin proxy as `pg_client_service.cc:1064-1073`
   does.
4. Pick the source. Take a follower master when one is reachable, otherwise the leader
   (`MasterClusterProxy::ListMasters` to the leader, with a 5 s timeout). Leadership does not
   matter for the data: the download holds only RocksDB data, which is committed by construction,
   and no WAL is downloaded. Skip a master on the copy's in-memory avoid list: one that predates
   PR a (section 3), one whose last attempt failed (for twice
   `local_catalog_bootstrap_retry_max_backoff_ms`, `local_catalog_copy.cc:472-475`), one demoted
   after an early reseed (below), or one whose frontier was above `R` in step 6.1. If every
   follower is avoided, take the leader even when it is avoided, unless it predates PR a: a
   master that predates PR a is never a source. With no source left, back off.
   - Every failed attempt puts its source on the list (`AttemptFailed`,
     `local_catalog_copy.cc:545-566`), with two exceptions: a `TimedOut` Begin first gets exactly
     one more try on the same master, and a manifest-frontier mismatch retries without avoiding.
     When the retry fails (Begin times out again or was refused before `CreateRemoteSession`
     ran), the copy sends that master a best-effort End as it avoids it (Copy sessions,
     "Sessions the copy abandons").
     The mismatch is flagged in `FixUp` itself (880), not inferred from its `Corruption` status.
     Failures after the download count too: bootstrap or peer start, the pending-apply refusal, a
     load failure or timeout, open-txn wait expiry, a source restart, and a re-ask error.
   - A frontier above `R` keeps its own avoid, `local_catalog_bootstrap_old_master_backoff_ms`
     (889-891). An avoid never shortens an existing one: the later deadline wins (467-470).
5. Call the client's `Start` with the options above. If the response lacks `F_i`, `F_r`, `R`, the
   open-set field or the source instance, the source predates PR a (section 3): end the session and
   try another master. A PR a source refuses rather than answer without either frontier (Copy
   sessions, step 5).
6. Run `FetchAll` and `Finish`. Then do the fix-up, in this order:
   1. Check that the flushed frontiers in the downloaded manifests equal `F_i` and `F_r`, and that
      neither is above `R`. A manifest frontier that differs from the reported one returns
      `Corruption`, and the copy retries from step 2 without counting it or avoiding the source.
      `R` is read after the checkpoint (Copy sessions, step 6), and a flushed frontier is an
      applied op (section 2), so a frontier above `R` means the source broke that rule: log it as
      an error, count `local_catalog_frontier_above_settle`, avoid the source for
      `local_catalog_bootstrap_old_master_backoff_ms`, and retry from step 2. Let
      `L = max(F_i, F_r)`.
   2. Write the quiescent marker at `L` with the local tablet id (`log.cc:2394-2396` requires it),
      through `Log::WriteQuiescentMarkerFile` with the copy FsManager's `encrypted_env()`. That
      writes through `NewTempWritableFile` (`util/pb_util.cc:855`), so the marker is encrypted.
      Its `hybrid_time` is the larger of the two frontiers' hybrid times from the manifests. No
      master WAL is downloaded, and a shipped one need not hold the entry at `L` anyway (section 2).
   3. Apply the superblock and side-file table below.
   4. Fsync the five dirs of the tablet's six paths. Then write the done file with
      `pb_util::WritePBContainerToPath(NO_OVERWRITE, SYNC)` (`util/pb_util.h:440-450`) through the
      encrypted env, and fsync
      the FsManager root. The done file is the commit point: copy files without it are wiped on the
      next start. Its contents:
      ```
      LocalCatalogBootstrapDonePB {
        intents_op_id = F_i; regular_op_id = F_r; settle_op_id = R;
        open_transaction_ids; marker_op_id = L; source_uuid; source_instance;
      }
      ```
7. Open (below). A failure of `Open` after the peer is initialized shuts the peer down first. If
   `Open` or the open check fails, close the copy and retry from step 2 after a jittered
   backoff capped at `local_catalog_bootstrap_retry_max_backoff_ms`.

**The marker and its contract.** `log.proto:100-115` says every op up to the marker is durable in
all storages. The marker belongs to the copy's own log, which has no op at or below `L`: the
downloaded segments are deleted, and local ops start above `L`. The master's ops in `(F_i, L]` are
not ops of that log. The master re-sends them, and they become local ops above `L`. So the contract
holds for the copy's log.

The marker is still needed, because `ApplyQuiescentMarker` raises both persistent op ids to `L`
(`tablet_bootstrap.cc:1853-1861`). A local op whose id is at or below a downloaded frontier would be
skipped at replay for that storage (`tablet_bootstrap.cc:1238-1271`). So `L` must be at least both
frontiers. With `F_i > F_r` and `L = F_r`, the marker would raise the intents op id over the first
local ops, and their external intents would not replay. No master WAL is on the copy, so nothing
above `L` needs covering.

**The marker outside `EnterQuiescentMode`.** The copy writes the marker itself, so none of the
guards in `EnterQuiescentMode` (`tablet_peer.cc:995-1050`) run. Each guards WAL that a marker
replaces, or state that WAL holds. The copy's replaced WAL is the master's, which it never has, so
the copy ignores these flags and opens whatever their values:

- Sys catalog and status tablets are refused there as a matter of scope: the design excludes them
  "since there are few of them" (`architecture/design/docdb-quiescent-tablets.md:146`), not
  for correctness.
- `skip_wal_rewrite = false`: a marker forces in-place replay whatever the flag
  (`tablet_bootstrap.cc:564-570`).
- `force_recover_flushed_frontier`: it empties the persistent state at load (1316-1330). The marker
  is applied after the load (1604, 1654) and raises both op ids to `L` again, so replay still covers
  exactly the local log. Its forced frontier after bootstrap is the last committed op after a
  synchronous flush (612-626), at or above `L`.
- `skip_wal_replay_from_beginning_with_cdc = false`: it disables skipping only when the participant
  has a CDC retain op id (1662-1671). The copy has no CDC stream (fix-up table) to set one.
- Bootstrap-state flush, xCluster/CDC indexes and `wal_retention_secs` protect retryable requests
  and retention held in the replaced segments. The copy downloads no retryable requests and resets
  the rest.
- The committed, pending-config, all-replicated, pending-op, running-transaction and anchor checks
  establish that no op at or below the marker is still needed. The copy's log has none. Native
  transactions are handled by the open check and settling.

`LoadQuiescentMarker` also sets the last appended and synced op ids to `L` and the min replicate
index to `L + 1` (`log.cc:2390-2408`), so the copy's first local op is `L.index + 1` and nothing at
or below `L` is expected in its log. That is what the copy needs.

**The initial position and the window.** `P = F_i` in both orders.

- `F_i < F_r`: the window is `(F_i, F_r]`. Re-applying it to both DBs would write already-flushed
  regular data a second time (the GH#31899 hazard). So batches with `to <= F_r` are applied to the
  intents DB only (Apply, PR b). While `P < F_r`, the copy answers with `regular_op_id = F_r`, and
  the master ends a batch exactly there, so no batch straddles `F_r`.
- `F_i >= F_r`: there is no window, and batches from `P = F_i` are applied to both DBs. That is
  correct only if no op in `(F_r, F_i]` wrote the regular DB, shown next.

**Why every op at or below `F_i` is in the intents checkpoint.** `P = F_i` skips nothing only if
every op at or below `F_i` has made its intents write into the checkpoint. Every op id that stamps
an intents memtable write is an op that had applied when the stamp was taken, intent removal
included: it uses the committed op id, which is read under the lock that the apply loop holds and
moves only past applied ops (Apply order, section 2). An op at or below that stamp therefore wrote
its intents before the stamped write, into the same memtable or an older one, and a flush that
covers the stamp covers older memtables too (section 8). `MayModifyIntentsDbFlushedOpId` raises the
intents op id only when the intents DB has nothing unflushed (section 2), so the same holds there.
The scenario where `F_i` is a removal stamped at committed op 1000 while op 999 is not yet applied
cannot occur: op 1000 is not committed, as a reader sees it, until 999 and 1000 have applied. The
async-write exception adds data under a lower frontier; it never removes it (section 8).

**Why no op in `(F_r, F_i]` wrote the regular DB.** `F_i` was set in one of two ways:

- By `MayModifyIntentsDbFlushedOpId`, to the regular flushed op id at that time (section 2). `F_r`
  is read later and does not decrease, so `F_i <= F_r`.
- By a flush of an intents memtable whose largest op is `M = F_i`. The filter passed it in one of
  its two cases (section 2). In the first, the regular DB had flushed through M, so `F_r >= M`. In
  the second, the regular DB had no data in memory. Ops apply in index order, and M is an applied
  op even when it is an intent removal's stamp (Apply order, section 2). A write op writes the
  regular DB before the intents DB, so every op up to M had made its regular write, and with nothing
  in memory that write was flushed. `F_r` is at least the regular flushed op id at that moment, so
  ops in `(F_r, M]` wrote nothing to the regular DB.

One write escapes this. A large apply writes the regular DB in chunks after its APPLY op, under that
op's id. Until it finishes it keeps `kTransactionApplyState` in the regular DB, which the loader
reports as a pending apply, and the open check fails (section 2).

**Is `P` in the leader's log?** The first push reseeds unless the leader's log still holds the entry
at `P = F_i` (section 2). A copy whose next checkpoint returns the same old `P` would download and
reseed every cycle.

- On an idle intents DB that does not happen by default. The pre-flush (Copy sessions, step 2)
  flushes the regular DB, and its flush listener raises the idle intents DB's op id to the regular
  one (section 2). While the intents DB has unflushed data, its flushed op id is a GC factor on
  that master, which keeps it. So `F_i` is at most one flush behind on an idle intents DB, and otherwise
  held by GC. On the master a segment closes only when full, and one closed less than 900 s ago is
  kept.
- It can happen when `advance_intents_flushed_op_id_to_match_regular` is false on the source:
  `F_i` then stays at the last intents flush, which no factor holds, while regular writes fill and
  close segments.
- It can happen when the source is a follower whose applied index is below the leader's GC floor.
  The leader's floor ignores a lagging voter (section 2), and `GetServingTablet` has no leadership or
  lag check (`catalog_manager.cc:12035-12061`).

Two measures cover these:

- The source refuses when its own log lacks the entry at `F_i` (Copy sessions, step 5). On the
  leader that is the pusher's own test, so a copy from the leader is never reseeded for this. On a
  follower it is necessary but not sufficient.
- An **early reseed**, accepted while `P` is still the initial position and nothing has been
  applied since open, whose `reseed_reason` is LOG_GONE or ENTRY_MISMATCH (or unset), means the
  leader's log lacked `P`. The copy puts the done file's `source_uuid` on the avoid list for
  `local_catalog_lagging_source_backoff_ms` (600000) and counts `local_catalog_early_reseeds`. The
  next bootstrap takes another follower or the leader (step 4). A lagging follower therefore costs
  one download per backoff, not one per cycle. A reseed for a restore entry (RESTORE) is not a
  lagging source and demotes nothing (below).

With the flag false on every master and no DDL, the leader keeps refusing until a DDL writes the
intents DB. The copy backs off, the tserver keeps using the master's catalog, and each refusal
costs the source one checkpoint and no transfer.

**After a catalog restore.** A restore writes only the regular DB (section 2), so a checkpoint
taken after it can have `F_r` at or above the restore entry and `F_i` below it. Pushes from
`P = F_i` reach the `RESTORE_SYS_CATALOG` entry, and the pusher reseeds there (section 2). That
reseed is correct, because the restore's rows are not in the log, but the copy must not read it as
a lagging source.

- The pusher sets `reseed_reason = RESTORE` on it (Master side). The copy re-bootstraps without
  demoting the source, after the ordinary jittered backoff, and counts
  `local_catalog_restore_reseeds`.
- Convergence depends on `F_i` passing the restore entry, and that depends on
  `MayModifyIntentsDbFlushedOpId`. On the master `can_advance_intents_flush_op_id_` stays true,
  because the master writes no external intents (section 2). With
  `advance_intents_flushed_op_id_to_match_regular` at its default, the next copy session's
  pre-flush flushes the intents DB, and if that flush has finished when the regular flush's
  listener runs, the listener raises the intents op id to the regular one
  (`tablet.cc:721-733, 5163-5215`; section 8, question 1). The next `F_i` is then at or above the
  restore.
  So a restore costs a copy at most one extra download in the common case.
- With the advance flag false, `F_i` moves only when a DDL's intents flush. Until then each attempt
  downloads and is reseeded again, at one attempt per backoff, as in the refusal case above. The
  source cannot refuse this case cheaply: it would have to scan its log over `(F_i, F_r]` for a
  restore entry.
- The fix-up keeps the downloaded MANIFESTs as they are, so the restore's per-database hybrid-time
  filter stays on the same SSTs, and the copy hides the same rows in them as the source does. Step
  6.1 reads the frontiers' op ids and hybrid times only. `restoration_hybrid_time` is still reset
  (fix-up table).

**Fix-up of what remote bootstrap installs.**

| Item | Action | Reason |
|---|---|---|
| `primary_table_id`, `partition`, `colocated`, `kv_store.tables` | keep | sys catalog identity and schemas; `IsSysCatalog()` must be true |
| `wal_dir`, `kv_store.rocksdb_dir`, `kv_store.tier_paths` | already local (the client rewrites them, `remote_bootstrap_client.cc:332, 484, 508-525`) | local dirs |
| `raft_group_id`, `kv_store.kv_store_id` | rewrite to the local id in `Finish`, through `source_tablet_id` | the client copies them from the source; `ReplaceSuperBlock`'s load refuses a foreign `raft_group_id` (`tablet_metadata.cc:1408-1413`) |
| `tablet_data_state` | keep (READY after `Finish`) | the done file, not this field, is the commit point, because the fix-up runs after `Finish` |
| `last_flushed_change_metadata_op_id` | set to `L` | The source's value can be above `L`: the superblock is read after the pre-flush and holds every CHANGE_METADATA applied by then, while `L` is a flushed frontier, and a CHANGE_METADATA writes no RocksDB data that would raise it. Kept, it can sit above the copy's first local CHANGE_METADATA ops in term or index. Their apply assigns the lower id (`tablet_metadata.cc:2895-2902`), and the superblock flush then fails `flushed <= applied` (1524-1529); replay compares the index alone (`tablet_bootstrap.cc:1217-1221`). At `L`, load sets the applied id to `L` as well (`tablet_metadata.cc:1497-1504`), every local op is above it, and the master re-sends each CHANGE_METADATA above `L`, which is idempotent (section 2) |
| `restoration_hybrid_time`, `active_restorations` | reset | only the participant uses them, for native transactions (`tablet.cc:948-950, 7131-7133`). An in-place restore on the copy would set its own (section 8) |
| `kv_store.snapshot_schedules` | reset | the master's PITR schedules; they must not pin retention or WAL GC on the copy |
| `wal_retention_secs` (every table) | reset to 0 | xCluster/CDC retention of the master's tablet |
| `cdc_min_replicated_index`, `cdc_sdk_min_checkpoint_op_id`, `cdc_sdk_safe_time`, `is_under_cdc_sdk_replication`, `cdcsdk_schema_version_boundaries`, `is_under_xcluster_replication` | reset to defaults | they describe the master's streams; the copy's own applies set `is_under_xcluster_replication` again (`tablet.cc:2391-2460`) |
| `hosted_stateful_services` | reset | none run on the copy |
| `split_op_id`, `split_child_tablet_ids`, `hidden`, `last_attempted_clone_seq_no` | keep | unset on the sys catalog; harmless |
| RocksDB MANIFESTs, with their SST frontiers and any per-database hybrid-time filter | keep | the filter is how a restore hides newer rows of a database (section 2); the copy must hide the same rows |
| cmeta | rewrite | single voter, the copy FsManager's uuid; `current_term >= L.term`, so local op ids sort above `L` |
| quiescent marker | write | at `L`, local tablet id |
| WAL segments | not downloaded (`download_wal = false`) | never replayed, and would land unencrypted |
| retryable-requests file | not downloaded | it describes the master's client requests |
| snapshot dirs | not downloaded | master PITR snapshots |

### Open (PR a)

`Open` builds `TabletInitData` and `BootstrapTabletData` the way `TSTabletManager::OpenTablet` does
(`ts_tablet_manager.cc:2603-2935`), with these differences:

- `is_sys_catalog = true`.
- No snapshot coordinator and no auto flags manager.
- The tserver metric registry, under `kLocalCatalogTabletId`.
- `tablet_options.env` is the copy FsManager's `encrypted_env()`, so the copy's log segments are
  encrypted (section 2), and `tablet_options.rocksdb_env` is `TabletServer::GetRocksDBEnv()`.
- The participant runs in **private-copy mode**. It never contacts a coordinator: there is no
  abort-check poller, no status resolution, and no cleanup driven by status. It only owns the
  intents DB.

The peer is not in `TSTabletManager`'s map, heartbeats or reports. `Open` calls
`TabletPeer::RegisterMaintenanceOps` with the tserver's maintenance manager, which gives WAL GC and
stale-barrier reset (PR b; see the test). Shutdown and reseed unregister them through
`TabletPeer::Shutdown`.

The copy's WAL holds only its own ops, which are writes and CHANGE_METADATA. No master segment is
downloaded, and the pusher never sends a
CHANGE_AUTO_FLAGS, CHANGE_CONFIG or SNAPSHOT op, because `PopulateXClusterRecords` skips them
(`xcluster_producer.cc:303-334`). So neither AutoFlags DFATAL (`tablet_bootstrap.cc:1125-1131`,
`tablet.cc:7268-7275`) is reachable on the copy.

### Native transactions at the checkpoint (PR a: the open check; PR b: settling)

The participant loads every native transaction whose metadata is in the downloaded intents DB
(section 2). Only the source knows their outcomes, and the pushes do not settle all of them,
because an abort leaves nothing in the WAL that the pusher sends (section 2).

**What the source's classification means.** For a transaction `T` with metadata in the checkpoint's
intents DB:

- **`T` is in the open set** (in the map, with an empty apply op id). It may be running, or aborted
  but still in the map. That covers `running_requests_`, a queued graceful cleanup, or a `WasAborted`
  mark that a later commit can still overturn (section 2). Its APPLY, if any, was not applied at
  the scan, so it is above the applied index then, which is at least `F_r` because a flushed op
  is applied. It can still be at or below `R`: `R` is read after the scan (step 6), so the APPLY
  can be applied between the two.
- **`T` is not in the open set** (absent from the map, or in it with an apply op id). It is
  finished:
  - if committed, its APPLY was applied before step 6, so `A <= R`;
  - if aborted, it was removed by a cleanup, and no APPLY follows (section 8).

The source never decides that a transaction's intents can go. It only bounds where its APPLY can be.

**Why `R` is the committed op id.** `R` must be at or above the APPLY of every finished
transaction. Each such APPLY was applied on the source before the scan, and `R` is read after it.
On a peer every op at or below a committed op id that a reader sees is already applied (section 2),
so `R` is this peer's applied position, on a follower or the leader, and bounds every APPLY the
peer applied. Nothing needs an open transaction's APPLY above `R`: an open id keeps the copy
re-asking until an answer reports it finished, and that answer's `R` bounds it.
`GetAllAppliedOpId` is not used: it is the minimum over all peers, kept by the leader's queue
(`consensus_queue.cc:1300-1309, 1788-1790`), so it can be below an APPLY this peer applied, and a
follower source does not maintain it.

**The open check (PR a).** After the peer starts, the copy waits for the participant's
`PrivateCopyLoadFinished()`, which `LoadFinished` sets last, after the pending-apply flag and the
loaded ids (`transaction_participant.cc:1977-1987`, `local_catalog_copy.cc:1070-1090`). The wait
is bounded by `local_catalog_open_txn_wait_ms`. A failed load is an error: the copy wipes and
re-bootstraps. The copy then takes the ids the participant loaded. It stays in kOpening throughout.

1. If the loader found a pending apply, the check fails (Bootstrap step 7). Part of that
   transaction's regular writes are missing, and its intents in `(F_i, A)` would arrive as external
   intents. The source cannot catch this case: `UpdateAppliedTransaction` sets a large apply's
   apply op id while the apply is still running (section 2), so the transaction is never in the
   open set. The check on the copy must stay.
2. If no loaded id is in the done file's open set, the loaded ids are the **finished set**, and `R`
   is the done file's `settle_op_id`.
3. Otherwise the copy re-asks the source (below) until no loaded id is open. The finished set is
   then every loaded id, and `R` is the last answer's.
4. Write the **settle file**, `LocalCatalogSettlePB {finished_transaction_ids; settle_op_id = R}`,
   with `NO_OVERWRITE, SYNC`, through the encrypted env. The copy then serves, unsettled until P
   reaches `R`.

**Re-asking the source (PR a).** The copy calls the new session-less
`RemoteBootstrapService.GetLocalCatalogTransactionState` on the done file's source master.

- Request: `tablet_id` (`kSysCatalogTabletId`) and the loaded ids still open: first those in the
  done file's open set, then those the last answer reported open.
- On the source, gated by `local_catalog_serve_copy_sessions`: take the sys catalog tablet as
  `GetServingTablet` does, with no leadership check. Under the participant's mutex, pick the ids
  that are in the map with an empty apply op id. Then read `R = GetLastAppliedOpId()`, as in step 6
  of a copy session.
- Response: the still-open subset, `R`, and the source's `NodeInstancePB` (`permanent_uuid`,
  `instance_seqno`; `common/wire_protocol.proto:118-126`).

The copy then does one of these:

- It re-bootstraps if the instance differs from the done file's, or if the call fails with no such
  method (`rpc/messenger.cc:539`), NotFound, or any other non-retryable error. A restarted source has
  rebuilt its map from its intents DB, so the done file's open set no longer describes it.
- Otherwise it keeps the answer's `R` and the still-open ids. `R` only grows on one instance. Every
  id reported finished has its APPLY, if any, at or below the `R` of that answer, so the last `R`
  bounds them all.
- It backs off from 200 ms, doubling to 5 s, between calls. It re-bootstraps once
  `local_catalog_open_txn_wait_ms` (300000) has passed since the download. Keeping the bound below
  the masters' log retention (`log_min_seconds_to_retain` on the masters, 900 s by default,
  `log.cc:112`) is a deployment requirement: otherwise a master may GC the ops after `F_i` that
  the copy needs. The tserver does not check it, because the tserver's own
  `log_min_seconds_to_retain` is not the masters' (section 8).

While it re-asks, the copy answers BOOTSTRAPPING, applies nothing, and keeps `P = F_i`. `R` and the
finished set are fixed before the first batch is applied, so the settle rules never see them move.
A leader change does not matter, because the answer describes the source's own map. Only a restart
of the source does.

Why a session-less call on the existing service:

- It holds no checkpoint dir, log anchor or cap slot, and nothing on the source expires. A session
  would hold all three and expire after `remote_bootstrap_idle_timeout_ms` (3 min once promoted,
  section 2).
- Every master registers the service (`master/master.cc:348-352`), followers included, and the copy
  serving flag already gates it.
- A master without the method answers no such method, which maps to a re-bootstrap.

**What re-asking resolves, and what it does not.**

- It resolves an open-set transaction that aborts, on a leader or a follower source: the cleanup
  reaches every replica, and one it misses drops the transaction after its abort check (section 2).
- It does not avoid a download for one that commits. A transaction open at the scan has its APPLY
  above `F_r`, so the push that carries it makes the copy re-bootstrap (Settling).

So a copy downloads once per attempt in which some DDL spans the checkpoint: its first write at or
below `F_i` and its APPLY above `F_r`. With DDL arriving at rate lambda and lasting d, an attempt
fails with probability about `p = 1 - exp(-lambda * d)`, and a copy needs `1 / (1 - p)` downloads on
average. Under DDL that overlaps continuously, p approaches 1: the copy keeps re-downloading at one
download per backoff and never serves wrong data, but it does not converge. A bound that holds
under any DDL load needs either issue 9a, which applies a spanning transaction's native intents on
the copy, or re-staging from that transaction's first write, which needs a first-write op id that
`RunningTransaction` does not keep (section 2).

This limit is accepted for PR a. The copy keeps retrying with backoff, and the tserver keeps using
the master's catalog meanwhile, so overlapping DDL delays the copy and nothing else. Issue 9 (native
apply on the copy) removes the limit (section 4). While the copy has not opened:

- `local_catalog_bootstrap_attempts` counts downloads, and `local_catalog_open_txn_rebootstraps`
  counts re-bootstraps caused by a transaction open at the checkpoint: a settle re-bootstrap or an
  expired re-ask;
- after each failed attempt the copy logs the attempts, the time since the first, and the last
  cause. The re-ask loop logs no progress.

**Settling (PR b).** While unsettled, for each accepted batch:

- `to <= F_r` (the window, only when `F_i < F_r`): APPLY records are dropped (Apply step 3). Every
  APPLY there is already in the regular DB.
- `from >= F_r`: if the batch holds an APPLY whose transaction id is in the finished set, the copy
  does not apply the batch. It answers BOOTSTRAPPING and re-bootstraps.
  - That APPLY is in `(F_r, R]`.
  - The external apply would see only the intents pushed after `F_i`, not `T`'s native intents, so
    rows would be lost.
- After the batch with `to >= R` is applied, the copy removes the native intents of every
  transaction in the finished set through the participant, then marks itself settled.
- The removal is not WAL-logged. A crash before the intents DB flushes brings the native intents
  back, so the copy reopens unsettled and settles again at Open (Restart).

The deletion is safe for each kind of finished transaction:

| `T` | Where its rows are | Its APPLY seen in a push |
|---|---|---|
| committed, `A <= min(F_i, F_r)` | regular DB | none (`A <= P`) |
| committed, `F_i < A <= F_r` (only when `F_i < F_r`) | regular DB | dropped in the window |
| committed, `F_r < A <= F_i` | cannot happen: an APPLY writes the regular DB (Bootstrap) | |
| committed, `A > max(F_i, F_r)` | not on the copy | re-bootstrap before the batch applies |
| aborted | none | none |

The copy therefore deletes native intents only for a transaction that is either aborted or whose
rows are already in its regular DB. That holds whether or not the transaction is still in the
source's map.

A re-bootstrap from settling needs a DDL with intents at or below `F_i` whose APPLY is above `F_r`:
one running at the checkpoint (above), or one that commits in `(F_r, R]`. `F_r` can trail the last
applied op by one WAL fsync interval (`interval_durable_wal_write_ms`, 1000, or 1 MB of log;
`log_util.cc:87-100`), because the in-lock flush skips unsynced ops (`tablet.cc:1107-1135`). So
`(F_r, R]` spans about a second plus the checkpoint time.

The finished set's native intents are visible as provisional records until the copy settles. Issue
3 must not serve reads from an unsettled copy (section 8).

### Answers (PR a: BOOTSTRAPPING; PR b: the rest)

| State | Answer |
|---|---|
| kAbsent, kBootstrapping, kOpening | BOOTSTRAPPING with `applied_op_id = {0,0}` |
| open, PR a only | NO_COPY (there is no apply yet) |
| kServing (PR b) | the rules below |
| kStopped | `ServiceUnavailable` |

The master treats a BOOTSTRAPPING target as not caught up. It sends it no reseed and nothing else in
that cycle, and counts it in `local_catalog_push_targets_bootstrapping`. Such a target keeps timer
cycles from being skipped (`sys_catalog_pusher.cc:802-803`). The first push after open therefore
waits up to one timer cycle, 60 s by default; issue 8's floor request is the general fix.

kServing rules, checked in this order. `P` is the position, `S_c` the copy's safe time, and `T` the
highest `leader_term` the copy has seen (in memory).

| Request | Action | Answer |
|---|---|---|
| probe (`from == to`, term -1) | none | OK if `P.index >= to.index`, else GAP |
| `reseed_required`, `leader_term < T` | none | OK |
| `reseed_required`, `from == P` | Bootstrap | BOOTSTRAPPING |
| `reseed_required`, `from != P` | none | OK |
| `from == P`, `from < F_r < to` | none | GAP |
| `from == P`, a CHANGE_METADATA record with other records in the batch | none | GAP |
| `from == P`, unsettled, holds an APPLY of the finished set, `from >= F_r` | Bootstrap | BOOTSTRAPPING |
| `from == P` | apply, `P = to` | OK |
| `to <= P` | none | OK |
| otherwise | none | GAP |

Every answer carries `P` and `S_c`, plus `regular_op_id = F_r` while `P < F_r`.

Every push raises `T` to its `leader_term`. Any batch that carries `safe_time` and is accepted, or
has `to <= P`, raises `S_c`. That is safe because S certifies that every commit at or before S is at
or before `to <= P`.

After a restart `T` is unset, so any reseed is accepted. `S_c` is unset until the first push that
carries a safe time.

### Apply (PR b)

Pushes are applied in order on one serial `ThreadPoolToken` of the copy's own apply pool
(Lifecycle and shutdown). The RPC handler submits and returns; the task answers.

1. Update the local hybrid clock to the batch's max record time and to `safe_time`.
2. Feed the records to an `XClusterWriteImplementation`. Take the request for the source tablet,
   set `tablet_id = kLocalCatalogTabletId`, and add the **position row**:
   - a write pair under a reserved key in the sys.catalog primary table (a reserved entry type);
   - value `{P = to, S = safe_time or the previous S}`;
   - `external_hybrid_time` set to the local clock's now, so a later row always wins.
3. If `F_i < F_r` and `to <= F_r` (the window), apply the batch's records to the intents DB only:
   - drop the batch's non-transactional write pairs and APPLY records;
   - keep the staged external intents, which the checkpoint's intents DB lacks;
   - keep the position row. It is a local write, not master data, and goes to the regular DB in the
     same local op as the staged intents.

   Staged intents of transactions whose APPLY falls in the window stay behind. Nothing applies
   them, and the intents compaction filter drops them after `external_intent_cleanup_secs`
   (section 2).

   Re-pushing window batches after a restart is safe. The recovered P is the `to` of the last
   window op that replay restored, since its position row is in that op, and the master re-sends
   only batches above it. Replay runs a transactional write op only above the copy's intents
   flushed op id, and its regular-DB part only above the regular flushed op id
   (`tablet_bootstrap.cc:1166-1180, 1247-1266`). The two DBs cannot split an op: the intents DB
   flushes a memtable only when the regular DB's flushed index is at or above the memtable's
   largest op index, or the regular DB has no unflushed data (`Tablet::IntentsDbFlushFilter`,
   `tablet/tablet.cc:1155-1258`; `IntentsDbFlushFilterState::HasNewData`, 1081-1089). So an op
   whose staged intents are flushed has its position row flushed too, and no window batch at or
   below the recovered P is staged twice. The same holds outside the window: an op that replay
   skips because its intents are flushed also has its regular-DB pairs flushed.
4. Submit the request as one `WriteQuery` to the copy's peer and wait for it to apply. A batch with
   no records is a write of the position row alone.
5. A CHANGE_METADATA record is applied as its own `ChangeMetadataOperation`, built from
   `change_metadata_request` with the tablet id rewritten. A write of the position row alone
   follows it. The pusher sends such a record alone in its batch (Master side), so a batch's
   writes and a CHANGE_METADATA are never split across two local ops under one `to`.
   - Without that, a batch of writes followed by a CHANGE_METADATA needs two local ops, and records
     carry no op ids (section 2), so no position between them can be recorded. A crash between the
     ops would either lose the CHANGE_METADATA (the position row with the writes says `to`) or
     re-apply the writes (it says `from`), which can shadow a repacked row (GH#31899, section 2).
   - In the window it is applied too. The superblock already holds it (Copy sessions, step 4), and
     add-table and remove-table are idempotent (section 2).
6. Under `mutex_`, set `P = to` and raise `S_c`. If unsettled and `P >= R`, settle.

The rows and the position row are in one local Raft op, so they are durable together.
`durable_wal_write` is not needed: a flush never gets ahead of the fsynced WAL (section 2). A power
loss drops a WAL tail together with its position rows, and the master re-sends from the recovered P.

### Restart (PR c)

1. Start the FsManager and delete trash dirs.
2. If there is no done file, run Bootstrap.
3. Otherwise Open. Wait until the peer has applied its last logged op: committed ops replay at
   bootstrap, and the single voter commits the rest once elected.
4. Verify the files against the done file. If either DB has no flushed op id, or the intents one is
   below `F_i` or the regular one below `F_r`, the files do not match the done file: wipe and
   bootstrap. Bootstrap would otherwise open missing RocksDB dirs as an empty tablet (section 2).
   A failed Open is handled the same way.
5. Set `P` from the newest position row, or from the done file (`F_i`) if there is none. Take `F_r`
   from the done file. `S_c` and `T` stay unset.
6. Without a settle file, the classification never finished: run open-check steps 2-4 again. The
   re-ask goes to the done file's source and re-bootstraps if that source has restarted.
7. With a settle file, take the finished set and `R` from it. A loaded id outside the finished set
   means the files do not match it: re-bootstrap.
   - `P >= R` and some id is loaded: a crash undid the removal of the previous settle. Remove their
     native intents now, before the copy serves.
   - `P < R`: the copy is unsettled and settles as before.

Apart from step 6's re-ask, the master is not contacted. The new lease epoch makes the pusher
probe the copy.

Restarting before settling needs no extra state:

- A batch that would have caused the re-bootstrap was never applied, so `P` is below it, and the
  master re-sends it.
- A copy that settled before a crash can have the finished set's native intents back; step 7
  removes them before it serves.

Replay leaves both DBs holding every op in the local WAL (section 2). The position row lives in the
regular DB in the same op as the rows, so the recovered P is exact: never ahead of the data and
never behind it.

One thing can be re-applied. A CHANGE_METADATA op and the position-row write after it are two local
ops. A crash between them makes the master re-send the CHANGE_METADATA. That is harmless, because
add-table and remove-table are idempotent (`tablet_metadata.cc:1879-1976`).

### Lifecycle and shutdown (PR a; the apply pool in PR b)

`TabletServer` owns `LocalCatalogCopy`. It is created after `TSTabletManager::Init`, because its
peer uses that manager's pools, and started before the local catalog service accepts calls. A
failed `LocalCatalogCopy::Init` does not stop the tserver: it logs, counts
`local_catalog_copy_init_failures`, and the tserver runs without the copy.
`Init` only opens or creates the FsManager (`local_catalog_copy.cc:290-319`); it never
inspects the done file, the settle file, or the tablet dirs. All disk-state-dependent
decisions happen in the copy's thread.

| Resource | Owner | Ends |
|---|---|---|
| the copy's thread (bootstrap, open check, re-ask) | copy | joined in `CompleteShutdown` |
| the apply pool (one thread) and its serial token | copy | drained in `StartShutdown`, pool shut down in `CompleteShutdown` |
| the pools the peer runs on, as `TSTabletManager::OpenTablet` passes them | `TSTabletManager` | its `CompleteShutdown`, after the copy's (section 2) |
| the peer's maintenance ops | the tserver's maintenance manager | unregistered by `TabletPeer::Shutdown`; the manager stops earlier (1132), as for user tablets |
| messenger and the YBClient's proxy cache (Begin, FetchData, re-ask, `IsInitDbDone`, `ListMasters`) | server | `RpcAndWebServerBase::Shutdown` |
| the copy's `FsManager` | copy | destructor |

The copy holds `peer_` under `mutex_`. Whoever takes it out under `mutex_` shuts it down: the
copy's thread at a reseed, or `StartShutdown`. Nobody else touches it.

**`StartShutdown`**, called from `TabletServer::Shutdown` after the RBS service's shutdown starts
and before `TSTabletManager::StartShutdown` (section 2):

1. Under `mutex_`, set the state to kStopped and the stop flag, and notify the copy's thread's
   condition variable. New pushes answer `ServiceUnavailable`. A queued apply task checks the
   state first and answers `ServiceUnavailable` without applying.
2. (PR b) Wait for the apply token to drain. At most one task is applying; it finishes its
   batch on a live peer and answers while the messenger still runs, so the push RPC gets a
   real answer.
3. Take `peer_` and start its shutdown, which fails pending local ops.

After step 1 the copy's thread starts no new master RPC; it checks the stop flag before each one.
It takes the YBClient, for its proxy cache and master leader address, through `client_future()`
with a bounded wait that checks the flag, because `client()` blocks until the client is built
(`server/async_client_initializer.cc:91`). `ListMasters` is a `MasterClusterProxy` call on that
proxy cache with a 5 s timeout. The client is built on the server messenger
(`db_server_base.cc:56-58`, `async_client_initializer.cc:96`), so an RPC in flight fails when the
messenger shuts down, and otherwise ends at its deadline.

**`CompleteShutdown`**, called after `RpcAndWebServerBase::Shutdown` and before
`TSTabletManager::CompleteShutdown`:

4. Join the copy's thread. It checks the stop flag between bootstrap steps, before `Open`, before
   the peer starts, and in every backoff and re-ask wait, which wait on the condition variable
   rather than sleeping. A Begin, FetchData or re-ask RPC in flight has failed by now, because the
   messenger is shut down. A `ListMasters` in flight has failed or ends at its deadline. `FetchAll`
   also polls the stop flag through `is_cancelled` (section 2).
5. Complete the peer's shutdown, including a peer the thread opened after step 3. Shut down the
   apply pool.

Why two halves: step 2 needs the messenger to answer the push, and step 4 needs it gone to end an
RPC in flight, which can otherwise wait up to the source's idle timeout (section 2). The peer's
pools stay up until `TSTabletManager::CompleteShutdown`, after step 5.

A copy stopped mid-bootstrap leaves at worst files without a done file, which the next start wipes
(Bootstrap step 2). A copy stopped mid-apply has either applied the batch with its position row or
not (Apply).

**At a reseed** the same rules hold on a smaller scale. Bootstrap step 1 drains the token on the
copy's thread, and the re-ask runs only on that thread, so no re-ask is in flight during a wipe.
Push handlers never touch the peer: they read the state under `mutex_` and submit.

**Blacklisting.** Blacklisting changes the master's load-balancing decisions but does not
revoke the tserver's lease, remove it from the heartbeat target list, or affect the copy.
The copy continues to receive pushes and remains open. When a blacklisted tserver is later
removed and replaced, the replacement starts with no done file and bootstraps from
scratch -- the normal path.

### Retention (PR c)

`LocalCatalogAllowedHistoryCutoff` returns `now - timestamp_syscatalog_history_retention_interval_sec`
for both the primary and the cotables cutoff. The tablet takes the minimum of it and
`now - timestamp_history_retention_interval_sec` (section 2), so at the defaults both are
`now - 4h`.

Before PR c the copy has no provider. History on it, cotables included, is kept back to
`now - timestamp_history_retention_interval_sec` and to its oldest active reader, and no further
(section 2). Nothing the copy relies on before PR c depends on it: the re-apply argument below does
not, and nothing reads the copy before issue 3.

No safe-time bound is needed. A re-applied suffix writes each storage only with ops that never
reached that storage: the window keeps `(F_i, F_r]` out of the regular DB. So no re-applied version
sits under data that compaction has already seen.

### Master side (PR b and PR c)

- **The window end (PR b).** The pusher keeps each target's `regular_op_id` from its last answer.
  `BuildBatch` ends a batch when the cursor reaches it, as it does at E
  (`sys_catalog_pusher.cc:1211-1216`). The value is dropped once the target's `P` reaches it.
- **A CHANGE_METADATA alone in its batch (PR b).** When the next entry is a CHANGE_METADATA and the
  batch already holds records, `BuildBatch` ends the batch at the previous entry without converting
  it (`sys_catalog_pusher.cc:1197-1217`). The next batch then starts at the CHANGE_METADATA and ends
  after it, as today. Entries that convert to no record (other op types, section 2) may precede it
  in either batch. The copy needs this for a crash-safe apply (Apply, step 5).
- **The reseed reason (PR b).** Every reseed carries `reseed_reason`: UNKNOWN_TERM, ENTRY_MISMATCH,
  INDEX_ZERO, LOG_GONE or RESTORE, one per `BuildBatch` cause (section 2). Only the copy's early
  reseed reads it (Bootstrap).
- **The slot key (PR b).** Slots are keyed by `(from, window end)`, with an unset end for a target
  that has no window, instead of `from` alone (`sys_catalog_pusher.cc:386-428`). A batch built to
  end at one copy's `F_r` would straddle another copy's `F_r`, or stop short for a copy with no
  window. Copies at the same `P` with different window ends therefore get separate batches.
- `for_local_catalog_copy` (PR a) also marks the sessions the cap counts (PR c).
- `local_catalog_max_concurrent_rbs_sessions` (default 16, PR c) caps copy sessions per source
  master. It counts sessions that are still transferring; with `keep_session = false` a session
  ends with its download. Stale sessions (Copy sessions, above) count until pruned or expired.
- A master that is the source of any non-copy session (master replacement, a lagging master)
  refuses new copy sessions (PR c).
- A refusal uses `LOCAL_CATALOG_COPY_RETRY` from PR a. The copy backs off and tries another master.

Expected sys catalog size is roughly 12 MB of catalog rows per database plus the master's own
metadata. That is extrapolated from the CREATE DATABASE volume in the broader design (5.6, 10.2), not
measured. The source's 256 MB/s budget is split across its sessions (section 2). With 16 copy
sessions each gets 16 MB/s, so a 1 GB catalog takes about 64 s per copy, and 1000 copies take about
65 minutes of one master's budget. Two follower sources halve that.

**Source cost per copy session (PR a).** On the source master, one copy session costs:

- one checkpoint dir of hard links, and a log anchor at the earliest needed index for the
  transfer (section 2), both dropped when `Finish` ends the session;
- the step-2 pre-flush, at most once per `local_catalog_copy_preflush_min_interval_ms`, and the two
  in-lock memtable flushes of the checkpoint (`checkpoint.cc:84`). Each writes one SST only when
  its memtable holds data;
- no remote log anchor RPC to the leader and no retryable-requests flush (Copy sessions, above);
- the transfer, at its rate share.

PR a re-bootstraps on every tserver restart (PR split). A rolling restart of N tservers therefore
runs N copy sessions spread over the masters. On a catalog with no DDL during the restart, the
first session's flushes empty the memtables, and later ones write an SST only for what the master
wrote since through its own sys catalog writes. Under DDL, each session writes up
to four small SSTs, two from the pre-flush (rate-limited) and two from the in-lock flushes. So the
bound is about `2 * N` in-lock SSTs plus two per pre-flush interval, on the masters together, over
the restart. Compaction merges them; I have not measured its cost (section 8). PR c removes the
per-restart download.

**Master-to-master RBS keeps its share (PR c).** While any non-copy session is serving data, copy
sessions together get at most `local_catalog_copy_sessions_rate_share_pct` (25) of the budget, and
the non-copy sessions split the rest. With no non-copy session, copy sessions split all of it. The
service keeps a count of copy sessions in their data phase next to `nsessions_serving_data_`, and the
rate updater (`remote_bootstrap_session.cc:1079-1101`) picks the share by the session's kind. A 1 GB
master RBS alongside 16 copy sessions then runs at 192 MB/s, about 5 s, instead of 15 MB/s, about
68 s. The refusal of new copy sessions below does not cover copy sessions already transferring.

### Metrics (tserver, server entity)

- Gauges:
  - `local_catalog_copy_state`;
  - `local_catalog_applied_index` and `local_catalog_safe_time_lag_ms`, in PR b; PR a does not
    define them.
- Counters:
  - `local_catalog_bootstraps`;
  - `local_catalog_copy_init_failures`;
  - `local_catalog_bootstrap_attempts` and `local_catalog_open_txn_rebootstraps`;
  - `local_catalog_early_reseeds` and `local_catalog_restore_reseeds`;
  - `local_catalog_frontier_above_settle`;
  - `local_catalog_bootstrap_retries_native_txns`;
  - `local_catalog_open_txn_reasks` and `local_catalog_open_txn_wait_expired`;
  - `local_catalog_settle_rebootstraps`;
  - `local_catalog_pushes_applied`, `_duplicate` and `_gap`;
  - `local_catalog_reseeds_refused_stale_term`.
- Histogram: `local_catalog_apply_latency_us`.

Master:
- gauge `local_catalog_push_targets_bootstrapping`;
- counter `local_catalog_copy_sessions_refused`;
- counter `local_catalog_copy_sessions_refused_for_snapshot`;
- counter `local_catalog_copy_sessions_refused_for_restore`.

### PR split

**PR a (#38473): bootstrap and open.**
- Work:
  - the client options, including the superblock id rewrite and the Begin timeout;
  - the private FsManager, with a stable uuid and the encrypted env;
  - encrypted downloads (`download_env`) and no WAL download (`download_wal`);
  - follower-first source selection, and same-master retry after a Begin timeout;
  - copy sessions on the source:
    - `for_local_catalog_copy`, the response fields, and the checkpoint frontier out-parameter;
    - the pre-flush and its interval, the loader check, the unconditional superblock re-read and
      the open set;
    - skipping the remote log anchor and `FlushBootstrapState` for a copy session;
    - `LOCAL_CATALOG_COPY_RETRY`, session erase on refusal, and `local_catalog_serve_copy_sessions`;
    - the non-copy wait on a copy-held checkpoint lock, the snapshot-wait count, the
      restore-pending count, and the refusal of `CreateCheckpoint`'s `TryAgain`;
  - the `max_session_idle_timeout` and `is_cancelled` client options;
  - the copy's check that neither frontier is above `R`;
  - `StartShutdown` and `CompleteShutdown`, and their calls from `TabletServer::Shutdown`;
  - `GetLocalCatalogTransactionState` on the source and the re-ask on the copy;
  - the source's refusal when its log lacks `F_i`, and the avoid list in source selection;
  - the attempt counters and the failed-attempt log line;
  - the wipe order, fix-up, the marker at `max(F_i, F_r)`, the done file and the settle file;
  - Open with private-copy participant mode and the open check;
  - BOOTSTRAPPING answers, plus the pusher's handling and gauge.
- Restart always re-bootstraps in this PR.
- Tests: `CopyIsInvisible`, `BootstrapResetsMasterState`, `BootstrapFromMasterWithSnapshotSchedule`,
  `BootstrappedCopyMatchesMasterCatalog`, `BootstrapEndsSourceSession`, `BootstrapPrefersFollower`,
  `BootstrapUsesLeaderWithoutFollowers`, `BootstrapRetriesWhileDdlOpen`,
  `ReaskResolvesAbortedDdl`, `ReaskSourceRestartRebootstraps`,
  `ReaskBoundExpiresRebootstraps`, `BootstrappingAnswersDoNotReseed`,
  `CheckpointFrontiersMatchManifests`, `IdleCatalogMarkerWithoutWalEntry`,
  `IdleIntentsFrontierFollowsRegular`, `SourceRefusesWhenLogLacksFrontier`,
  `SuperblockChangeDuringCheckpointRetries`, `ConcurrentBootstrapsWithoutCap`,
  `MasterRbsWaitsForCopyCheckpoint`, `SnapshotApplyWaitsForOneCopyCheckpoint`,
  `CopyRefusalLeavesNoSession`, `BeginTimeoutDoesNotLeakSession`, `CopyIsEncryptedAtRest`,
  `BootstrapDuringPitrRestore`, `RestoreWaitsForOneCopyCheckpoint`, `ServeCopySessionsOffRefuses`,
  `OldMasterNeverServesCopy`,
  `MixedMastersBootstrapFromNew`, `IntentRemovalStampNotAboveApplied`, `FrontierAboveSettleRefused`,
  `CopySessionSkipsAnchorAndRetryableFlush`, `ShutdownDuringFetchAndReask`,
  `NoncopyCheckpointWaitsAcrossCopies`, `RefusingFollowerIsAvoided`,
  `OpenWaitsForLoadFinished`, `LoaderFailureRebootstraps`, `PeerStartFailureRebootstraps`,
  `CorruptCopyInstanceFileLeavesTserverUp`, `SourceRefusesCheckpointWithoutRegularFrontier`,
  `RepeatedBeginTimeoutAvoidsSource`, `PostDownloadFailureAvoidsSource`,
  `NoncopyCheckpointFailsFastBehindNoncopyHolder`, `LoadWaitTimeoutRebootstraps`,
  `TimedOutBeginSessionEnded`, `RefusedRetryAfterTimeoutCleansSession`,
  `RemoteBootstrapServiceTest.TestEndSessionsOfRequestor`.

**PR b (#38474): apply.**
- Work:
  - push rules, with probes and `leader_term`;
  - the position row;
  - the window, `regular_op_id`, the pusher's batch end at it, and the slot key;
  - settling;
  - CHANGE_METADATA;
  - reseed through the quiesce, handed off from the apply task to the copy's thread;
  - the early-reseed demotion, and `reseed_reason` on the master and the copy;
  - the pusher's batch end before a CHANGE_METADATA, and the copy's GAP for a mixed batch;
  - the copy's apply pool and its drain at shutdown;
  - maintenance-op registration;
  - the `local_catalog_applied_index` and `local_catalog_safe_time_lag_ms` gauges.
- Tests: `CopyMatchesMaster`, `LaggingIntentsFrontierBootstrap`, `ReversedFrontiersApply`,
  `ApplyAboveRegularFrontierRebootstraps`, `BootstrapAfterCommitBeforeIntentRemoval`,
  `BootstrapWithAbortedDdlIntents`, `SustainedDdlBootstrapConverges`, `SharedSlotRespectsWindowEnd`,
  `OpenDdlIsStagedNotVisible`, `SkippedBatchIsRefused`, `DuplicateBatchIsAcked`,
  `ProbeAnswersFollowTheProto`, `SafeTimeAdvancesWhileIdle`, `StaleTermReseedIsRefused`,
  `LeaderFailoverDuringBootstrap`, `CreateDatabaseReachesCopy`, `PitrRestoreReseedsCopy`,
  `CopyWalIsGarbageCollected`, `LaggingSourceIsDemoted`, `ChangeMetadataBatchIsAlone`,
  `RestoreInWindowDoesNotDemote`, `ShutdownWithPushInFlight`.

**PR c (#38475): restart, retention and the session cap.**
- Work:
  - restart from the done file, the settle file and the position row, including an unsettled copy,
    the file verification, and the re-settle at Open;
  - trash cleanup;
  - the retention provider;
  - the cap, the yield to master RBS and the rate share, keyed on `for_local_catalog_copy`.
- Tests: `RestartReusesTheCopyWithoutAskingMaster`, `RestartSetsSafeTimeWithoutDdl`,
  `CrashAfterApplyRecoversExactPosition`, `RestartInsideWindowResumes`,
  `RestartBeforeDoneFileRebootstraps`,
  `CrashMidWipeRebootstraps`, `RestartWhileUnsettledSettles`, `RestartRightAfterSettling`,
  `ReversedFrontiersSurviveRestart`, `ChangeMetadataBeforeCheckpointThenPushedSurvivesRestart`,
  `CreateDatabaseReachesCopyAcrossRestart`, `CrashAroundChangeMetadataBatch`,
  `FlagOffLeavesCopyUnopened`, `RollbackLeavesCopyDirUnread`, `TserverOnMasterOff`,
  `RbsSessionCapRefusesExtra`, `CopySessionsYieldToMasterRbs`, `MasterRbsKeepsRateShare`.

## 4. Alternatives rejected

**Rejected within this design.**

- **A consistent checkpoint** (pause the source's storage writers so both DBs end at one op id).
  It pauses Raft apply on the source, and it interacts badly with code that already runs in apply:
  - The snapshot op's apply takes `create_checkpoint_lock` with the blocking lock
    (`tablet_snapshots.cc:425, 510`) while holding the replica-state lock.
  - `CleanupAbortsTask` waits up to 10 s for the applier's safe time
    (`cleanup_aborts_task.cc:62-67`), which a paused apply never advances.
  - On a leader source, deferred apply holds back commits cluster-wide, and an election waits for
    the pending op id to be committed (`raft_consensus.cc:705-741`).

  The window keeps Raft untouched.
- **Replaying the downloaded master WAL** (the issue's mechanism and design 7.1(b)). CHANGE_CONFIG,
  CHANGE_AUTO_FLAGS and the master SNAPSHOT ops break on a non-master tablet (section 2). The
  uncommitted tail would need the "drop pending entries" special case. Discarding the WAL and
  re-pushing from `F_i` needs neither.
- **Starting from `F_r` without a window.** Writes continue between the two checkpoints
  (`tablet_snapshots.cc:1515-1546`). Intents written by ops in `(F_i, F_r]` are therefore missing,
  and an open transaction's APPLY above `F_r` would find only part of its rows.
- **Taking `F_i` and `F_r` from the last applied op or the live frontiers.** The flush filter leaves
  applied but unsynced ops out of a checkpoint (`tablet.cc:1107-1135`), and a flush can finish
  after the file list is taken. Either way the copy would skip ops its DBs lack.
- **A checkpoint file and a checkpointer thread** (issue text and design 5.5, "about once a second
  and at shutdown"). The checkpoint must never get ahead of durable data, so it needs fsynced WAL
  writes. It also has a race with reseed: a checkpointer blocked in `WaitUntilAllFlushed` can write
  an old P into a freshly recreated copy dir. Fixing that takes a quiesce plus a per-bootstrap
  generation id. The position row is atomic with the rows through existing replay and flush
  gating, and has neither problem.
- **The master position as a `ConsensusFrontierPB` field.** That PB is in every tablet's SST
  manifest (`docdb.proto:137-167`), and needs new merge rules. Replay would also need the position
  from the WAL entry, which means a second format change.
- **The master position as a field on the write request or `ChangeMetadataRequestPB`.** Both are in
  every tablet's WAL format, and nothing in this tree already carries a source op id
  (`docdb.proto:67-127`; the xCluster consumer keeps it in memory, `xcluster_poller.cc:141, 732`).
- **Re-bootstrapping on any loaded transaction.** The loader also loads committed and aborted
  transactions whose intents are not yet removed (section 2). Every bootstrap right after a DDL
  would retry.
- **Deleting the native intents of every finished transaction at open.** A transaction absent from
  the source's map may have committed with its APPLY in `(F_r, R]` (`cleanup_aborts_task.cc:90-97`).
  The external apply would then find no native intents, and the rows would be lost. Settling
  defers the deletion until P reaches `R` and re-bootstraps on such an APPLY.
- **Classifying `WasAborted` as finished.** The mark can be overturned by a commit
  (`running_transaction.cc:102-111`).
- **Waiting on the copy without asking the source.** An abort never reaches the copy, so it could
  not tell an aborted open transaction from a running one.
- **Re-asking inside the copy session.** The session holds a checkpoint dir, a log anchor and a cap
  slot, and expires after `remote_bootstrap_idle_timeout_ms`. A wait for an open DDL would hold all
  three on the source.
- **A new RPC service for the re-ask.** Every master would need to register it, and it would need
  its own gate. `RemoteBootstrapService` is registered on every master and already has both the
  tablet lookup and the copy-serving flag.
- **A source-side wait for a checkpoint with no open transaction.** Under DDL that overlaps
  continuously it never ends, and it holds the copy's Begin RPC. Without first-write op ids the
  source cannot tell which open transactions the checkpoint holds, so it would also wait on DDLs
  that started after `F_i`.
- **The marker at `F_r`.** With `F_i > F_r` it raises the intents op id over the first local ops,
  and their external intents are skipped at replay (section 3).
- **The marker's hybrid time from the WAL entry at `L`.** No WAL is downloaded, and a shipped one
  need not hold that entry (section 2). The manifests always hold the frontiers.
- **Bounding only the time under the checkpoint lock.** Copies retrying with try-lock can take the
  lock one after another while a snapshot apply waits in `lock()`. The snapshot-wait count stops
  new copy checkpoints, so the wait is one checkpoint.
- **Wiping by renaming one copy dir.** The tablet spans four dirs on up to two filesystems (section
  2), so no single rename is atomic. Deleting the done file first gives the same effect.
- **Slots keyed by `from` alone.** Copies at the same `P` with different window ends would share a
  batch that is wrong for one of them (section 3).
- **Asking the coordinator about loaded transactions.** It breaks private-copy mode, and the
  coordinator reports ABORTED for a transaction it has forgotten (`cleanup_aborts_task.cc:92-97`).
- **Scanning the checkpoint's intents DB on the source.** The copy loads the same ids at open, so
  reporting the open set and intersecting on the copy is exact without opening the checkpoint.
- **A fresh FsManager per bootstrap.** Its uuid changes (`fs_manager.cc:737-741`), and the source
  prunes stale sessions only by requestor uuid (`remote_bootstrap_service.cc:1047-1086`).
- **A separate request field per behavior.** No other caller wants the frontiers or the open set,
  and one field (`for_local_catalog_copy`) keeps them together.
- **Waiting for a follower instead of using the leader.** It never ends on a single master.
- **Registering the copy in `TSTabletManager`.** That needs exclusions everywhere the tablet map is
  walked, and after a rollback an old binary would open the copy as a user tablet.
- **Keeping the id `kSysCatalogTabletId`.** It collides in metrics and logs, and brings in the
  special cases listed in section 2.
- **Answering NO_COPY or GAP `{0,0}` while bootstrapping.** NO_COPY lets timer cycles be skipped.
  GAP at `{0,0}` makes every cycle send a reseed. BOOTSTRAPPING does neither.
- **Encrypting the copy after the download** (rewrite each file through the encrypted env after
  `Finish`). The plaintext files are on disk until then, and a crash leaves them there for the
  wipe. Writing them encrypted as they arrive leaves no plaintext file at any point.
- **Letting compaction encrypt the copy.** RocksDB writes new files through its encrypted env, but
  downloaded SSTs stay plaintext until compacted, and the sys catalog compacts rarely.
- **Downloading the WAL and deleting it in the fix-up.** The segments land through the plain env,
  so plaintext master ops would sit on disk until the delete. Nothing reads them.
- **Applying a spanning transaction's native intents on the copy (issue 9a), deferred.** It bounds
  downloads under any DDL load, but converting native intents of open transactions is issue 9.
  Retrying is correct, only slower, and the tserver uses the master's catalog meanwhile.
- **Re-staging from the first write, deferred.** The source would record each transaction's
  first-write op id (in memory, set in `WriteTransactionalBatch`, `tablet.cc:2337-2345`) and report
  the earliest for spanning transactions. The copy would start the window there and stage their
  writes again as external intents. That needs the master's log to hold that op. Issue 9 makes it
  unnecessary.
- **Resetting `last_flushed_change_metadata_op_id` to invalid.** Replay then takes the upgrade path
  for CHANGE_METADATA (`tablet_bootstrap.cc:1951-1957`), and bootstrap sets the id to the committed
  op and flushes the superblock (1835-1844). `L` keeps the index gate with no special case.
- **Using `GetAllAppliedOpId` for `R`.** It can be below an APPLY that this peer applied (section 3).
- **Running Bootstrap inside the apply task.** It drains the token the task is on.
- **A lag bound on follower sources.** A follower knows the leader's GC floor only indirectly, and
  any bound would be a guess at retention. The early reseed is the leader's own answer.
- **Starting at `min(F_i, A)` with a new applied index `A` from the source.** The only candidate for
  `A` is the committed op id, which is `R`, and `F_i <= R` always (section 3), so the minimum is
  `F_i`. If `F_i > R` ever held, starting at `R` would re-push ops whose native intents the
  checkpoint already holds. The copy refuses that checkpoint instead (Bootstrap step 6.1).
- **Starting at `min(F_i, F_r)` and re-applying `(P, F_i]` to the intents DB.** Re-pushed
  transactional writes are staged as external intents under `kExternalTransactionId`, a different
  key space from the native intents the checkpoint already holds for the same writes (section 2).
  So the re-apply is not idempotent: one transaction would have both, and an APPLY would see only
  the external half. It also buys nothing, because no op at or below `F_i` is missing (section 3).
- **Recording a position between a batch's writes and its CHANGE_METADATA.** Records carry no op
  id, so the copy cannot know the entry before the CHANGE_METADATA; a new request field would give
  it, but that is a master change too, and a larger one than ending the batch.
- **Writes and CHANGE_METADATA in one local op.** `ChangeMetadataOperation` carries no write batch,
  and a combined op would be a new entry type in every tablet's WAL.
- **Passing over a restore entry at or below `F_r`.** The regular DB already holds it. But the
  restore also clears the source's transaction map (section 2), and the master's participant
  ignores transactions started before a restore (`tablet.cc:948-950`), which the copy's does not
  (`restoration_hybrid_time` is reset). I have not shown that no pushed write or APPLY of such a transaction follows the
  entry, so passing over it could apply rows the master ignores. The reseed is always safe.
- **The source scanning `(F_i, F_r]` for a restore entry and refusing.** A log read per session to
  save one download, and only when the advance flag is off.
- **Demoting on every early reseed.** A restore reseed would demote healthy sources one after
  another.
- **Retrying the non-copy try-lock every 10 ms.** It polls on an RPC service thread. The condition
  variable wakes it when the lock frees.
- **The apply token on a `TSTabletManager` pool.** Its lifetime would end in that manager's
  `CompleteShutdown`, and the drain would depend on the manager's order. A pool the copy owns is
  drained and shut down by the copy.
- **One shutdown step.** Before the messenger stops, an RPC in flight can hold the copy's thread up
  to the source's idle timeout. After it stops, the apply task in flight can no longer answer.
- **Raising the frontiers with a write and a flush on the source.** It would make an idle intents DB
  current even with the advance flag off, but it writes to the sys catalog from an RBS session. The
  refusal covers the same case without a write.

**Departures from the broader design** (`local_catalog_docdb_design.md`).

| Broader design | This design | Why |
|---|---|---|
| Bootstrap from the master leader (5.4) | Follower first, leader fallback | The download holds only committed RocksDB data, so leadership adds nothing, and leader load matters at 1K tservers |
| Copied WAL kept; pending tail dropped (7.1b) | Ordinary checkpoint; WAL discarded; marker at `max(F_i, F_r)`; re-push from `F_i` with a per-storage window when `F_i < F_r` | See the rejected alternatives on replay and on the consistent checkpoint |
| Checkpointed position on disk, about 1/s (5.5, 13) | Position row in the data; done file | See the checkpoint-file alternative. The support bundle (13) takes the done file and a dump of the position row instead |
| Convert copied intents (7.1a) | Re-ask the source while an open native transaction is loaded; re-bootstrap if it commits; settle finished ones through the pushes | Issue 9 owns the conversion. Until then, a DDL spanning the checkpoint costs a download, and overlapping DDL can keep a copy from converging |
| "Never let the copy's transaction machinery resolve a status" (7.1a) | Private-copy participant mode | Same rule, made explicit as a mode |
| Copy reports its position in heartbeats; the new leader learns positions from them (5.5, 5.10) | Unchanged; the pusher probes | Heartbeat reporting is a later issue and reads the in-memory P |

## 5. Failure and concurrency cases

| Case | Behavior | PR |
|---|---|---|
| Master leader change during remote bootstrap | The download does not fail: there is no leadership check in `CreateRemoteSession` or `GetServingTablet` (`catalog_manager.cc:12035-12061`). The copy keeps only committed RocksDB data and downloads no WAL. `F_i` and `F_r` are flushed, so applied, ops on the source, and `R` is its committed op id, so all three are committed, and the new leader's pushes start from `F_i`. | a |
| Master-to-master RBS while a copy checkpoint holds the lock | The non-copy session retries the try-lock until the copy checkpoint ends, and then succeeds. It fails only if the checkpoint outlasts its Begin deadline. | a |
| Master-to-master RBS waits longer than `local_catalog_noncopy_checkpoint_wait_ms` | It fails with today's error; the requester retries as today. | a |
| Copy session while another checkpoint holds the lock | Try-lock fails; `LOCAL_CATALOG_COPY_RETRY`; the session is erased; the copy backs off. | a |
| Source loader still loading | `LOCAL_CATALOG_COPY_RETRY`, so no unloaded transaction is taken for finished. | a |
| CHANGE_METADATA between the superblock read and the checkpoint | The re-read sees the change and retries. If retries run out, `LOCAL_CATALOG_COPY_RETRY`, not `UNKNOWN_ERROR`. | a |
| `ListMasters` fails or times out | `SelectSource` returns `ServiceUnavailable`; `ThreadMain` retries after backoff. The YBClient leader cache refreshes on RPC failure. | a |
| Copy's Begin RPC times out | The source may keep the session. The copy's next attempt goes to the same master, once, which prunes it by requestor uuid. When that retry fails (Begin times out or was refused before `CreateRemoteSession` ran), the copy avoids the master and sends it a best-effort End with an empty `session_id` plus `requestor_uuid` and `tablet_id`, which ends every session of the copy on the sys catalog tablet. An End that arrives before the Begin registers its session ends nothing. If that master is unreachable, the session expires after `remote_bootstrap_idle_timeout_ms`. | a |
| PITR restore during a copy session | The restore raises the restore-pending count on entry. A copy Begin that checks after that is refused with `LOCAL_CATALOG_COPY_RETRY` in `CreateRemoteSession`, before it would block on the ReplicaState lock the restore's apply holds; a session already past it refuses at step 1 or at its try-lock. One that reaches `CreateCheckpoint` during the restore's pause gets `TryAgain` and is refused at once instead of spinning. A copy checkpoint already past its second check finishes, and the restore's pause waits for it, so the restore waits for at most one. That copy's pushes reach the `RESTORE_SYS_CATALOG` entry and reseed. | a, b |
| Source shuts down during the checkpoint | Tablet shutdown drains `pending_op_counter_`, which the checkpoint holds (`tablet_snapshots.cc:1456`). The session dies with the source, and `FetchAll` fails. | a |
| Source predates PR a | No frontiers or open set in the response. The copy ends the session and retries that master after `local_catalog_bootstrap_old_master_backoff_ms`. | a |
| Native transaction open at the checkpoint | The copy re-asks the source. If the transaction aborts, the copy opens with no new download. If it commits, its APPLY is above `F_r`, and settling re-bootstraps. A DDL that stays open past `local_catalog_open_txn_wait_ms` makes the copy re-bootstrap. | a, b |
| Aborted transaction still in the source's map | The copy re-asks until the source drops it. A source the cleanup missed drops it after its abort check plus the remove queue. | a |
| Source restarts while the copy re-asks | The instance differs from the done file's: re-bootstrap. | a |
| Source unreachable during the re-ask | Back off until the bound, then re-bootstrap, possibly from the same master. | a |
| Leader change during the re-ask | No effect: the answer describes the source's own map. | a |
| Snapshot op applied during a copy checkpoint | The apply waits for that one checkpoint. Copy sessions are refused while the snapshot creation waits or runs: a new Begin in `CreateRemoteSession`, before it would block on the ReplicaState lock the waiting apply holds, and a session already past it around its try-lock. | a |
| `F_i > F_r` | `P = F_i`, no window, marker at `F_i`. No op in `(F_r, F_i]` wrote the regular DB (section 3). | a, b |
| Copies at the same `P` with different window ends | Separate slots, so each gets a batch ending at its own window end. | b |
| Crash during the wipe | The done file was deleted first, so the next start bootstraps. | a |
| Copy files missing or empty behind a done file | The flushed-op-id check at restart fails; wipe and bootstrap. | c |
| Crash after the download, before the settle file | Restart re-runs the open check against the done file's source, or re-bootstraps if it restarted. | c |
| Crash right after settling | The intent removal was not logged. Restart finds the ids in the settle file's finished set with `P >= R` and removes them before serving. | c |
| Large apply in progress at the checkpoint | The loader finds a pending apply; the open check fails; retry. | a |
| Bootstrap right after a DDL commits or aborts | The transaction is finished. The copy opens without a retry and removes its native intents once P reaches `R`. | b |
| APPLY of a finished transaction above `F_r` | The batch is not applied. BOOTSTRAPPING and a re-bootstrap. | b |
| Batch straddling `F_r` | Not built: the master ends a batch at the answered `regular_op_id`. If one arrives anyway, the copy answers GAP and applies nothing. | b |
| `F_i`'s suffix GC'd on the master | `keep_session = false` drops the anchor at `Finish`. The segment holding `P` is kept until 900 s after it closes (section 2), so download, open and re-ask normally finish in time. If not, the first push reseeds, and the early reseed demotes the source. | a, b |
| Source's own log lacks `F_i` | Refused with `LOCAL_CATALOG_COPY_RETRY` before any transfer. With `advance_intents_flushed_op_id_to_match_regular = false` and no DDL, every master can refuse; the copy backs off and the tserver uses the master's catalog. | a |
| Follower source behind the leader's GC floor | The first push reseeds at the initial position. The copy demotes that source for `local_catalog_lagging_source_backoff_ms` and bootstraps from another master. | b |
| Sustained DDL that spans each checkpoint | Each attempt costs a download; the copy may not open while it lasts. It backs off, the tserver uses the master's catalog, and the counters and the failed-attempt log line show it. Issue 9 removes the limit. | a, b |
| Reseed or settle re-bootstrap decided in an apply task | The task hands off to the copy's thread and returns; queued and later pushes answer BOOTSTRAPPING; the drain then completes. | b |
| Begin retry while the old session's init still runs | The prune erases the old session from `sessions_` only (`remote_bootstrap_service.cc:1047-1086`). The old Begin handler still holds its reference (`session`, 258-284), so its init runs to the end, holding or waiting for `create_checkpoint_lock`. The new session's try-lock can fail: `LOCAL_CATALOG_COPY_RETRY`, and the copy backs off. When the old handler returns, the destructor drops the anchor and the checkpoint dir (`remote_bootstrap_session.cc:140-147`), and its failure erase, if any, finds nothing. Bounded by one checkpoint. | a |
| CHANGE_METADATA applied on the source above the frontiers before the superblock read | The superblock holds it; the fix-up sets the change-metadata ids to `L`; the master re-sends it as a local op above `L`, which is idempotent. | a, b |
| Crash between a CHANGE_METADATA op and its position row | The master re-sends the CHANGE_METADATA. Add-table and remove-table are idempotent. | c |
| Crash while unsettled | Open finds a subset of the settle file's finished set; P resumes from the position row; settling continues. | c |
| Source master dies mid-transfer | `FetchAll` fails. Bootstrap retries from step 2 against another master. | a |
| Master leader change while serving | The new leader probes. P is a committed master op, present at the same term unless GC'd, in which case the master reseeds. A reseed from a deposed leader's lower term is refused (OK with P). | b |
| Restart before the done file | The copy's files are wiped and bootstrapped again. | c |
| Crash during the fix-up | No done file, so the copy's files are wiped. The marker is written before anything else, so a later bug that skipped the wipe still could not replay master ops. | a |
| Power loss after an apply | The WAL tail and its position rows are lost together. P is recovered exactly, and the master re-sends. | c |
| Process crash after an apply | The WAL is in the page cache, replay restores everything, and P is the last applied batch. | c |
| Reseed during an apply | Quiesce drains the token and shuts the peer down before the wipe. No thread outlives its dir. | b |
| Push during bootstrap | BOOTSTRAPPING. No reseed. | a |
| Duplicate, skipped or out-of-order push | The kServing rules; the answer carries P. | b |
| Write failure mid-batch | P does not move. OK at the old P, and the master re-sends. Repeated failures are issue 18. | b |
| PITR restore on the master | The pusher reseeds at the `RESTORE_SYS_CATALOG` entry with `reseed_reason = RESTORE`. A bootstrap whose snapshot predates the source's apply of the restore, or whose `F_i` is below the restore entry, is reseeded again without demoting the source. It converges once `F_i` passes the entry, normally at the next session's pre-flush (section 3). | b |
| Restore entry in `(F_i, F_r]` with the advance flag off | Each attempt downloads and is reseeded, one per backoff, until a DDL's intents flush moves `F_i`. The tserver uses the master's catalog meanwhile. | b |
| Batch of writes ending in a CHANGE_METADATA | Not built: the pusher ends the batch before the CHANGE_METADATA. One that arrives anyway is answered GAP and not applied. | b |
| Crash after a CHANGE_METADATA batch's op, before its position row | The master re-sends that batch alone; add-table and remove-table are idempotent. The writes before it were a separate batch with its own position row. | c |
| A frontier above `R` in the source's answer | The copy rejects the checkpoint, logs, counts it, avoids that source, and bootstraps again (Bootstrap step 6.1). | a |
| Intent removal on the source while an earlier op is still applying | Its stamp is the committed op id, read under the lock the apply loop holds, so it is at or below the last applied op (section 2). `F_i` cannot pass an unapplied op. | a |
| Large apply running on the source at the checkpoint | Its apply op id is already set, so it is not in the open set. The loader on the copy finds the pending apply state, and the open check fails. | a |
| Tserver shutdown with a push applying | `StartShutdown` drains the token: the applying batch finishes and answers, queued ones answer `ServiceUnavailable`. Restart resumes from the position row (PR c) or bootstraps (PR a). | a, b |
| Tserver shutdown during `FetchAll`, the re-ask or a backoff | The stop flag wakes the waits; `is_cancelled` ends the download at its next retry, and the messenger's shutdown fails the RPC in flight before the thread is joined. No done file means the next start wipes. | a |
| Source hung during a FetchData RPC | The RPC times out after `local_catalog_fetch_idle_timeout_ms`, not the source's idle timeout, which is 2 h until the AUTO flag is promoted. Bootstrap retries elsewhere. | a |
| Tablet split | The sys catalog never splits, and the copy is not in the tablet map. | none |
| Shell mode on the source | `GetServingTablet` is NotFound. Try another master. | a |
| Master flag off, tserver flag on | The copy bootstraps once (the RBS service is always registered), stays open, and is never pushed. No crash loop, and no further sessions. | c |

## 6. Upgrade and rollback

**Proto changes.**

| Change | Proto | PR |
|---|---|---|
| `BOOTSTRAPPING = 3` in `PushCatalogChangesResponsePB.Code` | `local_catalog.proto` | a |
| `BeginRemoteBootstrapSessionRequestPB.for_local_catalog_copy` (field 5) | `remote_bootstrap.proto` | a |
| `BeginRemoteBootstrapSessionResponsePB.checkpoint_intents_op_id` (9), `checkpoint_regular_op_id` (10), `settle_op_id` (11), `open_transaction_ids` (12, repeated bytes), `source_instance` (13, `NodeInstancePB`) | `remote_bootstrap.proto` | a |
| `RemoteBootstrapService.GetLocalCatalogTransactionState`: request `tablet_id`, `transaction_ids` (repeated bytes); response `error`, `open_transaction_ids`, `settle_op_id`, `source_instance` | `remote_bootstrap.proto` | a |
| `RemoteBootstrapErrorPB.LOCAL_CATALOG_COPY_RETRY` (refusals in PR a; the cap in PR c) | `remote_bootstrap.proto` | a |
| `EndRemoteBootstrapSessionRequestPB.requestor_uuid` (5), `tablet_id` (6) | `remote_bootstrap.proto` | a |
| `PushCatalogChangesRequestPB.leader_term` | `local_catalog.proto` | b |
| `PushCatalogChangesResponsePB.regular_op_id` | `local_catalog.proto` | b |
| `PushCatalogChangesRequestPB.reseed_reason` (enum: UNKNOWN_TERM, ENTRY_MISMATCH, INDEX_ZERO, LOG_GONE, RESTORE) | `local_catalog.proto` | b |

The local catalog protos ship together with the pusher behind the same flag. A master without
these fields does not push, because issue 1 alone is not a deployed configuration. A master
predating issue 1 has no pusher at all.

A master predating PR a ignores `for_local_catalog_copy` and returns none of fields 9-13, so a copy
never opens against it. The copy calls `GetLocalCatalogTransactionState` only on a master that
returned them; one rolled back since answers no such method, and the copy re-bootstraps. Each try still costs that master a checkpoint, and the copy retries it only
after `local_catalog_bootstrap_old_master_backoff_ms` (section 3). With mixed masters, the copy
bootstraps from a new one. A new master with its flag off serves copy sessions, so the copy
bootstraps once and is never pushed (the mixed-configuration test). Master-to-master remote
bootstrap never sets the field, and its sessions change only by the lock wait.

A master predating PR a ignores `requestor_uuid` and `tablet_id` on an End and answers NotFound for
the empty `session_id`, which is harmless because the copy's End is fire and forget. A tserver
predating PR a never sends them.

A copy on PR b treats a reseed without `reseed_reason` as LOG_GONE, and answers GAP to a batch with
writes before a CHANGE_METADATA, so a master that pushes without PR b never gets such a batch
applied. That configuration is not deployed, for the reason above.

`remote_bootstrap_idle_timeout_ms` is an AUTO flag at 2 h until promotion (section 2). Until then,
a copy session that the copy abandons on an unreachable master holds its checkpoint dir and log
anchor for up to 2 h, and a FetchData RPC from an unmodified client could wait as long. The copy's
`max_session_idle_timeout` bounds its own side; the source's side is bounded only by the prune on
the next attempt (Copy sessions).

The `GetLiveFiles` and `CreateCheckpoint` out-parameter is an in-process API change. Nothing on
disk or on the wire changes for ordinary tablets.

**Rollback.**

- An old binary ignores `yb-data/tserver_local_catalog`: no FsManager it creates has that
  `server_type`.
- With the flag off, a new binary leaves it unopened. `local_catalog_delete_copy_when_disabled`
  deletes it instead.
- Turning the flag back on reopens the copy at its position row. If the master's log no longer holds
  P, it is reseeded.
- The quiescent marker on the copy is written regardless of `enable_quiescent_tablets`, because only
  binaries that know the copy ever open it.

**On disk.**

- New: the copy's FsManager root, the done-file PB, the settle-file PB, and the position row, which
  is ordinary data in the copy's private RocksDB.
- Unchanged: no format shared with ordinary tablets (`ConsensusFrontierPB`, the write batch,
  `ChangeMetadataRequestPB`, the superblock schema).

**Flags.** None are AUTO.

| Flag | Kind | Default | PR |
|---|---|---|---|
| `local_catalog_bootstrap_retry_max_backoff_ms` | runtime | 30000 | a |
| `local_catalog_begin_session_timeout_ms` | runtime | 30000 | a |
| `local_catalog_serve_copy_sessions` (master) | runtime | true | a |
| `local_catalog_bootstrap_old_master_backoff_ms` | runtime | 600000 | a |
| `local_catalog_open_txn_wait_ms` (keep below the masters' `log_min_seconds_to_retain`; not checked, see Native transactions) | runtime | 300000 | a |
| `TEST_local_catalog_pause_wipe` (after the done file is deleted) | test | | a/c |
| `TEST_local_catalog_bootstrap_source_leader` | test | | a |
| `TEST_local_catalog_ignore_copy_session` (master; behaves as a master predating PR a) | test | | a |
| `TEST_pause_sys_catalog_restore_holding_checkpoint_lock` (master) | test | | a |
| `TEST_pause_sys_catalog_restore_before_shutdown_storages` (master; the count is raised, the pause not yet taken) | test | | a |
| `TEST_local_catalog_skip_copy` (the tserver creates no copy) | test | | a |
| `TEST_local_catalog_pause_source_selection` (holds the copy's thread for 3 s just before `ListMasters`, ignoring the stop flag) | test | | a |
| `TEST_rbs_pause_between_checkpoints` (between the intents and regular checkpoints) | test | | b |
| `local_catalog_delete_copy_when_disabled` | non-runtime | false | c |
| `local_catalog_max_concurrent_rbs_sessions` (master) | runtime | 16 | c |
| `local_catalog_copy_sessions_rate_share_pct` (master) | runtime | 25 | c |
| `TEST_local_catalog_answer_regular_op_id` (overrides the answered window end) | test | | b |
| `TEST_local_catalog_pause_after_settle` (after the intent removal, before any flush) | test | | c |
| `TEST_local_catalog_pause_after_fixup` | test | | a/c |
| `TEST_local_catalog_pause_apply` | test | | b |
| `TEST_local_catalog_pause_during_fetch` | test | | a/c |
| `local_catalog_lagging_source_backoff_ms` | runtime | 600000 | b |
| `TEST_local_catalog_pause_after_preflush` (master; after copy-session step 2) | test | | a/c |
| `local_catalog_copy_preflush_min_interval_ms` (master) | runtime | 10000 | a |
| `local_catalog_noncopy_checkpoint_wait_ms` (master) | runtime | 2000 | a |
| `local_catalog_fetch_idle_timeout_ms` | runtime | 180000 | a |
| `TEST_local_catalog_settle_op_below_frontier` (master; answers `R` one index below `F_i`) | test | | a |
| `TEST_local_catalog_pause_reask` (holds the copy's thread in a re-ask wait) | test | | a |
| `TEST_local_catalog_delay_copy_begin_uuid` (master; the master with this uuid sleeps after it registers a copy session and before `InitBootstrapSession`) | test | | a |
| `TEST_local_catalog_copy_begin_delay_ms` (master; that delay) | test | | a |
| `TEST_local_catalog_end_batch_after_change_metadata` (master; the issue-1 batch end) | test | | b |
| `TEST_local_catalog_crash_after_change_metadata_op` (before its position row) | test | | c |

## 7. Test plan

All tests go in `yql/pgwrapper/pg_local_catalog-test.cc`, using the issue-1 fixtures and none of
GoIntoShellMode, except `MixedMastersBootstrapFromNew`, an ExternalMiniCluster test. The existing
`PgLocalCatalogTest` fixtures set `TEST_local_catalog_skip_copy`, so they run with the copy off.
Follower and failover tests use 3 masters. Each test reads the copy through
`TabletServer::TEST_GetLocalCatalogCopy()`. Time bounds in the tests scale with the build's time
multiplier.

**PR a**

| Test | Proves |
|---|---|
| `CopyIsInvisible` | The copy is absent from `ListTablets`, tablet reports, heartbeats and `TSTabletManager::GetTabletPeers`. |
| `BootstrapResetsMasterState` | From a master with a snapshot schedule, the fixed-up superblock has the local id as `raft_group_id` and `kv_store_id`, no snapshot schedules, and `last_flushed_change_metadata_op_id` at `L`; no snapshot dir exists; the cmeta is a single-voter config of the copy, with no pending config or vote and a term at least `L`'s; the copy then opens. The restoration, CDC, xCluster and stateful-service resets are not asserted, since none of them can be set on the sys catalog here; the unit test `FixUpResetsMasterState` (`tserver/local_catalog_copy-test.cc:30-76`) covers them. **Fails without the id rewrite:** `Finish` returns `Corruption`. |
| `BootstrapFromMasterWithSnapshotSchedule` | With a PITR schedule on the master, the copy has no `snapshot_schedules`, and (PR b) its WAL still GCs. |
| `BootstrappedCopyMatchesMasterCatalog` | Creates a database, schema, and three tables; flushes the master's sys catalog; forces a re-bootstrap (`RestartCopyTs`); then asserts `ASSERT_EQ` on every raw regular-DB key-value pair between the master's tablet and the copy's tablet. Verifies key-value equality, not just row count. |
| `BootstrapEndsSourceSession` | After bootstrap, the source has no session for the copy, and its log anchor count is back where it was. |
| `BootstrapPrefersFollower` | The session is opened on a follower master. |
| `BootstrapUsesLeaderWithoutFollowers` | On 1 master, the session is opened on the leader. |
| `BootstrapRetriesWhileDdlOpen` | A DDL paused before commit keeps the copy in kOpening, re-asking (`local_catalog_open_txn_reasks` rises). After it aborts, the copy opens with one download. |
| `ReaskResolvesAbortedDdl` | A DDL aborted while a read on the source keeps it in the map (`running_requests_`) is in the open set. The copy re-asks and opens once the read ends, with `local_catalog_bootstraps` at 1. **Fails without the re-ask:** the copy downloads again for every attempt until the read ends. |
| `ReaskSourceRestartRebootstraps` | Restart the source master while the copy re-asks a held DDL: the copy re-bootstraps. |
| `ReaskBoundExpiresRebootstraps` | With `local_catalog_open_txn_wait_ms` at `2000 * kTimeMultiplier` and a DDL held open, the copy re-bootstraps once per bound, `local_catalog_open_txn_wait_expired` rises, and it never opens. |
| `CheckpointFrontiersMatchManifests` | With DDL running in a loop, bootstrap several times. The response's `F_i` and `F_r` equal the downloaded manifests' frontiers every time and are at or below the settle op id, and with `durable_wal_write = false` at least one run has `F_r` below it. In the first run, a callback at sync point `TabletSnapshots::CreateCheckpoint:CopyReleased` holds the session after the checkpoint and before the settle read while a DDL runs, so `F_r` ends up below the settle op id. |
| `IdleCatalogMarkerWithoutWalEntry` | On an idle master, the copy's WAL dir holds only the marker before open, no segment was fetched, and the marker's hybrid time equals the larger manifest frontier hybrid time. `Finish` passes its `downloaded_wal_` CHECK, and the copy opens. |
| `IdleIntentsFrontierFollowsRegular` | With the default advance flag, one DDL, then only non-transactional sys catalog writes (YCQL keyspace create and delete through `YBClient` in a loop, section 8), small segments (`log_segment_size_bytes`), `log_min_seconds_to_retain = 0` and log GC run on every master: the response has `F_i` within one regular flush of `F_r`, the copy bootstraps once, and (PR b) the first push is not a reseed. |
| `SourceRefusesWhenLogLacksFrontier` | As above with `advance_intents_flushed_op_id_to_match_regular = false` on every master: copy sessions are refused with `LOCAL_CATALOG_COPY_RETRY`, `local_catalog_copy_sessions_refused` rises, and nothing is transferred. After one YSQL DDL the copy bootstraps. **Fails without the refusal:** the session transfers the catalog, and (PR b) the first push reseeds it and the next attempt downloads again. |
| `SuperblockChangeDuringCheckpointRetries` | With `TEST_rbs_sleep_after_taking_metadata_ms`, run CREATE DATABASE during the sleep. The session retries once, and the copy's table list includes the new database's tables. With `rbs_init_max_number_of_retries = 0`, the session fails with `LOCAL_CATALOG_COPY_RETRY`, not `UNKNOWN_ERROR`, and the next attempt succeeds. |
| `ConcurrentBootstrapsWithoutCap` | Three tservers bootstrap at once against 3 masters under DDL load, with no cap (PR a). Their sessions overlap. All copies open and retry only on `LOCAL_CATALOG_COPY_RETRY`. |
| `NoncopyCheckpointWaitsAcrossCopies` | Two copy checkpoints hold the lock back to back while a master-to-master RBS from the same source waits. Copy A holds it under `TEST_pause_create_checkpoint`; sync points order copy B's try-lock (`TabletSnapshots::CreateCheckpoint:CopyBeforeTryLock`) after A releases the lock (`CreateCheckpoint:CopyReleased`), and the RBS's retry (`TabletSnapshots::TryLockCheckpoint:Retry`) after B sets its mark (`CreateCheckpoint:CopyMarked`). The RBS succeeds within `local_catalog_noncopy_checkpoint_wait_ms`. |
| `RefusingFollowerIsAvoided` | With one follower refusing copy sessions (`TEST_local_catalog_refuse_copy_sessions_uuid`), no later session goes to it, and the copy opens from the other follower with one bootstrap. |
| `OpenWaitsForLoadFinished` | With the copy's loader held before `LoadFinished` sets its flags (`TEST_local_catalog_pause_load_finished`), the copy stays in kOpening with no settle file. Once released, it opens. |
| `LoaderFailureRebootstraps` | A failed transaction load on the copy wipes it and re-bootstraps, and the copy opens. |
| `PeerStartFailureRebootstraps` | A peer that fails to start (`TEST_local_catalog_fail_peer_start`) is shut down before it is destroyed, with no "TabletPeer not fully shut down" log, and the copy bootstraps again and opens. |
| `SourceRefusesCheckpointWithoutRegularFrontier` | With `TEST_local_catalog_drop_checkpoint_regular_frontier` on the source, its copy sessions are refused with `LOCAL_CATALOG_COPY_RETRY`: `local_catalog_copy_sessions_refused` rises, no attempt is counted, and the copy stays bootstrapping instead of treating the source as one that predates PR a. With the flag cleared, the copy opens. |
| `RepeatedBeginTimeoutAvoidsSource` | On 3 masters, with the copy's Begin timeout at 2 s and a 4 s Begin delay on the first follower (`TEST_local_catalog_delay_copy_begin_uuid`, `TEST_local_catalog_copy_begin_delay_ms`, `remote_bootstrap_service.cc:265-269`), both scaled by the time multiplier: the first two sources are the slow master, every later source is another master, and the copy bootstraps once. |
| `TimedOutBeginSessionEnded` | On `PgLocalCatalogCopyFailoverTest`, with the slow master set up as above: after the copy opens, the slow master releases its session (serving-data gauge 0, no checkpoint dirs) well before `remote_bootstrap_idle_timeout_ms`. |
| `RemoteBootstrapServiceTest.TestEndSessionsOfRequestor` | A unit test in `tserver/remote_bootstrap_service-test.cc`. An End with an empty id and a requestor or tablet mismatch returns NotFound and keeps the session; a match by requestor and tablet with an empty id ends it; an exact id still ends its session. |
| `RefusedRetryAfterTimeoutCleansSession` | With `TEST_local_catalog_refuse_copy_sessions_uuid` on the first follower and a Begin timeout, the retry is refused before `CreateRemoteSession` runs, and the first session is ended by requestor and tablet when the master is avoided. After that, the source holds no session for the copy. |
| `PostDownloadFailureAvoidsSource` | On 3 masters, with `TEST_local_catalog_fail_peer_start` set, the second attempt uses a different master than the first. It covers the post-download failures through a peer-start failure rather than a pending apply. |
| `NoncopyCheckpointFailsFastBehindNoncopyHolder` | On `PgLocalCatalogCopyTest`. With `local_catalog_noncopy_checkpoint_wait_ms` at 10 s, a second non-copy Begin behind a non-copy holder paused at `TEST_pause_create_checkpoint` fails with "Unable to acquire checkpoint lock" in under `500ms * kTimeMultiplier`. |
| `LoadWaitTimeoutRebootstraps` | On `PgLocalCatalogCopyTest`. With `local_catalog_open_txn_wait_ms` at `2000 * kTimeMultiplier` and the participant's load-finished step paused past it (`TEST_local_catalog_pause_load_finished`), the copy re-bootstraps, then opens once the pause is released. |
| `CorruptCopyInstanceFileLeavesTserverUp` | With the copy's instance files overwritten, the copy's init fails ("FSManager root is not empty", `fs/fs_manager.cc:643`). The tserver starts and serves, `local_catalog_copy_init_failures` is 1, and there is no copy. |
| `MasterRbsWaitsForCopyCheckpoint` | While a copy checkpoint is held (`TEST_pause_create_checkpoint`, `tablet_snapshots.cc:1515`), a master-to-master remote bootstrap from the same source waits and succeeds once the copy checkpoint is released within `local_catalog_noncopy_checkpoint_wait_ms`. Held longer than that, it fails with today's error. |
| `SnapshotApplyWaitsForOneCopyCheckpoint` | On `PgLocalCatalogCopyTest`, with sessions on the leader (`TEST_local_catalog_bootstrap_source_leader`). Copy A holds the leader's checkpoint lock under `TEST_pause_create_checkpoint`. Copy B is held at `TEST_local_catalog_pause_after_preflush` before a snapshot starts; once released, it is refused at its check before the try-lock. A fresh copy C, begun while the snapshot waits, is refused in `CreateRemoteSession` within 1 s. Both refusals raise `local_catalog_copy_sessions_refused_for_snapshot` and leave no session. After A is released, the snapshot's checkpoint finishes within 1 s. **Fails without the snapshot-wait count for B:** B is refused only by its failed try-lock, so `local_catalog_copy_sessions_refused_for_snapshot` does not rise for it. **Fails without the `CreateRemoteSession` check:** C's Begin blocks in `CheckReadyAsRbsSource` behind the waiting apply and is not refused within 1 s. |
| `CopyRefusalLeavesNoSession` | A copy session refused for each reason (loader, try-lock, serve flag, snapshot wait, and a refusal after the checkpoint) leaves no entry in the source's sessions and no extra log anchor. |
| `BeginTimeoutDoesNotLeakSession` | With `TEST_rbs_sleep_after_taking_metadata_ms` past the copy's Begin timeout, the copy retries. The source never holds more than one session from the copy's uuid, and the old checkpoint dir is gone after the retry. The copy's uuid is unchanged across the re-bootstrap. |
| `CopyIsEncryptedAtRest` | With encryption at rest on the tserver and an unencrypted master, hold the copy at `TEST_local_catalog_pause_after_fixup`, before any flush or compaction. Every regular file under the copy's four dirs and its FsManager root except `<root>/instance` carries the encryption header: each downloaded SST, MANIFEST and CURRENT, the superblock, cmeta, the marker and the done file. A known role password hash is absent from their raw bytes and from `<root>/instance`, which FsManager writes unencrypted (`fs/fs_manager.cc:758`). After open and a pushed DDL, the same holds for the WAL segments and the settle file. **Fails without `download_env`:** the downloaded SSTs and MANIFEST have no header, and the hash is in them. |
| `BootstrapDuringPitrRestore` | With `local_catalog_begin_session_timeout_ms` at 10000, hold a sys catalog restore once in `TEST_pause_sys_catalog_restore_before_shutdown_storages` and once in `TEST_pause_sys_catalog_restore_holding_checkpoint_lock`, after its pause. The master refuses a second restore to the same point, so the test takes a new restore point before the second hold. Each time a copy session fails with `LOCAL_CATALOG_COPY_RETRY` within 1 s, and `local_catalog_copy_sessions_refused_for_restore` rises. Once resumed, the restore completes, and the copy bootstraps afterwards and matches (PR b). **Fails without the `CreateRemoteSession` check:** both holds are inside the restore's apply, so the Begin blocks in `CheckReadyAsRbsSource` until it times out after 10 s, and the 1 s assertion fails. |
| `RestoreWaitsForOneCopyCheckpoint` | On follower F, hold copy A's checkpoint with `TEST_pause_create_checkpoint` and start a database restore; F's restore pauses waiting for A. Copy B's session to F is refused within 1 s and leaves no session. Release A after 2 s: F's restore completes within 1 s of the release, and A's copy reseeds at the restore entry and matches. Then hold copy C's session on F in `TEST_local_catalog_pause_after_preflush`, start F's next restore with `TEST_pause_sys_catalog_restore_before_shutdown_storages`, release C with `TEST_pause_create_checkpoint` still set, and then the restore: C is refused at its check before the try-lock, and the restore completes within 1 s. **Fails without the checks around the try-lock:** C's checkpoint is held in `TEST_pause_create_checkpoint`, so the restore's pause waits past 1 s. |
| `ServeCopySessionsOffRefuses` | With `local_catalog_serve_copy_sessions = false` on every master, copy sessions are refused, `local_catalog_copy_sessions_refused` rises, and no checkpoint dir is created. With the flag back on, the copy bootstraps. |
| `OldMasterNeverServesCopy` | With `TEST_local_catalog_ignore_copy_session` on every master, the copy never opens, ends each session at once, and tries each master no more than once per `local_catalog_bootstrap_old_master_backoff_ms` (set low for the test). |
| `MixedMastersBootstrapFromNew` | An ExternalMiniCluster test. With the flag on one of 3 masters, the copy bootstraps from a new master and backs off the old one. |
| `IntentRemovalStampNotAboveApplied` | On a follower master, hold the apply of a DDL's write op with `TEST_tablet_pause_apply_write_ops` (`write_operation.cc:106-107`), recording the held op at sync point `WriteOperation::ApplyOperation:BeforePause`. Debug builds only, because that sync point is debug-only (`util/sync_point.h:135-141`). From another thread, call `GetLastReplicatedData`, as intent removal does: it does not return while the apply is held, and returns at or above the held op once released. Flush the intents DB: its flushed op id is at or below the last applied op. This test passes today: the scenario it covers cannot occur (section 3), and it guards that. |
| `FrontierAboveSettleRefused` | With `TEST_local_catalog_settle_op_below_frontier` on follower A, the copy rejects A's checkpoint, `local_catalog_frontier_above_settle` is 1, and the next session is on another master. **Fails without the check:** the copy opens from A and the counter stays 0. |
| `CopySessionSkipsAnchorAndRetryableFlush` | With a follower source, a copy session registers no remote log anchor on the leader, and a master-to-master RBS from the same follower does. Only the anchor is checked: masters never enable bootstrap-state flushing (`tablet/tablet_peer.cc:2129-2136`; only `ts_tablet_manager.cc:2875` enables it), so the retryable-requests flush cannot tell the two kinds of session apart. |
| `ShutdownDuringFetchAndReask` | Shut the tserver down while `TEST_local_catalog_pause_during_fetch` holds `FetchAll`, then, in a second run, while `TEST_local_catalog_pause_reask` holds a re-ask of a held DDL. Both pauses wake on the stop flag. In a third run, shut down while `TEST_local_catalog_pause_source_selection` holds the thread before `ListMasters`, so the thread resumes after `StartShutdown`. Each shutdown completes within 15 s, and the next start wipes and bootstraps. |
| `BootstrappingAnswersDoNotReseed` | A copy held in bootstrap over several cycles (`TEST_local_catalog_pause_after_fixup`) leaves the reseed count unchanged, since an open copy answers NO_COPY in PR a, and shows in `local_catalog_push_targets_bootstrapping` until it opens. |

**PR b**

| Test | Proves |
|---|---|
| `CopyMatchesMaster` | After a DDL, rows of `pg_class`, `pg_attribute` and `pg_yb_catalog_version` on the copy at `S_c` equal the master's. **This test fails without the change:** with the stub the target is `no_copy`, and the wait for `applied_index >= E` times out. |
| `LaggingIntentsFrontierBootstrap` | With `TEST_rbs_pause_between_checkpoints` and DDLs (some updating one column of a catalog row) committed during the pause, `F_i < F_r`. Bootstrap, push to E, compact both DBs on both sides: the copy equals the master, and the master capped a batch at `F_r`. **Fails without the window:** the regular DB re-applies `(F_i, F_r]` and the compacted rows differ, or with `P = F_r`, intents in the window are missing. |
| `ReversedFrontiersApply` | Flush the master, abort a DDL, then flush the intents DB alone. The response has `F_i > F_r`, the copy answers no `regular_op_id`, and the marker is at `F_i`. Push 20 DDLs, compact both sides: the copy equals the master. |
| `ApplyAboveRegularFrontierRebootstraps` | A DDL with intents written before the intents checkpoint commits during `TEST_rbs_pause_between_checkpoints`, after the regular checkpoint. The copy re-bootstraps on its APPLY (`local_catalog_settle_rebootstraps` and `local_catalog_open_txn_rebootstraps` rise), and the next copy matches the master. **Fails if the apply task runs Bootstrap:** the drain waits on the task's own token, and the copy never re-bootstraps. |
| `LaggingSourceIsDemoted` | Hold the copy at `TEST_local_catalog_pause_after_fixup` after a download from follower A. With small segments and `log_min_seconds_to_retain = 0`, write and GC on the leader until its log lacks `P`. Release: the first push reseeds, `local_catalog_early_reseeds` is 1, and the next session is opened on a master other than A. **Fails without the demotion:** with A still reachable, the next session goes to A again. |
| `BootstrapAfterCommitBeforeIntentRemoval` | With `TEST_no_schedule_remove_intents` on the source, commit a DDL and bootstrap. There is no retry; after P reaches `R` the copy holds no native intents for it, and the rows match. |
| `BootstrapWithAbortedDdlIntents` | Abort a DDL while intent removal is held, wait until the source drops it from the map, then bootstrap. There is no retry, its intents are gone after settling, and none of its rows are visible. |
| `SustainedDdlBootstrapConverges` | Two sessions loop CREATE TEMP TABLE and DROP with 1 s of think time, and a third runs ALTER TABLE on a user table. Ten copies bootstrap during the load. Each opens within 120 s and with at most 5 downloads, `local_catalog_bootstrap_attempts` equals its downloads, and all match the master after the load stops. The bound follows from section 3 with p near 0.2. |
| `SharedSlotRespectsWindowEnd` | Two copies at the same `P`, one answering a different `regular_op_id` through `TEST_local_catalog_answer_regular_op_id`. Each batch ends at its own copy's window end, and both copies match the master. **Fails with slots keyed by `from` alone:** the second copy is sent the first's batch, which straddles its window end, and it answers GAP every cycle. |
| `OpenDdlIsStagedNotVisible` | A paused DDL's rows are staged and invisible at `S_c`; visible after commit. |
| `SkippedBatchIsRefused`, `DuplicateBatchIsAcked` | GAP at P for `from > P`; OK with no write for `to <= P`. |
| `ProbeAnswersFollowTheProto` | A probe above P gets GAP; at or below P gets OK; both carry P. |
| `SafeTimeAdvancesWhileIdle` | `S_c` rises across two idle timer cycles. |
| `StaleTermReseedIsRefused` | A copy that has seen term T, sent a reseed with T-1 and `from == P`, does not bootstrap and answers OK with P. |
| `LeaderFailoverDuringBootstrap` | Stepping down the leader mid-`FetchAll` does not stop the bootstrap; the new leader's pushes bring the copy to E with matching rows. |
| `CreateDatabaseReachesCopy` | CREATE DATABASE (add-table CHANGE_METADATA) and DROP DATABASE (remove-table) apply; the copy's table list and rows match. |
| `PitrRestoreReseedsCopy` | Restoring a database reseeds the copy exactly once; it reopens and matches. |
| `ChangeMetadataBatchIsAlone` | CREATE DATABASE, then DROP DATABASE. Every batch the copy receives that holds a CHANGE_METADATA holds nothing else, and the copy reaches E with matching rows and table list. A unit test on `BuildBatch` checks the same for writes followed by a CHANGE_METADATA in one read. **Fails without the pusher change:** with `TEST_local_catalog_end_batch_after_change_metadata`, the copy answers GAP to the mixed batch and never reaches E. |
| `RestoreInWindowDoesNotDemote` | With `advance_intents_flushed_op_id_to_match_regular = false` on every master, run one DDL, restore a database to a time before it, then bootstrap from follower A. The first push reseeds with RESTORE: `local_catalog_restore_reseeds` rises, `local_catalog_early_reseeds` stays 0, and A is not on the avoid list. After a DDL and an intents flush on every master, the copy bootstraps and matches, including the rows the restore's filter hides. With the flag at its default, a restore costs at most one restore reseed. **Fails without `reseed_reason`:** `local_catalog_early_reseeds` rises and the next session avoids A. |
| `ShutdownWithPushInFlight` | Hold a batch in its apply with `TEST_local_catalog_pause_apply`, which wakes on the stop flag, and queue a second push. Shut the tserver down: it completes within 15 s, the held push is answered, the queued one is answered `ServiceUnavailable`, and nothing DFATALs. |
| `CopyWalIsGarbageCollected` | The copy's WAL segment count drops after DDLs and a flush. The intents frontier does not pin GC once a DDL has flushed intents. |

**PR c**

| Test | Proves |
|---|---|
| `RestartReusesTheCopyWithoutAskingMaster` | No new source session; `local_catalog_bootstraps` is unchanged; the copy reaches E. |
| `RestartSetsSafeTimeWithoutDdl` | After a restart, `S_c` becomes set at the next timer cycle with no DDL. |
| `CrashAfterApplyRecoversExactPosition` | Killing the tserver after applies (no flush): the recovered P equals the last applied `to`, and the rows match with no duplicates. |
| `RestartInsideWindowResumes` | With `TEST_rbs_pause_between_checkpoints` and DDLs committed during the pause, `F_i < F_r`; include a DDL whose intents are pushed in the window and whose APPLY is above `F_r`. Hold pushes with `TEST_local_catalog_pause_apply` once P is inside `(F_i, F_r]`, and kill the tserver. After restart, P equals the `to` of the last applied window batch, `F_r` is the done file's, and the master's next batch starts at P. After the APPLY and a compaction of both DBs on both sides, the copy equals the master. |
| `RestartBeforeDoneFileRebootstraps` | A restart during `TEST_local_catalog_pause_after_fixup` wipes the copy's files and bootstraps once more. |
| `CrashMidWipeRebootstraps` | With `TEST_local_catalog_pause_wipe`, kill the tserver after the done file is deleted and before the four dirs are moved; then again with two of them moved. Each start bootstraps, and the copy never serves an empty catalog. Separately, delete the regular RocksDB dir behind a done file: the restart's frontier check wipes and bootstraps. **Fails with the done file deleted last:** the restart opens the missing RocksDB dir as an empty tablet and serves it. |
| `RestartWhileUnsettledSettles` | As in `BootstrapAfterCommitBeforeIntentRemoval`, but with `TEST_local_catalog_pause_apply` holding P below `R`, restart. The copy reopens unsettled, settles once P reaches `R`, and matches. |
| `RestartRightAfterSettling` | As in `BootstrapAfterCommitBeforeIntentRemoval`, kill the tserver at `TEST_local_catalog_pause_after_settle`. The copy reopens, loads the finished ids again, finds `P >= R`, and removes them before it serves; no provisional record of them is visible afterwards. A loaded id added outside the finished set makes it re-bootstrap. |
| `ReversedFrontiersSurviveRestart` | As in `ReversedFrontiersApply`, then kill the tserver before the copy flushes and restart. The copy replays and equals the master. **Fails with `L = F_r`:** replay skips the intents of the first local ops, and a DDL staged there is missing after its APPLY. |
| `ChangeMetadataBeforeCheckpointThenPushedSurvivesRestart` | With `TEST_local_catalog_pause_after_preflush` holding a copy session, step the master leader down twice and run CREATE DATABASE, with `interval_durable_wal_write_ms` raised so its data ops stay out of the in-lock flush. Release. Precondition: the source's superblock change-metadata id is above `L`. The copy's superblock has it at `L`. Push a second CREATE DATABASE, kill the tserver, restart: the copy opens and its table list and rows match the master. **Fails without the reset:** the pushed CHANGE_METADATA gets a local op id below the kept one, and its superblock flush fails `flushed <= applied`. |
| `CrashAroundChangeMetadataBatch` | CREATE DATABASE. Kill the tserver at `TEST_local_catalog_crash_after_change_metadata_op`, after the CHANGE_METADATA op and before its position row. On restart the master re-sends that batch alone; the table list and rows match the master after compacting both sides, so no write of the earlier batch was applied twice. Repeat with the kill between the write batch and the CHANGE_METADATA batch. **Fails without the pusher change:** the mixed batch is answered GAP, so the copy never reaches the CHANGE_METADATA. |
| `CreateDatabaseReachesCopyAcrossRestart` | CREATE DATABASE, restart, then a DDL in the new database: the copy matches. |
| `FlagOffLeavesCopyUnopened` | A restart with the flag off leaves the copy unopened, with listings and heartbeats unchanged. Flag back on: the copy resumes at P, or reseeds after the master's log GC. |
| `RollbackLeavesCopyDirUnread` | With a copy on disk, restart the tserver with `enable_local_tserver_catalog = false` and `TEST` hooks off: `TSTabletManager` lists no tablet from `tserver_local_catalog`, and the dir is untouched. The previous release's binary is covered by the upgrade suite (section 8). |
| `TserverOnMasterOff` (`PgLocalCatalogMasterOffTest`) | Exactly one bootstrap; no crash loop; no further remote bootstrap sessions. |
| `RbsSessionCapRefusesExtra` | With a cap of 1, copy A's transfer is held (`TEST_local_catalog_pause_during_fetch`) while copy B bootstraps. B is refused while A is held: the refusal counter rises, and the source never has more than one copy session. Once A is released, both converge. **Fails with the cap removed:** A holds no checkpoint lock during the fetch, so B's try-lock succeeds, B's session opens while A is held, and the counter stays at 0. |
| `CopySessionsYieldToMasterRbs` | While a master is the source of a master-to-master remote bootstrap, copy sessions are refused there and succeed elsewhere. |
| `MasterRbsKeepsRateShare` | With a low `remote_bootstrap_rate_limit_bytes_per_sec`, four copy transfers held running (`TEST_local_catalog_pause_during_fetch` released in steps) and a master-to-master RBS started: the master RBS moves at least 70% of the budget, from the session's `total_bytes` log. **Fails without the share:** it gets about a fifth. |

Unit tests in `tserver/local_catalog_copy-test.cc` cover the kServing rule table, the settle rules
on synthetic batches, and the fix-up of a synthetic superblock.

## 8. Open questions

**Source selection and the master's log**

1. **Assumption: the listener runs before the checkpoint reads the intents frontier.** I assume
   the advance from the pre-flush's regular flush (`tablet.cc:721-733`) usually lands before the
   in-lock checkpoint reads `F_i`. If not, `F_i` is the previous regular flush. Correctness does
   not depend on it; `IdleIntentsFrontierFollowsRegular` checks that it is close. That test also
   assumes YCQL keyspace create and delete write only the sys catalog's regular DB.

**Position row**

2. **Assumption: the position row stays out of everyone's way.** It is a row in the sys.catalog
   primary table under a reserved entry type. I assume it is invisible to issue-3 readers (PG reads
   cotables, not the primary table) and valid for the compaction filter, and that issue 26's
   master-only record handling does not touch rows written locally.
3. **Assumption: the position row's hybrid time.** Each row sets `external_hybrid_time` to the local
   clock's now. I have not verified that the external write path (`write_query.cc:533-535`) accepts a
   pair with a time unrelated to the request's `external_hybrid_time`.
4. **Assumption: dropping the retention bound is safe.** The argument rests on two facts: every
   flushed version is WAL-durable, and the recovered P matches the data exactly. I reasoned this from
   the replay and flush gating; no test covers it beyond `CrashAfterApplyRecoversExactPosition`.
5. **Assumption, for issue 5:** an acknowledged position does not survive a power loss, because the
   WAL is not fsynced per batch. Issue 5 must not rely on it.
6. **Not verified: the API to wait at open.** I have not found the API for waiting until a
   single-voter peer has applied its last logged op after its election.
7. **Not decided: who reads S in the position row.** It is written but not used after a restart.

**Bootstrap**

8. **Assumption:** a fabricated marker on a tablet that never had segments, followed by local
   segments above it, opens and replays normally. I also assume the participant's CDC retain op id
   stays invalid on a tablet with no CDC stream, which is what makes
   `skip_wal_replay_from_beginning_with_cdc` irrelevant (section 3). I read the marker code but did not trace this path.
   The values for `monotonic_counter`, `entry_time` and `last_segment_sequence_number` are not
   settled. I assume `monotonic_counter = 0` is harmless because the sys catalog has no YCQL
   counters.
9. **Assumption: the frontier's hybrid time bounds the data.** The marker takes the larger frontier
   hybrid time. I assume a flushed frontier's hybrid time is at least that of every op it covers; I
   did not check the frontier merge rule.
10. **Assumption:** `current_term >= L.term` in a fresh single-voter cmeta orders local op ids above
    `L`.
11. **Closed: ops apply in index order, and every stamp is an applied op.** Verified in section 2
    (Apply order). What remains assumed is the RocksDB side: a flush whose frontier covers an op id
    also covers every older memtable, so a write made before the stamped one is in the flushed
    files. I did not read the memtable flush ordering.
12. **Not verified: private-copy mode's scope.** I have not confirmed that it can switch off every
    coordinator contact: the loader's resolvers (`transaction_loader.cc:319-322`), the participant's
    resolvers (`transaction_participant.cc:386-392, 1241-1249`), and the cleanup and abort-check
    paths. Nor have I found the participant API that lists loaded ids or removes a loaded
    transaction's intents without a coordinator.
13. **Not verified: follower discovery.** `MasterClusterProxy::ListMasters` returns
    uuids only, and roles and addresses for picking a follower have not been checked. The avoid
    list is keyed by master uuid, which the done file's `source_uuid` also uses.
14. **Not verified: the reserved tablet id.** Neither the `kLocalCatalogTabletId` value nor its
    non-collision with generated ids has been checked.
15. **Assumption: the sys catalog size.** The estimate in section 3 comes from the broader design, not
    a measurement.
16. **Assumption: external writes and the local clock.** Updating the local clock to record times
    keeps the copy's MVCC safe time at or above every external hybrid time, which issue-3 reads at a
    master S rely on.
17. **Closed: durability before the done file.** `DownloadFile` syncs each file at its end
    (`remote_bootstrap_file_downloader.cc:310`) and every `bytes_remote_bootstrap_durable_write_mb`
    (295-301), on both paths.
    `Finish` writes the superblock and cmeta through `pb_util` with SYNC
    (`util/pb_util.cc:839-878`). Step 6.4 fsyncs the dirs.
18. **Assumption: an early LOG_GONE or ENTRY_MISMATCH reseed means a lagging source.** A restore
    reseed no longer demotes (`reseed_reason`). UNKNOWN_TERM and INDEX_ZERO cannot be the answer at
    an initial position with a known term and a non-zero index; I did not look for other causes.

**Checkpoint and native transactions**

19. **Assumption: a cleanup is final.** A transaction absent from the source's map is taken as
    finished, so its APPLY, if any, is at or below `R`. This assumes that IMMEDIATE_CLEANUP and
    GRACEFUL_CLEANUP are sent only for a transaction whose abort is decided, so no APPLY follows a
    removal by cleanup. The master's own intents would be lost otherwise, but I did not trace the
    coordinator's senders. I also assume that a removed transaction is never re-added with intents.
    `ReplicatedAborted` re-adds an entry with no intents (`transaction_participant.cc:2581-2596`),
    which is in the open set and so only causes a re-ask.
20. **Not verified: the frontier capture.** I assume `LogAndApply` updates `flushed_frontier_` and
    `manifest_file_size_` under the DB mutex (`version_set.cc:2824-2831`). If not, the frontier read
    in `GetLiveFiles` could disagree with the copied manifest. `CheckpointFrontiersMatchManifests`
    checks it.
21. **Assumption: staged intents left by the window are harmless.** They are external intents that
    nothing applies. I assume reads ignore them and that they only take space until the compaction
    filter drops them after `external_intent_cleanup_secs` (24 h).
22. **Assumption: one header format for both envs.** Downloaded SSTs are encrypted by the yb
    encrypted env and read by the RocksDB encrypted env. Both wrap the same `HeaderManager` and
    `EncryptedRandomAccessFile` (`rocksdb_encrypted_file_factory.cc:124-131`), so I assume a file
    written by one is readable by the other. I did not compare `EncryptedWritableFile` with
    `RocksDBEncryptedWritableFile`. `CopyIsEncryptedAtRest` opens the copy, so it fails if not.
23. **Not verified: the non-copy wait's deadline.** I assume the service can read the incoming
    Begin RPC's deadline from its `RpcContext`. A copy checkpoint longer than that deadline still
    fails a master-to-master RBS.
24. **Not measured: the window and the time under the lock.** The step-2 flush shrinks `(F_i, F_r]`,
    but `Tablet::Flush` starts the intents flush first without waiting (`tablet.cc:2961-2979`). The
    time a copy checkpoint holds `create_checkpoint_lock`, which bounds a snapshot apply's wait, is
    also unmeasured.
25. **Assumption: the re-ask bound and log retention.** `local_catalog_open_txn_wait_ms` (300 s) is
    meant to leave the entry at `F_i` in the master's log. GC measures age from a segment's close
    (`log.cc:1729-1750`), so the segment holding `P` survives 900 s after it closes, but it may have
    closed before the checkpoint. I assume download, open and re-ask fit in what remains; if not,
    the copy is reseeded once and demotes the source (section 3).
26. **Closed: the copy's receive budget is shared.** The receiver divides the flag by every remote
    client started in the process (`remote_bootstrap_file_downloader.cc:187-198`,
    `remote_client_base.cc:148-157`), and the copy's client is one of them. A copy download
    therefore takes an equal share of the tserver's budget with its user-tablet RBS, and slows them
    by that share while it runs. No change: the download is one per tserver and bounded by the
    catalog size.
27. **Assumption: masters are upgraded before tservers.** Against an older master a copy never opens,
    and each try costs that master a checkpoint (section 3).
28. **Not verified: rollback with the previous release's binary.** The C++ test only simulates it
    with the flag off. I assume the upgrade suite can start an older tserver on a data dir that
    holds `tserver_local_catalog`; I did not check that suite.

**Round-6 additions**

35. **Assumption: the sys catalog takes no async writes.** An async write's intents can be in a
    flushed intents SST under a lower frontier (section 2). That adds data, never removes it: the
    op is re-pushed and staged as external intents beside the native ones, and its transaction is
    in the open set while it runs. I did not check whether any sys catalog write sets
    `use_async_write` (`write_query.cc:341`).
36. **Assumption: after a restore, no op above it carries a write or APPLY of a transaction started
    before it.** The master ignores such transactions (`tablet.cc:948-950`), and the copy, with
    `restoration_hybrid_time` reset, would not. I did not trace the coordinator after a restore.
    The reseed at every restore entry (section 3) keeps a copy from crossing one by pushes, so this
    matters only for transactions loaded from a checkpoint taken after the restore, which are not in
    the source's cleared map and so are taken for finished.
37. **Assumption: an answer after `StartShutdown` reaches the master.** The drain runs before the
    messenger stops, so I assume the held push's response is sent. I did not check what the
    messenger does with a response queued as it shuts down.
38. **Not measured: compaction under the small SSTs of a rolling restart in PR a** (Master side).
39. **Assumption: `remote_bootstrap_idle_timeout_ms` is 2 h on any master that has not finished the
    upgrade's AUTO flag promotion** (`remote_bootstrap_service.cc:91-96`, class `kLocalVolatile`,
    `util/flags/auto_flags.h:60-62`). I did not check when promotion runs relative to the masters'
    restarts. The copy's own timeout cap does not depend on it.
40. **Verdict on `SetDB` clearing the participant.** The copy's open and reseed build a new tablet
    each time, so its participant's `SetDB` is always the first call, which loads
    (`transaction_participant.cc:1230-1247`); the clearing branch (1249-1258) runs only from
    `OpenKeyValueTablet` on an open tablet, at a fast PITR (`catalog_manager_ext.cc:3299`) or a
    truncate (`tablet.cc:4966`), neither of which the copy runs. No APPLY is dropped on the copy. On
    the source a restore clears the map; see 36.
41. **Assumption: `RestoreSysCatalogFastPitr` is the only path that pauses a running sys catalog's
    blocking counter, besides shutdown.** I did not search for others. The refusal of
    `CreateCheckpoint`'s `TryAgain` covers any of them; the restore-pending count does not.
42. **Accepted: a restore that begins after the step-5 check blocks the Begin.** The session's
    reads of the Raft state wait for the restore's apply, so the copy's Begin can wait until its
    RPC timeout and then retry (Copy sessions, restore subsection). I did not measure how often a
    restore lands in that window.
43. **Not decided: whether the master should check the re-ask bound against its log retention.**
    The tserver cannot (Native transactions). A copy whose wait outlasts the retention is not
    answered GAP: its first push is a LOG_GONE reseed, and the early reseed demotes the source
    (Bootstrap, early reseed; section 5, "`F_i`'s suffix GC'd on the master"; question 25).

**What later issues in the broader design rely on, and what this design makes harder**

29. **Issue 3 (serving reads).** It must not read from an unsettled copy: native intents of finished
    transactions are still present as provisional records.
30. **PITR in place (design 7.7).** The copy applies the restore filter itself, using
    `restoration_hybrid_time`, which this design resets, and the frontier's `db_oid_to_ht_filter`,
    which it keeps as downloaded (fix-up table) but never sets. A global filter
    (`consensus_frontier.h`, "the global filter can be set") would hide position rows written after the restore time, and the recovered P would be wrong. The in-place
    restore issue must exempt the position row or rewrite it.
31. **Inline pages in the lock release (design 5.6).** The release handler must apply through the
    same serial token, and "the handler never waits" conflicts with a synchronous Raft write per
    batch. Issue 4 decides.
32. **Issue 9 (design 7.1a).** The conversion must respect the window (when `F_i < F_r`) and the
    settle rules: an open transaction's native intents at or below `F_i` and its external intents
    above it form one transaction. Until it lands, a DDL spanning the checkpoint costs a download
    (section 3).
33. **Issue 5 and 18 (design 5.10).** Their reseed and fault paths must go through the same quiesce.
    Their states extend kAbsent/kBootstrapping/kOpening/kServing/kStopped.
34. **Not searched: the gotchas datapack.** It is listed in the root MEKO.md, but I had no search
    tool for it. The sub-directory MEKO.md files are absent.
