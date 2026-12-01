// Copyright (c) YugabyteDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied.  See the License for the specific language governing permissions and limitations
// under the License.
//

// Microbenchmarks reproducing the master snapshot Raft replication follower-stall failure mode:
//   1. BM_SnapshotRaftEntryPayloadLifecycle: measures Raft payload sizes (CREATE_ON_MASTER,
//      create-complete WRITE_OP, delete-complete WRITE_OP) and serialization cost across large
//      table/tablet counts, comparing unpruned vs. pruned SysRowEntries and delete-time pruning.
//   2. BM_SnapshotFollowerApplyParse: measures follower-side ApplyWritePair SysSnapshotEntryPB
//      deserialization + SnapshotState reconstruction cost on create-complete and delete-complete.
//   3. BM_RaftSlowTransferFollowerStall: drives a real RaftConsensus follower + PeriodicTimer
//      failure detector through a 10x time-scaled slow-transfer timeout -> 0-op backoff probe
//      (PRECEDING_ENTRY_DIDNT_MATCH) -> resend timeline and counts spurious follower elections
//      with LMP-mismatch snoozing disabled vs. enabled.
//
// Build and run (use a release build for meaningful numbers):
//   ./yb_build.sh release --cxx-benchmark snapshot_raft_replication-benchmark

#include <benchmark/benchmark.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "yb/common/common.pb.h"
#include "yb/common/schema.h"
#include "yb/common/snapshot.h"

#include "yb/consensus/consensus.messages.h"
#include "yb/consensus/consensus_meta.h"
#include "yb/consensus/consensus_peers.h"
#include "yb/consensus/consensus_queue.h"
#include "yb/consensus/log.h"
#include "yb/consensus/metadata.pb.h"
#include "yb/consensus/peer_manager.h"
#include "yb/consensus/raft_consensus.h"
#include "yb/consensus/retryable_requests.h"
#include "yb/consensus/test_consensus_context.h"

#include "yb/docdb/docdb.pb.h"
#include "yb/dockv/value_type.h"

#include "yb/fs/fs_manager.h"

#include "yb/gutil/bind.h"

#include "yb/master/catalog_entity_info.pb.h"
#include "yb/master/master_backup.pb.h"
#include "yb/master/snapshot_coordinator_context.h"
#include "yb/master/snapshot_state.h"
#include "yb/master/sys_catalog.h"

#include "yb/rpc/messenger.h"
#include "yb/rpc/strand.h"
#include "yb/rpc/thread_pool.h"

#include "yb/server/logical_clock.h"

#include "yb/tserver/backup.pb.h"

#include "yb/util/env.h"
#include "yb/util/format.h"
#include "yb/util/mem_tracker.h"
#include "yb/util/metrics.h"
#include "yb/util/monotime.h"
#include "yb/util/pb_util.h"
#include "yb/util/scope_exit.h"
#include "yb/util/status_log.h"
#include "yb/util/threadpool.h"
#include "yb/util/uuid.h"

DECLARE_bool(enable_leader_failure_detection);
DECLARE_bool(never_fsync);
DECLARE_double(leader_failure_max_missed_heartbeat_periods);
DECLARE_int32(raft_heartbeat_interval_ms);
DECLARE_int32(raft_max_consecutive_lmp_mismatch_snoozes);

METRIC_DECLARE_entity(table);
METRIC_DECLARE_entity(tablet);

using namespace std::literals;

namespace yb::master {
namespace {

class BenchSnapshotCoordinatorContext : public SnapshotCoordinatorContext {
 public:
  BenchSnapshotCoordinatorContext() : schema_(SysCatalogTable::BuildTableSchema()) {}

  TabletInfos GetTabletInfos(const std::vector<TabletId>& id) override { return {}; }
  AsyncTabletSnapshotOpPtr CreateAsyncTabletSnapshotOp(
      const TabletInfoPtr& tablet, const std::string& snapshot_id,
      tserver::TabletSnapshotOpRequestPB::Operation operation, const LeaderEpoch& epoch,
      TabletSnapshotOperationCallback callback) override {
    return nullptr;
  }
  void ScheduleTabletSnapshotOp(const AsyncTabletSnapshotOpPtr& operation) override {}
  Result<SysRowEntries> CollectEntriesForSnapshot(
      const google::protobuf::RepeatedPtrField<TableIdentifierPB>& tables,
      IncludeHiddenTables includeHiddenTables) override {
    return SysRowEntries();
  }
  Status RestoreSysCatalog(
      SnapshotScheduleRestoration* restoration, tablet::Tablet* tablet, bool leader_mode,
      Status* complete_status) override {
    return Status::OK();
  }
  Status VerifyRestoredObjects(
      const std::unordered_map<std::string, SysRowEntryType>& objects,
      const google::protobuf::RepeatedPtrField<TableIdentifierPB>& tables) override {
    return Status::OK();
  }
  Status CheckNoYsqlDdlVerificationInProgress(const NamespaceId& namespace_id) const override {
    return Status::OK();
  }
  void CleanupHiddenObjects(
      const ScheduleMinRestoreTime& schedule_min_restore_time, const LeaderEpoch& epoch) override {}
  const Schema& schema() override { return schema_; }
  Status Submit(std::unique_ptr<tablet::Operation> operation, int64_t leader_term) override {
    return Status::OK();
  }
  void PrepareRestore(const TxnSnapshotRestorationId& restoration_id) override {}
  rpc::Scheduler& Scheduler() override {
    LOG(FATAL) << "Unexpected Scheduler() call";
  }
  int64_t LeaderTerm() override { return 1; }
  server::Clock* Clock() override { return nullptr; }
  Result<size_t> GetNumLiveTServersForActiveCluster() override { return 16; }
  Result<scoped_refptr<TableInfo>> GetTableById(const TableId& table_id) const override {
    return STATUS(NotFound, "Not implemented");
  }
  void AddPendingBackFill(const TableId& id) override {}
  Status AdvanceOidCounters(const NamespaceId& namespace_id) override { return Status::OK(); }
  PitrCount pitr_count() const override { return PitrCount(0); }
  Result<SysRowEntries> CollectEntriesAsOfTime(
      const NamespaceId& namespace_id, CollectFlags flags, HybridTime read_time,
      CoarseTimePoint deadline) override {
    return SysRowEntries();
  }

 private:
  Schema schema_;
};

// Builds realistic synthetic catalog entries representing a large multi-region cluster:
// each tablet carries an RF=3 committed_consensus_state with private/broadcast hostnames and
// cloud placement info; each table carries a 16-column schema plus fully_applied_schema.
struct SyntheticCatalog {
  std::string ns_id;
  SysNamespaceEntryPB ns_pb;
  std::vector<std::pair<std::string, SysTablesEntryPB>> tables;
  std::vector<std::pair<std::string, SysTabletsEntryPB>> tablets;
};

SyntheticCatalog BuildSyntheticCatalog(int num_tables, int tablets_per_table) {
  SyntheticCatalog cat;
  cat.ns_id = "00000000000000000000000000000001";
  cat.ns_pb.set_name("bench_db");
  cat.ns_pb.set_database_type(YQL_DATABASE_PGSQL);
  cat.ns_pb.set_state(SysNamespaceEntryPB::RUNNING);

  cat.tables.reserve(num_tables);
  cat.tablets.reserve(static_cast<size_t>(num_tables) * tablets_per_table);

  int global_tablet_idx = 0;
  for (int t = 0; t < num_tables; ++t) {
    std::string table_id = Format("000040000000300080000000000$0", 10000 + t);
    SysTablesEntryPB tbl;
    tbl.set_name(Format("table_$0", t));
    tbl.set_version(3);
    tbl.set_table_type(TableType::PGSQL_TABLE_TYPE);
    tbl.set_namespace_id(cat.ns_id);
    tbl.set_namespace_name("bench_db");
    tbl.set_state(SysTablesEntryPB::RUNNING);
    tbl.set_next_column_id(20);
    tbl.mutable_partition_schema()->set_hash_schema(PartitionSchemaPB::MULTI_COLUMN_HASH_SCHEMA);

    auto* schema = tbl.mutable_schema();
    for (int c = 0; c < 16; ++c) {
      auto* col = schema->add_columns();
      col->set_id(c);
      col->set_name(Format("column_$0", c));
      col->mutable_type()->set_main(
          c == 0 ? PersistentDataType::INT64 : PersistentDataType::STRING);
    }
    *tbl.mutable_fully_applied_schema() = *schema;
    tbl.set_fully_applied_schema_version(3);
    cat.tables.emplace_back(table_id, std::move(tbl));

    for (int i = 0; i < tablets_per_table; ++i) {
      ++global_tablet_idx;
      std::string tablet_id = Format("1000000000000000000000000$0", 1000000 + global_tablet_idx);
      SysTabletsEntryPB tab;
      tab.set_table_id(table_id);
      tab.set_state(SysTabletsEntryPB::RUNNING);
      tab.set_state_msg("Tablet running");
      auto* part = tab.mutable_partition();
      uint16_t start_bucket = static_cast<uint16_t>((65536 / tablets_per_table) * i);
      uint16_t end_bucket = (i + 1 == tablets_per_table)
          ? 0
          : static_cast<uint16_t>((65536 / tablets_per_table) * (i + 1));
      if (i > 0) {
        part->set_partition_key_start(std::string(2, static_cast<char>(start_bucket & 0xFF)));
      }
      if (i + 1 < tablets_per_table) {
        part->set_partition_key_end(std::string(2, static_cast<char>(end_bucket & 0xFF)));
      }

      auto* cstate = tab.mutable_committed_consensus_state();
      cstate->set_current_term(4);
      cstate->set_leader_uuid(Format("20000000000000000000000000000$0", 100 + (i % 3)));
      auto* cfg = cstate->mutable_config();
      cfg->set_committed_op_index(1000 + i);
      for (int p = 0; p < 3; ++p) {
        auto* peer = cfg->add_peers();
        peer->set_permanent_uuid(Format("20000000000000000000000000000$0", 100 + p));
        peer->set_member_type(consensus::PeerMemberType::VOTER);
        auto* priv = peer->add_last_known_private_addr();
        priv->set_host(Format("tserver-region-$0-node-$1.internal.example.com", p, (i % 50) + 1));
        priv->set_port(9100);
        auto* bcast = peer->add_last_known_broadcast_addr();
        bcast->set_host(Format("tserver-region-$0-node-$1.example.com", p, (i % 50) + 1));
        bcast->set_port(9100);
        auto* cloud = peer->mutable_cloud_info();
        cloud->set_placement_cloud("cloud-a");
        cloud->set_placement_region(Format("region-$0", p));
        cloud->set_placement_zone(Format("region-$0-a", p));
      }
      cat.tablets.emplace_back(std::move(tablet_id), std::move(tab));
    }
  }
  return cat;
}

tserver::TabletSnapshotOpRequestPB BuildCreateOnMasterRequest(
    const SyntheticCatalog& cat, bool prune) {
  SysRowEntries entries;
  {
    auto* ns = entries.add_entries();
    ns->set_type(SysRowEntryType::NAMESPACE);
    ns->set_id(cat.ns_id);
    ns->set_data(cat.ns_pb.SerializeAsString());
  }
  for (const auto& [table_id, table_pb] : cat.tables) {
    auto* entry = entries.add_entries();
    entry->set_type(SysRowEntryType::TABLE);
    entry->set_id(table_id);
    if (prune) {
      SysTablesEntryPB copy = table_pb;
      PruneSysTableEntryForSnapshot(&copy);
      entry->set_data(copy.SerializeAsString());
    } else {
      entry->set_data(table_pb.SerializeAsString());
    }
  }

  tserver::TabletSnapshotOpRequestPB req;
  req.set_operation(tserver::TabletSnapshotOpRequestPB::CREATE_ON_MASTER);
  req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
  const auto snap_id = TxnSnapshotId::GenerateRandom();
  req.set_snapshot_id(snap_id.data(), snap_id.size());

  for (const auto& [tablet_id, tablet_pb] : cat.tablets) {
    req.add_tablet_id(tablet_id);
    auto* entry = entries.add_entries();
    entry->set_type(SysRowEntryType::TABLET);
    entry->set_id(tablet_id);
    if (prune) {
      entry->set_data(PruneSysTabletEntryForSnapshot(tablet_pb).SerializeAsString());
    } else {
      entry->set_data(tablet_pb.SerializeAsString());
    }
  }
  req.mutable_extra_data()->PackFrom(entries);
  return req;
}

void BM_SnapshotRaftEntryPayloadLifecycle(benchmark::State& state) {
  const int num_tables = static_cast<int>(state.range(0));
  const int tablets_per_table = static_cast<int>(state.range(1));
  const bool prune = state.range(2) != 0;

  const SyntheticCatalog cat = BuildSyntheticCatalog(num_tables, tablets_per_table);
  BenchSnapshotCoordinatorContext ctx;

  size_t create_raft_bytes = 0;
  size_t complete_raft_bytes = 0;
  size_t delete_raft_bytes = 0;

  for (auto _ : state) {
    // 1. CREATE_ON_MASTER Raft SNAPSHOT_OP payload.
    auto create_req = BuildCreateOnMasterRequest(cat, prune);
    std::string create_wire;
    CHECK(create_req.SerializeToString(&create_wire));
    create_raft_bytes = create_wire.size();

    // 2. Create-complete UpdateSnapshot Raft WRITE_OP payload.
    const auto snap_id = TxnSnapshotId::GenerateRandom();
    SnapshotState snapshot(&ctx, snap_id, create_req);
    TabletSnapshotOperations ops;
    snapshot.PrepareOperations(&ops);
    for (const auto& op : ops) {
      CHECK(snapshot.Done(op.tablet_id, op.serial_no, Status::OK()));
    }
    docdb::KeyValueWriteBatchPB complete_batch;
    CHECK_OK(snapshot.StoreCompletionToWriteBatch(&complete_batch));
    std::string complete_wire;
    CHECK(complete_batch.SerializeToString(&complete_wire));
    complete_raft_bytes = complete_wire.size();

    // 3. DeleteReplicated + leader-generated delete-complete UpdateSnapshot Raft WRITE_OP.
    snapshot.SetInitialTabletsState(SysSnapshotEntryPB::DELETING);
    TabletSnapshotOperations del_ops;
    snapshot.PrepareOperations(&del_ops);
    for (const auto& op : del_ops) {
      CHECK(snapshot.Done(op.tablet_id, op.serial_no, Status::OK()));
    }
    docdb::KeyValueWriteBatchPB delete_batch;
    CHECK_OK(snapshot.StoreCompletionToWriteBatch(
        &delete_batch, /* prune_non_namespace_entries= */ prune));
    std::string delete_wire;
    CHECK(delete_batch.SerializeToString(&delete_wire));
    delete_raft_bytes = delete_wire.size();

    benchmark::DoNotOptimize(create_wire.data());
    benchmark::DoNotOptimize(complete_wire.data());
    benchmark::DoNotOptimize(delete_wire.data());
  }

  constexpr double kMiB = 1024.0 * 1024.0;
  // Representative constrained WAN throughput (~5 MB/s) on a low-ssthresh TCP connection.
  constexpr double kSlowTcpBytesPerSec = 5.0 * 1000.0 * 1000.0;
  const size_t total_bytes = create_raft_bytes + complete_raft_bytes + delete_raft_bytes;
  const size_t max_entry_bytes =
      std::max({create_raft_bytes, complete_raft_bytes, delete_raft_bytes});

  state.counters["create_MiB"] = static_cast<double>(create_raft_bytes) / kMiB;
  state.counters["complete_MiB"] = static_cast<double>(complete_raft_bytes) / kMiB;
  state.counters["delete_MiB"] = static_cast<double>(delete_raft_bytes) / kMiB;
  state.counters["total_MiB"] = static_cast<double>(total_bytes) / kMiB;
  state.counters["slow_tcp_s"] = static_cast<double>(max_entry_bytes) / kSlowTcpBytesPerSec;
}

BENCHMARK(BM_SnapshotRaftEntryPayloadLifecycle)
    ->Args({100, 100, 0})   // 10k tablets, unpruned baseline
    ->Args({100, 100, 1})   // 10k tablets, pruned
    ->Args({500, 100, 0})   // 50k tablets, unpruned baseline
    ->Args({500, 100, 1})   // 50k tablets, pruned
    ->Unit(benchmark::kMillisecond)
    ->Iterations(2)
    ->UseRealTime();

void BM_SnapshotFollowerApplyParse(benchmark::State& state) {
  const int num_tables = static_cast<int>(state.range(0));
  const int tablets_per_table = static_cast<int>(state.range(1));
  const bool prune = state.range(2) != 0;

  const SyntheticCatalog cat = BuildSyntheticCatalog(num_tables, tablets_per_table);
  BenchSnapshotCoordinatorContext ctx;
  const auto create_req = BuildCreateOnMasterRequest(cat, prune);
  const auto snap_id = TxnSnapshotId::GenerateRandom();
  SnapshotState snapshot(&ctx, snap_id, create_req);

  docdb::KeyValueWriteBatchPB complete_batch;
  CHECK_OK(snapshot.StoreCompletionToWriteBatch(&complete_batch));
  const std::string complete_val = complete_batch.write_pairs(0).value();

  snapshot.SetInitialTabletsState(SysSnapshotEntryPB::DELETING);
  docdb::KeyValueWriteBatchPB delete_batch;
  CHECK_OK(snapshot.StoreCompletionToWriteBatch(
      &delete_batch, /* prune_non_namespace_entries= */ prune));
  const std::string delete_val = delete_batch.write_pairs(0).value();

  for (auto _ : state) {
    // Follower ApplyWritePair deserialization for create-complete and delete-complete.
    auto complete_pb = CHECK_RESULT(pb_util::ParseFromSlice<SysSnapshotEntryPB>(
        Slice(complete_val.data() + 1, complete_val.size() - 1)));
    SnapshotState applied_complete(&ctx, snap_id, complete_pb);

    auto delete_pb = CHECK_RESULT(pb_util::ParseFromSlice<SysSnapshotEntryPB>(
        Slice(delete_val.data() + 1, delete_val.size() - 1)));
    SnapshotState applied_delete(&ctx, snap_id, delete_pb);

    benchmark::DoNotOptimize(applied_complete.version());
    benchmark::DoNotOptimize(applied_delete.version());
  }

  constexpr double kMiB = 1024.0 * 1024.0;
  state.counters["complete_val_MiB"] = static_cast<double>(complete_val.size()) / kMiB;
  state.counters["delete_val_MiB"] = static_cast<double>(delete_val.size()) / kMiB;
}

BENCHMARK(BM_SnapshotFollowerApplyParse)
    ->Args({100, 100, 0})
    ->Args({100, 100, 1})
    ->Args({500, 100, 0})
    ->Args({500, 100, 1})
    ->Unit(benchmark::kMillisecond)
    ->Iterations(3)
    ->UseRealTime();

class BenchVoteCountingProxy : public consensus::PeerProxy {
 public:
  BenchVoteCountingProxy(ThreadPool* pool, std::atomic<int>* vote_requests)
      : pool_(pool), vote_requests_(vote_requests) {}

  void UpdateAsync(const consensus::LWConsensusRequestPB* request,
                   consensus::RequestTriggerMode trigger_mode,
                   consensus::LWConsensusResponsePB* response,
                   rpc::RpcController* controller,
                   const rpc::ResponseCallback& callback) override {
    WARN_NOT_OK(pool_->SubmitFunc(callback), "Submit failed");
  }

  void RequestConsensusVoteAsync(const consensus::VoteRequestPB* request,
                                 consensus::VoteResponsePB* response,
                                 rpc::RpcController* controller,
                                 const rpc::ResponseCallback& callback) override {
    vote_requests_->fetch_add(1, std::memory_order_acq_rel);
    response->set_responder_uuid(request->dest_uuid());
    response->set_preelection(request->preelection());
    response->set_responder_term(
        request->preelection() ? request->candidate_term() - 1 : request->candidate_term());
    response->set_vote_granted(false);
    WARN_NOT_OK(pool_->SubmitFunc(callback), "Submit failed");
  }

 private:
  ThreadPool* pool_;
  std::atomic<int>* vote_requests_;
};

class BenchVoteCountingProxyFactory : public consensus::PeerProxyFactory {
 public:
  BenchVoteCountingProxyFactory(ThreadPool* pool, std::atomic<int>* vote_requests)
      : pool_(pool),
        vote_requests_(vote_requests),
        messenger_(CHECK_RESULT(rpc::MessengerBuilder("raft-stall-bench").Build())) {}

  ~BenchVoteCountingProxyFactory() override {
    if (messenger_) {
      messenger_->Shutdown();
    }
  }

  consensus::PeerProxyPtr NewProxy(const consensus::RaftPeerPB& peer_pb) override {
    return std::make_unique<BenchVoteCountingProxy>(pool_, vote_requests_);
  }

  rpc::Messenger* messenger() const override {
    return messenger_.get();
  }

 private:
  ThreadPool* pool_;
  std::atomic<int>* vote_requests_;
  std::unique_ptr<rpc::Messenger> messenger_;
};

void DoNothingMarkDirty(std::shared_ptr<consensus::StateChangeContext>) {}

class BenchConsensusContext : public consensus::TestConsensusContext {
 public:
  Status StartReplicaOperation(
      const consensus::ConsensusRoundPtr& round, HybridTime propagated_safe_time) override {
    round->NotifyReplicationFinished(
        Status::OK(), /* leader_term= */ 1, /* applied_op_ids= */ nullptr);
    return Status::OK();
  }
};

void BM_RaftSlowTransferFollowerStall(benchmark::State& state) {
  const bool enable_lmp_snooze = state.range(0) != 0;

  const auto saved_fd = FLAGS_enable_leader_failure_detection;
  const auto saved_never_fsync = FLAGS_never_fsync;
  const auto saved_hb_ms = FLAGS_raft_heartbeat_interval_ms;
  const auto saved_missed_periods = FLAGS_leader_failure_max_missed_heartbeat_periods;
  const auto saved_max_snoozes = FLAGS_raft_max_consecutive_lmp_mismatch_snoozes;

  // 10x time-scaled ratios reproducing a slow transfer -> timeout -> 0-op backoff probe -> resend:
  //   heartbeat = 50 ms, election timeout = 10 * 50 ms = 500 ms,
  //   first slow copy times out at 300 ms, 0-op backoff probe arrives at 350 ms,
  //   healthy resend arrives at 650 ms (past the 500 ms FD if unsnoozed, below 850 ms if snoozed).
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_leader_failure_detection) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_never_fsync) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_heartbeat_interval_ms) = 50;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_failure_max_missed_heartbeat_periods) = 10.0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) =
      enable_lmp_snooze ? 2 : -1;

  auto restore_flags = ScopeExit([&] {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_leader_failure_detection) = saved_fd;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_never_fsync) = saved_never_fsync;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_heartbeat_interval_ms) = saved_hb_ms;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_failure_max_missed_heartbeat_periods) =
        saved_missed_periods;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = saved_max_snoozes;
  });

  const std::string root_dir =
      (std::filesystem::temp_directory_path() /
       Format("yb-raft-stall-bench-$0", Uuid::Generate().ToString())).string();
  auto cleanup_dir = ScopeExit([&] {
    std::error_code ec;
    std::filesystem::remove_all(root_dir, ec);
  });

  const std::string kTabletId = "bench-sys-catalog";
  const std::string kTableId = "bench-table";
  FsManager fs_manager(Env::Default(), root_dir, "master_bench");
  CHECK_OK(fs_manager.CreateInitialFileSystemLayout());
  CHECK_OK(fs_manager.CheckAndOpenFileSystemRoots());
  fs_manager.SetTabletPathByDataPath(kTabletId, fs_manager.GetDataRootDirs()[0]);

  std::unique_ptr<ThreadPool> log_pool;
  CHECK_OK(ThreadPoolBuilder("bench-log").Build(&log_pool));
  std::unique_ptr<ThreadPool> raft_pool;
  CHECK_OK(ThreadPoolBuilder("bench-raft").Build(&raft_pool));
  std::unique_ptr<ThreadPool> vote_proxy_pool;
  CHECK_OK(ThreadPoolBuilder("bench-vote-proxy").set_max_threads(2).Build(&vote_proxy_pool));
  rpc::ThreadPool notif_pool(rpc::ThreadPoolOptions{
      .name = "bench_raft_notif",
      .max_workers = rpc::ThreadPoolOptions::kUnlimitedWorkers,
  });

  Schema schema = SysCatalogTable::BuildTableSchema();
  scoped_refptr<log::Log> log;
  CHECK_OK(log::Log::Open(
      log::LogOptions(), kTabletId, fs_manager.GetFirstTabletWalDirOrDie(kTableId, kTabletId),
      fs_manager.uuid(), schema, /* schema_version= */ 0, nullptr, nullptr, nullptr,
      log_pool.get(), log_pool.get(), log_pool.get(), &log));

  MetricRegistry metric_registry;
  auto table_entity = METRIC_ENTITY_table.Instantiate(&metric_registry, "bench-table");
  auto tablet_entity = METRIC_ENTITY_tablet.Instantiate(&metric_registry, "bench-tablet");
  auto clock = server::LogicalClock::CreateStartingAt(HybridTime(1));

  consensus::RaftConfigPB config;
  config.set_committed_op_index(consensus::kInvalidOpIdIndex);
  for (int i = 0; i < 3; ++i) {
    auto* p = config.add_peers();
    p->set_permanent_uuid(Format("peer-$0", i));
    p->set_member_type(consensus::PeerMemberType::VOTER);
    auto* addr = p->add_last_known_private_addr();
    addr->set_host(Format("peer-$0.example.com", i));
    addr->set_port(7100);
  }
  const std::string leader_uuid = config.peers(0).permanent_uuid();
  const std::string follower_uuid = config.peers(2).permanent_uuid();

  auto cmeta = CHECK_RESULT(consensus::ConsensusMetadata::Create(
      &fs_manager, kTabletId, follower_uuid, config, /* current_term= */ 1));

  std::atomic<int> vote_requests{0};
  auto proxy_factory =
      std::make_unique<BenchVoteCountingProxyFactory>(vote_proxy_pool.get(), &vote_requests);
  auto queue = std::make_unique<consensus::PeerMessageQueue>(
      tablet_entity, log.get(), nullptr, nullptr, config.peers(2), kTabletId, clock, nullptr,
      std::make_unique<rpc::Strand>(&notif_pool));
  auto pool_token = raft_pool->NewToken(ThreadPool::ExecutionMode::CONCURRENT);
  auto peer_manager = std::make_unique<consensus::PeerManager>(
      kTabletId, follower_uuid, proxy_factory.get(), queue.get(), pool_token.get(), nullptr);

  consensus::RetryableRequests retryable_requests(MemTracker::GetRootTracker(), "");
  retryable_requests.SetServerClock(clock);
  BenchConsensusContext consensus_ctx;
  consensus::ConsensusOptions opts;
  opts.tablet_id = kTabletId;

  auto consensus = std::make_shared<consensus::RaftConsensus>(
      opts, std::move(cmeta), std::move(proxy_factory), std::move(queue), std::move(peer_manager),
      std::move(pool_token), table_entity, tablet_entity, follower_uuid, clock, &consensus_ctx,
      log.get(), MemTracker::GetRootTracker(),
      Bind(&DoNothingMarkDirty), DEFAULT_TABLE_TYPE,
      &retryable_requests);
  CHECK_OK(consensus->Start(consensus::ConsensusBootstrapInfo()));

  auto shutdown = ScopeExit([&] {
    consensus->Shutdown();
    vote_proxy_pool->Wait();
    vote_proxy_pool->Shutdown();
    CHECK_OK(log->Close());
    consensus.reset();
  });

  // Establish follower in term 1 at OpId(1, 1).
  int64_t next_index = 1;
  auto send_op = [&](int64_t term, int64_t preceding_idx, int64_t new_idx, int64_t committed_idx) {
    auto req_ptr = rpc::MakeSharedMessage<consensus::LWConsensusRequestPB>();
    req_ptr->ref_caller_uuid(leader_uuid);
    req_ptr->set_caller_term(term);
    OpId(term, preceding_idx).ToPB(req_ptr->mutable_preceding_id());
    OpId(term, committed_idx).ToPB(req_ptr->mutable_committed_op_id());
    if (new_idx > 0) {
      auto* op = req_ptr->add_ops();
      op->set_op_type(consensus::NO_OP);
      op->mutable_noop_request();
      op->set_hybrid_time(clock->Now().ToUint64());
      OpId(term, new_idx).ToPB(op->mutable_id());
    }
    consensus::LWConsensusResponsePB resp(&req_ptr->arena());
    CHECK_OK(consensus->Update(req_ptr, &resp, CoarseMonoClock::Now() + 60s));
    return resp.status().has_error() ? resp.status().error().code()
                                     : consensus::ConsensusErrorPB::UNKNOWN;
  };

  CHECK_EQ(send_op(/* term= */ 1, /* preceding_idx= */ 0, /* new_idx= */ 1, /* committed_idx= */ 1),
           consensus::ConsensusErrorPB::UNKNOWN);
  next_index = 2;

  int total_lmp_mismatches = 0;
  int total_spurious_elections = 0;
  int total_accepted_resends = 0;

  for (auto _ : state) {
    const int votes_before = vote_requests.load(std::memory_order_acquire);
    const int64_t op_idx = next_index++;

    // t = 0..350 ms: first slow copy times out at 300 ms, next heartbeat fires at 350 ms.
    SleepFor(350ms);

    // t = 350 ms: leader sends 0-op backoff probe with preceding_id = last_appended = op_idx.
    const auto probe_err =
        send_op(/* term= */ 1, /* preceding_idx= */ op_idx, /* new_idx= */ 0,
                /* committed_idx= */ op_idx);
    if (probe_err == consensus::ConsensusErrorPB::PRECEDING_ENTRY_DIDNT_MATCH) {
      ++total_lmp_mismatches;
    }

    // t = 350..650 ms: healthy resend transfers across WAN (300 ms -> total 650 ms > 500 ms FD).
    SleepFor(300ms);

    const int votes_after_window = vote_requests.load(std::memory_order_acquire);
    if (votes_after_window > votes_before) {
      ++total_spurious_elections;
    }

    // Deliver the resend so follower advances cleanly and resets its election timer to 500 ms.
    const auto resend_err =
        send_op(/* term= */ 1, /* preceding_idx= */ op_idx - 1, /* new_idx= */ op_idx,
                /* committed_idx= */ op_idx);
    if (resend_err == consensus::ConsensusErrorPB::UNKNOWN) {
      ++total_accepted_resends;
    }

    // If a pre-election ran, allow its async callback to settle and re-snooze FD to 500 ms
    // before starting the next iteration so exponential backoff does not mask subsequent runs.
    if (votes_after_window > votes_before) {
      state.PauseTiming();
      SleepFor(50ms);
      CHECK_EQ(
          send_op(/* term= */ 1, /* preceding_idx= */ op_idx, /* new_idx= */ 0,
                  /* committed_idx= */ op_idx),
          consensus::ConsensusErrorPB::UNKNOWN);
      state.ResumeTiming();
    }
  }

  const double iters = static_cast<double>(state.iterations());
  state.counters["lmp_mismatches"] = total_lmp_mismatches;
  state.counters["spurious_elections"] = total_spurious_elections;
  state.counters["accepted_resends"] = total_accepted_resends;
  state.counters["election_rate_pct"] =
      iters > 0 ? (100.0 * total_spurious_elections / iters) : 0.0;
}

BENCHMARK(BM_RaftSlowTransferFollowerStall)
    ->Arg(0)  // Baseline: LMP-mismatch snoozing disabled
    ->Arg(1)  // Patched: LMP-mismatch snoozing enabled
    ->Unit(benchmark::kMillisecond)
    ->Iterations(5)
    ->UseRealTime();

} // namespace
} // namespace yb::master
