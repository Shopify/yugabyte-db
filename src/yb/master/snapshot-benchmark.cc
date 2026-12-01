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

// Microbenchmarks for SnapshotState callback transitions, throttled batch preparation, and
// MasterSnapshotCoordinator lock contention under large tablet counts.
//
// Build and run (use a release build for meaningful numbers):
//   ./yb_build.sh release --cxx-benchmark snapshot-benchmark
//
// Pass --log_dir=<dir> --alsologtostderr=false to also measure glog file-logging overhead:
//   ./yb_build.sh release --cxx-benchmark snapshot-benchmark \
//       --benchmark-args '--log_dir=/tmp/bench-glog --alsologtostderr=false'

#include <unistd.h>

#include <benchmark/benchmark.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "yb/common/hybrid_time.h"
#include "yb/common/schema.h"
#include "yb/common/snapshot.h"

#include "yb/docdb/docdb.pb.h"
#include "yb/dockv/value_type.h"

#include "yb/gutil/ref_counted.h"

#include "yb/master/async_snapshot_tasks.h"
#include "yb/master/catalog_entity_info.h"
#include "yb/master/catalog_manager.h"
#include "yb/master/master.h"
#include "yb/master/master_backup.pb.h"
#include "yb/master/master_heartbeat.pb.h"
#include "yb/master/master_snapshot_coordinator.h"
#include "yb/master/mini_master.h"
#include "yb/master/snapshot_coordinator_context.h"
#include "yb/master/snapshot_state.h"
#include "yb/master/sys_catalog.h"

#include "yb/rpc/io_thread_pool.h"
#include "yb/rpc/scheduler.h"

#include "yb/server/logical_clock.h"

#include "yb/tablet/operations/operation.h"
#include "yb/tablet/operations/snapshot_operation.h"
#include "yb/tablet/tablet_peer.h"

#include "yb/tserver/backup.pb.h"

#include "yb/util/benchmark_main.h"
#include "yb/util/countdown_latch.h"
#include "yb/util/env.h"
#include "yb/util/flags.h"
#include "yb/util/format.h"
#include "yb/util/logging.h"
#include "yb/util/monotime.h"
#include "yb/util/path_util.h"
#include "yb/util/port_picker.h"
#include "yb/util/result.h"
#include "yb/util/status.h"
#include "yb/util/status_log.h"
#include "yb/util/thread.h"
#include "yb/util/threadpool.h"

DECLARE_bool(TEST_disable_cdc_state_insert_on_setup);
DECLARE_bool(catalog_manager_check_ts_count_for_create_table);
DECLARE_bool(enable_ysql);
DECLARE_bool(reject_writes_when_disk_full);
DECLARE_uint64(snapshot_coordinator_poll_interval_ms);
DECLARE_uint32(tablet_replicas_per_gib_limit);

using namespace std::literals;

namespace yb {
namespace master {
namespace {

constexpr const char* kBenchNamespaceId = "bench-ns";
constexpr const char* kBenchTableId = "bench-table";
constexpr size_t kMaxLatencySamples = 65536;

struct MiniMasterHolder {
  PortPicker port_picker;
  std::unique_ptr<MiniMaster> mini_master;
  std::string fs_root;
};

MiniMasterHolder& GetMiniMasterHolder() {
  static MiniMasterHolder holder;
  return holder;
}

MiniMaster* GetOrStartMiniMaster() {
  auto& holder = GetMiniMasterHolder();
  if (holder.mini_master) {
    return holder.mini_master.get();
  }

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_ysql) = false;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_reject_writes_when_disk_full) = false;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_disable_cdc_state_insert_on_setup) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_catalog_manager_check_ts_count_for_create_table) = false;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_tablet_replicas_per_gib_limit) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_snapshot_coordinator_poll_interval_ms) = 5;

  std::string base_dir;
  CHECK_OK(Env::Default()->GetTestDirectory(&base_dir));

  holder.fs_root = JoinPathSegments(base_dir, Format("snapshot-bench-master-$0", getpid()));
  if (Env::Default()->FileExists(holder.fs_root)) {
    CHECK_OK(Env::Default()->DeleteRecursively(holder.fs_root));
  }
  CHECK_OK(Env::Default()->CreateDir(holder.fs_root));

  const uint16_t rpc_port = holder.port_picker.AllocateFreePort();
  const uint16_t web_port = holder.port_picker.AllocateFreePort();
  holder.mini_master = std::make_unique<MiniMaster>(
      Env::Default(), holder.fs_root, rpc_port, web_port, /* index= */ 0);
  CHECK_OK(holder.mini_master->Start());
  CHECK_OK(holder.mini_master->master()->WaitUntilCatalogManagerIsLeaderAndReadyForTests());
  return holder.mini_master.get();
}

void TearDownMiniMaster() {
  auto& holder = GetMiniMasterHolder();
  if (holder.mini_master) {
    holder.mini_master->Shutdown();
    holder.mini_master.reset();
  }
  if (!holder.fs_root.empty() && Env::Default()->FileExists(holder.fs_root)) {
    WARN_NOT_OK(Env::Default()->DeleteRecursively(holder.fs_root), "Failed to clean bench dir");
    holder.fs_root.clear();
  }
}

// Lightweight context for SnapshotState-only microbenchmarks that do not run a coordinator.
class StubSnapshotCoordinatorContext : public SnapshotCoordinatorContext {
 public:
  TabletInfos GetTabletInfos(const std::vector<TabletId>& ids) override {
    return TabletInfos(ids.size());
  }

  AsyncTabletSnapshotOpPtr CreateAsyncTabletSnapshotOp(
      const TabletInfoPtr& tablet, const std::string& snapshot_id,
      tserver::TabletSnapshotOpRequestPB::Operation operation, const LeaderEpoch& epoch,
      TabletSnapshotOperationCallback callback) override {
    return nullptr;
  }

  void ScheduleTabletSnapshotOp(const AsyncTabletSnapshotOpPtr& operation) override {}

  Result<SysRowEntries> CollectEntriesForSnapshot(
      const google::protobuf::RepeatedPtrField<TableIdentifierPB>& tables,
      IncludeHiddenTables include_hidden_tables) override {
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

  const Schema& schema() override {
    return schema_;
  }

  Status Submit(std::unique_ptr<tablet::Operation> operation, int64_t leader_term) override {
    return Status::OK();
  }

  void PrepareRestore(const TxnSnapshotRestorationId& restoration_id) override {}

  rpc::Scheduler& Scheduler() override {
    LOG(FATAL) << "Unexpected Scheduler() call";
  }

  int64_t LeaderTerm() override {
    return 1;
  }

  server::Clock* Clock() override {
    return nullptr;
  }

  Result<size_t> GetNumLiveTServersForActiveCluster() override {
    return 256;
  }

  Result<scoped_refptr<TableInfo>> GetTableById(const TableId& table_id) const override {
    return STATUS(NotFound, "Not implemented");
  }

  void AddPendingBackFill(const TableId& id) override {}

  Status AdvanceOidCounters(const NamespaceId& namespace_id) override {
    return Status::OK();
  }

  PitrCount pitr_count() const override {
    return 0;
  }

  Result<SysRowEntries> CollectEntriesAsOfTime(
      const NamespaceId& namespace_id, CollectFlags flags, HybridTime read_time,
      CoarseTimePoint deadline) override {
    return SysRowEntries();
  }

 private:
  Schema schema_;
};

class BenchAsyncTabletSnapshotOp : public AsyncTabletSnapshotOp {
 public:
  BenchAsyncTabletSnapshotOp(
      const TabletInfoPtr& tablet, const std::string& snapshot_id,
      tserver::TabletSnapshotOpRequestPB::Operation op, LeaderEpoch epoch,
      TabletSnapshotOperationCallback callback)
      : AsyncTabletSnapshotOp(
            /* master= */ nullptr, /* callback_pool= */ nullptr, tablet, snapshot_id, op,
            std::move(epoch)),
        bench_callback_(std::move(callback)) {}

  ~BenchAsyncTabletSnapshotOp() override {
    // RetryingRpcTask::~RetryingRpcTask() asserts a terminal state.
    state_.store(server::MonitoredTaskState::kComplete, std::memory_order_release);
  }

  void RunBenchCallback(Result<const tserver::TabletSnapshotOpResponsePB&> resp) {
    bench_callback_(std::move(resp));
  }

 private:
  TabletSnapshotOperationCallback bench_callback_;
};

// In-process context that completes tablet snapshot RPCs on a local thread pool so
// MasterSnapshotCoordinator callback contention can be measured without network I/O.
class BenchSnapshotCoordinatorContext : public StubSnapshotCoordinatorContext {
 public:
  BenchSnapshotCoordinatorContext(
      tablet::TabletPtr sys_catalog_tablet, size_t num_tservers, size_t num_tablets = 0)
      : schema_(SysCatalogTable::BuildTableSchema()),
        sys_catalog_tablet_(std::move(sys_catalog_tablet)),
        num_tservers_(num_tservers),
        clock_(server::LogicalClock::CreateStartingAt(HybridTime::FromMicros(1000))),
        io_thread_pool_("bench_io", 2),
        scheduler_(&io_thread_pool_.io_service()),
        dummy_table_info_(make_scoped_refptr<TableInfo>(kBenchTableId, /* colocated= */ false)),
        submit_latch_(1) {
    CHECK_OK(clock_->Init());
    CHECK_OK(ThreadPoolBuilder("bench_cb")
                 .set_min_threads(8)
                 .set_max_threads(8)
                 .Build(&callback_pool_));
    if (num_tablets > 0) {
      auto* ns_entry = collect_entries_.add_entries();
      ns_entry->set_type(SysRowEntryType::NAMESPACE);
      ns_entry->set_id(kBenchNamespaceId);
      for (size_t i = 0; i < num_tablets; ++i) {
        auto* tablet_entry = collect_entries_.add_entries();
        tablet_entry->set_type(SysRowEntryType::TABLET);
        tablet_entry->set_id(Format("tablet-$0", i));
      }
    }
  }

  ~BenchSnapshotCoordinatorContext() override {
    Shutdown();
  }

  void set_coordinator(MasterSnapshotCoordinator* coordinator) {
    coordinator_ = coordinator;
  }

  void Shutdown() {
    if (shutdown_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    // Drain scheduler / io threads before tearing down callback_pool_ so an in-flight Poll()
    // cannot submit to a shut-down callback pool.
    scheduler_.Shutdown();
    io_thread_pool_.Shutdown();
    io_thread_pool_.Join();
    callback_pool_->Wait();
    callback_pool_->Shutdown();
  }

  void ResetSubmitLatch() {
    submit_latch_.Reset(1);
  }

  void WaitForSubmit() const {
    submit_latch_.Wait();
  }

  TabletInfos GetTabletInfos(const std::vector<TabletId>& ids) override {
    TabletInfos result;
    result.reserve(ids.size());
    for (const auto& id : ids) {
      result.push_back(std::make_shared<TabletInfo>(dummy_table_info_, id));
    }
    return result;
  }

  AsyncTabletSnapshotOpPtr CreateAsyncTabletSnapshotOp(
      const TabletInfoPtr& tablet, const std::string& snapshot_id,
      tserver::TabletSnapshotOpRequestPB::Operation operation, const LeaderEpoch& epoch,
      TabletSnapshotOperationCallback callback) override {
    return std::make_shared<BenchAsyncTabletSnapshotOp>(
        tablet, snapshot_id, operation, epoch, std::move(callback));
  }

  void ScheduleTabletSnapshotOp(const AsyncTabletSnapshotOpPtr& operation) override {
    if (shutdown_.load(std::memory_order_acquire)) {
      return;
    }
    auto bench_op = std::static_pointer_cast<BenchAsyncTabletSnapshotOp>(operation);
    CHECK_OK(callback_pool_->SubmitFunc([bench_op = std::move(bench_op)]() {
      tserver::TabletSnapshotOpResponsePB resp;
      bench_op->RunBenchCallback(resp);
    }));
  }

  const Schema& schema() override {
    return schema_;
  }

  Status Submit(std::unique_ptr<tablet::Operation> operation, int64_t leader_term) override {
    if (auto* snap_op = dynamic_cast<tablet::SnapshotOperation*>(operation.get())) {
      if (snap_op->operation() == tserver::TabletSnapshotOpRequestPB::CREATE_ON_MASTER &&
          coordinator_ != nullptr) {
        const auto snap_id = VERIFY_RESULT(
            FullyDecodeTxnSnapshotId(snap_op->request()->snapshot_id()));
        SnapshotState state(this, snap_id, snap_op->request()->ToGoogleProtobuf());
        docdb::KeyValueWriteBatchPB batch;
        RETURN_NOT_OK(state.StoreToWriteBatch(&batch));
        const auto& pair = batch.write_pairs(0);
        RETURN_NOT_OK(coordinator_->ApplyWritePair(pair.key(), pair.value()));
      }
      snap_op->CompleteWithStatus(Status::OK());
      return Status::OK();
    }

    if (sys_catalog_tablet_) {
      operation->SetTablet(sys_catalog_tablet_);
    }
    operation->CompleteWithStatus(Status::OK());
    submit_latch_.CountDown();
    return Status::OK();
  }

  rpc::Scheduler& Scheduler() override {
    return scheduler_;
  }

  server::Clock* Clock() override {
    return clock_.get();
  }

  Result<size_t> GetNumLiveTServersForActiveCluster() override {
    return num_tservers_;
  }

  Result<SysRowEntries> CollectEntriesAsOfTime(
      const NamespaceId& namespace_id, CollectFlags flags, HybridTime read_time,
      CoarseTimePoint deadline) override {
    return collect_entries_;
  }

 private:
  Schema schema_;
  tablet::TabletPtr sys_catalog_tablet_;
  size_t num_tservers_;
  SysRowEntries collect_entries_;
  MasterSnapshotCoordinator* coordinator_ = nullptr;
  server::ClockPtr clock_;
  // io_thread_pool_ must outlive scheduler_.
  rpc::IoThreadPool io_thread_pool_;
  rpc::Scheduler scheduler_;
  std::unique_ptr<ThreadPool> callback_pool_;
  scoped_refptr<TableInfo> dummy_table_info_;
  CountDownLatch submit_latch_;
  std::atomic<bool> shutdown_{false};
};

tserver::TabletSnapshotOpRequestPB MakeCreateRequest(
    size_t num_tablets, int32_t retention_duration_hours, bool include_namespace_entry) {
  tserver::TabletSnapshotOpRequestPB req;
  req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
  if (retention_duration_hours > 0) {
    req.set_retention_duration_hours(retention_duration_hours);
  }
  for (size_t i = 0; i < num_tablets; ++i) {
    req.add_tablet_id(Format("tablet-$0", i));
  }
  if (include_namespace_entry) {
    SysRowEntries entries;
    auto* ns_entry = entries.add_entries();
    ns_entry->set_type(SysRowEntryType::NAMESPACE);
    ns_entry->set_id(kBenchNamespaceId);
    req.mutable_extra_data()->PackFrom(entries);
  }
  return req;
}

double Percentile(const std::vector<int64_t>& sorted, double p) {
  if (sorted.empty()) {
    return 0.0;
  }
  const size_t idx = std::min(
      sorted.size() - 1,
      static_cast<size_t>(p * static_cast<double>(sorted.size() - 1)));
  return static_cast<double>(sorted[idx]);
}

void ExportLatencyCounters(
    benchmark::State& state, std::string_view prefix, std::vector<int64_t>* latencies_us,
    bool include_samples) {
  if (latencies_us->empty()) {
    return;
  }
  std::sort(latencies_us->begin(), latencies_us->end());
  state.counters[Format("$0_p50_us", prefix)] = Percentile(*latencies_us, 0.50);
  state.counters[Format("$0_p99_us", prefix)] = Percentile(*latencies_us, 0.99);
  state.counters[Format("$0_max_us", prefix)] = static_cast<double>(latencies_us->back());
  if (include_samples) {
    state.counters[Format("$0_samples", prefix)] = static_cast<double>(latencies_us->size());
  }
}

void BM_ShouldRemoveNamespaceAnchor(benchmark::State& state) {
  const auto num_tablets = static_cast<size_t>(state.range(0));
  StubSnapshotCoordinatorContext context;
  const auto req = MakeCreateRequest(
      num_tablets, /* retention_duration_hours= */ 1, /* include_namespace_entry= */ false);
  SnapshotState snapshot(&context, TxnSnapshotId::GenerateRandom(), req);

  TabletSnapshotOperations ops;
  snapshot.PrepareOperations(&ops);
  const size_t half = num_tablets / 2;
  for (size_t i = 0; i < half; ++i) {
    CHECK(snapshot.Done(ops[i].tablet_id, ops[i].serial_no, Status::OK()));
  }

  for (auto _ : state) {
    benchmark::DoNotOptimize(snapshot.ShouldRemoveNamespaceAnchor());
  }
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_ShouldRemoveNamespaceAnchor)->RangeMultiplier(4)->Range(64, 32768);

void BM_SnapshotLifecycleCallbacks(benchmark::State& state) {
  const auto num_tablets = static_cast<size_t>(state.range(0));
  StubSnapshotCoordinatorContext context;
  const auto req = MakeCreateRequest(
      num_tablets, /* retention_duration_hours= */ 1, /* include_namespace_entry= */ false);

  for (auto _ : state) {
    SnapshotState snapshot(&context, TxnSnapshotId::GenerateRandom(), req);

    TabletSnapshotOperations create_ops;
    snapshot.PrepareOperations(&create_ops);
    for (const auto& op : create_ops) {
      snapshot.Done(op.tablet_id, op.serial_no, Status::OK());
      benchmark::DoNotOptimize(snapshot.ShouldRemoveNamespaceAnchor());
      benchmark::DoNotOptimize(snapshot.AllTabletsDone());
    }
    benchmark::DoNotOptimize(snapshot.ShouldAddToCoveringMap());

    snapshot.SetInitialTabletsState(SysSnapshotEntryPB::DELETING);
    TabletSnapshotOperations delete_ops;
    snapshot.PrepareOperations(&delete_ops);
    for (const auto& op : delete_ops) {
      snapshot.Done(op.tablet_id, op.serial_no, Status::OK());
      benchmark::DoNotOptimize(snapshot.ShouldRemoveNamespaceAnchor());
      benchmark::DoNotOptimize(snapshot.AllTabletsDone());
    }
    benchmark::DoNotOptimize(snapshot.ShouldRemoveFromCoveringMap());
  }
  state.SetItemsProcessed(state.iterations() * 2 * static_cast<int64_t>(num_tablets));
}
BENCHMARK(BM_SnapshotLifecycleCallbacks)
    ->RangeMultiplier(4)
    ->Range(256, 32768)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();

void BM_PrepareOperationsBatched(benchmark::State& state) {
  const auto num_tablets = static_cast<size_t>(state.range(0));
  const auto batch_size = static_cast<uint64_t>(state.range(1));
  StubSnapshotCoordinatorContext context;
  const auto req = MakeCreateRequest(
      num_tablets, /* retention_duration_hours= */ 1, /* include_namespace_entry= */ false);

  for (auto _ : state) {
    SnapshotState snapshot(&context, TxnSnapshotId::GenerateRandom(), req, batch_size);
    while (!snapshot.AllTabletsDone()) {
      TabletSnapshotOperations ops;
      snapshot.PrepareOperations(&ops);
      for (const auto& op : ops) {
        snapshot.Done(op.tablet_id, op.serial_no, Status::OK());
        snapshot.Throttler().RemoveOutstandingTask();
      }
    }
  }
  state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(num_tablets));
}
BENCHMARK(BM_PrepareOperationsBatched)
    ->Args({4096, 1})
    ->Args({4096, 3})
    ->Args({16384, 3})
    ->Args({32768, 3})
    ->Args({32768, 256})
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime();

void BM_CoordinatorHeartbeatDuringSnapshotCallbacks(benchmark::State& state) {
  MiniMaster* mini_master = GetOrStartMiniMaster();
  auto* cm = mini_master->master()->catalog_manager_impl();
  auto sys_tablet = CHECK_RESULT(cm->tablet_peer()->shared_tablet());
  const auto num_tablets = static_cast<size_t>(state.range(0));
  const auto num_tservers = static_cast<size_t>(state.range(1));
  const auto req = MakeCreateRequest(
      num_tablets, /* retention_duration_hours= */ 1, /* include_namespace_entry= */ true);

  BenchSnapshotCoordinatorContext bench_ctx(std::move(sys_tablet), num_tservers, num_tablets);
  MasterSnapshotCoordinator coordinator(
      &bench_ctx, cm, mini_master->master()->tablet_split_manager());
  bench_ctx.set_coordinator(&coordinator);
  coordinator.Start();

  std::atomic<bool> stop_hb{false};
  std::vector<int64_t> hb_latencies_us;
  hb_latencies_us.reserve(4096);
  scoped_refptr<Thread> hb_thread;
  CHECK_OK(Thread::Create("bench", "hb_sampler", [&coordinator, &stop_hb, &hb_latencies_us]() {
    while (!stop_hb.load(std::memory_order_acquire)) {
      const auto start = MonoTime::Now();
      TSHeartbeatResponsePB resp;
      CHECK_OK(coordinator.FillHeartbeatResponse(&resp));
      hb_latencies_us.push_back((MonoTime::Now() - start).ToMicroseconds());
      SleepFor(MonoDelta::FromMilliseconds(1));
    }
  }, &hb_thread));

  for (auto _ : state) {
    // Use Create(namespace_id, ...) so the exact snapshot_id owns the namespace anchor throughout
    // CREATING and releases it on completion.
    bench_ctx.ResetSubmitLatch();
    const auto snapshot_id = CHECK_RESULT(coordinator.Create(
        kBenchNamespaceId, /* imported= */ false, CollectFlags{}, /* leader_term= */ 1,
        CoarseMonoClock::Now() + 60s, /* retention_duration_hours= */ 1));
    bench_ctx.WaitForSubmit();

    // UpdateSnapshot incremented the coordinator's snapshot version from 2 to 3 when persisting
    // completion, so bump local_snapshot above 3 before serializing the DELETING transition.
    SnapshotState local_snapshot(&bench_ctx, snapshot_id, req);
    local_snapshot.SetInitialTabletsState(SysSnapshotEntryPB::DELETING);
    local_snapshot.SetVersion(3);
    docdb::KeyValueWriteBatchPB delete_batch;
    CHECK_OK(local_snapshot.StoreToWriteBatch(&delete_batch));
    const auto& delete_pair = delete_batch.write_pairs(0);

    bench_ctx.ResetSubmitLatch();
    CHECK_OK(coordinator.ApplyWritePair(delete_pair.key(), delete_pair.value()));
    bench_ctx.WaitForSubmit();

    // Remove the completed snapshot so prior iterations cannot trigger delayed cleanup submits.
    const std::string tombstone(1, dockv::ValueEntryTypeAsChar::kTombstone);
    CHECK_OK(coordinator.ApplyWritePair(delete_pair.key(), tombstone));
  }

  stop_hb.store(true, std::memory_order_release);
  hb_thread->Join();

  coordinator.Shutdown();
  bench_ctx.Shutdown();

  ExportLatencyCounters(state, "hb", &hb_latencies_us, /* include_samples= */ true);
  state.SetItemsProcessed(state.iterations() * 2 * static_cast<int64_t>(num_tablets));
}
BENCHMARK(BM_CoordinatorHeartbeatDuringSnapshotCallbacks)
    ->Args({4096, 1})
    ->Args({4096, 3})
    ->Args({4096, 256})
    ->Args({16384, 3})
    ->Args({16384, 256})
    ->Args({32768, 3})
    ->Args({32768, 256})
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime()
    ->Iterations(2);

void BM_FillHeartbeatDuringListSnapshots(benchmark::State& state) {
  MiniMaster* mini_master = GetOrStartMiniMaster();
  auto* cm = mini_master->master()->catalog_manager_impl();
  auto sys_tablet = CHECK_RESULT(cm->tablet_peer()->shared_tablet());
  const auto num_tablets = static_cast<size_t>(state.range(0));

  BenchSnapshotCoordinatorContext bench_ctx(std::move(sys_tablet), /* num_tservers= */ 256);
  MasterSnapshotCoordinator coordinator(
      &bench_ctx, cm, mini_master->master()->tablet_split_manager());

  SysSnapshotEntryPB entry;
  entry.set_state(SysSnapshotEntryPB::COMPLETE);
  entry.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
  entry.set_version(1);
  for (size_t i = 0; i < num_tablets; ++i) {
    auto* tablet = entry.add_tablet_snapshots();
    tablet->set_id(Format("tablet-$0", i));
    tablet->set_state(SysSnapshotEntryPB::COMPLETE);
  }
  SnapshotState complete_snapshot(&bench_ctx, TxnSnapshotId::GenerateRandom(), entry);
  docdb::KeyValueWriteBatchPB batch;
  CHECK_OK(complete_snapshot.StoreToWriteBatch(&batch));
  const auto& pair = batch.write_pairs(0);
  CHECK_OK(coordinator.ApplyWritePair(pair.key(), pair.value()));

  constexpr int kNumListThreads = 2;
  std::atomic<bool> stop_list{false};
  CountDownLatch started(kNumListThreads);
  std::vector<scoped_refptr<Thread>> list_threads;
  list_threads.reserve(kNumListThreads);
  const ListSnapshotsDetailOptionsPB options;
  for (int i = 0; i < kNumListThreads; ++i) {
    scoped_refptr<Thread> thread;
    CHECK_OK(Thread::Create(
        "bench", Format("list_snapshots_$0", i),
        [&coordinator, &stop_list, &started, options]() {
          started.CountDown();
          while (!stop_list.load(std::memory_order_acquire)) {
            ListSnapshotsResponsePB list_resp;
            CHECK_OK(coordinator.ListSnapshots(
                TxnSnapshotId::Nil(), /* list_deleted= */ false, options, &list_resp));
          }
        },
        &thread));
    list_threads.push_back(std::move(thread));
  }
  started.Wait();

  std::vector<int64_t> hb_latencies_us;
  hb_latencies_us.reserve(kMaxLatencySamples);
  for (auto _ : state) {
    const auto start = MonoTime::Now();
    TSHeartbeatResponsePB hb_resp;
    CHECK_OK(coordinator.FillHeartbeatResponse(&hb_resp));
    if (hb_latencies_us.size() < kMaxLatencySamples) {
      hb_latencies_us.push_back((MonoTime::Now() - start).ToMicroseconds());
    }
  }

  stop_list.store(true, std::memory_order_release);
  for (const auto& thread : list_threads) {
    thread->Join();
  }
  bench_ctx.Shutdown();

  ExportLatencyCounters(state, "hb", &hb_latencies_us, /* include_samples= */ false);
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_FillHeartbeatDuringListSnapshots)->Arg(4096)->Arg(16384)->Arg(32768)->UseRealTime();

// Measures both heartbeat latency and exclusive writer progress (ApplyWritePair) while two
// concurrent ListSnapshots threads continuously serialize an N-tablet snapshot under mutex_.
void BM_HeartbeatAndWriterDuringListSnapshots(benchmark::State& state) {
  MiniMaster* mini_master = GetOrStartMiniMaster();
  auto* cm = mini_master->master()->catalog_manager_impl();
  auto sys_tablet = CHECK_RESULT(cm->tablet_peer()->shared_tablet());
  const auto num_tablets = static_cast<size_t>(state.range(0));

  BenchSnapshotCoordinatorContext bench_ctx(std::move(sys_tablet), /* num_tservers= */ 256);
  MasterSnapshotCoordinator coordinator(
      &bench_ctx, cm, mini_master->master()->tablet_split_manager());

  SysSnapshotEntryPB large_entry;
  large_entry.set_state(SysSnapshotEntryPB::COMPLETE);
  large_entry.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
  large_entry.set_version(1);
  for (size_t i = 0; i < num_tablets; ++i) {
    auto* tablet = large_entry.add_tablet_snapshots();
    tablet->set_id(Format("tablet-$0", i));
    tablet->set_state(SysSnapshotEntryPB::COMPLETE);
  }
  SnapshotState large_snapshot(&bench_ctx, TxnSnapshotId::GenerateRandom(), large_entry);
  docdb::KeyValueWriteBatchPB large_batch;
  CHECK_OK(large_snapshot.StoreToWriteBatch(&large_batch));
  CHECK_OK(coordinator.ApplyWritePair(
      large_batch.write_pairs(0).key(), large_batch.write_pairs(0).value()));

  SysSnapshotEntryPB small_entry;
  small_entry.set_state(SysSnapshotEntryPB::COMPLETE);
  small_entry.set_snapshot_hybrid_time(HybridTime::FromMicros(2000).ToUint64());
  small_entry.set_version(1);
  auto* small_tablet = small_entry.add_tablet_snapshots();
  small_tablet->set_id("small-tablet-0");
  small_tablet->set_state(SysSnapshotEntryPB::COMPLETE);
  SnapshotState writer_snapshot(&bench_ctx, TxnSnapshotId::GenerateRandom(), small_entry);

  constexpr int kNumListThreads = 2;
  std::atomic<bool> stop_bg{false};
  CountDownLatch started(kNumListThreads + 1);
  std::vector<scoped_refptr<Thread>> bg_threads;
  bg_threads.reserve(kNumListThreads + 1);
  const ListSnapshotsDetailOptionsPB options;
  for (int i = 0; i < kNumListThreads; ++i) {
    scoped_refptr<Thread> thread;
    CHECK_OK(Thread::Create(
        "bench", Format("list_rw_$0", i),
        [&coordinator, &stop_bg, &started, options]() {
          started.CountDown();
          while (!stop_bg.load(std::memory_order_acquire)) {
            ListSnapshotsResponsePB list_resp;
            CHECK_OK(coordinator.ListSnapshots(
                TxnSnapshotId::Nil(), /* list_deleted= */ false, options, &list_resp));
          }
        },
        &thread));
    bg_threads.push_back(std::move(thread));
  }

  std::vector<int64_t> hb_latencies_us;
  hb_latencies_us.reserve(kMaxLatencySamples);
  {
    scoped_refptr<Thread> hb_thread;
    CHECK_OK(Thread::Create(
        "bench", "hb_rw",
        [&coordinator, &stop_bg, &started, &hb_latencies_us]() {
          started.CountDown();
          while (!stop_bg.load(std::memory_order_acquire)) {
            const auto start = MonoTime::Now();
            TSHeartbeatResponsePB hb_resp;
            CHECK_OK(coordinator.FillHeartbeatResponse(&hb_resp));
            if (hb_latencies_us.size() < kMaxLatencySamples) {
              hb_latencies_us.push_back((MonoTime::Now() - start).ToMicroseconds());
            }
            SleepFor(MonoDelta::FromMilliseconds(1));
          }
        },
        &hb_thread));
    bg_threads.push_back(std::move(hb_thread));
  }
  started.Wait();

  std::vector<int64_t> writer_latencies_us;
  writer_latencies_us.reserve(kMaxLatencySamples);
  int64_t total_writer_ops = 0;
  for (auto _ : state) {
    const auto window_end = MonoTime::Now() + MonoDelta::FromMilliseconds(250);
    while (MonoTime::Now() < window_end) {
      docdb::KeyValueWriteBatchPB wb;
      CHECK_OK(writer_snapshot.StoreToWriteBatch(&wb));
      const auto start = MonoTime::Now();
      CHECK_OK(coordinator.ApplyWritePair(wb.write_pairs(0).key(), wb.write_pairs(0).value()));
      if (writer_latencies_us.size() < kMaxLatencySamples) {
        writer_latencies_us.push_back((MonoTime::Now() - start).ToMicroseconds());
      }
      ++total_writer_ops;
    }
  }

  stop_bg.store(true, std::memory_order_release);
  for (const auto& thread : bg_threads) {
    thread->Join();
  }
  bench_ctx.Shutdown();

  ExportLatencyCounters(state, "hb", &hb_latencies_us, /* include_samples= */ false);
  ExportLatencyCounters(state, "writer", &writer_latencies_us, /* include_samples= */ false);
  state.counters["writer_ops"] = static_cast<double>(total_writer_ops);
  state.SetItemsProcessed(total_writer_ops);
}
BENCHMARK(BM_HeartbeatAndWriterDuringListSnapshots)
    ->Arg(4096)
    ->Arg(16384)
    ->Arg(32768)
    ->Unit(benchmark::kMillisecond)
    ->UseRealTime()
    ->Iterations(2);

} // namespace
} // namespace master

bool BenchmarkInit(int argc, char** argv) {
  if (!DefaultBenchmarkInit(argc, argv)) {
    return false;
  }

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_reject_writes_when_disk_full) = false;

  // Check the parsed flags rather than argv so values from --flagfile are honored too.
  const bool has_minloglevel = !google::GetCommandLineFlagInfoOrDie("minloglevel").is_default;
  const bool has_log_dir = !google::GetCommandLineFlagInfoOrDie("log_dir").is_default;

  if (!has_minloglevel && !has_log_dir) {
    FLAGS_minloglevel = google::WARNING;
  } else if (has_log_dir && !FLAGS_log_dir.empty()) {
    Status s = Env::Default()->CreateDir(FLAGS_log_dir);
    CHECK(s.ok() || s.IsAlreadyPresent()) << s;
    FLAGS_logtostderr = false;
    if (!FLAGS_alsologtostderr) {
      google::SetStderrLogging(google::ERROR);
    }
    const std::string log_prefix = JoinPathSegments(FLAGS_log_dir, "snapshot-benchmark.");
    google::SetLogDestination(google::INFO, (log_prefix + "INFO.").c_str());
    google::SetLogDestination(google::WARNING, (log_prefix + "WARNING.").c_str());
    google::SetLogDestination(google::ERROR, (log_prefix + "ERROR.").c_str());
    google::SetLogDestination(google::FATAL, (log_prefix + "FATAL.").c_str());
  }

  return true;
}

void BenchmarkTeardown() {
  master::TearDownMiniMaster();
}

} // namespace yb
