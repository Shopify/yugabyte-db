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

#include "yb/ash/wait_state.h"

#include "yb/common/ddl_mode-test-util.h"
#include "yb/integration-tests/external_mini_cluster.h"
#include "yb/util/backoff_waiter.h"
#include "yb/util/curl_util.h"
#include "yb/util/debug.h"
#include "yb/util/json_document.h"
#include "yb/util/scope_exit.h"
#include "yb/util/test_thread_holder.h"

#include "yb/yql/pggate/ybc_pg_typedefs.h"

#include "yb/yql/pgwrapper/libpq_test_base.h"
#include "yb/yql/pgwrapper/libpq_utils.h"
#include "yb/yql/pgwrapper/pg_test_utils.h"

using namespace std::chrono_literals;
using namespace std::literals;

namespace yb::pgwrapper {

using RPCs = std::vector<ash::PggateRPC>;

namespace {

const auto kDatabaseName = "yugabyte"s;

// Prefixes of the ASH collector's and the TServer handler's warnings.
constexpr auto kFetchFailedLogPrefix = "ASH collector: TServer fetch failed";
constexpr auto kCycleOverrunLogPrefix = "ASH collector: sampling cycle took";
constexpr auto kIncompleteTServerReactorsLogPrefix =
    "ASH collection: incomplete reactors: kTServer";

// Counts the lines of a daemon's captured output, which includes its postgres output, that contain
// each of a set of strings. A daemon has one listener at a time.
class LogLineCounter : public ExternalDaemon::StringListener {
 public:
  LogLineCounter(ExternalDaemon* daemon, std::vector<std::string> patterns)
      : daemon_(daemon), patterns_(std::move(patterns)), counts_(patterns_.size()) {
    daemon_->SetLogListener(this);
  }

  ~LogLineCounter() {
    Stop();
  }

  // Detaches from the daemon. The counts no longer change once it returns.
  void Stop() {
    if (daemon_) {
      daemon_->RemoveLogListener(this);
      daemon_ = nullptr;
    }
  }

  size_t Count(size_t pattern_index) const {
    return counts_[pattern_index].load();
  }

  void Handle(const GStringPiece& s) override {
    for (size_t i = 0; i != patterns_.size(); ++i) {
      if (s.find(patterns_[i]) != GStringPiece::npos) {
        counts_[i].fetch_add(1);
      }
    }
  }

 private:
  ExternalDaemon* daemon_;
  const std::vector<std::string> patterns_;
  std::vector<std::atomic<size_t>> counts_;
};

// The ASH rows of one sampling cycle.
struct AshCycle {
  int64_t sample_time_ms;
  int64_t tserver_rows;
  // YSQL rows of the pid FetchAshCycles was asked about. TServer rows also carry the pid of the
  // backend whose RPC they sample.
  int64_t pid_rows;
};

std::string AshCyclesToString(const std::vector<AshCycle>& cycles) {
  std::string result;
  for (const auto& cycle : cycles) {
    result += Format(
        "{ $0: tserver $1, pid $2 } ", cycle.sample_time_ms, cycle.tserver_rows, cycle.pid_rows);
  }
  return result;
}

// Gaps between consecutive cycles that have YSQL rows of the pid, oldest first.
std::vector<int64_t> PidCycleGapsMs(const std::vector<AshCycle>& cycles) {
  std::vector<int64_t> gaps;
  std::optional<int64_t> previous;
  for (const auto& cycle : cycles) {
    if (cycle.pid_rows == 0) {
      continue;
    }
    if (previous) {
      gaps.push_back(cycle.sample_time_ms - *previous);
    }
    previous = cycle.sample_time_ms;
  }
  return gaps;
}

// Convert list of rpcs to csv
std::string ConvertToCSV(const RPCs& rpcs) {
  std::ostringstream oss;
  for (const auto& rpc : rpcs) {
    if (oss.tellp()) {
        oss << ",";
    }
    oss << rpc;
  }
  return oss.str();
}

class PgAshTest : public LibPqTestBase {
 public:
  virtual ~PgAshTest() = default;

  void SetUp() override {
    LibPqTestBase::SetUp();

    conn_ = ASSERT_RESULT(ConnectToDB(kDatabaseName));
  }

  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->extra_master_flags.push_back(
        Format("--ysql_num_shards_per_tserver=$0", kTabletsPerServer));
    options->extra_tserver_flags.push_back(
        Format("--ysql_num_shards_per_tserver=$0", kTabletsPerServer));
    options->extra_tserver_flags.push_back("--ysql_yb_enable_ash=true");
    options->extra_tserver_flags.push_back(Format("--ysql_yb_ash_sampling_interval_ms=$0",
        kSamplingIntervalMs));
  }

 protected:
  Status RunInsertsAndSelects(MonoDelta sleep_duration) {
    RETURN_NOT_OK(conn_->Execute("CREATE TABLE t (key INT PRIMARY KEY, value TEXT)"));

    thread_holder_.AddThreadFunctor([this, &stop = thread_holder_.stop_flag()] {
      auto conn = ASSERT_RESULT(Connect());
      for (int i = 0; !stop; i++) {
        ASSERT_OK(conn.Execute(yb::Format("INSERT INTO t (key, value) VALUES ($0, 'v-$0')", i)));
      }
    });
    thread_holder_.AddThreadFunctor([this, &stop = thread_holder_.stop_flag()] {
      auto conn = ASSERT_RESULT(Connect());
      for (int i = 0; !stop; i++) {
        auto values = ASSERT_RESULT(
            conn.FetchRows<std::string>(yb::Format("SELECT value FROM t where key = $0", i)));
      }
    });

    SleepFor(sleep_duration);
    thread_holder_.Stop();

    return Status::OK();
  }

  // Starts a session that sleeps in pg_sleep, which is not an idle wait, so every sampling cycle
  // has a YSQL sample of it. Returns its pid. CancelBackend ends it.
  Result<int32_t> StartSleepingSession() {
    auto conn = std::make_shared<PGConn>(VERIFY_RESULT(Connect()));
    const auto pid = VERIFY_RESULT(conn->FetchRow<int32_t>("SELECT pg_backend_pid()"));
    thread_holder_.AddThreadFunctor([conn] {
      // Fails when cancelled.
      WARN_NOT_OK(ResultToStatus(conn->Fetch("SELECT pg_sleep(3600)")), "pg_sleep ended");
    });
    return pid;
  }

  Status CancelBackend(int32_t pid) {
    auto conn = VERIFY_RESULT(Connect());
    return ResultToStatus(conn.FetchRow<bool>(Format("SELECT pg_cancel_backend($0)", pid)));
  }

  // Inserts rows into a new table from num_sessions sessions until thread_holder_ stops.
  Status StartWriteWorkload(const std::string& table, int num_sessions) {
    RETURN_NOT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", table));
    for (int session = 0; session != num_sessions; ++session) {
      thread_holder_.AddThreadFunctor(
          [this, table, session, num_sessions, &stop = thread_holder_.stop_flag()] {
        auto conn = ASSERT_RESULT(Connect());
        for (int key = session; !stop; key += num_sessions) {
          ASSERT_OK(conn.ExecuteFormat("INSERT INTO $0 VALUES ($1, $1)", table, key));
        }
      });
    }
    return Status::OK();
  }

  // Milliseconds since the epoch, on the clock that stamps sample_time.
  Result<int64_t> NowMs() {
    return conn_->FetchRow<int64_t>(
        "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint");
  }

  // The sampling cycles after since_ms, oldest first.
  Result<std::vector<AshCycle>> FetchAshCycles(int32_t pid, int64_t since_ms) {
    const auto rows = VERIFY_RESULT((conn_->FetchRows<int64_t, int64_t, int64_t>(Format(
        "SELECT (extract(epoch FROM sample_time) * 1000)::bigint AS t, "
        "COUNT(*) FILTER (WHERE wait_event_component = 'TServer'), "
        "COUNT(*) FILTER (WHERE pid = $0 AND wait_event_component = 'YSQL') "
        "FROM yb_active_session_history WHERE sample_time > to_timestamp($1 / 1000.0) "
        "GROUP BY t ORDER BY t", pid, since_ms))));
    std::vector<AshCycle> cycles;
    for (const auto& [sample_time_ms, tserver_rows, pid_rows] : rows) {
      cycles.push_back({sample_time_ms, tserver_rows, pid_rows});
    }
    return cycles;
  }

  // Waits until num_cycles cycles after since_ms have YSQL rows of pid.
  Status WaitForPidCycles(int32_t pid, int64_t since_ms, size_t num_cycles, MonoDelta timeout) {
    return WaitFor([this, pid, since_ms, num_cycles]() -> Result<bool> {
      const auto cycles = VERIFY_RESULT(FetchAshCycles(pid, since_ms));
      return static_cast<size_t>(std::count_if(
          cycles.begin(), cycles.end(), [](const auto& cycle) { return cycle.pid_rows > 0; }))
          >= num_cycles;
    }, timeout, Format("$0 sampling cycles with rows of pid $1", num_cycles, pid));
  }

  Result<std::string> CollectorWaitEvent() {
    return conn_->FetchRow<std::string>(
        "SELECT COALESCE(wait_event, '') FROM pg_stat_activity "
        "WHERE application_name = 'yb_ash collector'");
  }

  void TestUniqueRpcRequestId() {
    const int NumKeys = 100;
    ASSERT_OK(conn_->Execute("CREATE TABLE bankaccounts (id INT PRIMARY KEY, balance INT)"));
    ASSERT_OK(conn_->Execute("CREATE INDEX bankaccountsidx ON bankaccounts (id, balance)"));
    for (size_t i = 0; i < NumKeys; ++i) {
      ASSERT_OK(conn_->Execute(Format(
          "INSERT INTO bankaccounts VALUES ($0, $1)", i, i)));
    }
    for (size_t i = 0; i < NumKeys; ++i) {
      ASSERT_OK(conn_->Execute(Format("DELETE FROM bankaccounts WHERE id = $0", i)));
    }
    const std::string query =
        "SELECT count(*) "
        "FROM yb_active_session_history "
        "WHERE rpc_request_id IS NOT NULL "
        "GROUP BY sample_time, rpc_request_id "
        "ORDER BY count DESC "
        "LIMIT 1";
    auto count = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGUint64>(query));
    ASSERT_EQ(count, 1);
  }

  // Many sessions write while the view is polled: sampling keeps up, and the samples carry the
  // workload's query id.
  void TestCollectorProgressUnderLoad() {
    constexpr int kSessions = kCollectorLoadSessions;
    constexpr int kPolls = 10;
    const std::chrono::milliseconds kPollInterval = 1000ms * kTimeMultiplier;
    // Time from a cycle's start until the view shows it: the cycle itself, plus one interval.
    const std::chrono::milliseconds kMaxLag = 1000ms * kTimeMultiplier;
    auto cleanup = ScopeExit([this] {
      thread_holder_.Stop();
    });
    ASSERT_OK(StartWriteWorkload("load_t", kSessions));
    ASSERT_OK(WaitFor([this]() -> Result<bool> {
      return VERIFY_RESULT(conn_->FetchRow<PGUint64>("SELECT COUNT(*) FROM load_t")) >=
             static_cast<uint64_t>(10 * kSessions);
    }, 60s * kTimeMultiplier, "workload started"));

    // At this load reading the sessions' memory is most of each cycle, so polling sees it.
    ASSERT_OK(WaitFor([this]() -> Result<bool> {
      return VERIFY_RESULT(CollectorWaitEvent()) == "YbAshMemoryRead";
    }, 30s * kTimeMultiplier, "collector in YbAshMemoryRead"));

    const auto window_start_ms = ASSERT_RESULT(NowMs());
    int64_t previous_max_ms = 0;
    for (int i = 0; i != kPolls; ++i) {
      SleepFor(kPollInterval);
      const auto [max_ms, now_ms] = ASSERT_RESULT((conn_->FetchRow<int64_t, int64_t>(
          "SELECT (extract(epoch FROM max(sample_time)) * 1000)::bigint, "
          "(extract(epoch FROM clock_timestamp()) * 1000)::bigint "
          "FROM yb_active_session_history")));
      LOG(INFO) << "Poll " << i << ": latest sample_time " << now_ms - max_ms << " ms ago";
      ASSERT_GT(max_ms, previous_max_ms);
      ASSERT_LT(now_ms - max_ms, ToMilliseconds(kMaxLag));
      previous_max_ms = max_ms;
    }

    const auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
        "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO load_t%'"));
    const auto workload_rows = ASSERT_RESULT(conn_->FetchRow<PGUint64>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history "
        "WHERE query_id = $0 AND sample_time > to_timestamp($1 / 1000.0)",
        query_id, window_start_ms)));
    LOG(INFO) << "Samples of the workload's query: " << workload_rows;
    ASSERT_GT(workload_rows, 0);
  }

  Status StopAshSampling() {
    // Set the sampling interval to 1 hour, should be enough time for tests to complete before
    // the next sampling
    RETURN_NOT_OK(cluster_->SetFlagOnTServers("ysql_yb_ash_sampling_interval_ms", "3600000"));
    SleepFor(kSamplingIntervalMs * 2ms);
    return Status::OK();
  }

  std::optional<PGConn> conn_;
  TestThreadHolder thread_holder_;
  static constexpr int kTabletsPerServer = 1;
  static constexpr int kSamplingIntervalMs = 50;
  static constexpr int kCollectorLoadSessions = 64;
};

class PgAshMasterMetadataSerializerTest : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    ToggleDDLMode(options->extra_tserver_flags, /* use_legacy = */ false);
    ToggleDDLMode(options->extra_master_flags, /* use_legacy = */ false);
    PgAshTest::UpdateMiniClusterOptions(options);
  }
};

class PgAshSingleNode : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->replication_factor = 1;
    PgAshTest::UpdateMiniClusterOptions(options);
  }

  int GetNumMasters() const override {
    return 1;
  }

  int GetNumTabletServers() const override {
    return 1;
  }
};

class PgAshVectorIndexTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshSingleNode::UpdateMiniClusterOptions(options);
    // A vector index search is fast, so it is unlikely to be in-flight when the sampler runs.
    // Force it to linger in the wait state long enough for the sampler to catch it reliably.
    options->extra_tserver_flags.push_back(Format(
        "--TEST_yb_ash_wait_code_to_sleep_at=$0",
        std::to_underlying(ash::WaitStateCode::kVectorIndex_Search)));
    options->extra_tserver_flags.push_back(Format(
        "--TEST_yb_ash_sleep_at_wait_state_ms=$0", 2 * kSamplingIntervalMs));
  }
};

class PgAshRelationOidTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshSingleNode::UpdateMiniClusterOptions(options);
    // A read is fast, so it is unlikely to be in-flight when the sampler runs. Force it to
    // linger in the wait state long enough for the sampler to catch it reliably.
    options->extra_tserver_flags.push_back(Format(
        "--TEST_yb_ash_wait_code_to_sleep_at=$0,$1,$2",
        std::to_underlying(ash::WaitStateCode::kCatalogRead),
        std::to_underlying(ash::WaitStateCode::kTableRead),
        std::to_underlying(ash::WaitStateCode::kStorageFlush)));
    options->extra_tserver_flags.push_back(Format(
        "--TEST_yb_ash_sleep_at_wait_state_ms=$0", 2 * kSamplingIntervalMs));
  }
};

class PgAshMinRunningHybridTimeTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshSingleNode::UpdateMiniClusterOptions(options);
    options->extra_tserver_flags.push_back("--transaction_min_running_check_delay_ms=0");
    options->extra_tserver_flags.push_back("--transaction_min_running_check_interval_ms=50");
    options->extra_tserver_flags.push_back(Format(
        "--TEST_inject_txn_get_status_delay_ms=$0", 4 * kTimeMultiplier * kSamplingIntervalMs));
    options->extra_tserver_flags.push_back(
      "--ysql_yb_disable_wait_for_backends_catalog_version=true");
    options->extra_tserver_flags.push_back("--index_backfill_wait_for_old_txns_ms=30000");
  }
};

class PgAshWritePipeliningTest : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshTest::UpdateMiniClusterOptions(options);
    options->extra_tserver_flags.push_back(
        "--allowed_preview_flags_csv=ysql_enable_write_pipelining");
    options->extra_tserver_flags.push_back("--ysql_enable_write_pipelining=true");
    // Slow the follower ack so the WaitForAsyncWrite RPC actually parks; otherwise the write is
    // usually replicated before it even arrives.
    options->extra_tserver_flags.push_back(Format(
        "--TEST_delay_update_consensus_requests_ms=$0", 2 * kTimeMultiplier * kSamplingIntervalMs));
  }
};

// The fetch timeout is a startup flag. It reaches postgres through the FLAGS_* environment and the
// generated postgres config at postmaster start, a different path from the runtime change that
// FetchTimeoutRuntimeChange covers.
class PgAshSlowReactorWalkTest : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshTest::UpdateMiniClusterOptions(options);
    options->extra_tserver_flags.push_back(
        Format("--ysql_yb_ash_tserver_fetch_timeout_ms=$0", ToMilliseconds(kFetchTimeout)));
  }

 protected:
  const std::chrono::milliseconds kFetchTimeout = 1000ms * kTimeMultiplier;
  const std::chrono::milliseconds kWalkDelay = 3 * kFetchTimeout;
};

// Every ActiveSessionHistory call sleeps before collecting, longer than a fetch takes before the
// timeout is changed and shorter than the default timeout.
class PgAshSlowFetchHandlerTest : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshTest::UpdateMiniClusterOptions(options);
    options->extra_tserver_flags.push_back(Format(
        "--TEST_ash_active_session_history_delay_ms=$0", ToMilliseconds(kHandlerDelay)));
    // Slow replication keeps a write's inbound Write or UpdateConsensus call in flight on every
    // tablet server for most of the write, so that a fetch that succeeds has TServer samples.
    options->extra_tserver_flags.push_back(Format(
        "--TEST_delay_update_consensus_requests_ms=$0", 2 * kTimeMultiplier * kSamplingIntervalMs));
  }

 protected:
  static constexpr auto kHandlerDelay = 3000ms;
  static constexpr auto kDefaultFetchTimeout = 5000ms;
};

// Tablet servers in lane mode, two lanes each. The sandbox's CPUs share one cache domain, which
// still gives a lane topology.
class PgAshLanesTest : public PgAshTest {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshTest::UpdateMiniClusterOptions(options);
    options->extra_tserver_flags.push_back("--tserver_lanes=2");
  }

 protected:
  Status CheckLanesActive() {
    for (auto* ts : cluster_->tserver_daemons()) {
      EasyCurl curl;
      faststring body;
      RETURN_NOT_OK(curl.FetchURL(
          Format("http://$0/api/v1/lanes", ts->bound_http_hostport()), &body));
      JsonDocument doc;
      auto root = VERIFY_RESULT(doc.Parse(body.ToString()));
      const auto topology = VERIFY_RESULT(root["topology"].GetString());
      LOG(INFO) << ts->uuid() << ": " << topology;
      SCHECK(VERIFY_RESULT(root["lanes_active"].GetBool()), IllegalState,
             Format("Lane mode is not active on $0: $1", ts->uuid(), topology));
    }
    return Status::OK();
  }
};

// A circular buffer of 16 KiB, 128 samples, which the collector wraps around within seconds.
class PgAshSmallBufferTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->extra_tserver_flags.push_back(
        Format("--ysql_yb_ash_circular_buffer_size=$0", kBufferKiB));
    PgAshSingleNode::UpdateMiniClusterOptions(options);
  }

 protected:
  static constexpr int kBufferKiB = 16;
  static constexpr size_t kBufferSamples = kBufferKiB * 1024 / sizeof(YbcAshSample);
};

class YbAshV2Test : public PgAshSingleNode {
 public:
  YbAshV2Test() : circular_buffer_size_kb_(16 * 1024) {}
  explicit YbAshV2Test(int circular_buffer_size_kb)
      : circular_buffer_size_kb_(circular_buffer_size_kb) {}

  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->extra_tserver_flags.push_back(Format(
        "--ysql_yb_ash_circular_buffer_size=$0", circular_buffer_size_kb_));
    PgAshSingleNode::UpdateMiniClusterOptions(options);
  }

 protected:
  static constexpr auto kWorkloadRunningTimeSecs = 10;
  const int circular_buffer_size_kb_;
};

class YbAshV2TestWithCircularBufferSize : public YbAshV2Test,
                                          public ::testing::WithParamInterface<int> {
 public:
  YbAshV2TestWithCircularBufferSize() : YbAshV2Test(GetParam()) {}
};

class PgWaitEventAuxTest : public PgAshSingleNode {
 public:
  explicit PgWaitEventAuxTest(std::reference_wrapper<const RPCs> rpc_list)
      : rpc_list_(rpc_list) {}

  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->extra_tserver_flags.push_back(Format("--TEST_yb_ash_sleep_at_wait_state_ms=$0",
        2 * kTimeMultiplier * kSamplingIntervalMs));

    options->extra_tserver_flags.push_back(Format(
        "--TEST_yb_test_wait_event_aux_to_sleep_at_csv=$0", ConvertToCSV(rpc_list_)));

    PgAshSingleNode::UpdateMiniClusterOptions(options);
  }

 protected:
  Status CheckWaitEventAux() {
    const auto rows = VERIFY_RESULT(conn_->FetchRows<std::string>(
        "SELECT DISTINCT(wait_event_aux) FROM yb_active_session_history WHERE "
        "wait_event_aux IS NOT NULL"));
    SCHECK(!rows.empty(), IllegalState, "No RPC found in ASH");
    for (const auto& rpc : rpc_list_) {
      const auto rpc_name = ToString(rpc).erase(0, 1);
      const auto rpc_found = std::find(rows.begin(), rows.end(), rpc_name) != rows.end();
      SCHECK(rpc_found, IllegalState, Format("The RPC $0 is not found in ASH", rpc_name));
    }
    return Status::OK();
  }

 private:
  const RPCs& rpc_list_;
};

class PgBgWorkersTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    options->extra_master_flags.push_back("--enable_pg_cron=true");
    options->extra_tserver_flags.push_back("--enable_pg_cron=true");
    options->extra_tserver_flags.push_back(
        "--ysql_pg_conf_csv=cron.yb_job_list_refresh_interval=1");
    options->extra_tserver_flags.push_back("--ysql_yb_enable_query_diagnostics=true");
    options->extra_tserver_flags.push_back(Format("--TEST_yb_ash_wait_code_to_sleep_at=$0",
        std::to_underlying(ash::WaitStateCode::kCatalogRead)));
    options->extra_tserver_flags.push_back(Format("--TEST_yb_ash_sleep_at_wait_state_ms=$0",
        2 * kSamplingIntervalMs));
    // Disable auto analyze because it changes the query plan of test: ValidateBgWorkers.
    options->extra_tserver_flags.push_back("--ysql_enable_auto_analyze=false");
    PgAshSingleNode::UpdateMiniClusterOptions(options);
  }
};

class PgWaitOnConflictAshTest : public PgAshSingleNode {
 public:
  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    PgAshSingleNode::UpdateMiniClusterOptions(options);
    // Short refresh so several wait-queue refresh retries fire during the test window.
    options->extra_tserver_flags.push_back("--refresh_waiter_timeout_ms=200");
  }
};

struct Configuration {
  const RPCs rpc_list = {};
  const std::vector<std::string> tserver_flags = {};
  const std::vector<std::string> master_flags = {};
};

// Test for RPCs that are fired during database related queries
const Configuration kNewDatabaseRPCs{
  .rpc_list = {
    ash::PggateRPC::kCreateDatabase,
    ash::PggateRPC::kGetNewObjectId,
    ash::PggateRPC::kAlterDatabase,
    ash::PggateRPC::kDeleteDBSequences,
    ash::PggateRPC::kDropDatabase,
    ash::PggateRPC::kGetTserverCatalogVersionInfo}};

// Test for ReserveOids RPC which is only fired when the gflag
// ysql_enable_pg_per_database_oid_allocator is false
const Configuration kOldDatabaseRPCs{
  .rpc_list = {
    ash::PggateRPC::kReserveOids},
  .tserver_flags = {"--ysql_enable_pg_per_database_oid_allocator=false"},
  .master_flags = {"--ysql_enable_pg_per_database_oid_allocator=false"}};

// Test for RPCs which are fired with DDL queries related to a table
const Configuration kTableRPCs{
  .rpc_list = {
    ash::PggateRPC::kCreateTable,
    ash::PggateRPC::kOpenTable,
    ash::PggateRPC::kAlterTable,
    ash::PggateRPC::kIsObjectPartOfXRepl,
    ash::PggateRPC::kTruncateTable,
    ash::PggateRPC::kDropTable}};

// Test for RPCs which are fired with queries related to an index
const Configuration kIndexRPCs{
  .rpc_list = {
    ash::PggateRPC::kBackfillIndex,
    ash::PggateRPC::kGetIndexBackfillProgress,
    ash::PggateRPC::kWaitForBackendsCatalogVersion},
  .tserver_flags = {
    "--ysql_yb_test_block_index_phase=indisvalid",
    "--ysql_disable_index_backfill=false",
    "--enable_object_locking_for_table_locks=false",
    "--ysql_yb_ddl_transaction_block_enabled=false",
    "--ysql_yb_enable_ddl_savepoint_support=false",
    "--ysql_yb_enable_new_relation_fastpath_write_in_txn_blocks=false",
    "--ysql_enable_concurrent_ddl=false"}};

// Test for RPCs which are fired with queries related to replication slots
const Configuration kReplicationRPCs{
  .rpc_list = {
    ash::PggateRPC::kCreateReplicationSlot,
    ash::PggateRPC::kDropReplicationSlot,
    ash::PggateRPC::kGetReplicationSlot,
    ash::PggateRPC::kListReplicationSlots},
  .tserver_flags = {"--ysql_cdc_active_replication_slot_window_ms=0"}};

// Test for RPCs which are fired with queries related to tablegroups
const Configuration kTablegroupRPCs{
  .rpc_list = {
    ash::PggateRPC::kCreateTablegroup,
    ash::PggateRPC::kDropTablegroup}};

// Test for RPCs which are fired with queries related to tablespace
const Configuration kTablespaceRPCs{
  .rpc_list = {
    ash::PggateRPC::kValidatePlacement}};

// Test for RPCs which are fired with queries related to sequences
const Configuration kSequenceRPCs{
  .rpc_list = {
    ash::PggateRPC::kInsertSequenceTuple,
    ash::PggateRPC::kUpdateSequenceTuple,
    ash::PggateRPC::kFetchSequenceTuple,
    ash::PggateRPC::kReadSequenceTuple,
    ash::PggateRPC::kDeleteSequenceTuple}};

// Test for RPCs which are fired with queries related to profiles
const Configuration kProfileRPCs{
  .rpc_list = {
    ash::PggateRPC::kCheckIfPitrActive},
  .tserver_flags = {"--ysql_enable_profile=true"}};

// Test for RPCs which are fired with misc queries, these are mostly callable PG functions
const Configuration kMiscRPCs{
  .rpc_list = {
    ash::PggateRPC::kGetLockStatus,
    ash::PggateRPC::kListLiveTabletServers,
    ash::PggateRPC::kGetTableDiskSize,
    ash::PggateRPC::kTabletsMetadata,
    ash::PggateRPC::kYCQLStatementStats,
    ash::PggateRPC::kServersMetrics,
    ash::PggateRPC::kListClones}};

// Test for RPCs which are related to parallel query execution
const Configuration kParallelRPCs{
  .rpc_list = {
    ash::PggateRPC::kTabletServerCount,
    ash::PggateRPC::kGetTableKeyRanges}};

// Test for RPCs which are related to tablet splitting
const Configuration kTabletSplitRPCs{
  .rpc_list = {
    ash::PggateRPC::kGetTablePartitionList},
  // The harness default of 0 lets the child's post-split compaction move its history cutoff past
  // the read time of a concurrent SELECT, which then fails with "Snapshot too old".
  .tserver_flags = {
    "--timestamp_history_retention_interval_sec=3600"},
  .master_flags = {
    "--enable_automatic_tablet_splitting=true",
    "--tablet_split_low_phase_shard_count_per_node=2",
    "--tablet_split_low_phase_size_threshold_bytes=0"}};

// Test for RPCs which are related to PG Cron
const Configuration kPgCronRPCs{
  .rpc_list = {
    ash::PggateRPC::kCronGetLastMinute,
    ash::PggateRPC::kCronSetLastMinute},
  .tserver_flags = {
    "--enable_pg_cron=true",
    "--pg_cron_leadership_refresh_sec=1",
    "--pg_cron_leader_lease_sec=2",
    "--ysql_pg_conf_csv=cron.yb_job_list_refresh_interval=1"},
  .master_flags = {
    "--enable_pg_cron=true"}};

const Configuration kPgCDCRPCs{
  .rpc_list = {
    ash::PggateRPC::kInitVirtualWALForCDC,
    ash::PggateRPC::kGetLagMetrics,
    ash::PggateRPC::kUpdatePublicationTableList,
    ash::PggateRPC::kGetConsistentChanges,
    ash::PggateRPC::kDestroyVirtualWALForCDC,
    ash::PggateRPC::kUpdateAndPersistLSN},
  .tserver_flags = {
     "--cdcsdk_publication_list_refresh_interval_secs=1"
  }};

template <const Configuration& Config>
class ConfigurableTest : public PgWaitEventAuxTest {
 public:
  ConfigurableTest() : PgWaitEventAuxTest(Config.rpc_list) {}

  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    for (const auto& flag : Config.tserver_flags) {
      options->extra_tserver_flags.push_back(flag);
    }
    for (const auto& flag : Config.master_flags) {
      options->extra_master_flags.push_back(flag);
    }
    PgWaitEventAuxTest::UpdateMiniClusterOptions(options);
  }
};

using PgNewDatabaseWaitEventAux = ConfigurableTest<kNewDatabaseRPCs>;
using PgOldDatabaseWaitEventAux = ConfigurableTest<kOldDatabaseRPCs>;
using PgTableWaitEventAux = ConfigurableTest<kTableRPCs>;
using PgIndexWaitEventAux = ConfigurableTest<kIndexRPCs>;
using PgReplicationWaitEventAux = ConfigurableTest<kReplicationRPCs>;
using PgTablegroupWaitEventAux = ConfigurableTest<kTablegroupRPCs>;
using PgTablespaceWaitEventAux = ConfigurableTest<kTablespaceRPCs>;
using PgSequenceWaitEventAux = ConfigurableTest<kSequenceRPCs>;
using PgProfileWaitEventAux = ConfigurableTest<kProfileRPCs>;
using PgMiscWaitEventAux = ConfigurableTest<kMiscRPCs>;
using PgParallelWaitEventAux = ConfigurableTest<kParallelRPCs>;
using PgTabletSplitWaitEventAux = ConfigurableTest<kTabletSplitRPCs>;
using PgCronWaitEventAux = ConfigurableTest<kPgCronRPCs>;
using PgCDCWaitEventAux = ConfigurableTest<kPgCDCRPCs>;

// Fixture for nested query tracking tests. SetUp creates tables, a trigger, and
// runs a discovery query with pgss=all to capture both outer and inner query_ids.
class PgAshNestedQueryTracking : public PgAshSingleNode {
 public:
  void SetUp() override {
    PgAshSingleNode::SetUp();

    ASSERT_OK(conn_->Execute("CREATE TABLE trig_data (k INT PRIMARY KEY, v INT)"));
    ASSERT_OK(conn_->Execute("CREATE TABLE trig_outer (k INT PRIMARY KEY, v INT)"));
    ASSERT_OK(conn_->Execute("CREATE TABLE trig_result (k INT, v INT)"));

    ASSERT_OK(conn_->ExecuteFormat(
        "INSERT INTO trig_data SELECT i, i FROM generate_series(1, $0) i", kNumRows));

    // Trigger fires a nested INSERT per row, exercising the (query_id, plan_id)
    // stack push/pop at nested_level > 0.
    ASSERT_OK(conn_->Execute(
        "CREATE OR REPLACE FUNCTION inner_fn() RETURNS TRIGGER AS $$ "
        "BEGIN "
        "  INSERT INTO trig_result SELECT k, v FROM trig_data WHERE k = NEW.k; "
        "  RETURN NEW; "
        "END; $$ LANGUAGE plpgsql"));

    ASSERT_OK(conn_->Execute(
        "CREATE TRIGGER trg_inner AFTER INSERT ON trig_outer "
        "FOR EACH ROW EXECUTE FUNCTION inner_fn()"));

    // Discovery run: pgss=all captures both outer and inner query_ids.
    ASSERT_OK(conn_->Execute("SET pg_stat_statements.track = 'all'"));
    ASSERT_OK(conn_->Execute("SET yb_pg_stat_plans_track = 'all'"));
    ASSERT_OK(conn_->Execute(kOuterQuery));

    outer_query_id_ = ASSERT_RESULT(conn_->FetchRow<int64_t>(
        "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO trig_outer%'"));
    inner_query_id_ = ASSERT_RESULT(conn_->FetchRow<int64_t>(
        "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO trig_result%'"));
  }

 protected:
  // Resets stats, applies the given pgss/qpm config, runs the outer query, and
  // verifies the outer query is always tracked (top-level, so both PGSS and QPM
  // always capture it).
  Status ResetAndRun(std::string_view pgss_track, std::string_view qpm_track) {
    RETURN_NOT_OK(conn_->Execute("TRUNCATE trig_outer, trig_result"));
    RETURN_NOT_OK(conn_->Fetch("SELECT pg_stat_statements_reset()"));
    RETURN_NOT_OK(conn_->Fetch("SELECT yb_pg_stat_plans_reset(NULL, NULL, NULL, NULL)"));

    RETURN_NOT_OK(conn_->ExecuteFormat(
        "SET pg_stat_statements.track = '$0'", pgss_track));
    RETURN_NOT_OK(conn_->ExecuteFormat(
        "SET yb_pg_stat_plans_track = '$0'", qpm_track));

    // Capture a timestamp before execution so ASH queries below only see
    // samples from this run, not leftovers from SetUp or prior runs.
    run_start_ts_ = VERIFY_RESULT(
        conn_->FetchRow<std::string>("SELECT clock_timestamp()::text"));

    RETURN_NOT_OK(conn_->Execute(kOuterQuery));

    // Outer query is always top-level, so PGSS and QPM always track it.
    auto outer_qpm = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_pg_stat_plans WHERE queryid = $0",
        outer_query_id_)));
    SCHECK_EQ(outer_qpm, static_cast<int64_t>(1), IllegalState,
              "Expected exactly one QPM entry for outer query");

    auto outer_ash_match = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history('$0'::timestamptz) ash "
        "JOIN yb_pg_stat_plans qpm ON ash.plan_id = qpm.planid "
        "AND ash.query_id = qpm.queryid "
        "WHERE ash.query_id = $1",
        run_start_ts_, outer_query_id_)));
    SCHECK_GT(outer_ash_match, 0, IllegalState,
              "Expected ASH samples with QPM-valid plan_id for outer query");

    // Stack must be restored correctly after each trigger firing.
    auto distinct_outer_plans = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(DISTINCT plan_id) "
        "FROM yb_active_session_history('$0'::timestamptz) "
        "WHERE query_id = $1 AND plan_id != 0",
        run_start_ts_, outer_query_id_)));
    SCHECK_EQ(distinct_outer_plans, static_cast<int64_t>(1), IllegalState,
              "Expected exactly one distinct plan_id for outer query");

    return Status::OK();
  }

  Result<int64_t> InnerPgssCount() {
    return conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM pg_stat_statements WHERE queryid = $0", inner_query_id_));
  }

  Result<int64_t> InnerQpmCount() {
    return conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_pg_stat_plans WHERE queryid = $0", inner_query_id_));
  }

  Result<int64_t> InnerAshQpmMatch() {
    return conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM "
        "yb_active_session_history('$0'::timestamptz) ash "
        "JOIN yb_pg_stat_plans qpm ON ash.plan_id = qpm.planid "
        "AND ash.query_id = qpm.queryid "
        "WHERE ash.query_id = $1",
        run_start_ts_, inner_query_id_));
  }

  static constexpr auto kOuterQuery = "INSERT INTO trig_outer SELECT k, v FROM trig_data";
  static constexpr int kNumRows = 10000;

  int64_t outer_query_id_;
  int64_t inner_query_id_;
  std::string run_start_ts_;
};

}  // namespace

TEST_F(PgAshTest, NoMemoryLeaks) {
  ASSERT_OK(RunInsertsAndSelects(10s));

  auto conn = ASSERT_RESULT(Connect());
  for (int i = 0; i < 100; i++) {
    auto values = ASSERT_RESULT(conn.FetchRows<std::string>(
        yb::Format("SELECT wait_event FROM yb_active_session_history")));
    SleepFor(10ms);
  }
}

TEST_F(PgAshTest, UniqueRpcRequestId) {
  TestUniqueRpcRequestId();
}

TEST_F_EX(PgWaitEventAuxTest, NewDatabaseRPCs, PgNewDatabaseWaitEventAux) {
  ASSERT_OK(conn_->Execute("CREATE DATABASE db1"));
  ASSERT_OK(conn_->Execute("ALTER DATABASE db1 RENAME TO db2"));
  ASSERT_OK(conn_->Execute("DROP DATABASE db2"));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, OldDatabaseRPCs, PgOldDatabaseWaitEventAux) {
  ASSERT_OK(conn_->Execute("CREATE DATABASE db1"));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, TableRPCs, PgTableWaitEventAux) {
  ASSERT_OK(conn_->Execute("CREATE TABLE test (k INT, v INT)"));
  ASSERT_OK(conn_->Execute("ALTER TABLE test RENAME COLUMN v TO value"));
  // Needed to check for kIsObjectPartOfXRepl and kTruncateTable
  ASSERT_OK(conn_->Execute("SET yb_enable_alter_table_rewrite = false"));
  ASSERT_OK(conn_->Execute("ALTER TABLE test ADD PRIMARY KEY (k)"));
  ASSERT_OK(conn_->Execute("TRUNCATE TABLE test"));
  ASSERT_OK(conn_->Execute("DROP TABLE test"));
  ASSERT_OK(CheckWaitEventAux());
}

// Disabled in TSAN until #16055 is fixed
TEST_F_EX(PgWaitEventAuxTest, YB_DISABLE_TEST_IN_TSAN(IndexRPCs), PgIndexWaitEventAux) {
  ASSERT_OK(conn_->Execute("CREATE TABLE test (k INT, v INT)"));

  TestThreadHolder thread_holder;
  thread_holder.AddThreadFunctor([this]() {
    // This will be stuck until ysql_yb_test_block_index_phase is reset
    auto conn = ASSERT_RESULT(Connect());
    ASSERT_OK(conn.Execute("CREATE INDEX CONCURRENTLY idx ON test (k)"));
  });

  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    auto rows = VERIFY_RESULT(conn_->FetchRows<std::string>(
        "SELECT phase FROM pg_stat_progress_create_index"));
    return rows.size() == 1 && rows[0] == "backfilling";
  }, 30s, "Wait for index progress"));

  ASSERT_OK(CheckWaitEventAux());

  // Let the index creation finish
  ASSERT_OK(cluster_->SetFlagOnTServers("ysql_yb_test_block_index_phase", "none"));
}

TEST_F_EX(PgWaitEventAuxTest, ReplicationRPCs, PgReplicationWaitEventAux) {
  static const std::string kSlotName = "test_slot";
  auto conn = ASSERT_RESULT(ConnectToDBWithReplication("yugabyte"));
  ASSERT_OK(conn.FetchFormat("CREATE_REPLICATION_SLOT $0 LOGICAL yboutput", kSlotName));
  ASSERT_OK(conn.Fetch("SELECT COUNT(*) FROM pg_get_replication_slots()"));
  ASSERT_OK(conn.ExecuteFormat("DROP_REPLICATION_SLOT $0", kSlotName));
  ASSERT_OK(CheckWaitEventAux());
}


TEST_F_EX(PgWaitEventAuxTest, TablegroupRPCs, PgTablegroupWaitEventAux) {
  static const std::string kTablegroupName = "test";
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLEGROUP $0", kTablegroupName));
  ASSERT_OK(conn_->ExecuteFormat("DROP TABLEGROUP $0", kTablegroupName));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, TablespaceRPCs, PgTablespaceWaitEventAux) {
  static const std::string kTableName = "test_table";
  static const std::string kTablespaceName = "test_tablespace";
  static const std::string kPlacementInfo = R"#(
    '{
      "num_replicas" : 1,
      "placement_blocks": [
        {
          "cloud"            : "cloud1",
          "region"           : "datacenter1",
          "zone"             : "rack1",
          "min_num_replicas" : 1
        }
      ]
    }'
  )#";

  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT, v INT)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat( "CREATE TABLESPACE $0 WITH (replica_placement = $1)",
      kTablespaceName, kPlacementInfo));
  ASSERT_OK(conn_->ExecuteFormat("ALTER TABLE $0 SET TABLESPACE $1",
      kTableName, kTablespaceName));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, SequenceRPCs, PgSequenceWaitEventAux) {
  static const std::string kSequenceName = "seq";
  ASSERT_OK(conn_->ExecuteFormat("CREATE SEQUENCE $0", kSequenceName));
  ASSERT_OK(conn_->FetchFormat("SELECT nextval('$0')", kSequenceName));
  ASSERT_OK(conn_->ExecuteFormat("ALTER SEQUENCE $0 RESTART WITH 100", kSequenceName));
  ASSERT_OK(conn_->ExecuteFormat("DROP SEQUENCE $0", kSequenceName));
  ASSERT_OK(CheckWaitEventAux());
}


TEST_F_EX(PgWaitEventAuxTest, ProfileRPCs, PgProfileWaitEventAux) {
  static const std::string kRoleName = "test";
  ASSERT_OK(conn_->ExecuteFormat(
      "CREATE PROFILE $0 LIMIT FAILED_LOGIN_ATTEMPTS 1", kRoleName));
  ASSERT_OK(conn_->ExecuteFormat("DROP PROFILE $0", kRoleName));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, MiscRPCs, PgMiscWaitEventAux) {
  static const std::string kTableName = "test";

  ASSERT_OK(conn_->Fetch(
      "SELECT COUNT(*) FROM yb_lock_status(NULL, NULL)"));
  ASSERT_OK(conn_->Fetch("SELECT COUNT(*) FROM yb_servers()"));
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));

  auto table_oid = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGOid>(Format(
      "SELECT oid FROM pg_class WHERE relname = '$0'", kTableName)));
  ASSERT_OK(conn_->FetchFormat("SELECT COUNT(*) FROM pg_table_size($0)",
      table_oid));
  ASSERT_OK(conn_->Fetch("SELECT COUNT(*) FROM yb_local_tablets"));
  ASSERT_OK(conn_->Execute("CREATE EXTENSION yb_ycql_utils"));
  ASSERT_OK(conn_->Fetch("SELECT COUNT(*) FROM ycql_stat_statements"));
  ASSERT_OK(conn_->Fetch("SELECT COUNT(*) FROM yb_servers_metrics"));
  ASSERT_OK(conn_->Fetch("SELECT COUNT(*) FROM yb_database_clones()"));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, ParallelRPCs, PgParallelWaitEventAux) {
  static const std::string kColocatedDB = "cdb";
  static const std::string kTableName = "test";

  ASSERT_OK(conn_->ExecuteFormat("CREATE DATABASE $0 COLOCATED = TRUE",
      kColocatedDB));
  auto conn = ASSERT_RESULT(ConnectToDB(kColocatedDB));
  ASSERT_OK(conn.ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
  ASSERT_OK(conn.ExecuteFormat("INSERT INTO $0 VALUES (generate_series(1, 100))",
      kTableName));

  // Enable parallel queries
  ASSERT_OK(conn.Execute("SET yb_parallel_range_rows to 1"));
  ASSERT_OK(conn.Execute("SET yb_enable_base_scans_cost_model to true"));

  // Encourage use of parallel plans
  ASSERT_OK(conn.Execute("SET parallel_setup_cost = 0"));
  ASSERT_OK(conn.Execute("SET parallel_tuple_cost = 0"));
  ASSERT_OK(conn.FetchFormat("SELECT COUNT(*) FROM $0", kTableName));
  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, YB_DISABLE_TEST_IN_TSAN(TabletSplitRPCs), PgTabletSplitWaitEventAux) {
  static const std::string kTableName = "test";
  static const std::string kIsGetTablePartitionListRPCFound = Format(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE wait_event_aux = '$0'",
      ToString(ash::PggateRPC::kGetTablePartitionList).erase(0, 1));
  static const std::string kSelectQuery = Format("SELECT COUNT(*) FROM $0", kTableName);

  ASSERT_OK(conn_->ExecuteFormat(
      "CREATE TABLE $0 (k INT, v INT, PRIMARY KEY (k ASC))", kTableName));

  auto tablet_id = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT tablet_id FROM yb_local_tablets WHERE table_name = '$0'", kTableName)));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO $0 SELECT i, i FROM generate_series(1, 100) AS i", kTableName));

  ASSERT_OK(cluster_->FlushTabletsOnSingleTServer(0, {tablet_id}));

  // keep running selects until GetTablePartitionList RPC is found
  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    RETURN_NOT_OK(conn_->Fetch(kSelectQuery));
    return VERIFY_RESULT(conn_->FetchRow<int64_t>(kIsGetTablePartitionListRPCFound)) > 0;
  }, 30s, "Wait for GetTablePartitionList RPC"));

  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, PgCronRPCs, PgCronWaitEventAux) {
  static constexpr auto kTableName = "test";
  static constexpr auto kCreatePgCronQuery = "CREATE EXTENSION pg_cron";
  const auto kInsertQuery = Format("INSERT INTO $0 VALUES (1)", kTableName);

  ASSERT_OK(conn_->Execute(kCreatePgCronQuery));
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
  ASSERT_OK(conn_->FetchFormat("SELECT cron.schedule('job', '1 second', '$0')", kInsertQuery));

  SleepFor(5s * kTimeMultiplier);
  ASSERT_OK(conn_->Execute("DROP EXTENSION pg_cron"));
  ASSERT_OK(conn_->Execute(kCreatePgCronQuery));
  SleepFor(65s * kTimeMultiplier);

  ASSERT_OK(CheckWaitEventAux());
}

TEST_F_EX(PgWaitEventAuxTest, PgCDCServiceRPCs, PgCDCWaitEventAux) {
  static constexpr auto kTableName = "test_table";
  static constexpr auto kSlotName = "test_slot";

  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY)", kTableName));
  auto res = ASSERT_RESULT(conn_->FetchFormat(
      "SELECT * FROM pg_create_logical_replication_slot('$0', 'test_decoding')", kSlotName));

  // Create a new table after slot creation so that UpdatePublicationTableListRPC is called.
  ASSERT_OK(conn_->Execute("CREATE TABLE test_table_2 (k INT PRIMARY KEY)"));

  const auto txn_ddl = ASSERT_RESULT(cluster_->GetFlag(
      pg_ts, "TEST_ysql_yb_enable_replication_slot_transactional_ddl")) == "true";
  TestThreadHolder thread_holder;
  thread_holder.AddThreadFunctor([this, txn_ddl]() {
    std::vector<std::string> argv = {
        GetPgToolPath("pg_recvlogical"),
        "--dbname=yugabyte",
        "--username=yugabyte",
        Format("--host=$0", pg_ts->bind_host()),
        Format("--port=$0", pg_ts->ysql_port()),
        Format("--slot=$0", kSlotName),
        // With transactional DDL, DDL records also take LSN values. Therefore, adjust endpos
        // accordingly so that both the commits are streamed.
        Format("--endpos=0/$0", txn_ddl ? "11" : "6"),
        "--file=-",
        "--start"
    };
    ASSERT_OK(Subprocess::Call(argv));
  });

  // wait for the walsender process
  SleepFor(2s * kTimeMultiplier);

  ASSERT_OK(conn_->Fetch("SELECT * FROM pg_stat_get_wal_senders()"));

  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (1)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (2)", kTableName));
  ASSERT_OK(conn_->CommitTransaction());

  // wait for UpdateAndPersistLSN RPC to be called
  SleepFor(2s * kTimeMultiplier);

  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (3)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (4)", kTableName));
  ASSERT_OK(conn_->CommitTransaction());

  // wait for DestroyVirtualWALForCDC RPC to be called
  SleepFor(2s * kTimeMultiplier);

  const auto walsender_samples = ASSERT_RESULT(conn_->FetchRow<PGUint64>(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = 11"));
  ASSERT_GT(walsender_samples, 0);

  ASSERT_OK(CheckWaitEventAux());
}

TEST_F(PgAshSingleNode, CheckWaitEventsDescription) {
  const std::string kPgEventsDesc = "Inherited from PostgreSQL.";

  std::unordered_set<std::string> pg_events = {
      "OnCpu_Active",
      "QueryDiagnosticsMain",
      "YbAshMain",
      "YbAshMemoryRead",
      "YbAshTServerFetch",
      "YBParallelScanEmpty",
      "YBTxnConflictBackoff",
      "CopyCommandStreamRead",
      "CopyCommandStreamWrite",
      "YbAshCircularBuffer",
      "YbAshMetadata",
      "YbQueryDiagnostics",
      "YbQueryDiagnosticsCircularBuffer",
      "YbTerminatedQueries"};

  std::unordered_set<std::string> yb_events;
  for (const auto& code : ash::WaitStateCodeList()) {
    if (code == ash::WaitStateCode::kYSQLReserved) {
      continue;
    }
    yb_events.insert(ToString(code).erase(0, 1)); // remove 'k' prefix
  }

  auto rows = ASSERT_RESULT((conn_->FetchRows<std::string, std::string>(
      "SELECT wait_event, wait_event_description FROM yb_wait_event_desc")));

  for (const auto& [wait_event, description] : rows) {
    if (pg_events.contains(wait_event)) {
      ASSERT_STR_NOT_CONTAINS(description, kPgEventsDesc);
      pg_events.erase(wait_event);
    } else if (yb_events.contains(wait_event)) {
      yb_events.erase(wait_event);
    } else {
      // deprecated LWLocks from lwlocknames.txt will come up as unassigned,
      // these should not be present in the view
      ASSERT_STR_NOT_CONTAINS(wait_event, "unassigned");
      ASSERT_STR_CONTAINS(description, kPgEventsDesc);
    }
  }

  ASSERT_TRUE(pg_events.empty());
  ASSERT_TRUE(yb_events.empty());
}

TEST_F(PgAshSingleNode, UniqueWaitEvents) {
  const auto rows = ASSERT_RESULT(conn_->FetchRows<std::string>(
    "SELECT wait_event_code  FROM yb_wait_event_desc GROUP BY "
    " wait_event_code HAVING count(*) > 1"));
  ASSERT_EQ(rows.empty(), true);
}

TEST_F(PgBgWorkersTest, ValidateBgWorkers) {
  static constexpr auto kColocatedDB = "cdb";
  static constexpr auto kTableName = "test";
  static const auto kInsertQuery =
      Format("INSERT INTO $0 VALUES (generate_series(1, 10))", kTableName);
  std::unordered_set<std::string> bg_workers = {
      "pg_cron",
      "pg_cron launcher",
      "parallel worker",
      "yb_query_diagnostics database connection bgworker"};

  ASSERT_OK(conn_->ExecuteFormat("CREATE DATABASE $0 WITH COLOCATION = TRUE", kColocatedDB));

  TestThreadHolder thread_holder;
  thread_holder.AddThreadFunctor([this, &stop = thread_holder.stop_flag()]() {
    auto conn = ASSERT_RESULT(ConnectToDB(kColocatedDB));
    ASSERT_OK(conn.ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
    ASSERT_OK(conn.Execute(kInsertQuery));
    // Encourage use of parallel plans
    ASSERT_OK(conn.Execute("SET yb_parallel_range_rows to 1"));
    ASSERT_OK(conn.Execute("SET yb_enable_base_scans_cost_model to true"));
    ASSERT_OK(conn.Execute("SET parallel_setup_cost = 0"));
    ASSERT_OK(conn.Execute("SET parallel_tuple_cost = 0"));

    while (!stop) {
      ASSERT_OK(conn.FetchFormat("SELECT * FROM $0", kTableName));
      SleepFor(100ms * kTimeMultiplier);
    }
  });

  ASSERT_OK(conn_->Execute("CREATE EXTENSION pg_cron"));
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
  ASSERT_OK(conn_->FetchFormat("SELECT cron.schedule('job', '1 second', '$0')",
      "SELECT pg_sleep(1000)"));

  // start query diagnostics
  ASSERT_OK(conn_->Execute(kInsertQuery));
  const auto cur_dbid = ASSERT_RESULT(conn_->FetchRow<PGOid>(
      "SELECT oid FROM pg_database WHERE datname = current_database()"));
  const auto insert_query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO $0%' "
      "AND dbid = $1", kTableName, cur_dbid)));
  ASSERT_OK(conn_->FetchFormat(
      "SELECT yb_query_diagnostics(query_id => $0, diagnostics_interval_sec => 10)",
      insert_query_id));

  for (int iterations = 0; iterations < 100; ++iterations) {
    ASSERT_OK(conn_->Execute(kInsertQuery));
  }

  std::set<std::pair<int32_t, std::string>> pid_with_backend_type;

  ASSERT_OK(WaitFor([this, &pid_with_backend_type, &bg_workers]() -> Result<bool> {
    auto rows = VERIFY_RESULT((conn_->FetchRows<int32_t, std::string>(
        "SELECT pid, backend_type FROM pg_stat_activity WHERE backend_type IS NOT NULL")));
    for (const auto& [pid, backend_type] : rows) {
      if (bg_workers.contains(backend_type)) {
        pid_with_backend_type.insert(std::make_pair(pid, backend_type));
        bg_workers.erase(backend_type);
      }
    }
    return bg_workers.empty();
  }, 30s, "Wait for pg bg workers",
      MonoDelta::FromMilliseconds(kSamplingIntervalMs), 1,
      MonoDelta::FromMilliseconds(kSamplingIntervalMs)));

  for (const auto& [pid, backend_type] : pid_with_backend_type) {
    auto pid_count = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history WHERE pid = $0", pid)));
    ASSERT_GE(pid_count, 1);
  }
}

TEST_F(PgBgWorkersTest, ValidateIdleWaitEventsNotPresent) {
  std::unordered_set<std::string> pg_idle_wait_events = {
      "Extension",
      "QueryDiagnosticsMain"};

  // start pg cron launcher process
  ASSERT_OK(conn_->Execute("CREATE EXTENSION pg_cron"));

  // Let the ASH collector collect some wait events
  SleepFor(1min);

  const auto wait_events = ASSERT_RESULT(conn_->FetchRows<std::string>(
      "SELECT DISTINCT(wait_event) FROM yb_active_session_history"));

  for (const auto& wait_event : wait_events) {
    ASSERT_EQ(pg_idle_wait_events.contains(wait_event), false);
  }
}

TEST_F(PgBgWorkersTest, TestBgWorkersQueryId) {
  constexpr auto kDefaultQueryId = 5;
  constexpr auto kBgWorkerQueryId = 7;
  constexpr auto kTableName = "test_table";
  const auto insert_query = Format(
      "INSERT INTO $0 VALUES (1)", kTableName);

  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
  ASSERT_OK(conn_->Execute(insert_query));

  const auto queryid = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT%'"));

  // start the query diagnostics worker for a random query id
  ASSERT_OK(conn_->FetchFormat(
      "SELECT yb_query_diagnostics(query_id => $0, "
      "diagnostics_interval_sec => 10)", queryid));

  // keep executing insert query
  TestThreadHolder thread_holder;
  thread_holder.AddThreadFunctor(
      [this, &stop = thread_holder.stop_flag(), &insert_query]() {
    auto conn = ASSERT_RESULT(Connect());
    while (!stop) {
      ASSERT_OK(conn.Execute(insert_query));
      SleepFor(30ms);
    }
  });

  int pid = 0;

  ASSERT_OK(WaitFor([this, &pid]() -> Result<bool> {
    auto rows = VERIFY_RESULT((conn_->FetchRows<int32_t>(
        "SELECT pid FROM pg_stat_activity WHERE backend_type = "
        "'yb_query_diagnostics database connection bgworker'")));
    if (!rows.empty()) {
      pid = rows[0];
      return true;
    }
    return false;
  }, 30s, "Wait for query diagnostics bg worker"));

  ASSERT_NE(pid, 0);

  // wait for ASH samples
  SleepFor(10s);

  constexpr auto kQueryString =
      "SELECT COUNT(*) FROM yb_active_session_history WHERE "
      "pid = $0 AND query_id = $1";

  const auto default_query_id_cnt = ASSERT_RESULT(
      conn_->FetchRow<int64_t>(Format(kQueryString, pid, kDefaultQueryId)));

  ASSERT_EQ(default_query_id_cnt, 0);

  const auto bgworker_query_id_cnt = ASSERT_RESULT(
      conn_->FetchRow<int64_t>(Format(kQueryString, pid, kBgWorkerQueryId)));

  ASSERT_GE(bgworker_query_id_cnt, 1);
}

TEST_F(PgAshTest, TestTServerMetadataSerializer) {
  static constexpr auto kTableName = "test_table";

  LOG_WITH_FUNC(INFO) << "create table";
  ASSERT_OK(conn_->Execute(Format("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName)));
  LOG_WITH_FUNC(INFO) << "insert";
  ASSERT_OK(conn_->Execute(Format("INSERT INTO $0 SELECT i, i FROM generate_series($1, $2) AS i",
      kTableName, 1, (kIsDebug ? 100000 : 10000000))));

  auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO%'"));

  // Test that each tserver has the query id in ASH samples
  for (auto* ts : cluster_->tserver_daemons()) {
    auto conn = ASSERT_RESULT(ConnectToTs(*ts));
    LOG_WITH_FUNC(INFO) << "query " << ts->uuid();
    const auto count = ASSERT_RESULT((conn.FetchRow<int64_t>(
        Format("SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = $0", query_id))));
    ASSERT_GT(count, 0);
  }
  LOG_WITH_FUNC(INFO) << "done";
}

TEST_F(PgAshMinRunningHybridTimeTest, TestMinRunningHybridTimeWaitEventHasTabletId) {
  static constexpr auto kTableName = "min_running_ash_test";

  ASSERT_OK(conn_->ExecuteFormat(
      "CREATE TABLE $0 (k INT PRIMARY KEY, v INT) SPLIT INTO 1 TABLETS", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (1, 1)", kTableName));

  const auto tablet_id = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT tablet_id FROM yb_local_tablets WHERE table_name = '$0'", kTableName)));

  ASSERT_OK(conn_->StartTransaction(IsolationLevel::SNAPSHOT_ISOLATION));
  ASSERT_OK(conn_->ExecuteFormat("UPDATE $0 SET v = 2 WHERE k = 1", kTableName));

  TestThreadHolder index_backfill_thread;
  index_backfill_thread.AddThreadFunctor([this] {
    auto conn = ASSERT_RESULT(Connect());
    ASSERT_OK(conn.Execute("CREATE INDEX idx_min_running_ash_test ON min_running_ash_test (v)"));
  });

  const auto min_running_query_id =
      std::to_underlying(ash::FixedQueryId::kQueryIdForMinRunningHybridTime);
  const auto ash_query = Format(
      "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE query_id = $0 "
      "AND wait_event = 'TransactionStatusCache_DoGetCommitData' "
      "AND wait_event_component = 'TServer' "
      "AND wait_event_aux = SUBSTRING('$1', 1, 15)",
      min_running_query_id, tablet_id);

  ASSERT_OK(WaitFor([&]() -> Result<bool> {
    return VERIFY_RESULT(conn_->FetchRow<int64_t>(ash_query)) > 0;
  }, 30s * kTimeMultiplier, "wait for MinRunningHybridTime ASH sample"));

  ASSERT_OK(conn_->RollbackTransaction());
}

TEST_F(PgAshMasterMetadataSerializerTest, TestMasterMetadataSerializer) {
  static constexpr auto kTableName = "test_table";

  ASSERT_OK(conn_->Execute(Format("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName)));
  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->Execute(Format("LOCK TABLE $0 IN ACCESS SHARE MODE", kTableName)));

  TestThreadHolder thread_holder;
  thread_holder.AddThreadFunctor([this]() {
    auto conn = ASSERT_RESULT(Connect());
    ASSERT_OK(conn.StartTransaction(IsolationLevel::READ_COMMITTED));
    // this gets routed from master to tserver
    ASSERT_OK(conn.Execute(Format("LOCK TABLE $0 IN ACCESS EXCLUSIVE MODE", kTableName)));
    ASSERT_OK(conn.CommitTransaction());
  });

  SleepFor(1s * kTimeMultiplier);
  ASSERT_OK(conn_->CommitTransaction());

  auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE '%EXCLUSIVE MODE'"));

  const auto count = ASSERT_RESULT((conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = $0 "
      "AND wait_event_component = 'TServer'",
      query_id))));

  ASSERT_GT(count, 0);
}

TEST_F(PgAshTest, TestIndexBackfillWaitEvent) {
  ASSERT_OK(cluster_->SetFlagOnTServers("TEST_slowdown_backfill_by_ms", "100"));
  ASSERT_OK(cluster_->SetFlagOnTServers("num_concurrent_backfills_allowed", "1"));

  static constexpr auto kTableName = "backfill_test";

  ASSERT_OK(conn_->ExecuteFormat(
      "CREATE TABLE $0 (k INT PRIMARY KEY, v INT) split into 6 tablets", kTableName));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO $0 SELECT i, i FROM generate_series(1, 10000) AS i", kTableName));

  // Inject latency on write-apply after loading data so that the BACKFILL INDEX writes to the
  // index tablet are slow enough for the ASH sampler to capture tserver-side samples.
  ASSERT_OK(cluster_->SetFlagOnTServers(
      "TEST_tablet_inject_latency_on_apply_write_txn_ms", "100"));

  ASSERT_OK(conn_->ExecuteFormat("CREATE INDEX idx_$0 ON $0 (v)", kTableName));

  // Wait for ASH samples to be collected
  SleepFor(2s * kTimeMultiplier);

  const auto backfill_samples_with_queryid = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE "
      "wait_event IN ('BackfillIndex_WaitForAFreeSlot', 'BackfillIndex_WaitToBackfillTablet')")));
  ASSERT_GT(backfill_samples_with_queryid, 0) <<
      "No ASH index backfill samples found";

  // Verify that there are ASH samples with the index backfill event and query id as 0
  const auto backfill_samples_with_no_queryid = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = 0 AND "
      "wait_event IN ('BackfillIndex_WaitForAFreeSlot', 'BackfillIndex_WaitToBackfillTablet')")));
  ASSERT_EQ(backfill_samples_with_no_queryid, 0) <<
      "ASH index backfill samples with query_id 0 found";

  // Verify that the "BACKFILL INDEX ..." SQL statements also have tserver-side ASH samples.
  const auto tserver_samples_for_backfill = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE wait_event_component = 'TServer' AND query_id IN "
      "(SELECT queryid FROM pg_stat_statements WHERE query LIKE 'BACKFILL INDEX%')")));
  ASSERT_GT(tserver_samples_for_backfill, 0) <<
      "No tserver ASH samples found for BACKFILL INDEX statement";
}

TEST_F(PgAshTest, TestUserIdConsistency) {
  // Test: Check current userid and verify it matches between ASH and pg_user
  static constexpr auto kTableName = "a";

  // Create a table and insert data to generate ASH samples (following the blueprint)
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (generate_series(1, 100000))",
                                 kTableName));

  // Get current user ID from pg_authid (pg_user is a view on pg_authid)
  auto current_user_id = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGOid>(
      "SELECT oid FROM pg_authid WHERE rolname = current_user"));

  // Query ASH to get distinct user IDs
  auto user_ids = ASSERT_RESULT((conn_->FetchRows<pgwrapper::PGOid>(
      "SELECT DISTINCT ysql_userid FROM yb_active_session_history "
      "WHERE sample_time >= current_timestamp - interval '5 minutes' "
      "ORDER BY ysql_userid")));

  // Verify that we have some ASH samples
  ASSERT_GT(user_ids.size(), 0) << "No ASH samples found";

  // Verify that all user IDs in ASH match the current user ID
  const auto non_zero_user_id = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGOid>(
      "SELECT DISTINCT ysql_userid FROM yb_active_session_history "
      "WHERE sample_time >= current_timestamp - interval '5 minutes' "
      "AND ysql_userid != 0 ORDER BY ysql_userid"));

  ASSERT_EQ(non_zero_user_id, current_user_id)
      << "User ID in ASH does not match current user ID";
}


TEST_F(PgAshTest, TestUserIdChangeReflectedInAsh) {
  const std::string kUser1 = "ash_user1";

  ASSERT_OK(conn_->ExecuteFormat("CREATE ROLE $0", kUser1));

  const auto orig_user_oid = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGOid>(
      "SELECT oid FROM pg_authid WHERE rolname = current_user"));
  const auto user1_oid = ASSERT_RESULT(conn_->FetchRow<pgwrapper::PGOid>(
      Format("SELECT oid FROM pg_authid WHERE rolname = '$0'", kUser1)));

  const std::string sleep_query = "SELECT pg_sleep(1)";

  ASSERT_OK(conn_->Fetch(sleep_query));
  const std::string ash_count_query =
      "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE ysql_userid = $0 AND sample_time >= current_timestamp - interval '5 minutes'";

  const auto orig_user_ash_count = ASSERT_RESULT(
      conn_->FetchRow<int64_t>(Format(ash_count_query, orig_user_oid)));
  ASSERT_GT(orig_user_ash_count, 0);

  ASSERT_OK(conn_->ExecuteFormat("SET SESSION AUTHORIZATION $0", kUser1));
  ASSERT_OK(conn_->Fetch(sleep_query));
  const auto user1_ash_count = ASSERT_RESULT(
      conn_->FetchRow<int64_t>(Format(ash_count_query, user1_oid)));
  ASSERT_GT(user1_ash_count, 0);

  ASSERT_OK(conn_->Execute("RESET SESSION AUTHORIZATION"));
  ASSERT_OK(conn_->Fetch(sleep_query));
  const auto orig_user_ash_count_after_reset = ASSERT_RESULT(
      conn_->FetchRow<int64_t>(Format(ash_count_query, orig_user_oid)));
  ASSERT_GT(orig_user_ash_count_after_reset, 0);
}

TEST_F(PgAshSingleNode, TestDmlPlanIdNonZero) {
  static constexpr auto kTableName = "plan_id_dml_test";
  const auto kRowCount = 100000;

  ASSERT_OK(conn_->Execute("SET yb_pg_stat_plans_track = 'top'"));
  ASSERT_OK(conn_->Execute("CREATE TABLE dml_src (k INT PRIMARY KEY, v INT)"));
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO dml_src SELECT i, i FROM generate_series(1, $0) AS i", kRowCount));

  // All tested DMLs scan real tables (not function scans like generate_series),
  // so QPM generates method hints and stores their plans.
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO $0 SELECT k, v FROM dml_src", kTableName));

  ASSERT_OK(conn_->FetchFormat(
      "SELECT * FROM $0 WHERE k BETWEEN 1 AND $1", kTableName, kRowCount));

  ASSERT_OK(conn_->ExecuteFormat(
      "UPDATE $0 SET v = v + 1 WHERE k BETWEEN 1 AND $1", kTableName, kRowCount));

  ASSERT_OK(conn_->ExecuteFormat(
      "DELETE FROM $0 WHERE k BETWEEN 1 AND $1", kTableName, kRowCount));

  auto verify_plan_id = [&](const std::string& query_pattern) -> Status {
    auto query_id = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT queryid FROM pg_stat_statements WHERE query LIKE '$0'", query_pattern)));

    auto total_samples = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = $0", query_id)));
    SCHECK_GT(total_samples, 0, IllegalState,
              Format("No ASH samples for: $0", query_pattern));

    auto valid_plan_count = VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history ash "
        "JOIN yb_pg_stat_plans qpm ON ash.plan_id = qpm.planid AND ash.query_id = qpm.queryid "
        "WHERE ash.query_id = $0",
        query_id)));
    SCHECK_GT(valid_plan_count, 0, IllegalState,
              Format("No ASH samples with a QPM-valid plan_id for: $0", query_pattern));

    return Status::OK();
  };

  ASSERT_OK(verify_plan_id("INSERT INTO plan_id_dml_test%"));
  ASSERT_OK(verify_plan_id("SELECT%plan_id_dml_test%"));
  ASSERT_OK(verify_plan_id("UPDATE plan_id_dml_test%"));
  ASSERT_OK(verify_plan_id("DELETE FROM plan_id_dml_test%"));
}

TEST_F(PgAshSingleNode, TestPlanIdZeroWhenQpmOff) {
  static constexpr auto kTableName = "plan_id_qpm_off_test";

  ASSERT_OK(conn_->Execute("SET yb_pg_stat_plans_track = 'none'"));
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO $0 SELECT i, i FROM generate_series($1, $2) AS i",
      kTableName, 1, 100000));

  auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO $0%'",
      kTableName)));

  auto total_samples = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history WHERE query_id = $0", query_id)));
  ASSERT_GT(total_samples, 0);

  // With QPM off, plan_id must be 0 for all samples of this query.
  auto nonzero_plan_id_count = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE query_id = $0 AND plan_id != 0", query_id)));
  ASSERT_EQ(nonzero_plan_id_count, 0);
}

TEST_F(PgAshSingleNode, TestPlanIdExistsInStatPlans) {
  ASSERT_OK(conn_->Execute("SET yb_pg_stat_plans_track = 'top'"));
  ASSERT_OK(conn_->Execute("CREATE TABLE t1 (k INT PRIMARY KEY, v INT)"));
  ASSERT_OK(conn_->Execute("CREATE TABLE t2 (k INT PRIMARY KEY, v INT)"));

  // Use enough rows so the JOIN query runs long enough to be sampled by ASH.
  const auto num_rows = 100000;
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO t1 SELECT i, i FROM generate_series(1, $0) i", num_rows));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO t2 SELECT i, i FROM generate_series(1, $0) i", num_rows));

  ASSERT_OK(conn_->Fetch("SELECT * FROM t1 JOIN t2 ON t1.k = t2.k WHERE t1.v > 500"));

  auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'SELECT%t1 JOIN t2%'"));

  // Verify ASH has plan_ids for this query and that they match QPM.
  auto ash_plan_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT DISTINCT plan_id FROM yb_active_session_history "
      "WHERE query_id = $0 AND plan_id != 0", query_id)));
  auto qpm_plan_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT planid FROM yb_pg_stat_plans WHERE queryid = $0", query_id)));
  ASSERT_EQ(ash_plan_id, qpm_plan_id)
      << "ASH plan_id " << ash_plan_id << " should match QPM planid " << qpm_plan_id;
}

TEST_F(PgAshSingleNode, TestDifferentPlansHaveDifferentPlanIds) {
  ASSERT_OK(conn_->Execute("SET yb_pg_stat_plans_track = 'top'"));
  ASSERT_OK(conn_->Execute("CREATE TABLE plan_test (k INT PRIMARY KEY, v INT)"));
  ASSERT_OK(conn_->Execute("CREATE INDEX plan_test_v_idx ON plan_test (v)"));

  const auto num_rows = 100000;
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO plan_test SELECT i, i FROM generate_series(1, $0) i", num_rows));

  // Query 1: Force index scan.
  ASSERT_OK(conn_->Execute("SET enable_seqscan = off"));
  ASSERT_OK(conn_->FetchRow<int64_t>(
      "SELECT count(*) FROM plan_test WHERE v < 100000"));

  // Query 2: Force seq scan.
  ASSERT_OK(conn_->Execute("SET enable_seqscan = on"));
  ASSERT_OK(conn_->Execute("SET enable_indexscan = off"));
  ASSERT_OK(conn_->Execute("SET enable_bitmapscan = off"));
  ASSERT_OK(conn_->FetchRow<int64_t>(
      "SELECT count(*) FROM plan_test WHERE v < 100000"));

  auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements "
      "WHERE query LIKE 'SELECT count(%)%plan_test WHERE%'"));

  auto distinct_plan_ids = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(DISTINCT plan_id) FROM yb_active_session_history "
      "WHERE query_id = $0 AND plan_id != 0", query_id)));
  ASSERT_EQ(distinct_plan_ids, 2);
}

// Exercises all four (pgss_track, qpm_track) combinations for nested queries
// fired via a trigger:
//   (all, all) - both PGSS and QPM track the inner query; ASH plan_ids match QPM.
//   (top, all) - PGSS skips (nested), QPM tracks independently; no ASH match.
//   (all, top) - PGSS tracks, QPM skips (nested level > 0).
//   (top, top) - both skip the inner query.
TEST_F(PgAshNestedQueryTracking, TestNestedQueryTrackingConfigs) {
  // Outer query_id/plan_id validation is done inside ResetAndRun().
  // Here we only assert on the inner query behavior per config.
  // QPM counts use ASSERT_GE because yb_pg_stat_plans tracks (queryid, planid)
  // pairs and the inner query may produce more than one plan across 1000 trigger
  // firings (see InnerQpmCount()).

  // pgss=all, qpm=all: full tracking.
  ASSERT_OK(ResetAndRun("all"sv, "all"sv));
  ASSERT_EQ(ASSERT_RESULT(InnerPgssCount()), 1);
  ASSERT_GE(ASSERT_RESULT(InnerQpmCount()), 1);
  ASSERT_GE(ASSERT_RESULT(InnerAshQpmMatch()), 1);

  // pgss=top, qpm=all: PGSS skips nested, QPM tracks independently.
  ASSERT_OK(ResetAndRun("top"sv, "all"sv));
  ASSERT_EQ(ASSERT_RESULT(InnerPgssCount()), 0);
  ASSERT_GE(ASSERT_RESULT(InnerQpmCount()), 1);
  ASSERT_EQ(ASSERT_RESULT(InnerAshQpmMatch()), 0);

  // pgss=all, qpm=top: PGSS tracks, QPM skips (nested level > 0).
  ASSERT_OK(ResetAndRun("all"sv, "top"sv));
  ASSERT_EQ(ASSERT_RESULT(InnerPgssCount()), 1);
  ASSERT_EQ(ASSERT_RESULT(InnerQpmCount()), 0);
  ASSERT_EQ(ASSERT_RESULT(InnerAshQpmMatch()), 0);

  // pgss=top, qpm=top: both skip the inner query.
  ASSERT_OK(ResetAndRun("top"sv, "top"sv));
  ASSERT_EQ(ASSERT_RESULT(InnerPgssCount()), 0);
  ASSERT_EQ(ASSERT_RESULT(InnerQpmCount()), 0);
  ASSERT_EQ(ASSERT_RESULT(InnerAshQpmMatch()), 0);
}

// Template test class for transaction wait events - parameterized by wait code
template <ash::WaitStateCode WaitEvent>
class PgTransactionWaitEventTest : public PgAshSingleNode {
 public:
  void SetUp() override {
    PgAshSingleNode::SetUp();
    ASSERT_OK(conn_->Execute("CREATE TABLE test_table (k INT PRIMARY KEY, v INT)"));
  }

  void UpdateMiniClusterOptions(ExternalMiniClusterOptions* options) override {
    // Sleep for 2 * kSamplingIntervalMs to ensure ASH captures the wait events
    options->extra_tserver_flags.push_back(Format("--TEST_yb_ash_sleep_at_wait_state_ms=$0",
        2 * kTimeMultiplier * kSamplingIntervalMs));
    // Set the specific wait code to sleep at
    options->extra_tserver_flags.push_back(Format("--TEST_yb_ash_wait_code_to_sleep_at=$0",
        std::to_underlying(WaitEvent)));
    PgAshSingleNode::UpdateMiniClusterOptions(options);
  }

 protected:
  static constexpr const char* kTableName = "test_table";

  // Verify that the specified wait event is captured in ASH
  Status VerifyWaitEventInASH(const std::string& wait_event_name) {
    const auto count = VERIFY_RESULT(
        conn_->FetchRow<PGUint64>(
            Format("SELECT COUNT(*) FROM yb_active_session_history "
                   "WHERE wait_event = '$0' "
                   "AND sample_time >= current_timestamp - interval '5 minutes'",
                   wait_event_name)));
    SCHECK_GT(count, 0, IllegalState, Format("$0 wait event not found in ASH", wait_event_name));
    return Status::OK();
  }
};

using PgTransactionCommitTest =
    PgTransactionWaitEventTest<ash::WaitStateCode::kTransactionCommit>;
using PgTransactionTerminateTest =
    PgTransactionWaitEventTest<ash::WaitStateCode::kTransactionTerminate>;
using PgTransactionRollbackToSavepointTest =
    PgTransactionWaitEventTest<ash::WaitStateCode::kTransactionRollbackToSavepoint>;
using PgTransactionCancelTest =
    PgTransactionWaitEventTest<ash::WaitStateCode::kTransactionCancel>;

TEST_F(PgTransactionCommitTest, TestTransactionCommit) {
  // Transaction Commit - Start transaction and commit
  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (1, 1)", kTableName));
  ASSERT_OK(conn_->CommitTransaction());
  // Verify that transaction commit wait event is captured
  ASSERT_OK(VerifyWaitEventInASH("TransactionCommit"));
}

TEST_F(PgTransactionTerminateTest, TestTransactionTerminate) {
  // Transaction Terminate (Rollback) - Start transaction and rollback
  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (2, 2)", kTableName));
  ASSERT_OK(conn_->RollbackTransaction());
  // Verify that transaction terminate wait event is captured
  ASSERT_OK(VerifyWaitEventInASH("TransactionTerminate"));
}

TEST_F(PgTransactionRollbackToSavepointTest, TestTransactionRollbackToSavepoint) {
  constexpr auto kSavepointName = "test_savepoint";
  // Transaction RollbackToSavepoint - Create savepoint and rollback
  ASSERT_OK(conn_->StartTransaction(IsolationLevel::READ_COMMITTED));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (3, 3)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("SAVEPOINT $0", kSavepointName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (4, 4)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("ROLLBACK TO SAVEPOINT $0", kSavepointName));
  ASSERT_OK(conn_->CommitTransaction());
  // Verify that rollbacktosavepoint wait event is captured
  ASSERT_OK(VerifyWaitEventInASH("TransactionRollbackToSavepoint"));
}

TEST_F(PgTransactionCancelTest, TestTransactionCancel) {
  // Transaction Cancel - Call yb_cancel_transaction with a dummy transaction ID
  ASSERT_OK(conn_->Fetch(
      "SELECT yb_cancel_transaction('aaaaaaaa-0000-4000-8000-000000000000'::uuid)"));
  // Verify that cancel wait event is captured
  ASSERT_OK(VerifyWaitEventInASH("TransactionCancel"));
}

TEST_F(YbAshV2Test, TestStartTimeGreaterThanEndTime) {
  ASSERT_NOK(conn_->Fetch("SELECT * FROM yb_active_session_history("
      "current_timestamp + interval '1 minute', current_timestamp)"));
}

TEST_F(YbAshV2Test, TestRowsAreInAscendingOrderOfSampleTime) {
  ASSERT_OK(RunInsertsAndSelects(kWorkloadRunningTimeSecs * 1s));

  const auto rows_in_ascending_order = [this](const std::string&& query) -> Status {
    auto rows = VERIFY_RESULT(conn_->FetchRows<MonoDelta>(query));
    SCHECK_GT(rows.size(), 0, IllegalState, Format("No rows found for query: $0", query));
    for (size_t i = 1; i < rows.size(); ++i) {
      SCHECK_GE(rows[i], rows[i - 1], IllegalState, Format(
          "Rows are not in ascending order for query: $0", query));
    }
    return Status::OK();
  };

  ASSERT_OK(rows_in_ascending_order(Format(
      "SELECT sample_time FROM yb_active_session_history("
      "current_timestamp - interval '$0 seconds', current_timestamp)",
      kWorkloadRunningTimeSecs)));

  ASSERT_OK(rows_in_ascending_order(
      "SELECT sample_time FROM yb_active_session_history"));
}

TEST_F(YbAshV2Test, TestStartTimeIsInclusive) {
  ASSERT_OK(RunInsertsAndSelects(kWorkloadRunningTimeSecs * 1s));
  ASSERT_OK(StopAshSampling());

  auto min_time_str = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT MIN(sample_time)::text FROM yb_active_session_history()")));

  auto also_min_time_str = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT MIN(sample_time)::text FROM yb_active_session_history('$0')",
      min_time_str)));

  ASSERT_EQ(min_time_str, also_min_time_str);
}

TEST_F(YbAshV2Test, TestEndTimeIsExclusive) {
  ASSERT_OK(RunInsertsAndSelects(kWorkloadRunningTimeSecs * 1s));
  ASSERT_OK(StopAshSampling());

  auto max_time_str = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT MAX(sample_time)::text FROM yb_active_session_history()")));

  auto next_max_time_str = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT MAX(sample_time)::text FROM yb_active_session_history(NULL, '$0')",
      max_time_str)));

  ASSERT_GT(max_time_str, next_max_time_str);
}

INSTANTIATE_TEST_SUITE_P(
    , YbAshV2TestWithCircularBufferSize,
    ::testing::Values(
        1, // 1 KiB, so that the buffer wraps around
        16 * 1024 // 16 MiB, so that the buffer doesn't wrap around
    ));

TEST_P(YbAshV2TestWithCircularBufferSize, TestYbAshFunctionAndViewReturnSameSamples) {
  ASSERT_OK(RunInsertsAndSelects(kWorkloadRunningTimeSecs * 1s));
  // so that we don't get additional samples between the ASH queries
  ASSERT_OK(StopAshSampling());

  auto start_time = ASSERT_RESULT(conn_->FetchRow<std::string>(Format(
      "SELECT (current_timestamp - interval '$0 seconds')::text",
      kWorkloadRunningTimeSecs)));

  auto end_time = ASSERT_RESULT(conn_->FetchRow<std::string>(
      "SELECT current_timestamp::text"));

  const auto samples_are_equivalent = [this](
      const std::vector<std::string>& queries) -> Status {
    auto prev_rows = VERIFY_RESULT((conn_->FetchRows<MonoDelta, int64_t>(queries[0])));
    SCHECK_EQ(!prev_rows.empty(), true, IllegalState, Format(
        "No samples found for query: $0", queries[0]));
    for (size_t i = 1; i < queries.size(); ++i) {
      auto rows = VERIFY_RESULT((conn_->FetchRows<MonoDelta, int64_t>(queries[i])));
      SCHECK_EQ(prev_rows, rows, IllegalState, Format(
          "Rows are not equal for queries: $0 and $1", queries[i - 1], queries[i]));
      std::swap(rows, prev_rows);
    }
    return Status::OK();
  };

  constexpr auto kView = "yb_active_session_history";

  ASSERT_OK(samples_are_equivalent({
      Format("SELECT sample_time, query_id FROM $0", kView),
      Format("SELECT sample_time, query_id FROM $0()", kView),
      Format("SELECT sample_time, query_id FROM $0(NULL)", kView),
      Format("SELECT sample_time, query_id FROM $0(end_time => NULL)", kView),
      Format("SELECT sample_time, query_id FROM $0(NULL, NULL)", kView)}));

  ASSERT_OK(samples_are_equivalent({
      Format("SELECT sample_time, query_id FROM $0 WHERE sample_time >= '$1'",
             kView, start_time),
      Format("SELECT sample_time, query_id FROM $0('$1')",
             kView, start_time),
      Format("SELECT sample_time, query_id FROM $0('$1', NULL)",
             kView, start_time)}));

  ASSERT_OK(samples_are_equivalent({
      Format("SELECT sample_time, query_id FROM $0 WHERE sample_time < '$1'",
             kView, end_time),
      Format("SELECT sample_time, query_id FROM $0(end_time => '$1')",
             kView, end_time),
      Format("SELECT sample_time, query_id FROM $0(NULL, '$1')",
             kView, end_time)}));

  ASSERT_OK(samples_are_equivalent({
      Format("SELECT sample_time, query_id FROM $0 WHERE sample_time >= '$1' "
             "AND sample_time < '$2'", kView, start_time, end_time),
      Format("SELECT sample_time, query_id FROM $0('$1', '$2')",
             kView, start_time, end_time)}));
}

TEST_P(YbAshV2TestWithCircularBufferSize, TestTimeBoundsBetweenSamples) {
  constexpr auto kView = "yb_active_session_history";
  // A single sleeping session gives one sample per sampling round, so with the 1 KiB buffer
  // there is a time gap between the last slot and slot 0.
  auto conn = ASSERT_RESULT(Connect());
  ASSERT_OK(conn.Fetch("SELECT pg_sleep(2)"));
  ASSERT_OK(StopAshSampling());

  // Bounds: every sample time, every midpoint between consecutive sample times, one point on
  // each side of the buffer's time range, and times at and before 2000-01-01, where
  // timestamptz is 0. The view filtered on sample_time is the expected result.
  const auto [num_sample_times, bad_start_bounds, bad_end_bounds, bad_empty_ranges] =
      ASSERT_RESULT((conn_->FetchRow<int64_t, int64_t, int64_t, int64_t>(Format(R"#(
          WITH times AS (SELECT DISTINCT sample_time AS ts FROM $0),
               bounds AS (SELECT ts FROM times
                          UNION
                          SELECT ts + (LEAD(ts) OVER (ORDER BY ts) - ts) / 2 FROM times
                          UNION
                          SELECT MIN(ts) - INTERVAL '1 ms' FROM times
                          UNION
                          SELECT MAX(ts) + INTERVAL '1 ms' FROM times
                          UNION
                          SELECT '2000-01-01 00:00:00+00'
                          UNION
                          SELECT '1999-12-31 00:00:00+00'),
               results AS (
                 SELECT
                   ARRAY(SELECT sample_time FROM $0 WHERE sample_time >= b.ts ORDER BY 1)
                     = ARRAY(SELECT sample_time FROM $0(b.ts) ORDER BY 1) AS start_ok,
                   ARRAY(SELECT sample_time FROM $0 WHERE sample_time < b.ts ORDER BY 1)
                     = ARRAY(SELECT sample_time FROM $0(NULL, b.ts) ORDER BY 1) AS end_ok,
                   (SELECT COUNT(*) FROM $0(b.ts, b.ts)) = 0 AS empty_ok
                 FROM bounds b WHERE b.ts IS NOT NULL)
          SELECT (SELECT COUNT(*) FROM times),
                 COUNT(*) FILTER (WHERE NOT start_ok),
                 COUNT(*) FILTER (WHERE NOT end_ok),
                 COUNT(*) FILTER (WHERE NOT empty_ok)
          FROM results
      )#", kView))));
  // At least one gap between samples, or the checks below compare empty results.
  ASSERT_GE(num_sample_times, 2);
  EXPECT_EQ(bad_start_bounds, 0);
  EXPECT_EQ(bad_end_bounds, 0);
  EXPECT_EQ(bad_empty_ranges, 0);
}

// Regression test: ASH samples for ConflictResolution_WaitOnConflictingTxns must carry the user's
// query_id across wait-queue refresh retries. The wait queue refreshes a stalled waiter every
// refresh_waiter_timeout_ms; the waiter's Write RPC times out and is re-sent by RpcRetrier on a
// reactor thread. AsyncRpc::SendRpc re-adopts the caller's wait state so the new
// LocalYBInboundCall's CallStateListener::UpdateInfo can copy the user's query_id from
// CurrentWaitState() (rpc_wait_state.cc, is_local_call branch). Without that re-adopt, every
// refresh creates a fresh wait state with query_id=0 and ASH attributes the conflict-wait time to
// no query.
TEST_F_EX(PgAshTest, ConflictWaitPropagatesQueryIdAcrossRefresh, PgWaitOnConflictAshTest) {
  ASSERT_OK(conn_->Execute("CREATE TABLE toto (id INT)"));
  ASSERT_OK(conn_->Execute("INSERT INTO toto VALUES (1)"));

  // Session 1: hold the row's intent lock open in a transaction.
  auto conn1 = ASSERT_RESULT(Connect());
  ASSERT_OK(conn1.StartTransaction(IsolationLevel::SNAPSHOT_ISOLATION));
  ASSERT_OK(conn1.Execute("UPDATE toto SET id = 2"));

  // Session 2: conflicting UPDATE that will wait in the conflict wait queue.
  auto conn2 = ASSERT_RESULT(Connect());
  ASSERT_OK(conn2.StartTransaction(IsolationLevel::SNAPSHOT_ISOLATION));

  TestThreadHolder thread_holder;
  Status update_status;
  thread_holder.AddThreadFunctor([&conn2, &update_status] {
    update_status = conn2.Execute("UPDATE toto SET id = 3");
  });

  // Span multiple refresh_waiter_timeout_ms intervals so the buggy retry path fires several
  // times.
  SleepFor(1s);

  // Release session 1 so session 2 unblocks.
  ASSERT_OK(conn1.Execute("COMMIT"));
  thread_holder.JoinAll();
  ASSERT_OK(update_status);

  const auto ash_query =  "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE wait_event = 'ConflictResolution_WaitOnConflictingTxns'";

  // Confirm the conflict-wait path was actually exercised.
  const auto total_conflict_samples = ASSERT_RESULT(conn_->FetchRow<int64_t>(ash_query));

  ASSERT_GT(total_conflict_samples, 0)
      << "ASH did not record any ConflictResolution_WaitOnConflictingTxns samples; the "
      << "conflict-wait path was not exercised.";

  // No sample for this wait event should have query_id=0; every one should carry the UPDATE's
  // query_id.
  const auto zero_query_id_samples = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "$0 AND query_id = 0", ash_query)));

  ASSERT_EQ(zero_query_id_samples, 0)
      << "Found " << zero_query_id_samples << "ConflictResolution_WaitOnConflictingTxns "
      << "samples with query_id=0. Wait-queue refresh retries are dropping the user's wait "
      << "state when AsyncRpc::SendRpc runs on the reactor thread.";
}

// Verifies that a YSQL vector index (pgvector / ybhnsw) search shows up in ASH as the
// VectorIndex_Search wait event, attributed to the originating query. The search runs under a
// tserver Read RPC, so the sample carries the query's query_id and is not filtered by the sampler.
TEST_F_EX(PgAshTest, VectorIndexSearch, PgAshVectorIndexTest) {
  constexpr int kNumRows = 1000;

  ASSERT_OK(conn_->Execute("CREATE EXTENSION IF NOT EXISTS vector"));
  ASSERT_OK(conn_->Execute("CREATE TABLE vectors (id int PRIMARY KEY, embedding vector(3))"));
  ASSERT_OK(conn_->ExecuteFormat(
      "INSERT INTO vectors SELECT i, format('[%s,%s,%s]', i, i + 1, i + 2)::vector "
      "FROM generate_series(1, $0) i", kNumRows));
  ASSERT_OK(conn_->Execute(
      "CREATE INDEX ON vectors USING ybhnsw (embedding vector_l2_ops)"));

  const std::string search_query =
      "SELECT id FROM vectors ORDER BY embedding <-> '[1, 2, 3]' LIMIT 5";

  // Drive searches continuously so the sampler observes the (deliberately slowed) search.
  thread_holder_.AddThreadFunctor(
      [this, &stop = thread_holder_.stop_flag(), search_query] {
    auto conn = ASSERT_RESULT(Connect());
    while (!stop) {
      ASSERT_RESULT(conn.FetchRows<int32_t>(search_query));
    }
  });

  // Let ASH take several samples.
  SleepFor(kSamplingIntervalMs * 40ms * kTimeMultiplier);
  thread_holder_.Stop();

  const auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(
      "SELECT queryid FROM pg_stat_statements "
      "WHERE query LIKE 'SELECT id FROM vectors ORDER BY%'"));

  const auto count = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT COUNT(*) FROM yb_active_session_history "
      "WHERE wait_event = 'VectorIndex_Search' AND query_id = $0", query_id)));
  ASSERT_GT(count, 0)
      << "ASH recorded no VectorIndex_Search samples carrying the search query_id; the wait "
      << "event was either not entered or not attributed to the originating query.";
}

// The wait event aux of a read is the OID of the relation which is read, and the aux of a flush
// of buffered writes is the OID of the relation they belong to when they all belong to one.
TEST_F_EX(PgAshTest, ReadsReportRelationOid, PgAshRelationOidTest) {
  static constexpr auto kCatalogRelName = "pg_statistic_ext_data";
  static constexpr auto kTableName = "ash_relation_oid_test";
  static constexpr auto kRowsPerInsert = 100;

  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName));
  ASSERT_OK(conn_->ExecuteFormat("INSERT INTO $0 VALUES (0, 0)", kTableName));

  // Read both relations continuously so the sampler observes the (deliberately slowed) reads.
  thread_holder_.AddThreadFunctor([this, &stop = thread_holder_.stop_flag()] {
    auto conn = ASSERT_RESULT(Connect());
    while (!stop) {
      ASSERT_RESULT(conn.FetchRow<int64_t>(Format("SELECT COUNT(*) FROM $0", kCatalogRelName)));
      ASSERT_RESULT(conn.FetchRow<int64_t>(Format("SELECT COUNT(*) FROM $0", kTableName)));
    }
  });

  // A multi row insert buffers its writes and flushes them in one request. The table has no
  // secondary index, so the flushed operations all belong to it and the flush reports its OID.
  thread_holder_.AddThreadFunctor([this, &stop = thread_holder_.stop_flag()] {
    auto conn = ASSERT_RESULT(Connect());
    for (int i = 0; !stop; ++i) {
      ASSERT_OK(conn.ExecuteFormat(
          "INSERT INTO $0 SELECT i, i FROM generate_series($1, $2) i",
          kTableName, i * kRowsPerInsert + 1, (i + 1) * kRowsPerInsert));
    }
  });

  const auto ash_query = Format(
      "SELECT COUNT(*) FILTER (WHERE wait_event = 'CatalogRead' "
      "  AND wait_event_aux = '$0'::regclass::oid::text) > 0 "
      "AND COUNT(*) FILTER (WHERE wait_event = 'TableRead' "
      "  AND wait_event_aux = '$1'::regclass::oid::text) > 0 "
      "AND COUNT(*) FILTER (WHERE wait_event = 'StorageFlush' "
      "  AND wait_event_aux = '$1'::regclass::oid::text) > 0 "
      "FROM yb_active_session_history",
      kCatalogRelName, kTableName);
  const auto status = WaitFor([this, &ash_query]() -> Result<bool> {
    return conn_->FetchRow<bool>(ash_query);
  }, 60s * kTimeMultiplier,
     "wait for CatalogRead, TableRead and StorageFlush samples with their relation OID");
  thread_holder_.Stop();
  ASSERT_OK(status);
}

// With write pipelining the write is acked before Raft replication. Check that the tracking
// WaitForAsyncWrite RPC and the deferred commit both attribute their waits to the issuing
// statement instead of landing at query_id 0.
TEST_F_EX(PgAshTest, WritePipeliningWaitAttributedToStatement, PgAshWritePipeliningTest) {
  static constexpr auto kTableName = "pipelined_tbl";
  ASSERT_OK(conn_->ExecuteFormat("CREATE TABLE $0 (k INT PRIMARY KEY, v INT)", kTableName));

  thread_holder_.AddThreadFunctor([this, &stop = thread_holder_.stop_flag()] {
    auto conn = ASSERT_RESULT(Connect());
    for (int i = 0; !stop; i += 2) {
      ASSERT_OK(conn.StartTransaction(IsolationLevel::SNAPSHOT_ISOLATION));
      ASSERT_OK(conn.ExecuteFormat(
          "INSERT INTO $0 VALUES ($1, 0), ($2, 0)", kTableName, i, i + 1));
      ASSERT_OK(conn.CommitTransaction());
    }
  });

  // Let ASH take several samples.
  SleepFor(kSamplingIntervalMs * 40ms * kTimeMultiplier);
  thread_holder_.Stop();

  const auto query_id = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT queryid FROM pg_stat_statements WHERE query LIKE 'INSERT INTO $0%'", kTableName)));

  // yb_active_session_history is node-local, so aggregate across all tservers.
  int64_t attributed = 0;
  int64_t drained = 0;
  for (auto* ts : cluster_->tserver_daemons()) {
    auto conn = ASSERT_RESULT(ConnectToTs(*ts));
    attributed += ASSERT_RESULT(conn.FetchRow<int64_t>(Format(
        "SELECT COUNT(*) FROM yb_active_session_history "
        "WHERE wait_event = 'Raft_WaitingForPipelinedReplication' AND query_id = $0", query_id)));
    // Also make sure we aren't seeing any unattributed Raft_WaitingForReplication events.
    const auto unattributed = ASSERT_RESULT((conn.FetchRows<std::string, int64_t>(
        "SELECT wait_event, COUNT(*) FROM yb_active_session_history "
        "WHERE query_id = 0 AND wait_event IN "
        "('Raft_WaitingForPipelinedReplication', 'YBClient_WaitingForPipelinedWrites', "
        "'Raft_WaitingForReplication') "
        "GROUP BY 1 ORDER BY 2 DESC")));
    for (const auto& [event, count] : unattributed) {
      ADD_FAILURE() << count << " " << event << " samples with query_id=0 on tserver "
                    << ts->uuid() << "; pipelining is dropping ASH metadata.";
    }
    drained += ASSERT_RESULT(conn.FetchRow<int64_t>(
        "SELECT COUNT(*) FROM yb_active_session_history "
        "WHERE wait_event = 'YBClient_WaitingForPipelinedWrites' AND query_id != 0"));
  }
  ASSERT_GT(attributed, 0) << "No Raft_WaitingForPipelinedReplication samples carrying the "
                           << "INSERT's query_id; not entered, or not attributed.";
  ASSERT_GT(drained, 0) << "No attributed YBClient_WaitingForPipelinedWrites samples; the commit "
                        << "was not deferred behind the async writes, or the drain is not "
                        << "instrumented.";
}

// A fetch that times out costs the cycle its TServer samples only: the PG samples are still
// stored, the cycle takes about the fetch timeout, and no lock the view needs is held across the
// fetch. Also the positive control for the fetch-failure warning that
// SlowReactorWalkBoundedByDeadline asserts is absent.
TEST_F(PgAshTest, SlowTServerFetchKeepsPgSamples) {
  const std::chrono::milliseconds kFetchTimeout = 1000ms * kTimeMultiplier;
  const std::chrono::milliseconds kHandlerDelay = 3 * kFetchTimeout;
  const std::chrono::milliseconds kSlack = 500ms * kTimeMultiplier;
  const auto sleeper_pid = ASSERT_RESULT(StartSleepingSession());
  auto cleanup = ScopeExit([this, sleeper_pid] {
    WARN_NOT_OK(cluster_->SetFlagOnTServers("TEST_ash_active_session_history_delay_ms", "0"),
                "reset handler delay");
    WARN_NOT_OK(CancelBackend(sleeper_pid), "cancel sleeper");
    thread_holder_.Stop();
  });

  // A few healthy cycles first, so that the window below starts after startup.
  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(sleeper_pid, start_ms, 3, 30s * kTimeMultiplier));

  // The fetch-failure warning logs the first failure, then at most once a minute, so the listener
  // is attached before the fault starts.
  LogLineCounter log_lines(pg_ts, {kFetchFailedLogPrefix, kCycleOverrunLogPrefix});
  ASSERT_OK(cluster_->SetFlagOnTServers(
      "ysql_yb_ash_tserver_fetch_timeout_ms", AsString(ToMilliseconds(kFetchTimeout))));
  ASSERT_OK(cluster_->SetFlagOnTServers(
      "TEST_ash_active_session_history_delay_ms", AsString(ToMilliseconds(kHandlerDelay))));

  ASSERT_OK(WaitFor([&log_lines] { return log_lines.Count(0) > 0; },
                    10 * kHandlerDelay, "fetch-failure warning"));
  const auto fault_ms = ASSERT_RESULT(NowMs());

  // While the collector waits for the fetch, the view reads the buffer without waiting.
  for (int i = 0; i != 10; ++i) {
    ASSERT_OK(WaitFor([this]() -> Result<bool> {
      return VERIFY_RESULT(CollectorWaitEvent()) == "YbAshTServerFetch";
    }, 10 * kHandlerDelay, "collector in YbAshTServerFetch"));
    const auto read_start = MonoTime::Now();
    ASSERT_OK(ResultToStatus(
        conn_->FetchRow<PGUint64>("SELECT COUNT(*) FROM yb_active_session_history")));
    const auto read_time = MonoTime::Now() - read_start;
    LOG(INFO) << "View read during the fetch took " << read_time;
    ASSERT_LT(read_time, MonoDelta(kFetchTimeout / 5));
  }

  ASSERT_OK(WaitForPidCycles(sleeper_pid, fault_ms, 5, 10 * kHandlerDelay));
  const auto cycles = ASSERT_RESULT(FetchAshCycles(sleeper_pid, fault_ms));
  LOG(INFO) << "Cycles with failing fetches: " << AshCyclesToString(cycles);
  for (const auto& cycle : cycles) {
    ASSERT_EQ(cycle.tserver_rows, 0) << AshCyclesToString(cycles);
  }
  const auto gaps = PidCycleGapsMs(cycles);
  ASSERT_GE(gaps.size(), 4U) << AshCyclesToString(cycles);
  for (auto gap : gaps) {
    ASSERT_GE(gap, ToMilliseconds(kFetchTimeout)) << AshCyclesToString(cycles);
    ASSERT_LT(gap, ToMilliseconds(kFetchTimeout + kSamplingIntervalMs * 1ms + kSlack))
        << AshCyclesToString(cycles);
  }

  log_lines.Stop();
  LOG(INFO) << "Fetch-failure warnings: " << log_lines.Count(0)
            << ", cycle overrun warnings: " << log_lines.Count(1);
}

// When every reactor is late, the TServer handler returns what it has before the collector's fetch
// times out. The walk waits until the client deadline minus its margin, min(500ms, 10%) = 100ms of
// a 1s fetch timeout, so this drives the margin path of AshCollectionDeadline to expiry.
TEST_F_EX(PgAshTest, SlowReactorWalkBoundedByDeadline, PgAshSlowReactorWalkTest) {
  const std::chrono::milliseconds kSlack = 500ms * kTimeMultiplier;
  const auto sleeper_pid = ASSERT_RESULT(StartSleepingSession());
  auto cleanup = ScopeExit([this, sleeper_pid] {
    WARN_NOT_OK(cluster_->SetFlagOnTServers("TEST_ash_reactor_walk_delay_ms", "0"),
                "reset walk delay");
    WARN_NOT_OK(CancelBackend(sleeper_pid), "cancel sleeper");
    thread_holder_.Stop();
  });
  ASSERT_OK(StartWriteWorkload("t", 2));

  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(sleeper_pid, start_ms, 3, 30s * kTimeMultiplier));

  // Both lines are rate-limited and log the first occurrence, so the listener is attached before
  // the walk delay starts. It is removed before the cluster shuts down, when the closed CQL
  // messenger's walk also logs an incomplete-reactors line.
  LogLineCounter log_lines(pg_ts, {kIncompleteTServerReactorsLogPrefix, kFetchFailedLogPrefix});
  ASSERT_OK(cluster_->SetFlagOnTServers(
      "TEST_ash_reactor_walk_delay_ms", AsString(ToMilliseconds(kWalkDelay))));
  const auto fault_ms = ASSERT_RESULT(NowMs());

  const auto kCycle = kFetchTimeout + kSamplingIntervalMs * 1ms;
  SleepFor(10 * kCycle);
  log_lines.Stop();

  const auto cycles = ASSERT_RESULT(FetchAshCycles(sleeper_pid, fault_ms));
  LOG(INFO) << "Cycles with slow reactor walks: " << AshCyclesToString(cycles);
  int64_t tserver_rows = 0;
  for (const auto& cycle : cycles) {
    tserver_rows += cycle.tserver_rows;
  }
  // Only tracker entries can be sampled while every reactor is late, so this is not a gate.
  LOG(INFO) << "TServer rows: " << tserver_rows;

  // A handler that waited for the late reactors would make every fetch time out.
  ASSERT_EQ(log_lines.Count(1), 0) << "a fetch failed";
  ASSERT_GT(log_lines.Count(0), 0) << "the reactor walks were not late";
  const auto gaps = PidCycleGapsMs(cycles);
  ASSERT_GE(gaps.size(), 5U) << AshCyclesToString(cycles);
  for (auto gap : gaps) {
    ASSERT_LT(gap, ToMilliseconds(kCycle + kSlack)) << AshCyclesToString(cycles);
  }
}

// A runtime change of ysql_yb_ash_tserver_fetch_timeout_ms reaches the collector's fetch: with a
// handler that takes 3s, the default 5s timeout lets fetches succeed and cycles take about 3s; at
// 1s the fetches time out, so new cycles have no TServer rows and take about 1s.
TEST_F_EX(PgAshTest, FetchTimeoutRuntimeChange, PgAshSlowFetchHandlerTest) {
  constexpr auto kNewFetchTimeout = 1000ms;
  const std::chrono::milliseconds kSlack = 500ms * kTimeMultiplier;
  const auto sleeper_pid = ASSERT_RESULT(StartSleepingSession());
  auto cleanup = ScopeExit([this, sleeper_pid] {
    WARN_NOT_OK(cluster_->SetFlagOnTServers("TEST_ash_active_session_history_delay_ms", "0"),
                "reset handler delay");
    WARN_NOT_OK(CancelBackend(sleeper_pid), "cancel sleeper");
    thread_holder_.Stop();
  });
  ASSERT_OK(StartWriteWorkload("t", 2));

  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(
      sleeper_pid, start_ms, 4, 10 * kDefaultFetchTimeout * kTimeMultiplier));
  auto cycles = ASSERT_RESULT(FetchAshCycles(sleeper_pid, start_ms));
  LOG(INFO) << "Cycles with the default timeout: " << AshCyclesToString(cycles);
  int64_t tserver_rows = 0;
  for (const auto& cycle : cycles) {
    tserver_rows += cycle.tserver_rows;
  }
  ASSERT_GT(tserver_rows, 0) << AshCyclesToString(cycles);
  auto gaps = PidCycleGapsMs(cycles);
  ASSERT_GE(gaps.size(), 3U);
  for (auto gap : gaps) {
    ASSERT_GE(gap, ToMilliseconds(kHandlerDelay)) << AshCyclesToString(cycles);
    ASSERT_LT(gap, ToMilliseconds(kDefaultFetchTimeout)) << AshCyclesToString(cycles);
  }

  const auto change_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(cluster_->SetFlagOnTServers(
      "ysql_yb_ash_tserver_fetch_timeout_ms", AsString(ToMilliseconds(kNewFetchTimeout))));

  // The last four cycles have no TServer rows and are about 1s apart.
  const auto max_gap_ms = ToMilliseconds(kNewFetchTimeout + kSamplingIntervalMs * 1ms + kSlack);
  const auto status = WaitFor([&]() -> Result<bool> {
    cycles = VERIFY_RESULT(FetchAshCycles(sleeper_pid, change_ms));
    std::vector<AshCycle> pid_cycles;
    for (const auto& cycle : cycles) {
      if (cycle.pid_rows > 0) {
        pid_cycles.push_back(cycle);
      }
    }
    if (pid_cycles.size() < 4) {
      return false;
    }
    for (auto i = pid_cycles.size() - 4; i != pid_cycles.size(); ++i) {
      if (pid_cycles[i].tserver_rows != 0) {
        return false;
      }
      if (i + 1 != pid_cycles.size()) {
        const auto gap = pid_cycles[i + 1].sample_time_ms - pid_cycles[i].sample_time_ms;
        if (gap < ToMilliseconds(kNewFetchTimeout) || gap >= max_gap_ms) {
          return false;
        }
      }
    }
    return true;
  }, 10 * kDefaultFetchTimeout * kTimeMultiplier, "cycles with the new timeout");
  LOG(INFO) << "Cycles after the change: " << AshCyclesToString(cycles);
  ASSERT_OK(status);

  auto conn = ASSERT_RESULT(Connect());
  ASSERT_EQ(ASSERT_RESULT(conn.FetchRow<std::string>("SHOW yb_ash_tserver_fetch_timeout_ms")),
            "1s");
}

// PG samples and pg_stat_activity report the backends' memory usage.
TEST_F(PgAshTest, PgSamplesHaveMemory) {
  const auto sleeper_pid = ASSERT_RESULT(StartSleepingSession());
  auto cleanup = ScopeExit([this, sleeper_pid] {
    WARN_NOT_OK(CancelBackend(sleeper_pid), "cancel sleeper");
    thread_holder_.Stop();
  });
  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(sleeper_pid, start_ms, 3, 30s * kTimeMultiplier));

  const auto [samples, min_pss] = ASSERT_RESULT((conn_->FetchRow<int64_t, int64_t>(Format(
      "SELECT COUNT(*), MIN(pss_mem_bytes) FROM yb_active_session_history "
      "WHERE pid = $0 AND wait_event_component = 'YSQL' "
      "AND sample_time > to_timestamp($1 / 1000.0)", sleeper_pid, start_ms))));
  LOG(INFO) << "PG samples of the sleeping session: " << samples << ", min pss " << min_pss;
  ASSERT_GE(samples, 3);
  ASSERT_GT(min_pss, 0);

  const auto activity_pss = ASSERT_RESULT(conn_->FetchRow<int64_t>(Format(
      "SELECT pss_mem_bytes FROM pg_stat_activity WHERE pid = $0", sleeper_pid)));
  LOG(INFO) << "pg_stat_activity pss_mem_bytes of the sleeping session: " << activity_pss;
  ASSERT_GT(activity_pss, 0);
}

TEST_F(PgAshTest, CollectorProgressUnderLoad) {
  TestCollectorProgressUnderLoad();
}

TEST_F(PgAshLanesTest, UniqueRpcRequestId) {
  ASSERT_OK(CheckLanesActive());
  TestUniqueRpcRequestId();
}

TEST_F(PgAshLanesTest, CollectorProgressUnderLoad) {
  ASSERT_OK(CheckLanesActive());
  TestCollectorProgressUnderLoad();
}

// A direct call of yb_active_session_history() returns one row per call. Under a LIMIT the backend
// stops calling it before the last row and stays open; the collector must still store its cycles.
TEST_F(PgAshTest, PartialFunctionReadDoesNotBlockCollector) {
  const auto sleeper_pid = ASSERT_RESULT(StartSleepingSession());
  auto cleanup = ScopeExit([this, sleeper_pid] {
    WARN_NOT_OK(CancelBackend(sleeper_pid), "cancel sleeper");
    thread_holder_.Stop();
  });
  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(sleeper_pid, start_ms, 3, 30s * kTimeMultiplier));

  auto reader = ASSERT_RESULT(Connect());
  ASSERT_OK(ResultToStatus(reader.Fetch("SELECT yb_active_session_history() LIMIT 1")));
  const auto read_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(sleeper_pid, read_ms, 5, 10s * kTimeMultiplier));
  // The reader's backend is still open here.
  ASSERT_OK(ResultToStatus(reader.FetchRow<int32_t>("SELECT 1")));
}

// A runtime change of ysql_yb_ash_sample_size resizes the collector's PG sample array, and the
// reservoir keeps sample_size of the sessions considered, weighted considered / sample_size.
TEST_F(PgAshTest, SampleSizeRuntimeChange) {
  constexpr int kSessions = 5;
  std::vector<int32_t> pids;
  auto cleanup = ScopeExit([this, &pids] {
    for (auto pid : pids) {
      WARN_NOT_OK(CancelBackend(pid), "cancel sleeper");
    }
    thread_holder_.Stop();
  });
  std::string pid_list;
  for (int i = 0; i != kSessions; ++i) {
    pids.push_back(ASSERT_RESULT(StartSleepingSession()));
    pid_list += (i ? "," : "") + AsString(pids.back());
  }
  const auto timeout = 30s * kTimeMultiplier;

  // Per cycle after since_ms: rows of the sleeping sessions, all YSQL rows, and the YSQL rows'
  // minimum and maximum weight.
  auto fetch_cycles = [this, &pid_list](int64_t since_ms) {
    return conn_->FetchRows<int64_t, int64_t, int64_t, double, double>(Format(
        "SELECT (extract(epoch FROM sample_time) * 1000)::bigint AS t, "
        "COUNT(*) FILTER (WHERE pid IN ($0)), COUNT(*), "
        "MIN(sample_weight)::float8, MAX(sample_weight)::float8 "
        "FROM yb_active_session_history "
        "WHERE wait_event_component = 'YSQL' AND sample_time > to_timestamp($1 / 1000.0) "
        "GROUP BY t ORDER BY t", pid_list, since_ms));
  };

  auto set_sample_size = [this](int sample_size) -> Result<int64_t> {
    RETURN_NOT_OK(cluster_->SetFlagOnTServers("ysql_yb_ash_sample_size", AsString(sample_size)));
    return NowMs();
  };

  // With only the sleeping sessions busy, the last three cycles each keep sample_size of them (all
  // five at 500), weighted 5 / sample_size (at least 1).
  auto wait_for_sample_size = [&](int sample_size, int64_t since_ms) -> Status {
    const int expected_rows = std::min(sample_size, kSessions);
    const double expected_weight = std::max(1.0, 1.0 * kSessions / sample_size);
    std::string last_cycles;
    auto status = WaitFor([&]() -> Result<bool> {
      const auto cycles = VERIFY_RESULT(fetch_cycles(since_ms));
      if (cycles.size() < 3) {
        return false;
      }
      last_cycles.clear();
      bool matches = true;
      for (auto i = cycles.size() - 3; i != cycles.size(); ++i) {
        const auto& [t, sleeper_rows, rows, min_weight, max_weight] = cycles[i];
        last_cycles += Format("{ $0: sleepers $1, rows $2, weight $3-$4 } ",
                              t, sleeper_rows, rows, min_weight, max_weight);
        matches = matches && sleeper_rows == expected_rows && rows == expected_rows &&
                  std::abs(min_weight - expected_weight) < 1e-3 &&
                  std::abs(max_weight - expected_weight) < 1e-3;
      }
      return matches;
    }, timeout, Format("cycles at sample size $0", sample_size));
    LOG(INFO) << "Sample size " << sample_size << ": " << last_cycles;
    return status;
  };

  const auto start_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitForPidCycles(pids[0], start_ms, 3, timeout));

  // At sample size 1 every session is kept in some cycle: later sessions replace the first one.
  auto since_ms = ASSERT_RESULT(set_sample_size(1));
  ASSERT_OK(wait_for_sample_size(1, since_ms));
  const auto settled_ms = ASSERT_RESULT(NowMs());
  ASSERT_OK(WaitFor([&]() -> Result<bool> {
    return VERIFY_RESULT(conn_->FetchRow<int64_t>(Format(
        "SELECT COUNT(DISTINCT pid) FROM yb_active_session_history "
        "WHERE pid IN ($0) AND wait_event_component = 'YSQL' "
        "AND sample_time > to_timestamp($1 / 1000.0)", pid_list, settled_ms))) ==
        kSessions;
  }, timeout, "every session sampled at sample size 1"));

  for (int sample_size : {2, 4, 500}) {
    since_ms = ASSERT_RESULT(set_sample_size(sample_size));
    ASSERT_OK(wait_for_sample_size(sample_size, since_ms));
  }
}

// The view copies the buffer in batches, each under the buffer lock. With small, slow batches the
// collector overwrites samples the read has not reached yet; those are skipped, so the rows still
// come back oldest first.
TEST_F_EX(PgAshTest, BatchedReadSkipsOverwrittenSamples, PgAshSmallBufferTest) {
  constexpr int kSessions = 5;
  std::vector<int32_t> pids;
  auto cleanup = ScopeExit([this, &pids] {
    for (auto pid : pids) {
      WARN_NOT_OK(CancelBackend(pid), "cancel sleeper");
    }
    thread_holder_.Stop();
  });
  for (int i = 0; i != kSessions; ++i) {
    pids.push_back(ASSERT_RESULT(StartSleepingSession()));
  }
  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    return VERIFY_RESULT(conn_->FetchRow<int64_t>(
        "SELECT COUNT(*) FROM yb_active_session_history")) ==
        static_cast<int64_t>(kBufferSamples);
  }, 30s * kTimeMultiplier, "circular buffer full"));

  // Two samples per batch, one sampling interval or more apart: slower than the collector stores
  // at least five samples per cycle.
  auto reader = ASSERT_RESULT(Connect());
  ASSERT_OK(reader.Execute("SET yb_test_ash_read_batch_size = 2"));
  ASSERT_OK(reader.ExecuteFormat(
      "SET yb_test_ash_read_batch_delay_ms = $0", kSamplingIntervalMs * kTimeMultiplier));
  for (int read = 0; read != 3; ++read) {
    const auto sample_times = ASSERT_RESULT(reader.FetchRows<int64_t>(
        "SELECT (extract(epoch FROM sample_time) * 1000000)::bigint "
        "FROM yb_active_session_history"));
    LOG(INFO) << "Read " << read << ": " << sample_times.size() << " of " << kBufferSamples
              << " samples";
    ASSERT_FALSE(sample_times.empty());
    for (size_t i = 1; i < sample_times.size(); ++i) {
      ASSERT_LE(sample_times[i - 1], sample_times[i])
          << "row " << i << ": " << AsString(sample_times);
    }
    // The collector overwrote samples during the read, and they were skipped.
    ASSERT_LT(sample_times.size(), kBufferSamples);
  }
}

} // namespace yb::pgwrapper
