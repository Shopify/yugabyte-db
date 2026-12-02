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

// Tests of ClusterLoadBalancer::RunClusterBalancer on a real master. The tservers are simulated:
// the test sends their TSHeartbeat RPCs and reads the balancer's decisions from its tasks.

#include <algorithm>
#include <atomic>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include <gtest/gtest.h>

#include "yb/common/common_net.h"
#include "yb/common/entity_ids.h"
#include "yb/common/schema.h"
#include "yb/common/schema_pbutil.h"
#include "yb/common/wire_protocol.h"

#include "yb/consensus/metadata.pb.h"

#include "yb/gutil/casts.h"

#include "yb/master/async_rpc_tasks.h"
#include "yb/master/catalog_entity_info.h"
#include "yb/master/catalog_manager.h"
#include "yb/master/cluster_balance.h"
#include "yb/master/master-test_base.h"
#include "yb/master/master.h"
#include "yb/master/master_cluster_client.h"
#include "yb/master/master_ddl.proxy.h"
#include "yb/master/master_heartbeat.proxy.h"
#include "yb/master/mini_master.h"
#include "yb/master/ts_descriptor.h"
#include "yb/master/ts_manager.h"

#include "yb/server/monitored_task.h"

#include "yb/tablet/tablet_types.pb.h"

#include "yb/tserver/tserver_types.pb.h"

#include "yb/util/backoff_waiter.h"
#include "yb/util/enums.h"
#include "yb/util/format.h"
#include "yb/util/logging.h"
#include "yb/util/monotime.h"
#include "yb/util/result.h"
#include "yb/util/status_format.h"
#include "yb/util/sync_point.h"
#include "yb/util/test_macros.h"
#include "yb/util/threadpool.h"

DECLARE_bool(allow_leader_balancing_dead_node);
DECLARE_bool(cluster_balancer_stepdown_to_preferred_leader_on_remove);
DECLARE_bool(enable_global_load_balancing);
DECLARE_bool(enable_load_balancing);
DECLARE_bool(enable_tiered_storage);
DECLARE_bool(load_balancer_drive_aware);
DECLARE_bool(load_balancer_ignore_cloud_info_similarity);
DECLARE_bool(TEST_load_balancer_handle_under_replicated_tablets_only);
DECLARE_bool(TEST_tablegroup_master_only);
DECLARE_bool(transaction_tables_use_preferred_zones);
DECLARE_int32(leader_balance_threshold);
DECLARE_int32(load_balancer_initial_delay_secs);
DECLARE_int32(load_balancer_max_concurrent_adds);
DECLARE_int32(load_balancer_max_concurrent_moves);
DECLARE_int32(load_balancer_max_concurrent_moves_per_table);
DECLARE_int32(load_balancer_max_concurrent_removals);
DECLARE_int32(load_balancer_max_concurrent_tablet_remote_bootstraps);
DECLARE_int32(load_balancer_max_concurrent_tier_migrations);
DECLARE_int32(load_balancer_max_concurrent_tier_migrations_per_tserver);
DECLARE_int32(load_balancer_max_concurrent_tablet_remote_bootstraps_per_table);
DECLARE_int32(load_balancer_max_inbound_remote_bootstraps_per_tserver);
DECLARE_int32(load_balancer_max_over_replicated_tablets);
DECLARE_int32(load_balancer_min_inbound_remote_bootstraps_per_tserver);
DECLARE_int32(load_balancer_num_idle_runs);
DECLARE_int32(min_leader_stepdown_retry_interval_ms);
DECLARE_uint32(xcluster_guarded_lease_duration_ms);
DECLARE_int32(TEST_load_balancer_wait_after_count_pending_tasks_ms);
DECLARE_int32(TEST_load_balancer_wait_ms);
DECLARE_int32(tserver_unresponsive_timeout_ms);
DECLARE_int64(remote_bootstrap_rate_limit_bytes_per_sec);
DECLARE_string(TEST_load_balancer_skip_table_id);
DECLARE_uint32(load_balancer_min_free_disk_space_pct);

namespace yb::master {

namespace {

YB_DEFINE_ENUM(DecisionKind, (kAdd)(kRemove)(kStepDown)(kAlterTier));

// One task started by the balancer. kAdd has no from_ts, kRemove has no to_ts.
// For kAlterTier, to_ts is the tserver of the replica and from_ts holds the target tier.
struct Decision {
  DecisionKind kind;
  TabletId tablet_id;
  TabletServerId from_ts;
  TabletServerId to_ts;

  auto operator<=>(const Decision&) const = default;

  std::string ToString() const {
    return Format("$0 $1: [$2] -> [$3]", kind, tablet_id, from_ts, to_ts);
  }
};

struct SimReplica {
  tablet::RaftGroupStatePB state = tablet::RUNNING;
  consensus::PeerMemberType member_type = consensus::VOTER;
  std::string fs_data_dir = "/data0";
  bool should_disable_lb_move = false;
  std::string current_tier;
  std::string target_tier;
  std::optional<tserver::TierMigrationStatusPB::State> tier_state;
  // Sent as the size of the replica when it is not 0.
  uint64_t size = 0;
};

struct SimTablet {
  // The master ignores a report with a lower term or op index than the one it has.
  int64_t term = 5;
  int64_t op_index = 10;
  TabletServerId leader;
  std::map<TabletServerId, SimReplica> replicas;
};

struct SimTServer {
  TabletServerId uuid;
  HostPortPB addr;
  CloudInfoPB cloud_info;
  std::string placement_uuid;
  int32_t report_seqno = 0;
  int64_t instance_seqno = 1;
  bool registered = false;
  bool sends_heartbeats = true;
  std::vector<std::string> storage_tiers;
  bool faulty_drive = false;
  // Sent as the metrics of one data drive when disk_total is not 0.
  uint64_t disk_used = 0;
  uint64_t disk_total = 0;
};

} // namespace

class ClusterBalancerRunTest : public MasterTestBase {
 protected:
  void SetUp() override {
    // The background task of the master must not run the balancer, the test does.
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_initial_delay_secs) = 1000000;
    MasterTestBase::SetUp();
    auto config = ASSERT_RESULT(mini_master_->catalog_manager().GetClusterConfig());
    universe_uuid_ = config.universe_uuid();
    initial_cluster_config_ = config;
  }

  CatalogManager& catalog_manager() { return mini_master_->catalog_manager_impl(); }

  // Registers a tserver that hosts no tablets. A tserver that an earlier block of the case added
  // registers again when its zone, placement uuid or storage tiers change.
  Status AddTServer(
      const TabletServerId& uuid, const std::string& zone, const std::string& placement_uuid = "",
      const std::vector<std::string>& storage_tiers = {}) {
    auto [it, is_new] = tservers_.try_emplace(uuid);
    auto& ts = it->second;
    if (is_new) {
      ts.uuid = uuid;
      ts.addr = MakeHostPortPB("127.0.0.1", 20000 + narrow_cast<uint32_t>(tservers_.size()));
    } else if (ts.cloud_info.placement_zone() != zone || ts.placement_uuid != placement_uuid ||
               ts.storage_tiers != storage_tiers) {
      ts.registered = false;
      ++ts.instance_seqno;
    }
    ts.cloud_info.set_placement_cloud("c");
    ts.cloud_info.set_placement_region("r");
    ts.cloud_info.set_placement_zone(zone);
    ts.placement_uuid = placement_uuid;
    ts.storage_tiers = storage_tiers;
    return SendHeartbeat(&ts);
  }

  // Registers a new tserver on the address of old_uuid. The master marks the old one as replaced.
  Status ReplaceTServer(const TabletServerId& old_uuid, const TabletServerId& new_uuid) {
    auto& old_ts = tservers_.at(old_uuid);
    old_ts.sends_heartbeats = false;
    auto new_ts = old_ts;
    new_ts.uuid = new_uuid;
    new_ts.report_seqno = 0;
    new_ts.instance_seqno = old_ts.instance_seqno + 1;
    new_ts.registered = false;
    new_ts.sends_heartbeats = true;
    auto& ts = tservers_[new_uuid];
    ts = new_ts;
    return SendHeartbeat(&ts);
  }

  // Sends one heartbeat with the state of all replicas the tserver has in the model. The first
  // heartbeat of a tserver carries the registration and a full report.
  Status SendHeartbeat(SimTServer* ts) {
    TSHeartbeatRequestPB req;
    TSHeartbeatResponsePB resp;
    req.set_universe_uuid(universe_uuid_);
    auto& instance = *req.mutable_common()->mutable_ts_instance();
    instance.set_permanent_uuid(ts->uuid);
    instance.set_instance_seqno(ts->instance_seqno);
    if (!ts->registered) {
      auto& registration = *req.mutable_registration();
      *registration.mutable_common()->add_private_rpc_addresses() = ts->addr;
      *registration.mutable_common()->add_http_addresses() =
          MakeHostPortPB("127.0.0.1", ts->addr.port() + 10000);
      *registration.mutable_common()->mutable_cloud_info() = ts->cloud_info;
      if (!ts->placement_uuid.empty()) {
        registration.mutable_common()->set_placement_uuid(ts->placement_uuid);
      }
      for (const auto& tier : ts->storage_tiers) {
        registration.mutable_common()->add_storage_tiers(tier);
      }
      *registration.mutable_resources() = ResourcesPB();
    }
    if (ts->faulty_drive) {
      req.set_faulty_drive(true);
    }
    if (ts->disk_total != 0) {
      auto& path_metrics = *req.mutable_metrics()->add_path_metrics();
      path_metrics.set_path_id("/data0");
      path_metrics.set_used_space(ts->disk_used);
      path_metrics.set_total_space(ts->disk_total);
    }

    auto& report = *req.mutable_tablet_report();
    report.set_is_incremental(ts->registered);
    report.set_sequence_number(ts->report_seqno++);
    report.set_remaining_tablet_count(0);
    int num_leaders = 0;
    for (const auto& [tablet_id, tablet] : tablets_) {
      auto replica_it = tablet.replicas.find(ts->uuid);
      if (replica_it == tablet.replicas.end()) {
        continue;
      }
      const auto& replica = replica_it->second;
      auto& reported = *report.add_updated_tablets();
      reported.set_tablet_id(tablet_id);
      reported.set_state(replica.state);
      reported.set_tablet_data_state(tablet::TABLET_DATA_READY);
      reported.set_fs_data_dir(replica.fs_data_dir);
      if (replica.should_disable_lb_move) {
        reported.set_should_disable_lb_move(true);
      }
      if (!replica.current_tier.empty()) {
        reported.set_current_storage_tier(replica.current_tier);
      }
      if (!replica.target_tier.empty()) {
        reported.set_target_storage_tier(replica.target_tier);
      }
      if (replica.tier_state) {
        reported.set_tier_migration_state(*replica.tier_state);
      }
      if (replica.size != 0) {
        auto& storage_metadata = *req.add_storage_metadata();
        storage_metadata.set_tablet_id(tablet_id);
        storage_metadata.set_total_size(replica.size);
      }
      if (replica.state == tablet::NOT_STARTED || replica.state == tablet::BOOTSTRAPPING) {
        // A replica that is not running yet has no consensus state to report.
        continue;
      }
      auto& cstate = *reported.mutable_committed_consensus_state();
      cstate.set_current_term(tablet.term);
      if (!tablet.leader.empty()) {
        cstate.set_leader_uuid(tablet.leader);
        num_leaders += tablet.leader == ts->uuid;
      }
      cstate.mutable_config()->set_committed_op_index(tablet.op_index);
      for (const auto& [peer_uuid, peer_replica] : tablet.replicas) {
        const auto& peer_ts = tservers_.at(peer_uuid);
        auto& peer = *cstate.mutable_config()->add_peers();
        peer.set_permanent_uuid(peer_uuid);
        peer.set_member_type(peer_replica.member_type);
        *peer.add_last_known_private_addr() = peer_ts.addr;
        *peer.mutable_cloud_info() = peer_ts.cloud_info;
      }
    }
    req.set_num_live_tablets(report.updated_tablets_size());
    req.set_leader_count(num_leaders);

    RETURN_NOT_OK(proxy_heartbeat_->TSHeartbeat(req, &resp, ResetAndGetController()));
    if (resp.has_error()) {
      return StatusFromPB(resp.error().status());
    }
    ts->registered = true;
    return Status::OK();
  }

  // Sends a heartbeat from every tserver that is up.
  Status Sync() {
    for (auto& [_, ts] : tservers_) {
      if (ts.sends_heartbeats) {
        RETURN_NOT_OK(SendHeartbeat(&ts));
      }
    }
    // No tserver answers the master's DeleteTablet RPCs, so finish these deletes here.
    for (const auto& ts_desc : mini_master_->master()->ts_manager()->GetAllDescriptors()) {
      for (const auto& tablet_id : ts_desc->TabletsPendingDeletion()) {
        ts_desc->ClearPendingTabletDelete(tablet_id);
      }
    }
    return Status::OK();
  }

  // Creates a table and returns its tablet ids in partition order. The tablets have no replicas
  // in the model yet; call Place for each of them, then Sync.
  Result<std::vector<TabletId>> CreateTestTable(
      const std::string& name, int num_tablets,
      const ReplicationInfoPB* replication_info = nullptr) {
    CreateTableRequestPB req;
    CreateTableResponsePB resp;
    // The table of an earlier block of the case can still have the name.
    req.set_name(Format("$0_$1", name, ++num_created_tables_));
    req.mutable_namespace_()->set_name(default_namespace_name);
    SchemaToPB(
        Schema({ColumnSchema("key", DataType::INT32, ColumnKind::HASH)}), req.mutable_schema());
    req.mutable_partition_schema()->set_hash_schema(PartitionSchemaPB::MULTI_COLUMN_HASH_SCHEMA);
    req.mutable_schema()->mutable_table_properties()->set_num_tablets(num_tablets);
    if (replication_info) {
      *req.mutable_replication_info() = *replication_info;
    }
    RETURN_NOT_OK(proxy_ddl_->CreateTable(req, &resp, ResetAndGetController()));
    if (resp.has_error()) {
      return StatusFromPB(resp.error().status());
    }
    auto table = catalog_manager().GetTableInfo(resp.table_id());
    SCHECK(table != nullptr, NotFound, Format("Table $0 not found", resp.table_id()));

    // The master accepts a report of a running replica only after it has assigned the tablet.
    RETURN_NOT_OK(WaitFor(
        [&]() -> Result<bool> {
          auto tablets = VERIFY_RESULT(table->GetTablets());
          if (tablets.size() != implicit_cast<size_t>(num_tablets)) {
            return false;
          }
          for (const auto& tablet : tablets) {
            if (tablet->LockForRead()->pb.state() != SysTabletsEntryPB::CREATING) {
              return false;
            }
          }
          return true;
        },
        MonoDelta::FromSeconds(60), "master assigns the tablets of " + name));

    tables_.push_back(table);
    std::vector<TabletId> tablet_ids;
    for (const auto& tablet : VERIFY_RESULT(table->GetTablets())) {
      tablet_ids.push_back(tablet->id());
      tablets_[tablet->id()];
    }
    return tablet_ids;
  }

  // Sets the replicas of a tablet: running voters on ts_uuids, with the given leader.
  void Place(
      const TabletId& tablet_id, const std::vector<TabletServerId>& ts_uuids,
      const TabletServerId& leader) {
    auto& tablet = tablets_.at(tablet_id);
    tablet.replicas.clear();
    for (const auto& ts_uuid : ts_uuids) {
      tablet.replicas[ts_uuid];
    }
    tablet.leader = leader;
    ++tablet.op_index;
    ++tablet.term;
  }

  // Runs the balancer once and returns the tasks it started in this run.
  std::vector<Decision> RunBalancer() {
    catalog_manager().cluster_balancer()->RunClusterBalancer(
        catalog_manager().GetLeaderEpochInternal());

    std::vector<Decision> decisions;
    for (const auto& table : tables_) {
      for (const auto& task : table->GetTasks()) {
        if (!task->started_by_lb() || !seen_tasks_.insert(task.get()).second) {
          continue;
        }
        const auto type = task->type();
        if (type == server::MonitoredTaskType::kTryStepDown) {
          auto* step_down = static_cast<AsyncTryStepDown*>(task.get());
          decisions.push_back({
              DecisionKind::kStepDown, step_down->tablet_id(), step_down->change_config_ts_uuid(),
              step_down->new_leader_uuid()});
        } else if (type == server::MonitoredTaskType::kAddServer) {
          auto* add = static_cast<CommonInfoForRaftTask*>(task.get());
          decisions.push_back(
              {DecisionKind::kAdd, add->tablet_id(), "", add->change_config_ts_uuid()});
        } else if (type == server::MonitoredTaskType::kRemoveServer) {
          auto* remove = static_cast<CommonInfoForRaftTask*>(task.get());
          decisions.push_back(
              {DecisionKind::kRemove, remove->tablet_id(), remove->change_config_ts_uuid(), ""});
        } else if (type == server::MonitoredTaskType::kAlterTabletTier) {
          auto* alter_tier = static_cast<AsyncAlterTabletTier*>(task.get());
          decisions.push_back({
              DecisionKind::kAlterTier, alter_tier->tablet_id(), alter_tier->target_tier(),
              alter_tier->ts_uuid()});
        }
      }
    }
    std::sort(decisions.begin(), decisions.end());
    LOG(INFO) << "Balancer decisions: " << AsString(decisions);
    return decisions;
  }

  // Makes the tservers do what the balancer decided, drops the balancer's tasks and reports the
  // new state to the master.
  Status ApplyDecisions(const std::vector<Decision>& decisions) {
    for (const auto& decision : decisions) {
      auto& tablet = tablets_.at(decision.tablet_id);
      switch (decision.kind) {
        case DecisionKind::kAdd:
          // A tserver outside the live cluster gets a read replica.
          if (tservers_.at(decision.to_ts).placement_uuid != live_placement_uuid_) {
            tablet.replicas[decision.to_ts].member_type = consensus::OBSERVER;
          } else {
            tablet.replicas[decision.to_ts];
          }
          ++tablet.op_index;
          break;
        case DecisionKind::kRemove:
          tablet.replicas.erase(decision.from_ts);
          ++tablet.op_index;
          if (tablet.leader == decision.from_ts) {
            tablet.leader = FirstVoter(tablet, decision.from_ts);
            ++tablet.term;
          }
          break;
        case DecisionKind::kAlterTier: {
          auto& replica = tablet.replicas.at(decision.to_ts);
          replica.target_tier = decision.from_ts;
          replica.tier_state = tserver::TierMigrationStatusPB::IN_PROGRESS;
          break;
        }
        case DecisionKind::kStepDown:
          SCHECK_EQ(tablet.leader, decision.from_ts, IllegalState, "Step down of a non-leader");
          tablet.leader = decision.to_ts;
          if (tablet.leader.empty()) {
            tablet.leader = FirstVoter(tablet, decision.from_ts);
          }
          ++tablet.term;
          break;
      }
    }
    DropTasks();
    return Sync();
  }

  // The first voter of the tablet that is not on `exclude`.
  static TabletServerId FirstVoter(const SimTablet& tablet, const TabletServerId& exclude) {
    for (const auto& [ts_uuid, replica] : tablet.replicas) {
      if (ts_uuid != exclude && replica.member_type == consensus::VOTER) {
        return ts_uuid;
      }
    }
    return "";
  }

  void DropTasks() {
    seen_tasks_.clear();
    for (const auto& table : tables_) {
      table->AbortTasks();
      table->WaitTasksCompletion();
    }
  }

  // Prepares the cluster for the next block of a case: no tables, no tasks, the first cluster
  // config. The tservers stay.
  void ResetCluster() {
    if (tservers_.empty()) {
      return;
    }
    DropTasks();
    for (const auto& table : tables_) {
      if (table->LockForRead()->started_deleting()) {
        continue;
      }
      DeleteTableRequestPB req;
      DeleteTableResponsePB resp;
      req.mutable_table()->set_table_id(table->id());
      ASSERT_OK(proxy_ddl_->DeleteTable(req, &resp, ResetAndGetController()));
      ASSERT_FALSE(resp.has_error()) << resp.ShortDebugString();
    }
    // No tserver answers the master's DeleteTablet RPCs.
    DropTasks();
    tables_.clear();
    tablets_.clear();
    live_placement_uuid_.clear();
    ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
      config->clear_server_blacklist();
      config->clear_leader_blacklist();
      if (initial_cluster_config_.has_replication_info()) {
        *config->mutable_replication_info() = initial_cluster_config_.replication_info();
      } else {
        config->clear_replication_info();
      }
    }));
    for (auto& [_, ts] : tservers_) {
      if (ts.faulty_drive) {
        // The master forgets a faulty drive only when the tserver registers again.
        ts.faulty_drive = false;
        ts.registered = false;
        ++ts.instance_seqno;
      }
    }
    google::SetVLOGLevel("cluster_balance", 0);
    google::SetVLOGLevel("cluster_balance_util", 0);
    ASSERT_OK(Sync());
    // A run without tables removes the tier migration records of the block before.
    catalog_manager().cluster_balancer()->RunClusterBalancer(
        catalog_manager().GetLeaderEpochInternal());
  }

  void ResetClusterAndRun(const std::function<void()>& block) {
    ASSERT_NO_FATALS(ResetCluster());
    block();
  }

  // Runs the balancer and applies its decisions until it decides nothing in kQuietRuns runs in a
  // row. Returns all decisions.
  Result<std::vector<Decision>> BalanceUntilQuiet() {
    constexpr int kQuietRuns = 3;
    constexpr int kMaxRuns = 200;
    std::vector<Decision> all_decisions;
    int quiet_runs = 0;
    for (int run = 0; run < kMaxRuns && quiet_runs < kQuietRuns; ++run) {
      auto decisions = RunBalancer();
      if (decisions.empty()) {
        ++quiet_runs;
        continue;
      }
      quiet_runs = 0;
      all_decisions.insert(all_decisions.end(), decisions.begin(), decisions.end());
      RETURN_NOT_OK(ApplyDecisions(decisions));
    }
    SCHECK_EQ(quiet_runs, kQuietRuns, IllegalState, "The balancer did not stop");
    return all_decisions;
  }

  std::map<TabletServerId, int> ReplicaCounts() const {
    std::map<TabletServerId, int> counts;
    for (const auto& [ts_uuid, _] : tservers_) {
      counts[ts_uuid] = 0;
    }
    for (const auto& [tablet_id, tablet] : tablets_) {
      for (const auto& [ts_uuid, _] : tablet.replicas) {
        ++counts[ts_uuid];
      }
    }
    return counts;
  }

  std::map<TabletServerId, int> LeaderCounts() const {
    std::map<TabletServerId, int> counts;
    for (const auto& [ts_uuid, _] : tservers_) {
      counts[ts_uuid] = 0;
    }
    for (const auto& [tablet_id, tablet] : tablets_) {
      if (!tablet.leader.empty()) {
        ++counts[tablet.leader];
      }
    }
    return counts;
  }

  static CloudInfoPB Zone(const std::string& zone) {
    CloudInfoPB cloud_info;
    cloud_info.set_placement_cloud("c");
    cloud_info.set_placement_region("r");
    cloud_info.set_placement_zone(zone);
    return cloud_info;
  }

  // Adds a placement block for a zone. max_replicas 0 means no maximum.
  static void AddBlock(
      PlacementInfoPB* placement, const std::string& zone, int min_replicas,
      int max_replicas = 0) {
    auto& block = *placement->add_placement_blocks();
    *block.mutable_cloud_info() = Zone(zone);
    block.set_min_num_replicas(min_replicas);
    if (max_replicas != 0) {
      block.set_max_num_replicas(max_replicas);
    }
  }

  // The zone of each replica of the tablet.
  std::multiset<std::string> ReplicaZones(const TabletId& tablet_id) const {
    std::multiset<std::string> zones;
    for (const auto& [ts_uuid, _] : tablets_.at(tablet_id).replicas) {
      zones.insert(tservers_.at(ts_uuid).cloud_info.placement_zone());
    }
    return zones;
  }

  static bool HasKind(const std::vector<Decision>& decisions, DecisionKind kind) {
    return std::any_of(decisions.begin(), decisions.end(), [kind](const Decision& decision) {
      return decision.kind == kind;
    });
  }

  // Changes the cluster config with the given function.
  Status ChangeClusterConfig(const std::function<void(SysClusterConfigEntryPB*)>& change) {
    auto config = VERIFY_RESULT(cluster_client_->GetMasterClusterConfig());
    change(&config);
    return cluster_client_->ChangeMasterClusterConfig(std::move(config));
  }

  // Three tservers ts1..ts3 in zones z1..z3 and one table whose tablets have a replica on each.
  // The leader of tablet i is leaders[i].
  Result<std::vector<TabletId>> SetUpThreeTServers(const std::vector<TabletServerId>& leaders) {
    RETURN_NOT_OK(AddTServer("ts1", "z1"));
    RETURN_NOT_OK(AddTServer("ts2", "z2"));
    RETURN_NOT_OK(AddTServer("ts3", "z3"));
    auto tablet_ids =
        VERIFY_RESULT(CreateTestTable("test_table", narrow_cast<int>(leaders.size())));
    for (size_t i = 0; i < leaders.size(); ++i) {
      Place(tablet_ids[i], {"ts1", "ts2", "ts3"}, leaders[i]);
    }
    RETURN_NOT_OK(Sync());
    return tablet_ids;
  }

  // Two tablets have their leader and a replica on ts1. ts1 is blacklisted, and z1 is the
  // preferred zone for leaders. In the end ts1 has no replicas.
  void CheckStepDownBeforeRemove() {
    ASSERT_OK(AddTServer("ts1", "z1"));
    ASSERT_OK(AddTServer("ts2", "z2"));
    ASSERT_OK(AddTServer("ts3", "z3"));
    ASSERT_OK(AddTServer("ts4", "z1"));
    auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
    Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
    Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts1");
    ASSERT_OK(Sync());
    ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
      *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
      auto& replication_info = *config->mutable_replication_info();
      *replication_info.add_multi_affinitized_leaders()->add_zones() = Zone("z1");
      *replication_info.add_multi_affinitized_leaders()->add_zones() = Zone("z3");
    }));
    auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
    ASSERT_TRUE(std::any_of(decisions.begin(), decisions.end(), [](const Decision& decision) {
      return decision.kind == DecisionKind::kStepDown && decision.from_ts == "ts1";
    })) << AsString(decisions);
    ASSERT_EQ(ReplicaCounts().at("ts1"), 0);
  }

  // The placement asks for the tier "hdd" and all replicas are on it. ts4 has no "hdd" drive
  // and gets no replica. ts5 has one and gets replicas.
  void CheckAddsRespectStorageTier(bool with_placement_blocks) {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
    ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
    ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
    ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
    auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 4));
    for (size_t i = 0; i < tablet_ids.size(); ++i) {
      Place(tablet_ids[i], {"ts1", "ts2", "ts3"}, Format("ts$0", i % 3 + 1));
      for (auto& [ts_uuid, replica] : tablets_.at(tablet_ids[i]).replicas) {
        replica.current_tier = "hdd";
        replica.target_tier = "hdd";
        replica.tier_state = tserver::TierMigrationStatusPB::DONE;
      }
    }
    ASSERT_OK(Sync());
    ASSERT_OK(ChangeClusterConfig([with_placement_blocks](SysClusterConfigEntryPB* config) {
      auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
      live_replicas.set_num_replicas(3);
      live_replicas.set_storage_tier("hdd");
      if (with_placement_blocks) {
        AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
        AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
        AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
      }
    }));

    ASSERT_OK(AddTServer("ts4", "z1", "", {"ssd"}));
    ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kAdd));
    DropTasks();

    ASSERT_OK(AddTServer("ts5", "z1", "", {"ssd", "hdd"}));
    auto decisions = RunBalancer();
    ASSERT_TRUE(HasKind(decisions, DecisionKind::kAdd));
    for (const auto& decision : decisions) {
      if (decision.kind == DecisionKind::kAdd) {
        ASSERT_EQ(decision.to_ts, "ts5") << decision.ToString();
      }
    }
    DropTasks();

    // ts6 registers no tiers at all (as an old tserver does). It can get replicas.
    ASSERT_OK(AddTServer("ts6", "z1"));
    ASSERT_OK(BalanceUntilQuiet());
    auto counts = ReplicaCounts();
    ASSERT_EQ(counts.at("ts4"), 0);
    ASSERT_GT(counts.at("ts6"), 0);
  }

  // One tablet with replicas on ts1 (z1) and ts2 (z2) only, and a replication factor of 3.
  // ts3 is in ts3_zone. The caller checks what the balancer does with ts3.
  void SetUpUnderReplicatedTablet(
      const std::string& ts3_zone, const std::function<void(PlacementInfoPB*)>& add_blocks) {
    ASSERT_OK(AddTServer("ts1", "z1"));
    ASSERT_OK(AddTServer("ts2", "z2"));
    ASSERT_OK(AddTServer("ts3", ts3_zone));
    auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
    Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
    ASSERT_OK(Sync());
    ASSERT_OK(ChangeClusterConfig([&add_blocks](SysClusterConfigEntryPB* config) {
      auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
      live_replicas.set_num_replicas(3);
      add_blocks(&live_replicas);
    }));
  }

  // Tablet 0 has two replicas with the leader role: on high_ts and, from a later report, on
  // low_ts. Tablet 0 is the only tablet whose leader can move from high_ts to low_ts.
  void CheckLeaderMoveWithTwoLeaderReplicas(
      const TabletServerId& high_ts, const TabletServerId& low_ts) {
    auto tablet_ids =
        ASSERT_RESULT(SetUpThreeTServers({high_ts, high_ts, high_ts, "ts3", "ts3"}));
    // Same term and op index, so the master only updates the replica of low_ts.
    tablets_.at(tablet_ids[0]).leader = low_ts;
    ASSERT_OK(SendHeartbeat(&tservers_.at(low_ts)));
    tablets_.at(tablet_ids[0]).leader = high_ts;
    for (const auto& tablet_id : {tablet_ids[1], tablet_ids[2]}) {
      auto tablet = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_id));
      tablet->RegisterLeaderStepDownFailure(low_ts, MonoDelta::FromMilliseconds(1));
    }
    const Decision expected{DecisionKind::kStepDown, tablet_ids[0], high_ts, low_ts};
    for (const auto& decision : RunBalancer()) {
      ASSERT_EQ(decision, expected) << decision.ToString();
    }
    DropTasks();
  }

  std::string universe_uuid_;
  // The placement uuid of the live cluster in the cluster config.
  std::string live_placement_uuid_;
  std::map<TabletServerId, SimTServer> tservers_;
  std::map<TabletId, SimTablet> tablets_;
  std::vector<TableInfoPtr> tables_;
  std::unordered_set<const server::MonitoredTask*> seen_tasks_;
  SysClusterConfigEntryPB initial_cluster_config_;
  int num_created_tables_ = 0;

  // The blocks of the merged cases, in the order of the cases below the class.
  void BalancedClusterStaysIdle();
  void DisabledBalancerDecidesNothing();
  void MovesLeadersOffTheLoadedTServer();
  void PendingTasksAreNotRepeated();
  void ReportsLastRunAndObeysEnabledSwitch();
  void BalancesLeadersWithoutPreferredZonesForTransactionTables();
  void BalancesLeadersWithPreferredZonesForTransactionTables();
  void LeaderBalanceThreshold();
  void MovesLeadersWhenAddsAndRemovalsAreNotAllowed();
  void TestFlagsLimitTheRun();
  void LimitsOnTasksPerRun();
  void MovesLeadersOffLeaderBlacklistedTServer();
  void MovesLeadersToPreferredZones();
  void NoLeaderMoveWhenAllTServersAreLeaderBlacklistedWithoutLeaders();
  void PlacementWithEmptyZoneWithoutMinimum();
  void ReadReplicaClusterWithoutTServersGetsNothing();
  void DoesNotMoveLeaderToTServerThatFailedStepDown();
  void MovesLeaderToTServerWithOldStepDownFailure();
  void DoesNotMoveLeaderWhenStepDownFailureGetsOldDuringRun();
  void LeaderMoveWithSecondLeaderReplicaOnTs2();
  void LeaderMoveWithSecondLeaderReplicaOnTs1();
  void SkipsDeletedTable();
  void SkipsYsqlTableWithoutTablespaceInfo();
  void AddsReplicaToUnderReplicatedTablet();
  void AddLimitAppliesToUnderReplicatedTablets();
  void DoesNotAddReplicaToTabletWithoutLeader();
  void DoesNotAddMissingReplicaToBlacklistedTServer();
  void DoesNotAddMissingReplicaOutsideThePlacement();
  void DoesNotAddMissingReplicaToTheWrongZone();
  void ReplicaOutsideThePlacementStaysWithoutTarget();
  void BlacklistedReplicasOfUnderReplicatedTabletStayWithoutTarget();
  void DoesNotAddMissingReplicaToZoneAtItsMaximum();
  void OnlyMovesLeadersWhenPlacementHasNoTServers();
  void AddsMissingReplicaWhenAZoneIsAboveItsMaximum();
  void BlacklistedReplicaStaysWhenItsZoneIsAtItsMaximum();
  void BalancesLoadOverAllTables();
  void MovesReplicasToNewTServer();
  void PendingAddsAreNotRepeated();
  void MovesReplicasOfTabletsWithoutLeader();
  void DoesNotAddToBlacklistedTServer();
  void DoesNotAddTabletThatTServerStillDeletes();
  void DoesNotAddTabletToTServerWhereItStarts();
  void DoesNotMoveTabletToTServerWhereItStarts();
  void DoesNotAddToTServerLowOnDiskSpace();
  void BalancesWithVerboseLogs();
  void BalancesWithoutDriveAwareness();
  void BalancesWithoutLimits();
  void BalancesWithoutCloudInfoSimilarity();
  void BalancesWithoutGlobalLoadBalancing();
  void BalancesWithTieredStorageButNoTier();
  void InboundBytesLimitStopsAdds();
  void BalancesWithSeveralDrives();
  void RemoteBootstrapLimitsStopAdds();
  void MovesReplicasOffBlacklistedTServer();
  void MovesReplicasOffTServerWithFaultyDrive();
  void RemovesNotStartedReplicaFromBlacklistedTServer();
  void SkipsTableWithRunningReplicaOfUnknownMemberType();
  void ReplicasThatDoNotRunAreNotReplaced();
  void DoesNotMoveReplicaThatTServerDisabled();
  void DoesNotMoveSplitParent();
  void BalancesHiddenTabletAndSplitParentWithoutRunningChildren();
  void RemovesReplicaOfOverReplicatedTablet();
  void PendingRemovesAreNotRepeated();
  void DoesNotRemoveReplicaDuringConfigChange();
  void DoesNotRemoveReplicaWhileAnotherStarts();
  void StartingTabletLimitStopsAddOfMissingReplica();
  void PendingRemoveOfReplicaThatBecameLeader();
  void SplitParentIsStillRepaired();
  void FixesZonePlacement();
  void StepsDownLeaderToPreferredZoneBeforeRemove();
  void StepsDownLeaderBeforeRemoveWithoutPreferredTarget();
  void MovesReplicaOutOfZoneAboveItsMaximum();
  void MovesReplicaOffBlacklistedTServerToAnotherZone();
  void MovesReplicaOutOfZoneOutsideThePlacement();
  void ZoneAboveItsMaximumStaysWithoutTarget();
  void MovesReplicaOutOfZoneAboveItsMaximumToFreeTServer();
  void AddsReplicaWhenZoneAboveItsMaximumHasOnlyStartingReplicas();
  void MovesReplicaOffBlacklistedTServerOutsideThePlacement();
  void KeepsReplicasWhenZoneMinimumsAreAboveReplicationFactor();
  void DoesNotAddToTServerOutsideThePlacement();
  void BalancesWithVerboseLogsAndBlacklists();
  void DoesNotMoveLeaderToPreferredTServerWithoutReplica();
  void AddsReplicaWhenOnlyRunningReplicaIsOutsideThePlacement();
  void DoesNotMoveReplicaFromTServerOutsideThePlacement();
  void DrainsTwoBlacklistedTServers();
  void MovesReplicasOnlyInsideTheSameZone();
  void StepsDownLeaderWhenAllReplicasAreBlacklisted();
  void MigratesReplicasToStorageTier();
  void LimitsOnTierMigrations();
  void TierMigrationsDoNotUseTheOtherLimits();
  void DoesNotMigrateSplitParent();
  void LimitOnTierMigrationsOnOneTServer();
  void AddsOnlyToTServersWithTheStorageTier();
  void DoesNotMigrateReplicaThatIsRemoved();
  void MigratesOtherReplicasWhileRemoveIsPending();
  void DoesNotMigrateBlacklistedOrStartingReplica();
  void AddsToTServerWithoutTheStorageTierWhenNoTServerHasIt();
  void DoesNotMigrateWithoutTheTierOrAfterFailure();
  void TierMigrationLimitOfZero();
  void AddsOnlyToTServersWithTheStorageTierInPlacementBlocks();
  void TableWithoutReadReplicasGetsNone();
  void DoesNotMigrateReadReplicaForLivePlacement();
  void StorageTierCheckDoesNotCountReadReplicaTServer();
  void AddsReadReplicas();
  void ReadReplicaTServerWithoutPlacementUuid();
  void AddsReadReplicasInTwoReadReplicaClusters();
  void MovesReplicaOutOfZoneAboveItsMaximumWithReadReplica();
};

// Runs one block of a merged case on the cluster that the blocks before it used. The flags get
// their old values back after the block.
#define RUN_BLOCK(block) \
  do { \
    SCOPED_TRACE(#block); \
    LOG(INFO) << "Block " << #block; \
    google::FlagSaver flag_saver; \
    ASSERT_NO_FATALS(ResetClusterAndRun([this] { block(); })); \
  } while (false)

// Three tservers in three zones, each with a replica of every tablet.
TEST_F(ClusterBalancerRunTest, LeaderBalancing) {
  RUN_BLOCK(BalancedClusterStaysIdle);
  RUN_BLOCK(DisabledBalancerDecidesNothing);
  RUN_BLOCK(MovesLeadersOffTheLoadedTServer);
  RUN_BLOCK(PendingTasksAreNotRepeated);
  RUN_BLOCK(ReportsLastRunAndObeysEnabledSwitch);
  RUN_BLOCK(BalancesLeadersWithoutPreferredZonesForTransactionTables);
  RUN_BLOCK(BalancesLeadersWithPreferredZonesForTransactionTables);
  RUN_BLOCK(LeaderBalanceThreshold);
  RUN_BLOCK(MovesLeadersWhenAddsAndRemovalsAreNotAllowed);
  RUN_BLOCK(TestFlagsLimitTheRun);
  RUN_BLOCK(LimitsOnTasksPerRun);
}

TEST_F(ClusterBalancerRunTest, LeaderBlacklistAndPreferredZones) {
  RUN_BLOCK(MovesLeadersOffLeaderBlacklistedTServer);
  RUN_BLOCK(MovesLeadersToPreferredZones);
  RUN_BLOCK(NoLeaderMoveWhenAllTServersAreLeaderBlacklistedWithoutLeaders);
  RUN_BLOCK(PlacementWithEmptyZoneWithoutMinimum);
  RUN_BLOCK(ReadReplicaClusterWithoutTServersGetsNothing);
}

// The tablegroup of the last block stays in the master.
TEST_F(ClusterBalancerRunTest, StepDownFailuresAndSkippedTables) {
  RUN_BLOCK(DoesNotMoveLeaderToTServerThatFailedStepDown);
  RUN_BLOCK(MovesLeaderToTServerWithOldStepDownFailure);
  RUN_BLOCK(DoesNotMoveLeaderWhenStepDownFailureGetsOldDuringRun);
  RUN_BLOCK(LeaderMoveWithSecondLeaderReplicaOnTs2);
  RUN_BLOCK(LeaderMoveWithSecondLeaderReplicaOnTs1);
  RUN_BLOCK(SkipsDeletedTable);
  RUN_BLOCK(SkipsYsqlTableWithoutTablespaceInfo);
}

TEST_F(ClusterBalancerRunTest, MissingReplica) {
  RUN_BLOCK(AddsReplicaToUnderReplicatedTablet);
  RUN_BLOCK(AddLimitAppliesToUnderReplicatedTablets);
  RUN_BLOCK(DoesNotAddReplicaToTabletWithoutLeader);
  RUN_BLOCK(DoesNotAddMissingReplicaToBlacklistedTServer);
}

// ts3 is in zone z9.
TEST_F(ClusterBalancerRunTest, MissingReplicaWithTServerOutsideThePlacement) {
  RUN_BLOCK(DoesNotAddMissingReplicaOutsideThePlacement);
  RUN_BLOCK(DoesNotAddMissingReplicaToTheWrongZone);
  RUN_BLOCK(ReplicaOutsideThePlacementStaysWithoutTarget);
  RUN_BLOCK(BlacklistedReplicasOfUnderReplicatedTabletStayWithoutTarget);
}

// ts1 and ts3 are in zone z1.
TEST_F(ClusterBalancerRunTest, MissingReplicaWithTwoTServersInOneZone) {
  RUN_BLOCK(DoesNotAddMissingReplicaToZoneAtItsMaximum);
  RUN_BLOCK(OnlyMovesLeadersWhenPlacementHasNoTServers);
  RUN_BLOCK(AddsMissingReplicaWhenAZoneIsAboveItsMaximum);
  RUN_BLOCK(BlacklistedReplicaStaysWhenItsZoneIsAtItsMaximum);
}

// The first block needs a balancer that has not run. The master keeps the drive data of the
// last block.
TEST_F(ClusterBalancerRunTest, NewTServer) {
  RUN_BLOCK(BalancesLoadOverAllTables);
  RUN_BLOCK(MovesReplicasToNewTServer);
  RUN_BLOCK(PendingAddsAreNotRepeated);
  RUN_BLOCK(MovesReplicasOfTabletsWithoutLeader);
  RUN_BLOCK(DoesNotAddToBlacklistedTServer);
  RUN_BLOCK(DoesNotAddTabletThatTServerStillDeletes);
  RUN_BLOCK(DoesNotAddTabletToTServerWhereItStarts);
  RUN_BLOCK(DoesNotMoveTabletToTServerWhereItStarts);
  RUN_BLOCK(DoesNotAddToTServerLowOnDiskSpace);
}

TEST_F(ClusterBalancerRunTest, NewTServerWithFlags) {
  RUN_BLOCK(BalancesWithVerboseLogs);
  RUN_BLOCK(BalancesWithoutDriveAwareness);
  RUN_BLOCK(BalancesWithoutLimits);
  RUN_BLOCK(BalancesWithoutCloudInfoSimilarity);
  RUN_BLOCK(BalancesWithoutGlobalLoadBalancing);
  RUN_BLOCK(BalancesWithTieredStorageButNoTier);
  RUN_BLOCK(InboundBytesLimitStopsAdds);
  RUN_BLOCK(BalancesWithSeveralDrives);
  RUN_BLOCK(RemoteBootstrapLimitsStopAdds);
}

// The last block changes tablets in a way that a table delete may not accept.
TEST_F(ClusterBalancerRunTest, FourTServersBlacklistAndReplicaStates) {
  RUN_BLOCK(MovesReplicasOffBlacklistedTServer);
  RUN_BLOCK(MovesReplicasOffTServerWithFaultyDrive);
  RUN_BLOCK(RemovesNotStartedReplicaFromBlacklistedTServer);
  RUN_BLOCK(SkipsTableWithRunningReplicaOfUnknownMemberType);
  RUN_BLOCK(ReplicasThatDoNotRunAreNotReplaced);
  RUN_BLOCK(DoesNotMoveReplicaThatTServerDisabled);
  RUN_BLOCK(DoesNotMoveSplitParent);
  RUN_BLOCK(BalancesHiddenTabletAndSplitParentWithoutRunningChildren);
}

TEST_F(ClusterBalancerRunTest, FourthReplica) {
  RUN_BLOCK(RemovesReplicaOfOverReplicatedTablet);
  RUN_BLOCK(PendingRemovesAreNotRepeated);
  RUN_BLOCK(DoesNotRemoveReplicaDuringConfigChange);
  RUN_BLOCK(DoesNotRemoveReplicaWhileAnotherStarts);
  RUN_BLOCK(StartingTabletLimitStopsAddOfMissingReplica);
  RUN_BLOCK(PendingRemoveOfReplicaThatBecameLeader);
  RUN_BLOCK(SplitParentIsStillRepaired);
  RUN_BLOCK(FixesZonePlacement);
  RUN_BLOCK(StepsDownLeaderToPreferredZoneBeforeRemove);
  RUN_BLOCK(StepsDownLeaderBeforeRemoveWithoutPreferredTarget);
}

// The blocks put the four tservers in different zones.
TEST_F(ClusterBalancerRunTest, ZonePlacementWithFourTServers) {
  RUN_BLOCK(MovesReplicaOutOfZoneAboveItsMaximum);
  RUN_BLOCK(MovesReplicaOffBlacklistedTServerToAnotherZone);
  RUN_BLOCK(MovesReplicaOutOfZoneOutsideThePlacement);
  RUN_BLOCK(ZoneAboveItsMaximumStaysWithoutTarget);
  RUN_BLOCK(MovesReplicaOutOfZoneAboveItsMaximumToFreeTServer);
  RUN_BLOCK(AddsReplicaWhenZoneAboveItsMaximumHasOnlyStartingReplicas);
  RUN_BLOCK(MovesReplicaOffBlacklistedTServerOutsideThePlacement);
  RUN_BLOCK(KeepsReplicasWhenZoneMinimumsAreAboveReplicationFactor);
  RUN_BLOCK(DoesNotAddToTServerOutsideThePlacement);
  RUN_BLOCK(BalancesWithVerboseLogsAndBlacklists);
  RUN_BLOCK(DoesNotMoveLeaderToPreferredTServerWithoutReplica);
}

// The first block runs the balancer before ts5 registers. The last block adds ts6 and ts7.
TEST_F(ClusterBalancerRunTest, ZonePlacementWithFiveOrMoreTServers) {
  RUN_BLOCK(AddsReplicaWhenOnlyRunningReplicaIsOutsideThePlacement);
  RUN_BLOCK(DoesNotMoveReplicaFromTServerOutsideThePlacement);
  RUN_BLOCK(DrainsTwoBlacklistedTServers);
  RUN_BLOCK(MovesReplicasOnlyInsideTheSameZone);
  RUN_BLOCK(StepsDownLeaderWhenAllReplicasAreBlacklisted);
}

// The last block adds ts4, ts5 and ts6.
TEST_F(ClusterBalancerRunTest, TierMigrations) {
  RUN_BLOCK(MigratesReplicasToStorageTier);
  RUN_BLOCK(LimitsOnTierMigrations);
  RUN_BLOCK(TierMigrationsDoNotUseTheOtherLimits);
  RUN_BLOCK(DoesNotMigrateSplitParent);
  RUN_BLOCK(LimitOnTierMigrationsOnOneTServer);
  RUN_BLOCK(AddsOnlyToTServersWithTheStorageTier);
}

// The last block adds ts5.
TEST_F(ClusterBalancerRunTest, TierMigrationsWithFourTServers) {
  RUN_BLOCK(DoesNotMigrateReplicaThatIsRemoved);
  RUN_BLOCK(MigratesOtherReplicasWhileRemoveIsPending);
  RUN_BLOCK(DoesNotMigrateBlacklistedOrStartingReplica);
  RUN_BLOCK(AddsToTServerWithoutTheStorageTierWhenNoTServerHasIt);
}

// The last block adds ts4, ts5 and ts6.
TEST_F(ClusterBalancerRunTest, TierMigrationsWithTServerWithoutTheTier) {
  RUN_BLOCK(DoesNotMigrateWithoutTheTierOrAfterFailure);
  RUN_BLOCK(TierMigrationLimitOfZero);
  RUN_BLOCK(AddsOnlyToTServersWithTheStorageTierInPlacementBlocks);
}

// The blocks with four tservers run before the blocks with five.
TEST_F(ClusterBalancerRunTest, ReadReplicas) {
  RUN_BLOCK(TableWithoutReadReplicasGetsNone);
  RUN_BLOCK(DoesNotMigrateReadReplicaForLivePlacement);
  RUN_BLOCK(StorageTierCheckDoesNotCountReadReplicaTServer);
  RUN_BLOCK(AddsReadReplicas);
  RUN_BLOCK(ReadReplicaTServerWithoutPlacementUuid);
  RUN_BLOCK(AddsReadReplicasInTwoReadReplicaClusters);
  RUN_BLOCK(MovesReplicaOutOfZoneAboveItsMaximumWithReadReplica);
}

void ClusterBalancerRunTest::BalancedClusterStaysIdle() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3"}));
  for (int i = 0; i < FLAGS_load_balancer_num_idle_runs; ++i) {
    ASSERT_TRUE(RunBalancer().empty());
  }
  ASSERT_OK(catalog_manager().cluster_balancer()->IsIdle());
  // The system tables are skipped.
  ASSERT_FALSE(catalog_manager().cluster_balancer()->GetAllTablesClusterBalancerSkipped().empty());
}

void ClusterBalancerRunTest::DisabledBalancerDecidesNothing() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_load_balancing) = false;
  ASSERT_TRUE(RunBalancer().empty());
  ASSERT_OK(catalog_manager().cluster_balancer()->IsIdle());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_load_balancing) = true;
  ASSERT_FALSE(RunBalancer().empty());
}

void ClusterBalancerRunTest::MovesLeadersOffTheLoadedTServer() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  auto first_run = RunBalancer();
  ASSERT_FALSE(first_run.empty());
  for (const auto& decision : first_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.from_ts, "ts1") << decision.ToString();
    ASSERT_NE(decision.to_ts, "ts1") << decision.ToString();
  }
  ASSERT_NOK(catalog_manager().cluster_balancer()->IsIdle());
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}}));
  ASSERT_EQ(ReplicaCounts(), (std::map<TabletServerId, int>{{"ts1", 6}, {"ts2", 6}, {"ts3", 6}}));
}

// A task from an earlier run that is still pending counts in the next run: the balancer does not
// start a second task for the same tablet.
void ClusterBalancerRunTest::PendingTasksAreNotRepeated() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  auto first_run = RunBalancer();
  ASSERT_FALSE(first_run.empty());
  std::set<TabletId> first_run_tablets;
  for (const auto& decision : first_run) {
    first_run_tablets.insert(decision.tablet_id);
  }
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    ASSERT_FALSE(first_run_tablets.contains(decision.tablet_id)) << decision.ToString();
  }
  DropTasks();
}

void ClusterBalancerRunTest::MovesReplicasToNewTServer() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto first_run = RunBalancer();
  ASSERT_FALSE(first_run.empty());
  for (const auto& decision : first_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
  }
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
  for (const auto& [tablet_id, tablet] : tablets_) {
    ASSERT_EQ(tablet.replicas.size(), 3U) << tablet_id;
  }
}

void ClusterBalancerRunTest::AddsReplicaToUnderReplicatedTablet() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_EQ(RunBalancer(), (std::vector<Decision>{{DecisionKind::kAdd, tablet_ids[0], "", "ts3"}}));
  DropTasks();
}

void ClusterBalancerRunTest::RemovesReplicaOfOverReplicatedTablet() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  ASSERT_OK(Sync());
  auto first_run = RunBalancer();
  ASSERT_EQ(first_run.size(), 1U);
  ASSERT_NE(first_run[0].kind, DecisionKind::kAdd) << first_run[0].ToString();
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(tablets_.at(tablet_ids[0]).replicas.size(), 3U);
}

void ClusterBalancerRunTest::MovesReplicasOffBlacklistedTServer() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
  }));
  auto first_run = RunBalancer();
  ASSERT_FALSE(first_run.empty());
  for (const auto& decision : first_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
  }
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 4}, {"ts3", 4}, {"ts4", 4}}));
  ASSERT_EQ(LeaderCounts().at("ts1"), 0);
}

void ClusterBalancerRunTest::MovesLeadersOffLeaderBlacklistedTServer() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_leader_blacklist()->add_hosts() = tservers_.at("ts1").addr;
  }));
  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
  }
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 2}, {"ts3", 2}}));
  ASSERT_EQ(ReplicaCounts(), (std::map<TabletServerId, int>{{"ts1", 4}, {"ts2", 4}, {"ts3", 4}}));
}

// The cluster config asks for one replica in each of z1, z2, z3. Tablets that have two replicas
// in z1 and none in z3 get a replica in z3 and lose one in z1.
void ClusterBalancerRunTest::FixesZonePlacement() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts4"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    for (const auto* zone : {"z1", "z2", "z3"}) {
      auto& block = *live_replicas.add_placement_blocks();
      block.mutable_cloud_info()->set_placement_cloud("c");
      block.mutable_cloud_info()->set_placement_region("r");
      block.mutable_cloud_info()->set_placement_zone(zone);
      block.set_min_num_replicas(1);
    }
  }));

  auto first_run = RunBalancer();
  ASSERT_EQ(first_run, (std::vector<Decision>{
      {DecisionKind::kAdd, std::min(tablet_ids[0], tablet_ids[1]), "", "ts3"},
      {DecisionKind::kAdd, std::max(tablet_ids[0], tablet_ids[1]), "", "ts3"}}));
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  for (const auto& [tablet_id, tablet] : tablets_) {
    std::set<std::string> zones;
    for (const auto& [ts_uuid, _] : tablet.replicas) {
      zones.insert(tservers_.at(ts_uuid).cloud_info.placement_zone());
    }
    ASSERT_EQ(tablet.replicas.size(), 3U) << tablet_id;
    ASSERT_EQ(zones, (std::set<std::string>{"z1", "z2", "z3"})) << tablet_id;
  }
}

// VLOG statements call functions that nothing else calls. The decisions stay the same.
void ClusterBalancerRunTest::BalancesWithVerboseLogs() {
  google::SetVLOGLevel("cluster_balance", 4);
  google::SetVLOGLevel("cluster_balance_util", 4);
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

void ClusterBalancerRunTest::PendingAddsAreNotRepeated() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto first_run = RunBalancer();
  ASSERT_TRUE(HasKind(first_run, DecisionKind::kAdd));
  std::set<TabletId> first_run_tablets;
  for (const auto& decision : first_run) {
    first_run_tablets.insert(decision.tablet_id);
  }
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    ASSERT_FALSE(first_run_tablets.contains(decision.tablet_id)) << decision.ToString();
  }
  DropTasks();
}

void ClusterBalancerRunTest::PendingRemovesAreNotRepeated() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  // ts1 has the leader of the over-replicated tablet and the lowest load, so it keeps its replica.
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  Place(tablet_ids[1], {"ts2", "ts3", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  auto first_run = RunBalancer();
  ASSERT_EQ(first_run.size(), 1U);
  ASSERT_EQ(first_run[0].kind, DecisionKind::kRemove) << first_run[0].ToString();
  ASSERT_EQ(first_run[0].tablet_id, tablet_ids[0]);
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
  DropTasks();
}

// With a dead tserver that is not blacklisted, the balancer only moves leaders.
TEST_F(ClusterBalancerRunTest, DeadTServerAllowsOnlyLeaderMoves) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_tserver_unresponsive_timeout_ms) = 2000;
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 5));
  for (int i = 0; i < 4; ++i) {
    Place(tablet_ids[i], {"ts1", "ts2", "ts3"}, "ts1");
  }
  // This tablet is under-replicated.
  Place(tablet_ids[4], {"ts1", "ts2"}, "ts1");
  ASSERT_OK(Sync());

  tservers_.at("ts3").sends_heartbeats = false;
  // ts1 and ts2 keep sending heartbeats until the balancer counts ts3 as dead.
  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    RETURN_NOT_OK(Sync());
    return catalog_manager().cluster_balancer()->TEST_IsTServerDead("ts3");
  }, MonoDelta::FromSeconds(30), "The balancer counts ts3 as dead"));
  auto leader_run = RunBalancer();
  ASSERT_FALSE(leader_run.empty());
  for (const auto& decision : leader_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.from_ts, "ts1") << decision.ToString();
    ASSERT_NE(decision.to_ts, "ts3") << decision.ToString();
  }
  DropTasks();

  // Without the flag, a table with a replica on the dead tserver is not balanced at all.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_allow_leader_balancing_dead_node) = false;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_allow_leader_balancing_dead_node) = true;

  // When the dead tserver is blacklisted, its replicas move to a new tserver.
  ASSERT_OK(AddTServer("ts4", "z3"));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
  }));
  ASSERT_OK(Sync());
  auto add_run = RunBalancer();
  ASSERT_TRUE(HasKind(add_run, DecisionKind::kAdd));
  for (const auto& decision : add_run) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
    }
  }
  DropTasks();
}

void ClusterBalancerRunTest::DoesNotAddToTServerLowOnDiskSpace() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  tservers_.at("ts4").disk_used = 99;
  tservers_.at("ts4").disk_total = 100;
  ASSERT_OK(Sync());
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kAdd));
  DropTasks();

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_min_free_disk_space_pct) = 0;
  auto decisions = RunBalancer();
  ASSERT_TRUE(HasKind(decisions, DecisionKind::kAdd));
  for (const auto& decision : decisions) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
    }
  }
  DropTasks();
}

// A tserver with a faulty drive loses its replicas, as a blacklisted tserver does.
void ClusterBalancerRunTest::MovesReplicasOffTServerWithFaultyDrive() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  tservers_.at("ts1").faulty_drive = true;
  ASSERT_OK(Sync());
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 4}, {"ts3", 4}, {"ts4", 4}}));
}

// ts4 bootstraps one replica. Each limit on remote bootstraps then stops more adds to it.
void ClusterBalancerRunTest::RemoteBootstrapLimitsStopAdds() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto& tablet = tablets_.at(tablet_ids[0]);
  auto& starting_replica = tablet.replicas["ts4"];
  starting_replica.state = tablet::BOOTSTRAPPING;
  starting_replica.member_type = consensus::PRE_VOTER;
  ++tablet.op_index;
  ASSERT_OK(Sync());

  auto has_add = [this] {
    auto decisions = RunBalancer();
    DropTasks();
    return HasKind(decisions, DecisionKind::kAdd);
  };

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps) = 1;
  ASSERT_FALSE(has_add());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps) = -1;

  ANNOTATE_UNPROTECTED_WRITE(
      FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps_per_table) = 1;
  ASSERT_FALSE(has_add());
  ANNOTATE_UNPROTECTED_WRITE(
      FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps_per_table) = -1;

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_inbound_remote_bootstraps_per_tserver) = 1;
  ASSERT_FALSE(has_add());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_inbound_remote_bootstraps_per_tserver) = 50;

  // The tablet with four replicas is over-replicated.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_over_replicated_tablets) = 1;
  ASSERT_FALSE(has_add());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_over_replicated_tablets) = 50;

  ASSERT_TRUE(has_add());
}

// A replica that is in the Raft config as PRE_VOTER counts as starting, also when it reports the
// state RUNNING. The tablet has a config change in progress, so no replica of it is removed.
void ClusterBalancerRunTest::DoesNotRemoveReplicaDuringConfigChange() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  tablets_.at(tablet_ids[0]).replicas.at("ts4").member_type = consensus::PRE_VOTER;
  ASSERT_OK(Sync());
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kRemove));
  DropTasks();

  tablets_.at(tablet_ids[0]).replicas.at("ts4").member_type = consensus::VOTER;
  ++tablets_.at(tablet_ids[0]).op_index;
  ASSERT_OK(Sync());
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(tablets_.at(tablet_ids[0]).replicas.size(), 3U);
}

// The cluster has a live cluster and a read replica cluster with one replica per tablet.
void ClusterBalancerRunTest::AddsReadReplicas() {
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live"));
  ASSERT_OK(AddTServer("ts2", "z2", "live"));
  ASSERT_OK(AddTServer("ts3", "z3", "live"));
  ASSERT_OK(AddTServer("ts4", "z1", "rr"));
  ASSERT_OK(AddTServer("ts5", "z2", "rr"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());

  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_TRUE(decision.to_ts == "ts4" || decision.to_ts == "ts5") << decision.ToString();
  }
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}, {"ts4", 1}, {"ts5", 1}}));
}

// Leaders go to the zone with the highest priority that is not leader blacklisted.
void ClusterBalancerRunTest::MovesLeadersToPreferredZones() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts2", "ts3", "ts1"}));
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    *replication_info.add_multi_affinitized_leaders()->add_zones() = Zone("z1");
    *replication_info.add_multi_affinitized_leaders()->add_zones() = Zone("z2");
  }));
  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
  }
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 6}, {"ts2", 0}, {"ts3", 0}}));

  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_leader_blacklist()->add_hosts() = tservers_.at("ts1").addr;
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 6}, {"ts3", 0}}));
}

// A split parent with running children is about to be deleted. The balancer does not copy it.
void ClusterBalancerRunTest::DoesNotMoveSplitParent() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3"}));
  {
    auto parent = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_ids[0]));
    auto lock = parent->LockForWrite();
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[1]);
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[2]);
    lock.Commit();
  }
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  ASSERT_TRUE(HasKind(decisions, DecisionKind::kAdd));
  for (const auto& decision : decisions) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
    }
  }
}

// The tservers ask the master not to move the replicas of one tablet (as after a split).
void ClusterBalancerRunTest::DoesNotMoveReplicaThatTServerDisabled() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  for (auto& [_, replica] : tablets_.at(tablet_ids[0]).replicas) {
    replica.should_disable_lb_move = true;
  }
  ASSERT_OK(Sync());
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  ASSERT_TRUE(HasKind(decisions, DecisionKind::kAdd));
  for (const auto& decision : decisions) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
    }
  }
}

// The placement asks for the tier "hdd". Each replica gets one AlterTabletTier task.
void ClusterBalancerRunTest::MigratesReplicasToStorageTier() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  auto first_run = RunBalancer();
  ASSERT_EQ(first_run.size(), 6U);
  for (const auto& decision : first_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kAlterTier) << decision.ToString();
    ASSERT_EQ(decision.from_ts, "hdd") << decision.ToString();
  }

  // The tasks are pending.
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());

  // The tasks are gone, but the tservers did not report the new target tier yet.
  DropTasks();
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());

  // The wait for the reports is over: the balancer sends the tasks again.
  catalog_manager().cluster_balancer()->TEST_ExpireTierMigrationsAwaitingReport();
  auto second_run = RunBalancer();
  ASSERT_EQ(second_run, first_run);

  // The tservers report the migration in progress, then done.
  ASSERT_OK(ApplyDecisions(second_run));
  ASSERT_TRUE(RunBalancer().empty());
  for (auto& [tablet_id, tablet] : tablets_) {
    for (auto& [ts_uuid, replica] : tablet.replicas) {
      replica.current_tier = "hdd";
      replica.tier_state = tserver::TierMigrationStatusPB::DONE;
    }
  }
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
}

// Zone z1 can have at most one replica and has two. One of them moves to z2.
void ClusterBalancerRunTest::MovesReplicaOutOfZoneAboveItsMaximum() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));

  auto first_run = RunBalancer();
  ASSERT_EQ(first_run, (std::vector<Decision>{{DecisionKind::kAdd, tablet_ids[0], "", "ts4"}}));
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(ReplicaZones(tablet_ids[0]), (std::multiset<std::string>{"z1", "z2", "z2"}));
}

// ts3 is in a zone that the placement does not have. Its replica moves to a zone that it has.
void ClusterBalancerRunTest::MovesReplicaOutOfZoneOutsideThePlacement() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z9"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));

  auto first_run = RunBalancer();
  ASSERT_EQ(first_run, (std::vector<Decision>{{DecisionKind::kAdd, tablet_ids[0], "", "ts4"}}));
  ASSERT_OK(ApplyDecisions(first_run));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(ReplicaZones(tablet_ids[0]), (std::multiset<std::string>{"z1", "z1", "z2"}));
}

// ts2 lost the election after an earlier step down in its favor, so it gets no leaders now.
void ClusterBalancerRunTest::DoesNotMoveLeaderToTServerThatFailedStepDown() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  for (const auto& tablet_id : tablet_ids) {
    auto tablet = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_id));
    tablet->RegisterLeaderStepDownFailure("ts2", MonoDelta::FromMilliseconds(1));
  }
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts3") << decision.ToString();
  }
  DropTasks();
}

void ClusterBalancerRunTest::TestFlagsLimitTheRun() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_skip_table_id) = tables_[0]->id();
  ASSERT_TRUE(RunBalancer().empty());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_skip_table_id) = "";

  // No tablet is under-replicated, and the balancer does nothing else with this flag.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_handle_under_replicated_tablets_only) = true;
  ASSERT_TRUE(RunBalancer().empty());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_handle_under_replicated_tablets_only) = false;

  // The second run finds the pending tasks of the first run and sleeps.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms) = 10;
  ASSERT_FALSE(RunBalancer().empty());
  ASSERT_OK(Sync());
  RunBalancer();
  DropTasks();
}

void ClusterBalancerRunTest::LimitsOnTasksPerRun() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 1;
  ASSERT_EQ(RunBalancer().size(), 1U);
  // One leader move is pending, which is more than the new limit.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 0;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
  DropTasks();

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 100;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves_per_table) = 2;
  ASSERT_EQ(RunBalancer().size(), 2U);
  DropTasks();

  // No task of any type is allowed.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_removals) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 0;
  ASSERT_TRUE(RunBalancer().empty());
}

void ClusterBalancerRunTest::AddLimitAppliesToUnderReplicatedTablets() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2"}, "ts2");
  ASSERT_OK(Sync());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 1;
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kAdd) << decisions[0].ToString();
  ASSERT_EQ(decisions[0].to_ts, "ts3") << decisions[0].ToString();
  DropTasks();
}

// Each table is balanced, but ts1 has more leaders and ts4 has fewer replicas over all tables.
void ClusterBalancerRunTest::BalancesLoadOverAllTables() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto table_a = ASSERT_RESULT(CreateTestTable("table_a", 1));
  auto table_b = ASSERT_RESULT(CreateTestTable("table_b", 1));
  Place(table_a[0], {"ts1", "ts2", "ts3"}, "ts1");
  Place(table_b[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  // Moves between tables start only after a run that did nothing.
  ASSERT_TRUE(RunBalancer().empty());

  Place(table_b[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  auto leader_run = RunBalancer();
  ASSERT_EQ(leader_run.size(), 1U);
  ASSERT_EQ(leader_run[0].kind, DecisionKind::kStepDown) << leader_run[0].ToString();
  ASSERT_EQ(leader_run[0].from_ts, "ts1") << leader_run[0].ToString();
  ASSERT_OK(ApplyDecisions(leader_run));

  ASSERT_OK(AddTServer("ts4", "z1"));
  auto add_run = RunBalancer();
  ASSERT_TRUE(HasKind(add_run, DecisionKind::kAdd));
  for (const auto& decision : add_run) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
  }
  DropTasks();
}

void ClusterBalancerRunTest::BalancesWithoutDriveAwareness() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_drive_aware) = false;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// The replicas are on two drives, and one replica reports no drive.
void ClusterBalancerRunTest::BalancesWithSeveralDrives() {
  auto tablet_ids =
      ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts1", "ts2", "ts3", "ts2", "ts3"}));
  for (size_t i = 0; i < tablet_ids.size(); ++i) {
    for (auto& [_, replica] : tablets_.at(tablet_ids[i]).replicas) {
      replica.fs_data_dir = i < 3 ? "/data0" : i < 5 ? "/data1" : "";
    }
  }
  ASSERT_OK(Sync());
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  auto counts = ReplicaCounts();
  auto [min_it, max_it] = std::minmax_element(
      counts.begin(), counts.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.second < rhs.second; });
  ASSERT_LE(max_it->second - min_it->second, 1) << AsString(counts);
}

void ClusterBalancerRunTest::ReportsLastRunAndObeysEnabledSwitch() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  auto* balancer = catalog_manager().cluster_balancer();

  balancer->SetLoadBalancerEnabled(false);
  ASSERT_TRUE(RunBalancer().empty());
  balancer->SetLoadBalancerEnabled(true);

  ASSERT_FALSE(RunBalancer().empty());
  ASSERT_TRUE(balancer->LastRunTime().Initialized());
  ASSERT_FALSE(balancer->GetLatestActivityInfo().IsIdle());
  ASSERT_FALSE(balancer->TEST_activity_buffer().IsIdle());
  DropTasks();
}

// The transaction status tables do not use the preferred zones. User tables are not affected.
void ClusterBalancerRunTest::BalancesLeadersWithoutPreferredZonesForTransactionTables() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_transaction_tables_use_preferred_zones) = false;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}}));
}

void ClusterBalancerRunTest::SkipsDeletedTable() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  DeleteTableRequestPB req;
  DeleteTableResponsePB resp;
  req.mutable_table()->set_table_id(tables_[0]->id());
  ASSERT_OK(proxy_ddl_->DeleteTable(req, &resp, ResetAndGetController()));
  ASSERT_FALSE(resp.has_error()) << resp.ShortDebugString();
  ASSERT_TRUE(RunBalancer().empty());
}

// The leader is on the blacklisted tserver. It steps down before its replica is removed.
void ClusterBalancerRunTest::StepsDownLeaderToPreferredZoneBeforeRemove() {
  ASSERT_NO_FATALS(CheckStepDownBeforeRemove());
  ASSERT_EQ(LeaderCounts().at("ts4"), 2);
}

void ClusterBalancerRunTest::StepsDownLeaderBeforeRemoveWithoutPreferredTarget() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_cluster_balancer_stepdown_to_preferred_leader_on_remove) = false;
  ASSERT_NO_FATALS(CheckStepDownBeforeRemove());
}

// ts3 has no drive of the tier "hdd", so its replica gets no task. A replica that reports a
// failed migration gets no second task.
void ClusterBalancerRunTest::DoesNotMigrateWithoutTheTierOrAfterFailure() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  // The flag is on, but the placement has no tier.
  ASSERT_TRUE(RunBalancer().empty());

  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  ASSERT_EQ(
      RunBalancer(),
      (std::vector<Decision>{
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts1"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts2"}}));
  DropTasks();

  auto& failed_replica = tablets_.at(tablet_ids[0]).replicas.at("ts1");
  failed_replica.target_tier = "hdd";
  failed_replica.tier_state = tserver::TierMigrationStatusPB::FAILED;
  ASSERT_OK(Sync());
  catalog_manager().cluster_balancer()->TEST_ExpireTierMigrationsAwaitingReport();
  ASSERT_EQ(
      RunBalancer(),
      (std::vector<Decision>{{DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts2"}}));
  DropTasks();
}

void ClusterBalancerRunTest::LimitsOnTierMigrations() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 5));
  for (const auto& tablet_id : tablet_ids) {
    Place(tablet_id, {"ts1", "ts2", "ts3"}, "ts1");
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  // At most 10 migrations in the cluster and 4 on one tserver.
  std::map<TabletServerId, int> migrations_per_ts;
  int num_migrations = 0;
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAlterTier) {
      ++num_migrations;
      ++migrations_per_ts[decision.to_ts];
    }
  }
  ASSERT_GT(num_migrations, 0);
  ASSERT_LE(num_migrations, 10);
  for (const auto& [ts_uuid, count] : migrations_per_ts) {
    ASSERT_LE(count, 4) << ts_uuid;
  }

  // The first tasks are pending. The next run starts no task for the same replica.
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAlterTier) {
      ++num_migrations;
    }
  }
  ASSERT_LE(num_migrations, 15);
  DropTasks();
}

void ClusterBalancerRunTest::AddsOnlyToTServersWithTheStorageTier() {
  ASSERT_NO_FATALS(CheckAddsRespectStorageTier(false /* with_placement_blocks */));
}

void ClusterBalancerRunTest::AddsOnlyToTServersWithTheStorageTierInPlacementBlocks() {
  ASSERT_NO_FATALS(CheckAddsRespectStorageTier(true /* with_placement_blocks */));
}

// Two read replica clusters, and the live cluster has no placement uuid.
void ClusterBalancerRunTest::AddsReadReplicasInTwoReadReplicaClusters() {
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    for (const auto* placement_uuid : {"rr1", "rr2"}) {
      auto& read_replicas = *replication_info.add_read_replicas();
      read_replicas.set_num_replicas(1);
      read_replicas.set_placement_uuid(placement_uuid);
    }
  }));
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1", "rr1"));
  ASSERT_OK(AddTServer("ts5", "z2", "rr2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());

  auto decisions = ASSERT_RESULT(BalanceUntilQuiet());
  std::vector<Decision> expected{
      {DecisionKind::kAdd, tablet_ids[0], "", "ts4"},
      {DecisionKind::kAdd, tablet_ids[0], "", "ts5"},
      {DecisionKind::kAdd, tablet_ids[1], "", "ts4"},
      {DecisionKind::kAdd, tablet_ids[1], "", "ts5"}};
  std::sort(decisions.begin(), decisions.end());
  std::sort(expected.begin(), expected.end());
  ASSERT_EQ(decisions, expected) << AsString(decisions);
}

// The new tserver has no load, but it is blacklisted.
void ClusterBalancerRunTest::DoesNotAddToBlacklistedTServer() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts4").addr;
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// The new tserver has no load, but its zone is not in the placement.
void ClusterBalancerRunTest::DoesNotAddToTServerOutsideThePlacement() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
  }));
  ASSERT_OK(AddTServer("ts4", "z9"));
  ASSERT_TRUE(RunBalancer().empty());
}

// ts4 did not finish the delete of its old replica of one tablet, so it gets no new replica of it.
void ClusterBalancerRunTest::DoesNotAddTabletThatTServerStillDeletes() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto ts4_desc = ASSERT_RESULT(mini_master_->master()->ts_manager()->LookupTSByUUID("ts4"));
  ts4_desc->AddPendingTabletDelete(tablet_ids[0]);
  auto decisions = RunBalancer();
  ASSERT_TRUE(HasKind(decisions, DecisionKind::kAdd));
  for (const auto& decision : decisions) {
    ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
  }
  DropTasks();
}

void ClusterBalancerRunTest::LeaderBalanceThreshold() {
  // ts1 has 4 leaders, which is not more than the threshold.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_balance_threshold) = 4;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts2", "ts3"}));
  ASSERT_TRUE(RunBalancer().empty());

  // A threshold of 1 is too low for 6 tablets on 3 tservers. The balancer uses 2.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_balance_threshold) = 1;
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}}));
}

// A tablet without a leader cannot get a new replica.
void ClusterBalancerRunTest::DoesNotAddReplicaToTabletWithoutLeader() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  ASSERT_OK(Sync());
  // The leader steps down and no replica wins the election.
  tablets_.at(tablet_ids[0]).leader = "";
  ++tablets_.at(tablet_ids[0]).term;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
}

// The only tserver that can take the third replica is blacklisted.
void ClusterBalancerRunTest::DoesNotAddMissingReplicaToBlacklistedTServer() {
  ASSERT_NO_FATALS(SetUpUnderReplicatedTablet("z3", [](PlacementInfoPB*) {}));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// Each zone of the placement has its minimum. ts3 is in a zone outside the placement.
void ClusterBalancerRunTest::DoesNotAddMissingReplicaOutsideThePlacement() {
  ASSERT_NO_FATALS(SetUpUnderReplicatedTablet("z9", [](PlacementInfoPB* placement) {
    AddBlock(placement, "z1", 1 /* min_replicas */);
    AddBlock(placement, "z2", 1 /* min_replicas */);
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// Zone z3 does not have its minimum, and ts3 is not in z3.
void ClusterBalancerRunTest::DoesNotAddMissingReplicaToTheWrongZone() {
  ASSERT_NO_FATALS(SetUpUnderReplicatedTablet("z9", [](PlacementInfoPB* placement) {
    AddBlock(placement, "z1", 1 /* min_replicas */);
    AddBlock(placement, "z2", 1 /* min_replicas */);
    AddBlock(placement, "z3", 1 /* min_replicas */);
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// ts3 is in z1, and z1 already has its maximum of one replica.
void ClusterBalancerRunTest::DoesNotAddMissingReplicaToZoneAtItsMaximum() {
  ASSERT_NO_FATALS(SetUpUnderReplicatedTablet("z1", [](PlacementInfoPB* placement) {
    AddBlock(placement, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(placement, "z2", 1 /* min_replicas */);
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// No tserver is in z3, so the placement cannot be satisfied. The balancer still moves leaders.
void ClusterBalancerRunTest::OnlyMovesLeadersWhenPlacementHasNoTServers() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 4));
  for (const auto& tablet_id : tablet_ids) {
    Place(tablet_id, {"ts1", "ts2", "ts3"}, "ts1");
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
  }));
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.from_ts, "ts1") << decision.ToString();
  }
  DropTasks();
}

// The cluster config has a read replica cluster, but no tserver is in it.
void ClusterBalancerRunTest::ReadReplicaClusterWithoutTServersGetsNothing() {
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3"}));
  ASSERT_TRUE(RunBalancer().empty());
}

// ts5 has no placement uuid and is not in the live cluster "live". The read replica run uses it
// as a target together with ts4.
void ClusterBalancerRunTest::ReadReplicaTServerWithoutPlacementUuid() {
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live"));
  ASSERT_OK(AddTServer("ts2", "z2", "live"));
  ASSERT_OK(AddTServer("ts3", "z3", "live"));
  ASSERT_OK(AddTServer("ts4", "z1", "rr"));
  ASSERT_OK(AddTServer("ts5", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 2U);
  std::set<TabletServerId> targets;
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    targets.insert(decision.to_ts);
  }
  ASSERT_EQ(targets, (std::set<TabletServerId>{"ts4", "ts5"}));
  DropTasks();
}

// ts3 sent its last heartbeat more than leader_balance_unresponsive_timeout_ms (3 s) ago. It is
// still alive for the master, but it gets no leaders.
TEST_F(ClusterBalancerRunTest, DoesNotMoveLeadersToSlowTServer) {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  tservers_.at("ts3").sends_heartbeats = false;
  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    RETURN_NOT_OK(Sync());
    return catalog_manager().cluster_balancer()->TEST_IsTServerQuiet("ts3");
  }, MonoDelta::FromSeconds(30), "The balancer counts ts3 as quiet"));
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts2") << decision.ToString();
  }
  DropTasks();
}

// The limits on adds, removes and leader moves are zero. Tier migrations have their own limit.
void ClusterBalancerRunTest::TierMigrationsDoNotUseTheOtherLimits() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_removals) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 0;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  ASSERT_EQ(
      RunBalancer(),
      (std::vector<Decision>{
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts1"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts2"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts3"}}));
  DropTasks();
}

// The replica on the blacklisted tserver and the replica that is not running yet get no task.
void ClusterBalancerRunTest::DoesNotMigrateBlacklistedOrStartingReplica() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts4", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  auto& starting_replica = tablets_.at(tablet_ids[0]).replicas["ts4"];
  starting_replica.state = tablet::BOOTSTRAPPING;
  starting_replica.member_type = consensus::PRE_VOTER;
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  auto decisions = RunBalancer();
  ASSERT_TRUE(HasKind(decisions, DecisionKind::kAlterTier));
  for (const auto& decision : decisions) {
    if (decision.kind == DecisionKind::kAlterTier) {
      ASSERT_TRUE(decision.to_ts == "ts1" || decision.to_ts == "ts2") << decision.ToString();
    }
  }
  DropTasks();
}

// A negative value of these flags means no limit.
void ClusterBalancerRunTest::BalancesWithoutLimits() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_over_replicated_tablets) = -1;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_inbound_remote_bootstraps_per_tserver) = -1;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) = -1;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations_per_tserver) = -1;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

void ClusterBalancerRunTest::BalancesWithoutCloudInfoSimilarity() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_ignore_cloud_info_similarity) = true;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// The failed step downs in favor of ts2 and ts3 are old, so both get leaders again.
void ClusterBalancerRunTest::MovesLeaderToTServerWithOldStepDownFailure() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  for (const auto& tablet_id : tablet_ids) {
    auto tablet = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_id));
    tablet->RegisterLeaderStepDownFailure("ts2", MonoDelta::FromSeconds(3600));
    tablet->RegisterLeaderStepDownFailure("ts3", MonoDelta::FromSeconds(3600));
  }
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}}));
}

// Verbose logs with a blacklist, a leader blacklist and a preferred zone.
void ClusterBalancerRunTest::BalancesWithVerboseLogsAndBlacklists() {
  google::SetVLOGLevel("cluster_balance", 4);
  google::SetVLOGLevel("cluster_balance_util", 4);
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts2"}));
  ASSERT_OK(AddTServer("ts4", "z3"));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
    *config->mutable_leader_blacklist()->add_hosts() = tservers_.at("ts2").addr;
    *config->mutable_replication_info()->add_multi_affinitized_leaders()->add_zones() = Zone("z1");
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 4}, {"ts2", 4}, {"ts3", 0}, {"ts4", 4}}));
  ASSERT_EQ(LeaderCounts().at("ts1"), 4);
}

// Zone z1 has two replicas and a maximum of one, but no tserver can take the replica:
// ts2 has one already and ts4 is outside the placement.
void ClusterBalancerRunTest::ZoneAboveItsMaximumStaysWithoutTarget() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z9"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// The tablet has four voters, and the one on ts4 still bootstraps. No replica is removed.
void ClusterBalancerRunTest::DoesNotRemoveReplicaWhileAnotherStarts() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  tablets_.at(tablet_ids[0]).replicas.at("ts4").state = tablet::BOOTSTRAPPING;
  ASSERT_OK(Sync());
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kRemove));
  DropTasks();
}

// Two of the three tservers with replicas are blacklisted, and one of them has the leaders.
void ClusterBalancerRunTest::DrainsTwoBlacklistedTServers() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(AddTServer("ts5", "z2"));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts2").addr;
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 0}, {"ts3", 2}, {"ts4", 2}, {"ts5", 2}}));
}

// ts4 has a fourth replica of each tablet, and none of them runs. The balancer does not remove
// a running replica and does not add more replicas to ts4.
void ClusterBalancerRunTest::ReplicasThatDoNotRunAreNotReplaced() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1", "ts2"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  const std::vector<tablet::RaftGroupStatePB> states{
      tablet::NOT_STARTED, tablet::FAILED, tablet::QUIESCING, tablet::SHUTDOWN, tablet::UNKNOWN};
  for (size_t i = 0; i < tablet_ids.size(); ++i) {
    auto& tablet = tablets_.at(tablet_ids[i]);
    auto& replica = tablet.replicas["ts4"];
    replica.state = states[i];
    replica.member_type =
        states[i] == tablet::UNKNOWN ? consensus::PRE_OBSERVER : consensus::PRE_VOTER;
    ++tablet.op_index;
  }
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    ASSERT_NE(decision.kind, DecisionKind::kRemove) << decision.ToString();
    ASSERT_NE(decision.to_ts, "ts4") << decision.ToString();
  }
  DropTasks();
}

// A split parent with running children is about to be deleted, so it gets no tier migration.
void ClusterBalancerRunTest::DoesNotMigrateSplitParent() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 3));
  for (size_t i = 0; i < tablet_ids.size(); ++i) {
    Place(tablet_ids[i], {"ts1", "ts2", "ts3"}, Format("ts$0", i + 1));
  }
  ASSERT_OK(Sync());
  {
    auto parent = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_ids[0]));
    auto lock = parent->LockForWrite();
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[1]);
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[2]);
    lock.Commit();
  }
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 6U);
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAlterTier) << decision.ToString();
    ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
  }
  DropTasks();
}

// Without the limit for the cluster, the limit of 4 migrations on one tserver applies.
// The replicas report the target tier "ssd", and the placement asks for "hdd".
void ClusterBalancerRunTest::LimitOnTierMigrationsOnOneTServer() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) = -1;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 5));
  for (const auto& tablet_id : tablet_ids) {
    Place(tablet_id, {"ts1", "ts2", "ts3"}, "ts1");
    for (auto& [ts_uuid, replica] : tablets_.at(tablet_id).replicas) {
      replica.current_tier = "ssd";
      replica.target_tier = "ssd";
    }
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  std::map<TabletServerId, int> migrations_per_ts;
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAlterTier) {
      ++migrations_per_ts[decision.to_ts];
    }
  }
  ASSERT_EQ(
      migrations_per_ts, (std::map<TabletServerId, int>{{"ts1", 4}, {"ts2", 4}, {"ts3", 4}}));
  DropTasks();
}

// Each zone must keep one replica of each tablet, so only ts1 (z1) gives replicas to ts4 (z1).
void ClusterBalancerRunTest::MovesReplicasOnlyInsideTheSameZone() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts2"}));
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
  }));
  ASSERT_OK(AddTServer("ts4", "z1"));
  // ts5 is in a zone that the placement does not have.
  ASSERT_OK(AddTServer("ts5", "z9"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{
          {"ts1", 2}, {"ts2", 4}, {"ts3", 4}, {"ts4", 2}, {"ts5", 0}}));
}

// The cluster has a read replica cluster, but the table's own replication info has none.
void ClusterBalancerRunTest::TableWithoutReadReplicasGetsNone() {
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live"));
  ASSERT_OK(AddTServer("ts2", "z2", "live"));
  ASSERT_OK(AddTServer("ts3", "z3", "live"));
  ASSERT_OK(AddTServer("ts4", "z1", "rr"));
  ReplicationInfoPB table_replication_info;
  table_replication_info.mutable_live_replicas()->set_num_replicas(3);
  table_replication_info.mutable_live_replicas()->set_placement_uuid("live");
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1, &table_replication_info));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
}

void ClusterBalancerRunTest::BalancesLeadersWithPreferredZonesForTransactionTables() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_transaction_tables_use_preferred_zones) = true;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(LeaderCounts(), (std::map<TabletServerId, int>{{"ts1", 2}, {"ts2", 2}, {"ts3", 2}}));
}

void ClusterBalancerRunTest::BalancesWithoutGlobalLoadBalancing() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_global_load_balancing) = false;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// Tiered storage is on, but the placement asks for no tier.
void ClusterBalancerRunTest::BalancesWithTieredStorageButNoTier() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// A limit of zero tier migrations stops them. A replica that got a task gets no second one
// while the task is pending or while the tserver has not reported the new target tier.
void ClusterBalancerRunTest::TierMigrationLimitOfZero() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  const auto max_adds = FLAGS_load_balancer_max_concurrent_adds;
  const auto max_removals = FLAGS_load_balancer_max_concurrent_removals;
  const auto max_moves = FLAGS_load_balancer_max_concurrent_moves;
  const auto max_tier_migrations = FLAGS_load_balancer_max_concurrent_tier_migrations;
  const auto set_other_limits = [&](bool zero) {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = zero ? 0 : max_adds;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_removals) =
        zero ? 0 : max_removals;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = zero ? 0 : max_moves;
  };
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());

  // No placement asks for a tier, and the other limits are zero.
  set_other_limits(true /* zero */);
  ASSERT_TRUE(RunBalancer().empty());

  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) = 0;
  ASSERT_TRUE(RunBalancer().empty());
  set_other_limits(false /* zero */);
  ASSERT_TRUE(RunBalancer().empty());

  // ts2 has no "hdd" drive.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) =
      max_tier_migrations;
  ASSERT_EQ(
      RunBalancer(),
      (std::vector<Decision>{
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts1"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts3"}}));

  // ts1 reports the new target tier while its task is still pending.
  auto& replicas = tablets_.at(tablet_ids[0]).replicas;
  replicas.at("ts1").current_tier = "ssd";
  replicas.at("ts1").target_tier = "hdd";
  replicas.at("ts1").tier_state = tserver::TierMigrationStatusPB::IN_PROGRESS;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
  DropTasks();

  // ts3 has not reported the new target tier yet.
  set_other_limits(true /* zero */);
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) = 0;
  ASSERT_TRUE(RunBalancer().empty());
  set_other_limits(false /* zero */);
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tier_migrations) =
      max_tier_migrations;

  // ts1 is done. ts3 reports the target tier without a migration state. ts2 reports a migration
  // to a tier that it has no drive for.
  replicas.at("ts1").current_tier = "hdd";
  replicas.at("ts1").tier_state = tserver::TierMigrationStatusPB::DONE;
  replicas.at("ts3").target_tier = "hdd";
  replicas.at("ts3").tier_state = tserver::TierMigrationStatusPB::NONE;
  replicas.at("ts2").current_tier = "ssd";
  replicas.at("ts2").target_tier = "hdd";
  replicas.at("ts2").tier_state = tserver::TierMigrationStatusPB::IN_PROGRESS;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());

  // ts3 is done too.
  replicas.at("ts3").current_tier = "hdd";
  replicas.at("ts3").tier_state = tserver::TierMigrationStatusPB::DONE;
  ASSERT_OK(Sync());
  ASSERT_TRUE(RunBalancer().empty());
}

// ts3 is not live. Its replica gets no tier migration, also when ts3 is blacklisted.
TEST_F(ClusterBalancerRunTest, DoesNotMigrateReplicaOnDeadTServer) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_tserver_unresponsive_timeout_ms) = 2000;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  auto& ts3_replica = tablets_.at(tablet_ids[0]).replicas.at("ts3");
  ts3_replica.current_tier = "ssd";
  ts3_replica.target_tier = "hdd";
  ts3_replica.tier_state = tserver::TierMigrationStatusPB::IN_PROGRESS;
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  tservers_.at("ts3").sends_heartbeats = false;
  ASSERT_OK(WaitFor([this]() -> Result<bool> {
    RETURN_NOT_OK(Sync());
    return catalog_manager().cluster_balancer()->TEST_IsTServerDead("ts3");
  }, MonoDelta::FromSeconds(30), "The balancer counts ts3 as dead"));
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kAlterTier));
  DropTasks();

  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
  }));
  ASSERT_OK(Sync());
  std::set<TabletServerId> migrated;
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAlterTier) {
      migrated.insert(decision.to_ts);
    }
  }
  ASSERT_EQ(migrated, (std::set<TabletServerId>{"ts1", "ts2"}));
  DropTasks();
}

// The tablet has four replicas and one is removed. That replica gets no tier migration.
void ClusterBalancerRunTest::DoesNotMigrateReplicaThatIsRemoved() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts4", "z1", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  std::set<TabletServerId> removed;
  std::set<TabletServerId> migrated;
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAlterTier) {
      migrated.insert(decision.to_ts);
    } else {
      ASSERT_NE(decision.kind, DecisionKind::kAdd) << decision.ToString();
      removed.insert(decision.from_ts);
    }
  }
  ASSERT_EQ(removed.size(), 1U);
  ASSERT_EQ(migrated.size(), 3U);
  ASSERT_FALSE(migrated.contains(*removed.begin()));

  // The tasks are still pending, so the next run starts no task.
  ASSERT_TRUE(RunBalancer().empty());
  DropTasks();
}

// The read replica on ts4 is not in the live placement, which asks for the tier.
void ClusterBalancerRunTest::DoesNotMigrateReadReplicaForLivePlacement() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    replication_info.mutable_live_replicas()->set_storage_tier("hdd");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "live", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "live", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts4", "z1", "rr", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  tablets_.at(tablet_ids[0]).replicas.at("ts4").member_type = consensus::OBSERVER;
  ASSERT_OK(Sync());
  ASSERT_EQ(
      RunBalancer(),
      (std::vector<Decision>{
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts1"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts2"},
          {DecisionKind::kAlterTier, tablet_ids[0], "hdd", "ts3"}}));
  DropTasks();
}

// The only tserver with an "hdd" drive is blacklisted, so ts4 gets replicas without one.
void ClusterBalancerRunTest::AddsToTServerWithoutTheStorageTierWhenNoTServerHasIt() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 4));
  for (size_t i = 0; i < tablet_ids.size(); ++i) {
    Place(tablet_ids[i], {"ts1", "ts2", "ts3"}, Format("ts$0", i % 3 + 1));
  }
  ASSERT_OK(Sync());
  ASSERT_OK(AddTServer("ts4", "z1", "", {"ssd"}));
  ASSERT_OK(AddTServer("ts5", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts5").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}, {"ts5", 0}}));
}

// A split parent with running children is not moved to balance the load, but it still gets a
// missing replica, and its replica on a blacklisted tserver is removed.
void ClusterBalancerRunTest::SplitParentIsStillRepaired() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 3));
  const auto& parent_id = tablet_ids[0];
  Place(parent_id, {"ts1", "ts2"}, "ts2");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3"}, "ts2");
  Place(tablet_ids[2], {"ts1", "ts2", "ts3"}, "ts3");
  ASSERT_OK(Sync());
  {
    auto parent = ASSERT_RESULT(catalog_manager().GetTabletInfo(parent_id));
    auto lock = parent->LockForWrite();
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[1]);
    lock.mutable_data()->pb.add_split_tablet_ids(tablet_ids[2]);
    lock.Commit();
  }
  const auto has_decision_for_parent = [&parent_id](
      const std::vector<Decision>& decisions, DecisionKind kind) {
    return std::any_of(decisions.begin(), decisions.end(), [&](const Decision& decision) {
      return decision.kind == kind && decision.tablet_id == parent_id;
    });
  };
  auto decisions = RunBalancer();
  ASSERT_TRUE(has_decision_for_parent(decisions, DecisionKind::kAdd)) << AsString(decisions);
  DropTasks();

  // The parent has four replicas, and the one on ts4 still bootstraps.
  Place(parent_id, {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  auto& starting_replica = tablets_.at(parent_id).replicas.at("ts4");
  starting_replica.state = tablet::BOOTSTRAPPING;
  starting_replica.member_type = consensus::PRE_VOTER;
  ASSERT_OK(Sync());
  decisions = RunBalancer();
  ASSERT_FALSE(has_decision_for_parent(decisions, DecisionKind::kAdd)) << AsString(decisions);
  DropTasks();

  // The parent has four running replicas, and ts1 is blacklisted.
  starting_replica.state = tablet::RUNNING;
  starting_replica.member_type = consensus::VOTER;
  ++tablets_.at(parent_id).op_index;
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
  }));
  decisions = RunBalancer();
  ASSERT_TRUE(std::any_of(decisions.begin(), decisions.end(), [&](const Decision& decision) {
    return decision.kind == DecisionKind::kRemove && decision.tablet_id == parent_id &&
           decision.from_ts == "ts1";
  })) << AsString(decisions);
  DropTasks();
}

// A hidden tablet and a split parent whose children do not run are balanced as other tablets.
void ClusterBalancerRunTest::BalancesHiddenTabletAndSplitParentWithoutRunningChildren() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  {
    auto parent = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_ids[0]));
    auto lock = parent->LockForWrite();
    lock.mutable_data()->pb.add_split_tablet_ids("child-that-does-not-run");
    lock.Commit();
  }
  {
    auto hidden = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_ids[1]));
    auto lock = hidden->LockForWrite();
    lock.mutable_data()->pb.set_hide_hybrid_time(1);
    lock.Commit();
  }
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// No tablet has a leader. The balancer still starts to move replicas to the new tserver.
void ClusterBalancerRunTest::MovesReplicasOfTabletsWithoutLeader() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  for (const auto& tablet_id : tablet_ids) {
    tablets_.at(tablet_id).leader = "";
    ++tablets_.at(tablet_id).term;
  }
  ASSERT_OK(Sync());
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts4") << decision.ToString();
  }
  DropTasks();
}

// z1 is the preferred zone for leaders, but ts1 in z1 has no replica that can become leader.
void ClusterBalancerRunTest::DoesNotMoveLeaderToPreferredTServerWithoutReplica() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts2", "ts3", "ts4"}, "ts2");
  Place(tablet_ids[1], {"ts2", "ts3", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    *config->mutable_replication_info()->add_multi_affinitized_leaders()->add_zones() = Zone("z1");
  }));
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kStepDown) {
      ASSERT_NE(decision.to_ts, "ts1") << decision.ToString();
    }
  }
  DropTasks();
}

// All four replicas are on blacklisted tservers. The leader on ts1 steps down, and the balancer
// names no new leader.
void ClusterBalancerRunTest::StepsDownLeaderWhenAllReplicasAreBlacklisted() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(AddTServer("ts5", "z1"));
  ASSERT_OK(AddTServer("ts6", "z2"));
  ASSERT_OK(AddTServer("ts7", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    for (const auto* ts_uuid : {"ts1", "ts2", "ts3", "ts4"}) {
      *config->mutable_server_blacklist()->add_hosts() = tservers_.at(ts_uuid).addr;
    }
  }));
  auto decisions = RunBalancer();
  ASSERT_TRUE(std::any_of(decisions.begin(), decisions.end(), [](const Decision& decision) {
    return decision.kind == DecisionKind::kStepDown && decision.from_ts == "ts1" &&
           decision.to_ts.empty();
  })) << AsString(decisions);
  DropTasks();
}

// The tablet misses a replica, and zone z1 has two replicas with a maximum of one.
// The missing replica goes to z2, and then no tserver can take the extra replica of z1.
void ClusterBalancerRunTest::AddsMissingReplicaWhenAZoneIsAboveItsMaximum() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(ReplicaCounts(), (std::map<TabletServerId, int>{{"ts1", 1}, {"ts2", 1}, {"ts3", 1}}));
}

// ts1 is blacklisted. The tablet misses a replica and z1 is at its maximum of one replica, so
// ts3 in z1 cannot take the replica of ts1.
void ClusterBalancerRunTest::BlacklistedReplicaStaysWhenItsZoneIsAtItsMaximum() {
  ASSERT_NO_FATALS(SetUpUnderReplicatedTablet("z1", [](PlacementInfoPB* placement) {
    AddBlock(placement, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(placement, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
  }));
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kAdd));
  DropTasks();
}

// ts1 (z1) is blacklisted and the only free tserver is in z2. The replica moves to z2.
void ClusterBalancerRunTest::MovesReplicaOffBlacklistedTServerToAnotherZone() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 1}, {"ts3", 1}, {"ts4", 1}}));
}

// ts1 is blacklisted and in a zone that the placement does not have.
void ClusterBalancerRunTest::MovesReplicaOffBlacklistedTServerOutsideThePlacement() {
  ASSERT_OK(AddTServer("ts1", "z9"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 0}, {"ts2", 1}, {"ts3", 1}, {"ts4", 1}}));
}

// ts3 is in a zone that the placement does not have, and no other tserver can take its replica.
void ClusterBalancerRunTest::ReplicaOutsideThePlacementStaysWithoutTarget() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z9"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  auto decisions = RunBalancer();
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kAdd)) << AsString(decisions);
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kRemove)) << AsString(decisions);
  DropTasks();
}

// The first tablet already starts a replica on ts4, so ts4 gets no second replica of it.
void ClusterBalancerRunTest::DoesNotAddTabletToTServerWhereItStarts() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts4"].state = tablet::BOOTSTRAPPING;
  tablet.replicas["ts4"].member_type = consensus::PRE_VOTER;
  ++tablet.op_index;
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
    }
  }
  DropTasks();
}

// A tserver gets no new replica when the data already on its way to it is above the limit.
void ClusterBalancerRunTest::InboundBytesLimitStopsAdds() {
  const auto min_inbound = FLAGS_load_balancer_min_inbound_remote_bootstraps_per_tserver;
  const auto rate_limit = FLAGS_remote_bootstrap_rate_limit_bytes_per_sec;
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  for (auto& [tablet_id, tablet] : tablets_) {
    for (auto& [ts_uuid, replica] : tablet.replicas) {
      replica.size = 1000;
    }
  }
  ASSERT_OK(Sync());
  ASSERT_OK(AddTServer("ts4", "z1"));
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_min_inbound_remote_bootstraps_per_tserver) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_remote_bootstrap_rate_limit_bytes_per_sec) = 1;
  ASSERT_FALSE(HasKind(RunBalancer(), DecisionKind::kAdd));
  DropTasks();

  // With the default rate limit the data on its way is below the limit.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_remote_bootstrap_rate_limit_bytes_per_sec) = rate_limit;
  ASSERT_TRUE(HasKind(RunBalancer(), DecisionKind::kAdd));
  DropTasks();

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_min_inbound_remote_bootstraps_per_tserver) =
      min_inbound;
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(
      ReplicaCounts(),
      (std::map<TabletServerId, int>{{"ts1", 3}, {"ts2", 3}, {"ts3", 3}, {"ts4", 3}}));
}

// Zone z1 has two replicas (on ts3 and ts4) and a maximum of one. One of them moves to ts2.
void ClusterBalancerRunTest::MovesReplicaOutOfZoneAboveItsMaximumToFreeTServer() {
  ASSERT_OK(AddTServer("ts1", "z2"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts3", "ts4"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(BalanceUntilQuiet());
  ASSERT_EQ(ReplicaZones(tablet_ids[0]), (std::multiset<std::string>{"z1", "z2", "z2"}));
}

// All leaders are on ts1. With no adds and no removals allowed, leaders still move.
void ClusterBalancerRunTest::MovesLeadersWhenAddsAndRemovalsAreNotAllowed() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_removals) = 0;
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kStepDown) << decision.ToString();
    ASSERT_EQ(decision.from_ts, "ts1") << decision.ToString();
  }
  DropTasks();
}

// The first tablet has two running replicas and one that starts on ts4. ts4 has the lowest load,
// but it gets no second replica of that tablet.
void ClusterBalancerRunTest::DoesNotMoveTabletToTServerWhereItStarts() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts4"].state = tablet::BOOTSTRAPPING;
  tablet.replicas["ts4"].member_type = consensus::PRE_VOTER;
  ASSERT_OK(Sync());
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAdd && decision.to_ts == "ts4") {
      ASSERT_NE(decision.tablet_id, tablet_ids[0]) << decision.ToString();
    }
  }
  DropTasks();
}

// A remove task is pending for one replica when the placement gets a storage tier. The other
// three replicas are migrated, the removed one is not.
void ClusterBalancerRunTest::MigratesOtherReplicasWhileRemoveIsPending() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts4", "z1", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    config->mutable_replication_info()->mutable_live_replicas()->set_num_replicas(3);
  }));
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U) << AsString(decisions);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kRemove) << decisions[0].ToString();
  const auto removed = decisions[0].from_ts;

  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    config->mutable_replication_info()->mutable_live_replicas()->set_storage_tier("hdd");
  }));
  std::set<TabletServerId> migrated;
  for (const auto& decision : RunBalancer()) {
    ASSERT_EQ(decision.kind, DecisionKind::kAlterTier) << decision.ToString();
    migrated.insert(decision.to_ts);
  }
  ASSERT_EQ(migrated.size(), 3U);
  ASSERT_FALSE(migrated.contains(removed));
  DropTasks();
}

// No tserver of the live placement has an "hdd" drive. ts4 has one, but it is a read replica
// tserver, so ts3 gets the missing replica without the drive.
void ClusterBalancerRunTest::StorageTierCheckDoesNotCountReadReplicaTServer() {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    replication_info.mutable_live_replicas()->set_storage_tier("hdd");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live", {"ssd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "live", {"ssd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "live", {"ssd"}));
  ASSERT_OK(AddTServer("ts4", "z1", "rr", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts4"}, "ts1");
  tablets_.at(tablet_ids[0]).replicas.at("ts4").member_type = consensus::OBSERVER;
  ASSERT_OK(Sync());
  bool added_to_ts3 = false;
  for (const auto& decision : RunBalancer()) {
    if (decision.kind == DecisionKind::kAdd) {
      ASSERT_EQ(decision.to_ts, "ts3") << decision.ToString();
      added_to_ts3 = true;
    }
  }
  ASSERT_TRUE(added_to_ts3);
  DropTasks();
}

// Zone z1 has two live replicas of each tablet (on ts3 and ts4) and a maximum of one. Each tablet
// also has a read replica on ts5 in z1, which is not counted. One live replica moves to ts2.
void ClusterBalancerRunTest::MovesReplicaOutOfZoneAboveItsMaximumWithReadReplica() {
  live_placement_uuid_ = "live";
  // The tservers register after the cluster config names their placement.
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z2", "live"));
  ASSERT_OK(AddTServer("ts2", "z2", "live"));
  ASSERT_OK(AddTServer("ts3", "z1", "live"));
  ASSERT_OK(AddTServer("ts4", "z1", "live"));
  ASSERT_OK(AddTServer("ts5", "z1", "rr"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 6));
  for (const auto& tablet_id : tablet_ids) {
    Place(tablet_id, {"ts1", "ts3", "ts4", "ts5"}, "ts1");
    tablets_.at(tablet_id).replicas.at("ts5").member_type = consensus::OBSERVER;
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(BalanceUntilQuiet());
  auto counts = ReplicaCounts();
  ASSERT_EQ(counts["ts1"], 6);
  ASSERT_EQ(counts["ts2"], 6);
  ASSERT_EQ(counts["ts3"] + counts["ts4"], 6);
  ASSERT_EQ(counts["ts5"], 6);
}

// The tablet has 3 of 5 replicas. ts1 and ts3 are blacklisted, ts3 is also in a zone that the
// placement does not have. No tserver can take a replica, so nothing is added or removed.
void ClusterBalancerRunTest::BlacklistedReplicasOfUnderReplicatedTabletStayWithoutTarget() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z9"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts1").addr;
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts3").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(5);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  auto decisions = RunBalancer();
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kAdd)) << AsString(decisions);
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kRemove)) << AsString(decisions);
  DropTasks();
}

// The master has no tablespace information yet, so the parent table of the tablegroup is
// skipped.
void ClusterBalancerRunTest::SkipsYsqlTableWithoutTablespaceInfo() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  const NamespaceName ns_name = "test_tablegroup_ns";
  CreateNamespaceResponsePB ns_resp;
  ASSERT_OK(CreateNamespace(ns_name, YQL_DATABASE_PGSQL, &ns_resp));
  const auto tablegroup_id = GetPgsqlTablegroupId(12345, 67890);
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_tablegroup_master_only) = true;
  ASSERT_OK(CreateTablegroup(tablegroup_id, ns_resp.id(), ns_name, "" /* tablespace_id */));
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_tablegroup_master_only) = false;
  ASSERT_TRUE(RunBalancer().empty());
}

// The tablet has no read replica yet. The balancer is switched off while the run for the live
// placement is in progress, so the run for the read replica placement does nothing.
TEST_F(ClusterBalancerRunTest, SwitchOffDuringLiveRunSkipsReadReplicaRun) {
  live_placement_uuid_ = "live";
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& replication_info = *config->mutable_replication_info();
    replication_info.mutable_live_replicas()->set_num_replicas(3);
    replication_info.mutable_live_replicas()->set_placement_uuid("live");
    auto& read_replicas = *replication_info.add_read_replicas();
    read_replicas.set_num_replicas(1);
    read_replicas.set_placement_uuid("rr");
  }));
  ASSERT_OK(AddTServer("ts1", "z1", "live"));
  ASSERT_OK(AddTServer("ts2", "z2", "live"));
  ASSERT_OK(AddTServer("ts3", "z3", "live"));
  ASSERT_OK(AddTServer("ts4", "z1", "rr"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 2000;
  std::thread switch_off([] {
    SleepFor(MonoDelta::FromMilliseconds(500));
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_load_balancing) = false;
  });
  auto decisions = RunBalancer();
  switch_off.join();
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 0;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_load_balancing) = true;
  decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U) << AsString(decisions);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kAdd);
  ASSERT_EQ(decisions[0].to_ts, "ts4");
  DropTasks();
}

// Zone z1 has a maximum of one replica and two replicas that start (on ts3 and ts4). A replica
// is added on ts2 in z2.
void ClusterBalancerRunTest::AddsReplicaWhenZoneAboveItsMaximumHasOnlyStartingReplicas() {
  ASSERT_OK(AddTServer("ts1", "z2"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1"}, "ts1");
  auto& tablet = tablets_.at(tablet_ids[0]);
  for (const auto* ts_uuid : {"ts3", "ts4"}) {
    tablet.replicas[ts_uuid].state = tablet::BOOTSTRAPPING;
    tablet.replicas[ts_uuid].member_type = consensus::PRE_VOTER;
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U) << AsString(decisions);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kAdd);
  ASSERT_EQ(decisions[0].to_ts, "ts2");
  DropTasks();
}

// One tablet already starts a replica and the limit of starting tablets is 1. The second tablet
// misses a replica, but gets none.
void ClusterBalancerRunTest::StartingTabletLimitStopsAddOfMissingReplica() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts3"].state = tablet::BOOTSTRAPPING;
  tablet.replicas["ts3"].member_type = consensus::PRE_VOTER;
  Place(tablet_ids[1], {"ts1", "ts2"}, "ts2");
  ASSERT_OK(Sync());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps) = 1;
  auto decisions = RunBalancer();
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kAdd)) << AsString(decisions);
  DropTasks();
}

// No tablet has a leader and every tserver is on the leader blacklist. No leader moves.
void ClusterBalancerRunTest::NoLeaderMoveWhenAllTServersAreLeaderBlacklistedWithoutLeaders() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts2", "ts3"}));
  for (const auto& tablet_id : tablet_ids) {
    tablets_.at(tablet_id).leader = "";
    ++tablets_.at(tablet_id).term;
  }
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    for (const auto& [ts_uuid, tserver] : tservers_) {
      *config->mutable_leader_blacklist()->add_hosts() = tserver.addr;
    }
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// A remove task is pending for a replica that became the leader after the task started. The next
// run starts no second remove and no add.
void ClusterBalancerRunTest::PendingRemoveOfReplicaThatBecameLeader() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    config->mutable_replication_info()->mutable_live_replicas()->set_num_replicas(3);
  }));
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U) << AsString(decisions);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kRemove) << decisions[0].ToString();

  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.leader = decisions[0].from_ts;
  ++tablet.term;
  ASSERT_OK(Sync());
  decisions = RunBalancer();
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kRemove)) << AsString(decisions);
  ASSERT_FALSE(HasKind(decisions, DecisionKind::kAdd)) << AsString(decisions);
  DropTasks();
}

// The placement has a zone without tservers and without a minimum. The cluster stays as it is.
void ClusterBalancerRunTest::PlacementWithEmptyZoneWithoutMinimum() {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3"}));
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z3", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z9", 0 /* min_replicas */);
  }));
  ASSERT_TRUE(RunBalancer().empty());
}

// A new tserver registers on the address of ts3. The tablets still have replicas on ts3, which
// the master no longer lists. The table is skipped.
TEST_F(ClusterBalancerRunTest, ReplicaOnReplacedTServerSkipsTable) {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts1", "ts1"}));
  ASSERT_OK(ReplaceTServer("ts3", "ts3b"));
  ASSERT_TRUE(RunBalancer().empty());
}

// An add to ts3 is pending when a new tserver registers on the address of ts3. The table is
// skipped: the second tablet gets no replica.
TEST_F(ClusterBalancerRunTest, PendingAddToReplacedTServerSkipsTable) {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2"}, "ts2");
  ASSERT_OK(Sync());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 1;
  auto decisions = RunBalancer();
  ASSERT_FALSE(decisions.empty());
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAdd) << decision.ToString();
    ASSERT_EQ(decision.to_ts, "ts3") << decision.ToString();
  }

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 10;
  ASSERT_OK(ReplaceTServer("ts3", "ts3b"));
  ASSERT_TRUE(RunBalancer().empty());
  DropTasks();
}

// ts3 is live when the run reads the tserver list and is marked as not live before the run
// looks for a target. The tablet that misses a replica gets none on ts3.
TEST_F(ClusterBalancerRunTest, TServerThatDiesDuringRunGetsNoReplica) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_tserver_unresponsive_timeout_ms) = 2000;
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z3"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2"}, "ts2");
  ASSERT_OK(Sync());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 1;
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions.size(), 1U) << AsString(decisions);
  ASSERT_EQ(decisions[0].kind, DecisionKind::kAdd);
  ASSERT_EQ(decisions[0].to_ts, "ts3");

  // The run sleeps after it counted the pending add. During the sleep a master background task
  // marks ts3 as not live. ts1 and ts2 send heartbeats until the run ends.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_adds) = 10;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms) = 8000;
  ASSERT_OK(Sync());
  tservers_.at("ts3").sends_heartbeats = false;
  auto ts3_desc = ASSERT_RESULT(mini_master_->master()->ts_manager()->LookupTSByUUID("ts3"));
  ASSERT_TRUE(ts3_desc->IsLive());
  Status heartbeat_status;
  std::atomic<bool> run_ended{false};
  std::thread heartbeats([this, &run_ended, &heartbeat_status] {
    while (heartbeat_status.ok() && !run_ended) {
      heartbeat_status = Sync();
      SleepFor(MonoDelta::FromMilliseconds(100));
    }
  });
  decisions = RunBalancer();
  run_ended = true;
  heartbeats.join();
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms) = 0;
  ASSERT_OK(heartbeat_status);
  ASSERT_FALSE(ts3_desc->IsLive());
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);
  DropTasks();
}

// A tablet is split after the run copied the tablet map. The run finds the two child tablets in
// the table, but not in its copy, and skips them. The next run handles them.
TEST_F(ClusterBalancerRunTest, SkipsTabletsCreatedAfterRunStarted) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts4", "z1", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  const auto parent_id = tablet_ids[0];
  // ts1 gets the leaders of both children, so only a child is a candidate for a leader move.
  Place(parent_id, {"ts1", "ts2", "ts3"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  // During the sleep at the start of the run, the master creates the child tablets and the
  // tservers report 4 replicas of each child.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 3000;
  Status split_status;
  std::vector<TabletId> child_ids;
  std::thread split([this, &parent_id, &split_status, &child_ids] {
    SleepFor(MonoDelta::FromMilliseconds(500));
    split_status = [&]() -> Status {
      auto parent = VERIFY_RESULT(catalog_manager().GetTabletInfo(parent_id));
      RETURN_NOT_OK(catalog_manager().TEST_SplitTablet(parent, 32768 /* split_hash_code */));
      {
        auto lock = parent->LockForRead();
        child_ids.assign(
            lock->pb.split_tablet_ids().begin(), lock->pb.split_tablet_ids().end());
      }
      for (const auto& child_id : child_ids) {
        tablets_[child_id];
        Place(child_id, {"ts1", "ts2", "ts3", "ts4"}, "ts1");
      }
      return Sync();
    }();
  });
  auto decisions = RunBalancer();
  split.join();
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 0;
  ASSERT_OK(split_status);
  ASSERT_EQ(child_ids.size(), 2U);
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);

  decisions = RunBalancer();
  ASSERT_TRUE(std::ranges::any_of(decisions, [&child_ids](const Decision& decision) {
    return std::ranges::find(child_ids, decision.tablet_id) != child_ids.end();
  })) << AsString(decisions);
  DropTasks();
}

// The replica on the blacklisted ts4 is in the config but has not started. The balancer sends
// the remove, then finds no running replica on ts4 in its state and ends the table's removes.
void ClusterBalancerRunTest::RemovesNotStartedReplicaFromBlacklistedTServer() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts4"].state = tablet::NOT_STARTED;
  ++tablet.op_index;
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts4").addr;
  }));
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_EQ(
      decisions, (std::vector<Decision>{{DecisionKind::kRemove, tablet_ids[0], "ts4", ""}}))
      << AsString(decisions);
  DropTasks();
}

// A tablet is split after the run copied the tablet map. Each child has two replicas in z1,
// which has a maximum of one. The run skips the children, the next run adds a replica in z2.
TEST_F(ClusterBalancerRunTest, SkipsTabletAboveZoneMaximumCreatedAfterRunStarted) {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z1"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  const auto parent_id = tablet_ids[0];
  Place(parent_id, {"ts1", "ts2", "ts4"}, "ts2");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 3000;
  Status split_status;
  std::vector<TabletId> child_ids;
  std::thread split([this, &parent_id, &split_status, &child_ids] {
    SleepFor(MonoDelta::FromMilliseconds(500));
    split_status = [&]() -> Status {
      auto parent = VERIFY_RESULT(catalog_manager().GetTabletInfo(parent_id));
      RETURN_NOT_OK(catalog_manager().TEST_SplitTablet(parent, 32768 /* split_hash_code */));
      {
        auto lock = parent->LockForRead();
        child_ids.assign(
            lock->pb.split_tablet_ids().begin(), lock->pb.split_tablet_ids().end());
      }
      for (const auto& child_id : child_ids) {
        tablets_[child_id];
        Place(child_id, {"ts1", "ts2", "ts3"}, "ts1");
      }
      return Sync();
    }();
  });
  auto decisions = RunBalancer();
  split.join();
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_ms) = 0;
  ASSERT_OK(split_status);
  ASSERT_EQ(child_ids.size(), 2U);
  for (const auto& decision : decisions) {
    ASSERT_TRUE(std::ranges::find(child_ids, decision.tablet_id) == child_ids.end())
        << decision.ToString();
  }

  decisions = RunBalancer();
  ASSERT_TRUE(std::ranges::any_of(decisions, [&child_ids](const Decision& decision) {
    return decision.kind == DecisionKind::kAdd && decision.to_ts == "ts4" &&
           std::ranges::find(child_ids, decision.tablet_id) != child_ids.end();
  })) << AsString(decisions);
  DropTasks();
}

// The failed step downs in favor of ts2 and ts3 are recent when the run reads them and older
// than the retry interval when the run looks for a leader move. The run still moves no leader.
void ClusterBalancerRunTest::DoesNotMoveLeaderWhenStepDownFailureGetsOldDuringRun() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1", "ts1", "ts1", "ts1"}));
  // The step down of the first run stays pending, so the second run sleeps.
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 1;
  auto first_run = RunBalancer();
  ASSERT_TRUE(HasKind(first_run, DecisionKind::kStepDown)) << AsString(first_run);
  ASSERT_OK(Sync());
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_load_balancer_max_concurrent_moves) = 100;
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_min_leader_stepdown_retry_interval_ms) = 5000;
  for (const auto& tablet_id : tablet_ids) {
    auto tablet = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_id));
    tablet->RegisterLeaderStepDownFailure("ts2", MonoDelta::FromMilliseconds(3000));
    tablet->RegisterLeaderStepDownFailure("ts3", MonoDelta::FromMilliseconds(3000));
  }
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms) = 3000;
  auto decisions = RunBalancer();
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms) = 0;
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);
  DropTasks();
}

// z1 has a maximum of one replica and two replicas that start (ts1, ts2). The remove from the
// blacklisted ts4 is pending. The only running replica, on ts3, is in no placement block.
void ClusterBalancerRunTest::AddsReplicaWhenOnlyRunningReplicaIsOutsideThePlacement() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z1"));
  ASSERT_OK(AddTServer("ts3", "z9"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts3");
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts4").addr;
  }));
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_EQ(
      decisions, (std::vector<Decision>{{DecisionKind::kRemove, tablet_ids[0], "ts4", ""}}))
      << AsString(decisions);

  // The remove stays pending.
  ASSERT_OK(AddTServer("ts5", "z2"));
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(4);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */, 1 /* max_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts1"].state = tablet::NOT_STARTED;
  tablet.replicas["ts2"].state = tablet::NOT_STARTED;
  ASSERT_OK(Sync());
  decisions = RunBalancer();
  ASSERT_EQ(decisions, (std::vector<Decision>{{DecisionKind::kAdd, tablet_ids[0], "", "ts5"}}))
      << AsString(decisions);
  DropTasks();
}

// After the removes from the blacklisted ts4, the only possible move is from ts3 to ts5. ts3
// is in no placement block, so the balancer does not move its replicas.
void ClusterBalancerRunTest::DoesNotMoveReplicaFromTServerOutsideThePlacement() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z2"));
  ASSERT_OK(AddTServer("ts3", "z9"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  ASSERT_OK(AddTServer("ts5", "z1"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 2));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  Place(tablet_ids[1], {"ts1", "ts2", "ts3", "ts4"}, "ts2");
  for (const auto& tablet_id : tablet_ids) {
    tablets_.at(tablet_id).replicas["ts1"].should_disable_lb_move = true;
  }
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts4").addr;
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 1 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 1 /* min_replicas */);
  }));
  ASSERT_OK(Sync());
  std::vector<Decision> expected{
      {DecisionKind::kRemove, tablet_ids[0], "ts4", ""},
      {DecisionKind::kRemove, tablet_ids[1], "ts4", ""}};
  std::sort(expected.begin(), expected.end());
  auto decisions = RunBalancer();
  ASSERT_EQ(decisions, expected) << AsString(decisions);
  DropTasks();
}

// The table's placement has minimums of 2 + 2 with a replication factor of 3. AlterTable on a
// YCQL table accepts this. No replica can be removed from the tablet with 4 replicas.
void ClusterBalancerRunTest::KeepsReplicasWhenZoneMinimumsAreAboveReplicationFactor() {
  ASSERT_OK(AddTServer("ts1", "z1"));
  ASSERT_OK(AddTServer("ts2", "z1"));
  ASSERT_OK(AddTServer("ts3", "z2"));
  ASSERT_OK(AddTServer("ts4", "z2"));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3", "ts4"}, "ts1");
  {
    auto lock = tables_[0]->LockForWrite();
    auto& live_replicas =
        *lock.mutable_data()->pb.mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    AddBlock(&live_replicas, "z1", 2 /* min_replicas */);
    AddBlock(&live_replicas, "z2", 2 /* min_replicas */);
    lock.Commit();
  }
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);
}

void ClusterBalancerRunTest::LeaderMoveWithSecondLeaderReplicaOnTs2() {
  CheckLeaderMoveWithTwoLeaderReplicas("ts1", "ts2");
}

void ClusterBalancerRunTest::LeaderMoveWithSecondLeaderReplicaOnTs1() {
  CheckLeaderMoveWithTwoLeaderReplicas("ts2", "ts1");
}

// The running replica on ts4 has an unknown member type. The balancer skips the table.
void ClusterBalancerRunTest::SkipsTableWithRunningReplicaOfUnknownMemberType() {
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts4"].member_type = consensus::UNKNOWN_MEMBER_TYPE;
  ++tablet.op_index;
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);
}

// The add on ts4 is still pending when ts4 reports the replica as running and is blacklisted.
// The remove hits a DFATAL log, so the case runs in release builds only.
TEST_F(ClusterBalancerRunTest, YB_RELEASE_ONLY_TEST(RemovesReplicaThatIsRunningAndStarting)) {
  ASSERT_OK(SetUpThreeTServers({"ts1", "ts2", "ts3", "ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  auto first_run = RunBalancer();
  auto add = std::ranges::find_if(first_run, [](const Decision& decision) {
    return decision.kind == DecisionKind::kAdd && decision.to_ts == "ts4";
  });
  ASSERT_TRUE(add != first_run.end()) << AsString(first_run);
  const auto tablet_id = add->tablet_id;
  auto& tablet = tablets_.at(tablet_id);
  tablet.replicas["ts4"];
  ++tablet.op_index;
  ASSERT_OK(ChangeClusterConfig([this](SysClusterConfigEntryPB* config) {
    *config->mutable_server_blacklist()->add_hosts() = tservers_.at("ts4").addr;
  }));
  ASSERT_OK(Sync());
  auto decisions = RunBalancer();
  ASSERT_TRUE(std::ranges::find(decisions, Decision{DecisionKind::kRemove, tablet_id, "ts4", ""}) !=
              decisions.end()) << AsString(decisions);
  DropTasks();
}

// Runs an action once, in the thread that reaches the sync point, and then lets it continue.
class SyncPointAction {
 public:
  SyncPointAction(const std::string& point, std::function<void()> action) {
    sync_point_->SetCallBack(point, [this, action = std::move(action)](void*) {
      if (!fired_.exchange(true)) {
        action();
      }
    });
    sync_point_->EnableProcessing();
  }

  bool fired() const { return fired_; }

 private:
  std::atomic<bool> fired_{false};
  // Declared last, so that it removes the callback before fired_ goes away.
  SyncPointScope sync_point_;
};

const char* const kAnalysisDone = "ClusterLoadBalancer::RunClusterBalancer:AnalysisDone";

// Cases that change the master's state in the middle of a balancer run.
class ClusterBalancerRunHookTest : public ClusterBalancerRunTest {
 protected:
  // The tserver registers again with the same uuid in another zone.
  Status MoveTServerToZone(const TabletServerId& uuid, const std::string& zone) {
    auto& ts = tservers_.at(uuid);
    ts.cloud_info = Zone(zone);
    ts.registered = false;
    ++ts.instance_seqno;
    return SendHeartbeat(&ts);
  }

  // ts1..ts3 in z1..z3 hold the tablets, ts4 in z1 is empty. The placement has one block per zone.
  Result<std::vector<TabletId>> SetUpZoneBlocksWithEmptyTs4(int num_tablets) {
    std::vector<TabletServerId> leaders;
    for (int i = 0; i < num_tablets; ++i) {
      leaders.push_back(Format("ts$0", i % 3 + 1));
    }
    auto tablet_ids = VERIFY_RESULT(SetUpThreeTServers(leaders));
    RETURN_NOT_OK(AddTServer("ts4", "z1"));
    RETURN_NOT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
      auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
      live_replicas.set_num_replicas(3);
      AddBlock(&live_replicas, "z1", 1);
      AddBlock(&live_replicas, "z2", 1);
      AddBlock(&live_replicas, "z3", 1);
    }));
    return tablet_ids;
  }

  Status BlacklistTServer(const TabletServerId& uuid) {
    return ChangeClusterConfig([this, &uuid](SysClusterConfigEntryPB* config) {
      *config->mutable_server_blacklist()->add_hosts() = tservers_.at(uuid).addr;
    });
  }
};

// ts4 registers and gets a running replica after the run read the tserver list. The tier step
// sees the replica and skips it.
TEST_F(ClusterBalancerRunHookTest, TierStepSkipsReplicaOnTServerAddedDuringRun) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  Status hook_status;
  SyncPointAction hook(kAnalysisDone, [this, &tablet_ids, &hook_status] {
    hook_status = AddTServer("ts4", "z1", "", {"ssd", "hdd"});
    if (hook_status.ok()) {
      auto& tablet = tablets_.at(tablet_ids[0]);
      tablet.replicas["ts4"];
      ++tablet.op_index;
      hook_status = Sync();
    }
  });
  auto decisions = RunBalancer();
  ASSERT_TRUE(hook.fired());
  ASSERT_OK(hook_status);
  ASSERT_EQ(decisions.size(), 3U) << AsString(decisions);
  for (const auto& decision : decisions) {
    ASSERT_EQ(decision.kind, DecisionKind::kAlterTier) << decision.ToString();
    ASSERT_NE(decision.to_ts, "ts4") << decision.ToString();
  }
  DropTasks();
}

// The blacklisted ts1 moves to a zone outside the placement after the analysis. The balancer
// still replaces its replica with one on ts4.
TEST_F(ClusterBalancerRunHookTest, ReplacesBlacklistedReplicaWhenSourceLeavesPlacementDuringRun) {
  auto tablet_ids = ASSERT_RESULT(SetUpZoneBlocksWithEmptyTs4(1));
  ASSERT_OK(BlacklistTServer("ts1"));
  ASSERT_OK(Sync());

  Status hook_status;
  SyncPointAction hook(kAnalysisDone, [this, &hook_status] {
    hook_status = MoveTServerToZone("ts1", "z9");
  });
  auto decisions = RunBalancer();
  ASSERT_TRUE(hook.fired());
  ASSERT_OK(hook_status);
  const Decision add_on_ts4{DecisionKind::kAdd, tablet_ids[0], "", "ts4"};
  ASSERT_TRUE(std::ranges::find(decisions, add_on_ts4) != decisions.end()) << AsString(decisions);
  DropTasks();
}

// ts4 moves to a zone outside the placement after the balancer accepted it as the target for
// the replica of the blacklisted ts1. The balancer still adds the replica on ts4.
TEST_F(ClusterBalancerRunHookTest, ReplacesBlacklistedReplicaWhenTargetLeavesPlacementDuringRun) {
  auto tablet_ids = ASSERT_RESULT(SetUpZoneBlocksWithEmptyTs4(1));
  ASSERT_OK(BlacklistTServer("ts1"));
  ASSERT_OK(Sync());

  // ts4 is the first tserver that can take the replica.
  Status hook_status;
  SyncPointAction hook(
      "PerTableLoadState::CanSelectWrongPlacementReplicaToMove:TargetAccepted",
      [this, &hook_status] {
    hook_status = MoveTServerToZone("ts4", "z9");
  });
  auto decisions = RunBalancer();
  ASSERT_TRUE(hook.fired());
  ASSERT_OK(hook_status);
  const Decision add_on_ts4{DecisionKind::kAdd, tablet_ids[0], "", "ts4"};
  ASSERT_TRUE(std::ranges::find(decisions, add_on_ts4) != decisions.end()) << AsString(decisions);
  DropTasks();
}

// ts4 moves to a zone outside the placement after the balancer listed the tablets it can move
// to ts4. ts4 gets no replica.
TEST_F(ClusterBalancerRunHookTest, DoesNotMoveReplicaToTServerThatLeavesPlacementDuringRun) {
  ASSERT_OK(SetUpZoneBlocksWithEmptyTs4(6));
  ASSERT_OK(Sync());

  // The first tserver that the balancer tries as the target of a move is the empty ts4.
  Status hook_status;
  SyncPointAction hook(
      "ClusterLoadBalancer::GetTabletToMove:TabletsFiltered", [this, &hook_status] {
    hook_status = MoveTServerToZone("ts4", "z9");
  });
  auto decisions = RunBalancer();
  ASSERT_TRUE(hook.fired());
  ASSERT_OK(hook_status);
  for (const auto& decision : decisions) {
    ASSERT_NE(decision.to_ts, "ts4") << decision.ToString();
  }
  DropTasks();
}

// The master cannot start the AlterTabletTier task of the first replica. The balancer stops the
// tier step for the table, so the other two replicas get no task.
TEST_F(ClusterBalancerRunHookTest, StopsTierStepOfTableWhenTaskCannotStart) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_tiered_storage) = true;
  ASSERT_OK(AddTServer("ts1", "z1", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts2", "z2", "", {"ssd", "hdd"}));
  ASSERT_OK(AddTServer("ts3", "z3", "", {"ssd", "hdd"}));
  auto tablet_ids = ASSERT_RESULT(CreateTestTable("test_table", 1));
  Place(tablet_ids[0], {"ts1", "ts2", "ts3"}, "ts1");
  ASSERT_OK(Sync());
  ASSERT_OK(ChangeClusterConfig([](SysClusterConfigEntryPB* config) {
    auto& live_replicas = *config->mutable_replication_info()->mutable_live_replicas();
    live_replicas.set_num_replicas(3);
    live_replicas.set_storage_tier("hdd");
  }));

  // The thread pool that runs the master's tasks accepts no work after Shutdown.
  catalog_manager().AsyncTaskPool()->Shutdown();
  auto decisions = RunBalancer();
  ASSERT_LE(decisions.size(), 1U) << AsString(decisions);
}

// A short lease time, so that the master can remove a tserver soon after its last heartbeat.
class ClusterBalancerRunRemovedTServerTest : public ClusterBalancerRunHookTest {
 protected:
  void SetUp() override {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_xcluster_guarded_lease_duration_ms) = 1000;
    ClusterBalancerRunHookTest::SetUp();
  }
};

// The master removes ts4 while it handles the report that adds a replica on ts4. The replica
// stays in the tablet's replica map without a tserver, and the balancer skips it.
TEST_F(ClusterBalancerRunRemovedTServerTest, SkipsReplicaOfRemovedTServer) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_tserver_unresponsive_timeout_ms) = 2000;
  auto tablet_ids = ASSERT_RESULT(SetUpThreeTServers({"ts1"}));
  ASSERT_OK(AddTServer("ts4", "z1"));
  ASSERT_OK(BlacklistTServer("ts4"));
  tservers_.at("ts4").sends_heartbeats = false;

  // The master removes only a tserver that is not live and has no lease.
  auto* ts_manager = mini_master_->master()->ts_manager();
  std::weak_ptr<TSDescriptor> ts4_desc;
  bool removable = false;
  for (int i = 0; i < 150 && !removable; ++i) {
    SleepFor(MonoDelta::FromMilliseconds(200));
    ASSERT_OK(Sync());
    auto desc = ASSERT_RESULT(ts_manager->LookupTSByUUID("ts4"));
    ts4_desc = desc;
    removable = !desc->IsLive() && !desc->MaybeHasXClusterGuardedLease() &&
                ASSERT_RESULT(catalog_manager().cluster_balancer()->TEST_IsTServerDead("ts4"));
  }
  ASSERT_TRUE(removable);

  // ts5 never registered. The master finds that when it reads the new peer list, after it looked
  // up ts4 and before it stores the new replica map.
  auto& ts5 = tservers_["ts5"];
  ts5.uuid = "ts5";
  ts5.addr = MakeHostPortPB("127.0.0.1", 20005);
  ts5.cloud_info = Zone("z1");
  ts5.sends_heartbeats = false;
  auto& tablet = tablets_.at(tablet_ids[0]);
  tablet.replicas["ts4"];
  tablet.replicas["ts5"];
  ++tablet.op_index;

  Status hook_status = STATUS(IllegalState, "The hook did not run");
  {
    SyncPointAction hook(
        "MasterHeartbeatServiceImpl::UpdateTabletReplicasAfterConfigChange:TServerNotFound",
        [this, &hook_status] {
      hook_status = cluster_client_->RemoveTabletServer("ts4");
    });
    ASSERT_OK(Sync());
    ASSERT_TRUE(hook.fired());
  }
  ASSERT_OK(hook_status);
  ASSERT_TRUE(ts4_desc.expired());
  auto tablet_info = ASSERT_RESULT(catalog_manager().GetTabletInfo(tablet_ids[0]));
  ASSERT_TRUE(tablet_info->GetReplicaLocations()->contains("ts4"));

  auto decisions = RunBalancer();
  ASSERT_TRUE(decisions.empty()) << AsString(decisions);
}

} // namespace yb::master
