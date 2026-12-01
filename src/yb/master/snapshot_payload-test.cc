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

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "yb/common/common.pb.h"
#include "yb/common/schema.h"
#include "yb/common/snapshot.h"

#include "yb/consensus/metadata.pb.h"

#include "yb/docdb/docdb.pb.h"
#include "yb/dockv/value_type.h"

#include "yb/master/catalog_entity_info.pb.h"
#include "yb/master/catalog_manager.h"
#include "yb/master/master_backup.pb.h"
#include "yb/master/snapshot_coordinator_context.h"
#include "yb/master/snapshot_state.h"
#include "yb/master/sys_catalog.h"

#include "yb/tserver/backup.pb.h"

#include "yb/util/flags/auto_flags.h"
#include "yb/util/format.h"
#include "yb/util/pb_util.h"
#include "yb/util/scope_exit.h"
#include "yb/util/status.h"
#include "yb/util/test_macros.h"
#include "yb/util/test_util.h"

DECLARE_bool(snapshot_prune_unused_sys_catalog_fields);

namespace yb::master {

namespace {

class StubSnapshotCoordinatorContext : public SnapshotCoordinatorContext {
 public:
  StubSnapshotCoordinatorContext() : schema_(SysCatalogTable::BuildTableSchema()) {}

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
  Result<size_t> GetNumLiveTServersForActiveCluster() override { return 3; }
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

SysTabletsEntryPB MakeFullTabletEntry(const std::string& table_id, int idx) {
  SysTabletsEntryPB pb;
  pb.set_table_id(table_id);
  pb.set_state(SysTabletsEntryPB::RUNNING);
  pb.set_state_msg("Tablet running normally");
  pb.set_colocated(idx == 0);
  pb.add_table_ids(table_id);
  pb.add_table_ids(Format("extra-table-$0", idx));
  pb.set_split_depth(2);
  pb.set_split_parent_tablet_id("00000000000000000000000000000001");
  pb.add_split_tablet_ids("00000000000000000000000000000002");
  pb.set_hide_hybrid_time(123456);
  pb.add_retained_by_snapshot_schedules("sched-1");
  pb.set_hosted_tables_mapped_by_parent_id(true);
  pb.set_created_by_clone(true);
  (*pb.mutable_backfilled_until())["idx-1"] = "key-1";
  (*pb.mutable_backfilled_rows())["job-1"] = 42;

  auto* part = pb.mutable_partition();
  part->set_partition_key_start(Format("start-$0", idx));
  part->set_partition_key_end(Format("end-$0", idx));
  part->add_hash_buckets(idx);

  auto* cstate = pb.mutable_committed_consensus_state();
  cstate->set_current_term(12);
  cstate->set_leader_uuid("11111111111111111111111111111111");
  auto* config = cstate->mutable_config();
  config->set_committed_op_index(500);
  for (int p = 0; p < 3; ++p) {
    auto* peer = config->add_peers();
    peer->set_permanent_uuid(Format("1111111111111111111111111111111$0", p));
    peer->set_member_type(consensus::PeerMemberType::VOTER);
    auto* priv = peer->add_last_known_private_addr();
    priv->set_host(Format("tserver-$0.region-$1.example.com", p, p));
    priv->set_port(9100);
    auto* bcast = peer->add_last_known_broadcast_addr();
    bcast->set_host(Format("tserver-$0-pub.region-$1.example.com", p, p));
    bcast->set_port(9100);
    auto* cloud = peer->mutable_cloud_info();
    cloud->set_placement_cloud("cloud-1");
    cloud->set_placement_region(Format("region-$0", p));
    cloud->set_placement_zone(Format("region-$0-a", p));
  }
  return pb;
}

SysTablesEntryPB MakeFullTableEntry(const std::string& ns_id, const std::string& table_name) {
  SysTablesEntryPB pb;
  pb.set_name(table_name);
  pb.set_version(7);
  pb.set_table_type(TableType::PGSQL_TABLE_TYPE);
  pb.set_namespace_id(ns_id);
  pb.set_namespace_name("test_db");
  pb.set_state(SysTablesEntryPB::RUNNING);
  pb.set_state_msg("Running");
  pb.set_next_column_id(16);
  pb.set_colocated(true);
  pb.set_parent_table_id("00000000000000000000000000000099");
  pb.set_pg_table_id("00000000000000000000000000000088");
  pb.set_is_matview(false);
  pb.set_indexed_table_id("00000000000000000000000000000077");
  pb.set_is_local_index(false);
  pb.set_is_unique_index(true);
  pb.mutable_replication_info()->mutable_live_replicas()->set_num_replicas(3);
  pb.mutable_partition_schema()->set_hash_schema(PartitionSchemaPB::MULTI_COLUMN_HASH_SCHEMA);

  auto* schema = pb.mutable_schema();
  for (int c = 0; c < 12; ++c) {
    auto* col = schema->add_columns();
    col->set_id(c);
    col->set_name(Format("col_$0", c));
    col->mutable_type()->set_main(PersistentDataType::STRING);
  }
  auto* idx = pb.add_indexes();
  idx->set_table_id("00000000000000000000000000000055");
  idx->set_indexed_table_id("00000000000000000000000000000044");
  *pb.mutable_index_info() = *idx;
  auto* verifier = pb.add_ysql_ddl_txn_verifier_state();
  verifier->set_contains_create_table_op(true);

  // Runtime-only and duplicate bloat fields that must be stripped.
  *pb.mutable_fully_applied_schema() = *schema;
  pb.set_fully_applied_schema_version(6);
  *pb.add_fully_applied_indexes() = *idx;
  *pb.mutable_fully_applied_index_info() = *idx;
  auto* bf = pb.add_backfill_jobs();
  *bf->add_indexes() = *idx;
  pb.mutable_xcluster_table_info()->set_xcluster_source_table_id("src-table-1");
  pb.set_xcluster_pending_wal_anchor_deletion_source_table_id("src-table-2");
  pb.mutable_transaction()->set_transaction_id("0123456789abcdef");
  pb.mutable_online_schema_change_job()->set_pg_job_id(99);
  pb.add_hosted_stateful_services(StatefulServiceKind::PG_CRON_LEADER);
  pb.set_last_full_compaction_request_time(98765);
  pb.set_table_backfill_pin_job_id(123);
  pb.set_updates_only_index_permissions(true);
  pb.set_hide_state(SysTablesEntryPB::VISIBLE);
  pb.set_hide_hybrid_time(45678);

  return pb;
}

} // namespace

class SnapshotPayloadTest : public YBTest {
 protected:
  StubSnapshotCoordinatorContext context_;
};

TEST_F(SnapshotPayloadTest, PruneSysTabletEntryStripsConsensusStateAndRuntimeFields) {
  const std::string table_id = "00000000000000000000000000001000";
  const SysTabletsEntryPB full = MakeFullTabletEntry(table_id, /* idx= */ 0);
  const SysTabletsEntryPB pruned = PruneSysTabletEntryForSnapshot(full);

  // Required and backup/import-consumed fields are preserved verbatim.
  ASSERT_EQ(pruned.table_id(), full.table_id());
  ASSERT_TRUE(pruned.has_state());
  ASSERT_EQ(pruned.state(), full.state());
  ASSERT_TRUE(pruned.has_partition());
  ASSERT_EQ(pruned.partition().partition_key_start(), full.partition().partition_key_start());
  ASSERT_EQ(pruned.partition().partition_key_end(), full.partition().partition_key_end());
  ASSERT_EQ(pruned.partition().hash_buckets_size(), 1);
  ASSERT_EQ(pruned.partition().hash_buckets(0), 0);
  ASSERT_TRUE(pruned.has_colocated());
  ASSERT_EQ(pruned.colocated(), full.colocated());

  // Runtime/consensus/split/backfill fields are stripped.
  ASSERT_FALSE(pruned.has_committed_consensus_state());
  ASSERT_FALSE(pruned.has_state_msg());
  ASSERT_EQ(pruned.table_ids_size(), 0);
  ASSERT_FALSE(pruned.has_split_depth());
  ASSERT_FALSE(pruned.has_split_parent_tablet_id());
  ASSERT_EQ(pruned.split_tablet_ids_size(), 0);
  ASSERT_FALSE(pruned.has_hide_hybrid_time());
  ASSERT_EQ(pruned.retained_by_snapshot_schedules_size(), 0);
  ASSERT_FALSE(pruned.has_hosted_tables_mapped_by_parent_id());
  ASSERT_FALSE(pruned.has_created_by_clone());
  ASSERT_EQ(pruned.backfilled_until_size(), 0);
  ASSERT_EQ(pruned.backfilled_rows_size(), 0);

  // Stripping committed_consensus_state + runtime fields cuts per-tablet size substantially.
  const size_t full_bytes = full.ByteSizeLong();
  const size_t pruned_bytes = pruned.ByteSizeLong();
  ASSERT_LT(pruned_bytes * 5, full_bytes)
      << "Expected >5x reduction, got full=" << full_bytes << " pruned=" << pruned_bytes;
}

TEST_F(SnapshotPayloadTest, PruneSysTableEntryPreservesBackupAndCloneFields) {
  const std::string ns_id = "00000000000000000000000000000001";
  const SysTablesEntryPB full = MakeFullTableEntry(ns_id, "t1");
  SysTablesEntryPB pruned = full;
  PruneSysTableEntryForSnapshot(&pruned);

  // Persistent table metadata required by export, import, restore, and clone is preserved.
  ASSERT_EQ(pruned.name(), full.name());
  ASSERT_EQ(pruned.version(), full.version());
  ASSERT_EQ(pruned.table_type(), full.table_type());
  ASSERT_EQ(pruned.namespace_id(), full.namespace_id());
  ASSERT_EQ(pruned.namespace_name(), full.namespace_name());
  ASSERT_EQ(pruned.state(), full.state());
  ASSERT_EQ(pruned.next_column_id(), full.next_column_id());
  ASSERT_EQ(pruned.colocated(), full.colocated());
  ASSERT_EQ(pruned.parent_table_id(), full.parent_table_id());
  ASSERT_EQ(pruned.pg_table_id(), full.pg_table_id());
  ASSERT_EQ(pruned.is_matview(), full.is_matview());
  ASSERT_EQ(pruned.indexed_table_id(), full.indexed_table_id());
  ASSERT_EQ(pruned.is_local_index(), full.is_local_index());
  ASSERT_EQ(pruned.is_unique_index(), full.is_unique_index());
  ASSERT_TRUE(pb_util::ArePBsEqual(pruned.schema(), full.schema(), /* diff= */ nullptr));
  ASSERT_TRUE(pb_util::ArePBsEqual(
      pruned.partition_schema(), full.partition_schema(), /* diff= */ nullptr));
  ASSERT_TRUE(pb_util::ArePBsEqual(
      pruned.replication_info(), full.replication_info(), /* diff= */ nullptr));
  ASSERT_EQ(pruned.indexes_size(), 1);
  ASSERT_TRUE(pb_util::ArePBsEqual(pruned.index_info(), full.index_info(), /* diff= */ nullptr));
  ASSERT_EQ(pruned.ysql_ddl_txn_verifier_state_size(), 1);

  // Duplicate applied copies and runtime-only state are cleared.
  ASSERT_FALSE(pruned.has_fully_applied_schema());
  ASSERT_FALSE(pruned.has_fully_applied_schema_version());
  ASSERT_EQ(pruned.fully_applied_indexes_size(), 0);
  ASSERT_FALSE(pruned.has_fully_applied_index_info());
  ASSERT_EQ(pruned.backfill_jobs_size(), 0);
  ASSERT_FALSE(pruned.has_xcluster_table_info());
  ASSERT_FALSE(pruned.has_xcluster_pending_wal_anchor_deletion_source_table_id());
  ASSERT_FALSE(pruned.has_transaction());
  ASSERT_FALSE(pruned.has_online_schema_change_job());
  ASSERT_FALSE(pruned.has_state_msg());
  ASSERT_EQ(pruned.hosted_stateful_services_size(), 0);
  ASSERT_FALSE(pruned.has_last_full_compaction_request_time());
  ASSERT_FALSE(pruned.has_table_backfill_pin_job_id());
  ASSERT_FALSE(pruned.has_updates_only_index_permissions());
  ASSERT_FALSE(pruned.has_hide_state());
  ASSERT_FALSE(pruned.has_hide_hybrid_time());

  ASSERT_LT(pruned.ByteSizeLong(), full.ByteSizeLong());
}

TEST_F(SnapshotPayloadTest, AddToBackupEntriesHonorsPruneFlag) {
  const std::string ns_id = "00000000000000000000000000000001";
  const std::string table_id = "00000000000000000000000000001000";
  const std::string tablet_id = "00000000000000000000000000002000";

  SysTabletsEntriesWithIds tablets;
  tablets.emplace_back(tablet_id, MakeFullTabletEntry(table_id, /* idx= */ 1));
  TableWithTabletsEntries entry(MakeFullTableEntry(ns_id, "t1"), tablets);

  auto restore = ScopeExit([saved = FLAGS_snapshot_prune_unused_sys_catalog_fields] {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_snapshot_prune_unused_sys_catalog_fields) = saved;
  });

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_snapshot_prune_unused_sys_catalog_fields) = true;
  google::protobuf::RepeatedPtrField<BackupRowEntryPB> pruned_backup;
  entry.AddToBackupEntries(table_id, pruned_backup);
  ASSERT_EQ(pruned_backup.size(), 2);

  auto pruned_table = ASSERT_RESULT(
      pb_util::ParseFromSlice<SysTablesEntryPB>(pruned_backup.Get(0).entry().data()));
  ASSERT_FALSE(pruned_table.has_fully_applied_schema());
  auto pruned_tablet = ASSERT_RESULT(
      pb_util::ParseFromSlice<SysTabletsEntryPB>(pruned_backup.Get(1).entry().data()));
  ASSERT_FALSE(pruned_tablet.has_committed_consensus_state());
  ASSERT_EQ(pruned_tablet.table_id(), table_id);
  ASSERT_EQ(pruned_tablet.state(), SysTabletsEntryPB::RUNNING);

  // Verify byte-for-byte parity with the shared helpers used by AddTableAndTabletEntriesToPB.
  std::string expected_table_bytes;
  SerializeSysTableEntryForSnapshot(entry.table_entry, /* prune= */ true, &expected_table_bytes);
  ASSERT_EQ(pruned_backup.Get(0).entry().data(), expected_table_bytes);
  std::string expected_tablet_bytes;
  SerializeSysTabletEntryForSnapshot(
      entry.tablets_entries[0].second, /* prune= */ true, &expected_tablet_bytes);
  ASSERT_EQ(pruned_backup.Get(1).entry().data(), expected_tablet_bytes);

  ANNOTATE_UNPROTECTED_WRITE(FLAGS_snapshot_prune_unused_sys_catalog_fields) = false;
  google::protobuf::RepeatedPtrField<BackupRowEntryPB> full_backup;
  entry.AddToBackupEntries(table_id, full_backup);
  ASSERT_EQ(full_backup.size(), 2);

  auto full_table = ASSERT_RESULT(
      pb_util::ParseFromSlice<SysTablesEntryPB>(full_backup.Get(0).entry().data()));
  ASSERT_TRUE(full_table.has_fully_applied_schema());
  auto full_tablet = ASSERT_RESULT(
      pb_util::ParseFromSlice<SysTabletsEntryPB>(full_backup.Get(1).entry().data()));
  ASSERT_TRUE(full_tablet.has_committed_consensus_state());
}

TEST_F(SnapshotPayloadTest, AutoFlagClassesMatchCompatibilityRules) {
  const auto* prune_fields = GetAutoFlagDescription("snapshot_prune_unused_sys_catalog_fields");
  ASSERT_NE(prune_fields, nullptr);
  ASSERT_EQ(prune_fields->flag_class, AutoFlagClass::kExternal);
  ASSERT_EQ(prune_fields->initial_val, "false");
  ASSERT_EQ(prune_fields->target_val, "true");

  const auto* prune_delete = GetAutoFlagDescription("snapshot_prune_entries_on_delete");
  ASSERT_NE(prune_delete, nullptr);
  ASSERT_EQ(prune_delete->flag_class, AutoFlagClass::kLocalPersisted);
  ASSERT_EQ(prune_delete->initial_val, "false");
  ASSERT_EQ(prune_delete->target_val, "true");
}

TEST_F(SnapshotPayloadTest, StoreCompletionToWriteBatchPrunesWithoutMutatingState) {
  const std::string ns_id = "00000000000000000000000000000001";
  const std::string table_id = "00000000000000000000000000001000";

  SysRowEntries entries;
  {
    auto* ns = entries.add_entries();
    ns->set_type(SysRowEntryType::NAMESPACE);
    ns->set_id(ns_id);
    SysNamespaceEntryPB ns_pb;
    ns_pb.set_name("test_db");
    ns_pb.set_database_type(YQL_DATABASE_PGSQL);
    ns->set_data(ns_pb.SerializeAsString());
  }
  {
    auto* udt = entries.add_entries();
    udt->set_type(SysRowEntryType::UDTYPE);
    udt->set_id("udt-1");
    udt->set_data("dummy-udt");
  }
  for (int t = 0; t < 10; ++t) {
    auto* tbl = entries.add_entries();
    tbl->set_type(SysRowEntryType::TABLE);
    tbl->set_id(Format("000000000000000000000000000010$0", t));
    tbl->set_data(MakeFullTableEntry(ns_id, Format("t_$0", t)).SerializeAsString());
  }

  tserver::TabletSnapshotOpRequestPB req;
  req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
  constexpr int kNumTablets = 500;
  for (int i = 0; i < kNumTablets; ++i) {
    const std::string tablet_id = Format("000000000000000000000000000$0", i + 10000);
    req.add_tablet_id(tablet_id);
    auto* tab = entries.add_entries();
    tab->set_type(SysRowEntryType::TABLET);
    tab->set_id(tablet_id);
    tab->set_data(MakeFullTabletEntry(table_id, i).SerializeAsString());
  }
  req.mutable_extra_data()->PackFrom(entries);

  const auto snap_id = TxnSnapshotId::GenerateRandom();
  SnapshotState snapshot(&context_, snap_id, req);

  // DeleteReplicated writes full entries deterministically on every replica and bumps version_.
  snapshot.SetInitialTabletsState(SysSnapshotEntryPB::DELETING);
  docdb::KeyValueWriteBatchPB batch_full;
  ASSERT_OK(snapshot.StoreToWriteBatch(&batch_full));
  const int64_t version_after_delete_replicated = snapshot.version();
  const size_t bytes_full = batch_full.ByteSizeLong();

  // Leader-generated delete-complete WRITE_OP prunes non-namespace entries and serializes
  // version_ + 1 without mutating in-memory entries_ or version_.
  docdb::KeyValueWriteBatchPB batch_pruned;
  ASSERT_OK(snapshot.StoreCompletionToWriteBatch(
      &batch_pruned, /* prune_non_namespace_entries= */ true));
  const size_t bytes_pruned = batch_pruned.ByteSizeLong();
  ASSERT_LT(bytes_pruned * 10, bytes_full)
      << "Expected >10x reduction on delete write batch, full=" << bytes_full
      << " pruned=" << bytes_pruned;

  // In-memory state retains all entries and version_ until ApplyWritePair applies the commit.
  ASSERT_EQ(snapshot.version(), version_after_delete_replicated);
  SysSnapshotEntryPB in_memory_pb;
  ASSERT_OK(snapshot.ToEntryPB(&in_memory_pb, ForClient::kFalse, ListSnapshotsDetailOptionsPB()));
  ASSERT_EQ(in_memory_pb.entries_size(), 1 + 1 + 10 + kNumTablets);
  ASSERT_EQ(ASSERT_RESULT(snapshot.GetNamespaceId()), ns_id);

  // Round-trip through SysSnapshotEntryPB as ApplyWritePair does on leader and followers.
  ASSERT_EQ(batch_pruned.write_pairs_size(), 1);
  const std::string& encoded_val = batch_pruned.write_pairs(0).value();
  ASSERT_GT(encoded_val.size(), 1);
  ASSERT_EQ(encoded_val[0], dockv::ValueEntryTypeAsChar::kString);
  auto reloaded_pb = ASSERT_RESULT(pb_util::ParseFromSlice<SysSnapshotEntryPB>(
      Slice(encoded_val.data() + 1, encoded_val.size() - 1)));

  ASSERT_EQ(reloaded_pb.version(), version_after_delete_replicated + 1);
  ASSERT_EQ(reloaded_pb.entries_size(), 1);
  ASSERT_EQ(reloaded_pb.entries(0).type(), SysRowEntryType::NAMESPACE);
  ASSERT_EQ(reloaded_pb.entries(0).id(), ns_id);
  ASSERT_EQ(reloaded_pb.tablet_snapshots_size(), kNumTablets);

  // Because StoreCompletionToWriteBatch did not bump in-memory version_, ApplyWritePair replaces
  // both leader and follower entries on commit (and a failed write never blocks a new leader's).
  SnapshotState reloaded(&context_, snap_id, reloaded_pb);
  ASSERT_TRUE(snapshot.ShouldUpdate(reloaded));
  ASSERT_FALSE(reloaded.ShouldUpdate(reloaded));
  ASSERT_EQ(ASSERT_RESULT(reloaded.GetNamespaceId()), ns_id);
  ASSERT_EQ(ASSERT_RESULT(reloaded.AggregatedState()), SysSnapshotEntryPB::DELETING);

  // Preserve transient leader-only state across same-state replacement, but not across transitions.
  ASSERT_OK(snapshot.CleanupTracker().Start());
  reloaded.CopyTransientStateFrom(snapshot);
  ASSERT_TRUE(reloaded.CleanupTracker().Started());

  SnapshotState creating(&context_, snap_id, req);
  ASSERT_OK(creating.TryStartDelete());
  ASSERT_TRUE(creating.delete_started());
  docdb::KeyValueWriteBatchPB create_complete_batch;
  ASSERT_OK(creating.StoreCompletionToWriteBatch(
      &create_complete_batch, /* prune_non_namespace_entries= */ false));
  const std::string& create_val = create_complete_batch.write_pairs(0).value();
  auto create_reloaded_pb = ASSERT_RESULT(pb_util::ParseFromSlice<SysSnapshotEntryPB>(
      Slice(create_val.data() + 1, create_val.size() - 1)));
  SnapshotState create_reloaded(&context_, snap_id, create_reloaded_pb);
  ASSERT_TRUE(creating.ShouldUpdate(create_reloaded));
  create_reloaded.CopyTransientStateFrom(creating);
  ASSERT_TRUE(create_reloaded.delete_started());
  ASSERT_FALSE(create_reloaded.CleanupTracker().Started());

  // Cross-state load (CREATING -> DELETING) does not carry over transient state.
  SnapshotState deleting_reloaded(&context_, snap_id, reloaded_pb);
  deleting_reloaded.CopyTransientStateFrom(creating);
  ASSERT_FALSE(deleting_reloaded.delete_started());
  ASSERT_FALSE(deleting_reloaded.CleanupTracker().Started());
}

TEST_F(SnapshotPayloadTest, StoreCompletionToWriteBatchPruneNamespaceEdgeCases) {
  auto round_trip_pruned = [&](const tserver::TabletSnapshotOpRequestPB& req) {
    const auto snap_id = TxnSnapshotId::GenerateRandom();
    SnapshotState snap(&context_, snap_id, req);
    const int64_t initial_version = snap.version();
    docdb::KeyValueWriteBatchPB batch;
    CHECK_OK(snap.StoreCompletionToWriteBatch(&batch, /* prune_non_namespace_entries= */ true));
    CHECK_EQ(snap.version(), initial_version);
    const std::string& val = batch.write_pairs(0).value();
    auto wire_pb = CHECK_RESULT(
        pb_util::ParseFromSlice<SysSnapshotEntryPB>(Slice(val.data() + 1, val.size() - 1)));
    CHECK_EQ(wire_pb.version(), initial_version + 1);
    SnapshotState reloaded(&context_, snap_id, wire_pb);
    CHECK(snap.ShouldUpdate(reloaded));
    return wire_pb;
  };

  // Case 1: Multiple NAMESPACE entries (e.g., user DB + system_postgres) are all preserved.
  {
    SysRowEntries entries;
    auto* t1 = entries.add_entries();
    t1->set_type(SysRowEntryType::TABLE);
    t1->set_id("t-1");
    auto* ns1 = entries.add_entries();
    ns1->set_type(SysRowEntryType::NAMESPACE);
    ns1->set_id("ns-1");
    auto* tab1 = entries.add_entries();
    tab1->set_type(SysRowEntryType::TABLET);
    tab1->set_id("tab-1");
    auto* ns2 = entries.add_entries();
    ns2->set_type(SysRowEntryType::NAMESPACE);
    ns2->set_id("ns-2");

    tserver::TabletSnapshotOpRequestPB req;
    req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
    req.add_tablet_id("tab-1");
    req.mutable_extra_data()->PackFrom(entries);

    auto pb = round_trip_pruned(req);
    ASSERT_EQ(pb.entries_size(), 2);
    ASSERT_EQ(pb.entries(0).type(), SysRowEntryType::NAMESPACE);
    ASSERT_EQ(pb.entries(0).id(), "ns-1");
    ASSERT_EQ(pb.entries(1).type(), SysRowEntryType::NAMESPACE);
    ASSERT_EQ(pb.entries(1).id(), "ns-2");
    SnapshotState reloaded(&context_, TxnSnapshotId::GenerateRandom(), pb);
    ASSERT_EQ(ASSERT_RESULT(reloaded.GetNamespaceId()), "ns-1");
  }

  // Case 2: Zero NAMESPACE entries leaves entries empty cleanly.
  {
    SysRowEntries entries;
    auto* tab1 = entries.add_entries();
    tab1->set_type(SysRowEntryType::TABLET);
    tab1->set_id("tab-1");
    tserver::TabletSnapshotOpRequestPB req;
    req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
    req.add_tablet_id("tab-1");
    req.mutable_extra_data()->PackFrom(entries);

    auto pb = round_trip_pruned(req);
    ASSERT_EQ(pb.entries_size(), 0);
    SnapshotState reloaded(&context_, TxnSnapshotId::GenerateRandom(), pb);
    ASSERT_TRUE(reloaded.GetNamespaceId().status().IsNotFound());
  }

  // Case 3: Already-empty entries produces 0 entries.
  {
    tserver::TabletSnapshotOpRequestPB req;
    req.set_snapshot_hybrid_time(HybridTime::FromMicros(1000).ToUint64());
    auto pb = round_trip_pruned(req);
    ASSERT_EQ(pb.entries_size(), 0);
  }
}

} // namespace yb::master
