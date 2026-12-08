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

#include "yb/integration-tests/upgrade-tests/upgrade_test_base.h"

#include "yb/util/backoff_waiter.h"
#include "yb/util/test_macros.h"
#include "yb/yql/pgwrapper/libpq_utils.h"

namespace yb {

namespace {

constexpr auto kLivePlacement =
    R"({"num_replicas":1,"placement_blocks":[)"
    R"({"cloud":"cloud1","region":"datacenter1","zone":"rack1","min_num_replicas":1}]})";

std::string CreateTablespaceCmd(const std::string& name) {
  return Format(
      "CREATE TABLESPACE $0 WITH (replica_placement='$1', non_voting_replica_placement='$1')",
      name, kLivePlacement);
}

}  // namespace

// 2.31.0.1900 has the current PG major but an older PG_CONTROL_VERSION, so after an in-place
// upgrade from it postgres refuses its data directory. Upgrade from an older PG major instead,
// through the YSQL major catalog upgrade.
class NonVotingReplicaUpgradeTest : public UpgradeTestBase {
 public:
  NonVotingReplicaUpgradeTest() : UpgradeTestBase(kBuild_2026_1_4_0) {}

 protected:
  // DDL is blocked until the YSQL major catalog upgrade is finalized. The test finalizes it on its
  // own, before promoting the AutoFlags, so FinalizeUpgrade must not do it a second time.
  Status FinalizeYsqlMajorCatalogUpgrade() override {
    if (ysql_major_catalog_upgrade_finalized_) {
      return Status::OK();
    }
    RETURN_NOT_OK(UpgradeTestBase::FinalizeYsqlMajorCatalogUpgrade());
    ysql_major_catalog_upgrade_finalized_ = true;
    return Status::OK();
  }

 private:
  bool ysql_major_catalog_upgrade_finalized_ = false;
};

// An older master skips a tablespace with an option it doesn't know, so the option must stay
// unusable until the upgrade is finalized. After the binaries are upgraded but before the AutoFlags
// are promoted, the new backends reject it; the promotion reaches running backends through the PG
// conf reload, after which the option is accepted.
TEST_F(NonVotingReplicaUpgradeTest, TablespaceOptionGatedUntilPromotion) {
  constexpr auto kGateError =
      "tablespace option \"non_voting_replica_placement\" is not available until the cluster "
      "upgrade is finalized";
  const auto alter_cmd = Format(
      "ALTER TABLESPACE plain SET (non_voting_replica_placement='$0')", kLivePlacement);

  ASSERT_OK(StartClusterInOldVersion());
  {
    auto conn = ASSERT_RESULT(cluster_->ConnectToDB());
    ASSERT_OK(conn.ExecuteFormat(
        "CREATE TABLESPACE plain WITH (replica_placement='$0')", kLivePlacement));
    ASSERT_NOK_STR_CONTAINS(
        conn.Execute(CreateTablespaceCmd("nv_old")),
        "unrecognized parameter \"non_voting_replica_placement\"");
  }

  ASSERT_OK(UpgradeClusterToCurrentVersion(kNoDelayBetweenNodes, /*auto_finalize=*/false));

  auto conn = ASSERT_RESULT(cluster_->ConnectToDB());
  ASSERT_EQ(ASSERT_RESULT(conn.FetchRow<std::string>(
      "SHOW yb_enable_non_voting_replica_placement")), "off");
  // The new binary's gate, not the old parser, rejects it.
  ASSERT_NOK_STR_CONTAINS(conn.Execute(CreateTablespaceCmd("nv_before")), kGateError);
  ASSERT_NOK_STR_CONTAINS(conn.Execute(alter_cmd), kGateError);

  // Once DDL is allowed again, the gate alone keeps rejecting the option.
  ASSERT_OK(FinalizeYsqlMajorCatalogUpgrade());
  ASSERT_OK(conn.ExecuteFormat(
      "CREATE TABLESPACE plain2 WITH (replica_placement='$0')", kLivePlacement));
  ASSERT_NOK_STR_CONTAINS(conn.Execute(CreateTablespaceCmd("nv_before")), kGateError);
  ASSERT_NOK_STR_CONTAINS(conn.Execute(alter_cmd), kGateError);

  ASSERT_OK(PromoteAutoFlags(AutoFlagClass::kLocalPersisted));
  ASSERT_OK(LoggedWaitFor(
      [&conn]() -> Result<bool> {
        return VERIFY_RESULT(conn.FetchRow<std::string>(
                   "SHOW yb_enable_non_voting_replica_placement")) == "on";
      },
      MonoDelta::FromSeconds(kTimeMultiplier * 60), "promotion to reach the backend"));
  ASSERT_OK(conn.Execute(CreateTablespaceCmd("nv_after")));
  ASSERT_OK(conn.Execute(alter_cmd));

  ASSERT_OK(FinalizeUpgrade());
  conn = ASSERT_RESULT(cluster_->ConnectToDB());
  ASSERT_OK(conn.Execute("CREATE TABLE t (k INT PRIMARY KEY) TABLESPACE nv_after"));
  ASSERT_OK(conn.Execute("INSERT INTO t VALUES (1)"));
}

}  // namespace yb
