// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//
// The following only applies to changes made to this file as part of YugabyteDB development.
//
// Portions Copyright (c) YugabyteDB, Inc.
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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "yb/common/schema.h"
#include "yb/common/wire_protocol-test-util.h"

#include "yb/consensus/consensus-test-util.h"
#include "yb/consensus/consensus_types.h"
#include "yb/consensus/log.h"
#include "yb/consensus/peer_manager.h"
#include "yb/consensus/retryable_requests.h"

#include "yb/fs/fs_manager.h"

#include "yb/gutil/bind.h"

#include "yb/rpc/thread_pool.h"

#include "yb/server/logical_clock.h"

#include "yb/util/mem_tracker.h"
#include "yb/util/metrics.h"
#include "yb/util/status_log.h"
#include "yb/util/test_macros.h"
#include "yb/util/test_util.h"
#include "yb/util/tsan_util.h"

DECLARE_bool(enable_leader_failure_detection);
DECLARE_bool(never_fsync);
DECLARE_double(leader_failure_max_missed_heartbeat_periods);
DECLARE_int32(raft_heartbeat_interval_ms);
DECLARE_int32(raft_max_consecutive_lmp_mismatch_snoozes);
DECLARE_int32(retryable_request_timeout_secs);
DECLARE_int64(protege_synchronization_timeout_ms);

METRIC_DECLARE_entity(table);
METRIC_DECLARE_entity(tablet);

using std::shared_ptr;
using std::string;
using std::vector;

namespace yb::consensus {

using log::Log;
using log::LogOptions;
using ::testing::_;
using ::testing::AnyNumber;
using ::testing::AtLeast;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::Mock;
using ::testing::Return;

const char* kTestTable = "TestTable";
const char* kTestTablet = "TestTablet";
const char* kLocalPeerUuid = "peer-0";

// A simple map to collect the results of a sequence of transactions.
using StatusesMap = std::map<OpIdPB, Status, OpIdCompareFunctor>;

class MockQueue : public PeerMessageQueue {
 public:
  explicit MockQueue(const scoped_refptr<MetricEntity>& tablet_metric_entity, log::Log* log,
                     const server::ClockPtr& clock,
                     std::unique_ptr<rpc::Strand> observers_strand)
      : PeerMessageQueue(
          tablet_metric_entity, log, nullptr /* server_tracker */, nullptr /* parent_tracker */,
          FakeRaftPeerPB(kLocalPeerUuid), kTestTablet, clock, /*context=*/nullptr,
          std::move(observers_strand)) {}

  MOCK_METHOD1(Init, void(const OpId& locally_replicated_index));
  MOCK_METHOD5(SetLeaderMode, void(const OpId& committed_opid,
                                   int64_t current_term,
                                   const OpId& last_applied_op_id,
                                   const OpId& pending_config_op_id,
                                   const RaftConfigPB& active_config));
  MOCK_METHOD0(SetNonLeaderMode, void());
  Status AppendOperations(const ReplicateMsgs& msgs,
                          const yb::OpId& committed_op_id,
                          RestartSafeCoarseTimePoint time) override {
    return AppendOperationsMock(msgs, committed_op_id, time);
  }
  MOCK_METHOD3(AppendOperationsMock, Status(const ReplicateMsgs& msgs,
                                            const yb::OpId& committed_op_id,
                                            RestartSafeCoarseTimePoint time));
  MOCK_METHOD1(UntrackPeer, void(const string&));
  MOCK_METHOD7(RequestForPeer, Status(const std::string& uuid,
                                      LWConsensusRequestPB* request,
                                      LWReplicateMsgsHolder* msgs_holder,
                                      bool* needs_remote_bootstrap,
                                      PeerMemberType* member_type,
                                      bool* last_exchange_successful,
                                      bool* batch_reaches_majority_replicated));
  MOCK_METHOD2(ResponseFromPeer, bool(const std::string& peer_uuid,
                                      const LWConsensusResponsePB& response));
  MOCK_CONST_METHOD1(CanPeerBecomeLeader, bool(const std::string& peer_uuid));
  MOCK_CONST_METHOD1(PeerLastReceivedOpId, OpId(const TabletServerId& uuid));
  MOCK_METHOD0(Close, void());
};

class MockPeerManager : public PeerManager {
 public:
  MockPeerManager()
      : PeerManager(
            "", "", /*peer_proxy_factory=*/nullptr, /*queue=*/nullptr, /*raft_pool_token=*/nullptr,
            /*multi_raft_manager=*/nullptr) {}
  MOCK_METHOD1(UpdateRaftConfig, void(const consensus::RaftConfigPB& config));
  MOCK_METHOD1(SignalRequest, void(RequestTriggerMode trigger_mode));
  MOCK_METHOD0(Close, void());
};

class RaftConsensusSpy : public RaftConsensus {
 public:
  using AppendCallback = Callback<Status (const scoped_refptr<ConsensusRound> &)>;

  RaftConsensusSpy(const ConsensusOptions& options,
                   std::unique_ptr<ConsensusMetadata> cmeta,
                   std::unique_ptr<PeerProxyFactory> proxy_factory,
                   std::unique_ptr<PeerMessageQueue> queue,
                   std::unique_ptr<PeerManager> peer_manager,
                   std::unique_ptr<ThreadPoolToken> raft_pool_token,
                   std::unique_ptr<consensus::RetryableRequests> retryable_requests,
                   const scoped_refptr<MetricEntity>& table_metric_entity,
                   const scoped_refptr<MetricEntity>& tablet_metric_entity,
                   const std::string& peer_uuid,
                   const scoped_refptr<server::Clock>& clock,
                   ConsensusContext* consensus_context,
                   const scoped_refptr<log::Log>& log,
                   const shared_ptr<MemTracker>& parent_mem_tracker,
                   const Callback<void(std::shared_ptr<consensus::StateChangeContext> context)>&
                     mark_dirty_clbk)
    : RaftConsensus(options,
                    std::move(cmeta),
                    std::move(proxy_factory),
                    std::move(queue),
                    std::move(peer_manager),
                    std::move(raft_pool_token),
                    table_metric_entity,
                    tablet_metric_entity,
                    peer_uuid,
                    clock,
                    consensus_context,
                    log,
                    parent_mem_tracker,
                    mark_dirty_clbk,
                    YQL_TABLE_TYPE,
                    retryable_requests.get()) {
    // These "aliases" allow us to count invocations and assert on them.
    ON_CALL(*this, StartConsensusOnlyRoundUnlocked(_))
        .WillByDefault(Invoke(this,
              &RaftConsensusSpy::StartNonLeaderConsensusRoundUnlockedConcrete));
    ON_CALL(*this, NonTrackedRoundReplicationFinished(_, _, _))
        .WillByDefault(Invoke(this, &RaftConsensusSpy::NonTrackedRoundReplicationFinishedConcrete));
  }

  MOCK_METHOD1(AppendNewRoundToQueueUnlocked, Status(const scoped_refptr<ConsensusRound>& round));
  Status AppendNewRoundToQueueUnlockedConcrete(const scoped_refptr<ConsensusRound>& round) {
    return RaftConsensus::AppendNewRoundToQueueUnlocked(round);
  }

  MOCK_METHOD2(AppendNewRoundsToQueueUnlocked, Status(
      const ConsensusRounds& rounds, size_t* processed_rounds));
  Status AppendNewRoundsToQueueUnlockedConcrete(
      const ConsensusRounds& rounds, size_t* processed_rounds) {
    return RaftConsensus::AppendNewRoundsToQueueUnlocked(rounds, processed_rounds);
  }

  MOCK_METHOD1(StartConsensusOnlyRoundUnlocked, Status(const ReplicateMsgPtr& msg));
  Status StartNonLeaderConsensusRoundUnlockedConcrete(const ReplicateMsgPtr& msg) {
    return RaftConsensus::StartConsensusOnlyRoundUnlocked(msg);
  }

  MOCK_METHOD3(NonTrackedRoundReplicationFinished, void(ConsensusRound* round,
                                                   const StdStatusCallback& client_cb,
                                                   const Status& status));
  void NonTrackedRoundReplicationFinishedConcrete(ConsensusRound* round,
                                             const StdStatusCallback& client_cb,
                                             const Status& status) {
    LOG(INFO) << "Round " << round->id() << " finished with status: " << status;
  }

 private:
  DISALLOW_COPY_AND_ASSIGN(RaftConsensusSpy);
};

void DoNothing(std::shared_ptr<consensus::StateChangeContext> context) {
}

class RaftConsensusTest : public YBTest {
 public:
  RaftConsensusTest()
      : clock_(server::LogicalClock::CreateStartingAt(HybridTime(0))),
        table_metric_entity_(
          METRIC_ENTITY_table.Instantiate(&metric_registry_, "raft-consensus-test-table")),
        tablet_metric_entity_(
          METRIC_ENTITY_tablet.Instantiate(&metric_registry_, "raft-consensus-test-tablet")),
        schema_(GetSimpleTestSchema()) {
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_leader_failure_detection) = false;
    options_.tablet_id = kTestTablet;
  }

  void SetUp() override {
    YBTest::SetUp();

    LogOptions options;
    string test_path = GetTestPath("test-peer-root");

    // TODO mock the Log too, since we're gonna mock the queue
    // monitors and pretty much everything else.
    fs_manager_.reset(new FsManager(env_.get(), test_path, "tserver_test"));
    ASSERT_OK(fs_manager_->CreateInitialFileSystemLayout());
    ASSERT_OK(fs_manager_->CheckAndOpenFileSystemRoots());
    fs_manager_->SetTabletPathByDataPath(kTestTablet, fs_manager_->GetDataRootDirs()[0]);
    ASSERT_OK(ThreadPoolBuilder("log").Build(&log_thread_pool_));
    ASSERT_OK(Log::Open(LogOptions(),
                       kTestTablet,
                       fs_manager_->GetFirstTabletWalDirOrDie(kTestTable, kTestTablet),
                       fs_manager_->uuid(),
                       schema_,
                       /*schema_version=*/0,
                       /*table_metric_entity=*/nullptr,
                       /*tablet_metric_entity=*/nullptr,
                       /*read_wal_mem_tracker=*/nullptr,
                       log_thread_pool_.get(),
                       log_thread_pool_.get(),
                       log_thread_pool_.get(),
                       &log_));

    log_->TEST_SetAllOpIdsSafe(true);

    ASSERT_OK(ThreadPoolBuilder("raft-pool").Build(&raft_pool_));
    raft_notifications_pool_ = std::make_unique<rpc::ThreadPool>(rpc::ThreadPoolOptions {
      .name = "raft_notifications",
      .max_workers = rpc::ThreadPoolOptions::kUnlimitedWorkers
    });
    queue_ = new MockQueue(tablet_metric_entity_, log_.get(), clock_,
                           std::make_unique<rpc::Strand>(raft_notifications_pool_.get()));
    peer_manager_ = new MockPeerManager;
    operation_factory_.reset(new MockOperationFactory);

    ON_CALL(*queue_, AppendOperationsMock(_, _, _))
        .WillByDefault(Invoke(this, &RaftConsensusTest::AppendToLog));
  }

  void SetUpConsensus(
      int64_t initial_term = consensus::kMinimumTerm, int num_peers = 1,
      std::unique_ptr<PeerProxyFactory> proxy_factory = nullptr) {
    config_ = BuildRaftConfigPBForTests(num_peers);
    config_.set_committed_op_index(kInvalidOpIdIndex);

    if (!proxy_factory) {
      proxy_factory = std::make_unique<LocalTestPeerProxyFactory>(nullptr);
    }

    string peer_uuid = config_.peers(num_peers - 1).permanent_uuid();

    std::unique_ptr<ConsensusMetadata> cmeta = ASSERT_RESULT(ConsensusMetadata::Create(
        fs_manager_.get(), kTestTablet, peer_uuid, config_, initial_term));

    std::unique_ptr<ThreadPoolToken> raft_pool_token =
        raft_pool_->NewToken(ThreadPool::ExecutionMode::CONCURRENT);

    std::unique_ptr<consensus::RetryableRequests> retryable_requests =
        std::make_unique<consensus::RetryableRequests>(
            MemTracker::GetRootTracker(),
            "");
    retryable_requests->SetServerClock(clock_);
    retryable_requests->SetRequestTimeout(FLAGS_retryable_request_timeout_secs);
    consensus_.reset(new RaftConsensusSpy(options_,
                                          std::move(cmeta),
                                          std::move(proxy_factory),
                                          std::unique_ptr<PeerMessageQueue>(queue_),
                                          std::unique_ptr<PeerManager>(peer_manager_),
                                          std::move(raft_pool_token),
                                          std::move(retryable_requests),
                                          table_metric_entity_,
                                          tablet_metric_entity_,
                                          peer_uuid,
                                          clock_,
                                          operation_factory_.get(),
                                          log_.get(),
                                          MemTracker::GetRootTracker(),
                                          Bind(&DoNothing)));

    ON_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
        .WillByDefault(Invoke(this, &RaftConsensusTest::MockAppendNewRound));
    ON_CALL(*consensus_.get(), AppendNewRoundsToQueueUnlocked(_, _))
        .WillByDefault(Invoke(this, &RaftConsensusTest::MockAppendNewRounds));
  }

  Status AppendToLog(const ReplicateMsgs& msgs,
                     const yb::OpId& committed_op_id,
                     RestartSafeCoarseTimePoint time) {
    return log_->AsyncAppendReplicates(msgs, committed_op_id, time,
                                       Bind(LogAppendCallback));
  }

  static void LogAppendCallback(const Status& s) {
    ASSERT_OK(s);
  }

  Status MockAppendNewRound(const scoped_refptr<ConsensusRound>& round) {
    return consensus_->AppendNewRoundToQueueUnlockedConcrete(round);
  }

  Status MockAppendNewRounds(const ConsensusRounds& rounds, size_t* processed_rounds) {
    for (const auto& round : rounds) {
      rounds_.push_back(round);
    }
    RETURN_NOT_OK(consensus_->AppendNewRoundsToQueueUnlockedConcrete(rounds, processed_rounds));
    for (const auto& round : rounds) {
      LOG(INFO) << "Round append: " << round->id() << ", ReplicateMsg: "
                << round->replicate_msg()->ShortDebugString();
    }
    return Status::OK();
  }

  void SetUpGeneralExpectations() {
    EXPECT_CALL(*peer_manager_, SignalRequest(_))
        .Times(AnyNumber());
    EXPECT_CALL(*peer_manager_, Close())
        .Times(AtLeast(1));
    EXPECT_CALL(*queue_, Close())
        .Times(1);
    EXPECT_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
        .Times(AnyNumber());
  }

  // Create a ConsensusRequestPB suitable to send to a peer.
  ConsensusRequestPB MakeConsensusRequest(int64_t caller_term,
                                          const string& caller_uuid,
                                          const OpId& preceding_opid);

  // Add a single no-op with the given OpId to a ConsensusRequestPB.
  void AddNoOpToConsensusRequest(LWConsensusRequestPB* request, const OpId& noop_opid);

  scoped_refptr<ConsensusRound> MakeNoOpRound() {
    auto replicate_ptr = rpc::MakeSharedMessage<LWReplicateMsg>();
    replicate_ptr->set_op_type(NO_OP);
    replicate_ptr->set_hybrid_time(clock_->Now().ToUint64());
    scoped_refptr<ConsensusRound> round(new ConsensusRound(consensus_.get(),
                                                           std::move(replicate_ptr)));
    round->SetCallback(MakeNonTrackedRoundCallback(
        round.get(),
        std::bind(&RaftConsensusSpy::NonTrackedRoundReplicationFinished,
                  consensus_.get(), round.get(), &DoNothingStatusCB, std::placeholders::_1)));
    round->BindToTerm(consensus_->TEST_LeaderTerm());
    return round;
  }

  scoped_refptr<ConsensusRound> AppendNoOpRound() {
    auto round = MakeNoOpRound();
    CHECK_OK(consensus_->TEST_Replicate(round));
    LOG(INFO) << "Appended NO_OP round with opid " << round->id();
    return round;
  }

  // Like AppendNoOpRound, but returns the replication status instead of expecting success.
  Status TryReplicateNoOpRound() { return consensus_->TEST_Replicate(MakeNoOpRound()); }

  void DumpRounds() {
    LOG(INFO) << "Dumping rounds...";
    for (const scoped_refptr<ConsensusRound>& round : rounds_) {
      LOG(INFO) << "Round: OpId " << round->id() << ", ReplicateMsg: "
                << round->replicate_msg()->ShortDebugString();
    }
  }

 protected:
  std::unique_ptr<ThreadPool> raft_pool_;
  ConsensusOptions options_;
  RaftConfigPB config_;
  OpIdPB initial_id_;
  std::unique_ptr<FsManager> fs_manager_;
  std::unique_ptr<ThreadPool> log_thread_pool_;
  scoped_refptr<Log> log_;
  std::unique_ptr<PeerProxyFactory> proxy_factory_;
  scoped_refptr<server::Clock> clock_;
  MetricRegistry metric_registry_;
  scoped_refptr<MetricEntity> table_metric_entity_;
  scoped_refptr<MetricEntity> tablet_metric_entity_;
  const Schema schema_;
  shared_ptr<RaftConsensusSpy> consensus_;

  vector<scoped_refptr<ConsensusRound> > rounds_;

  // Mocks.
  // NOTE: both 'queue_' and 'peer_manager_' belong to 'consensus_' and may be deleted before
  // the test is.
  MockQueue* queue_;
  MockPeerManager* peer_manager_;
  std::unique_ptr<MockOperationFactory> operation_factory_;
  std::unique_ptr<rpc::ThreadPool> raft_notifications_pool_;
};

ConsensusRequestPB RaftConsensusTest::MakeConsensusRequest(int64_t caller_term,
                                                           const string& caller_uuid,
                                                           const OpId& preceding_opid) {
  ConsensusRequestPB request;
  request.set_caller_term(caller_term);
  request.set_caller_uuid(caller_uuid);
  request.set_tablet_id(kTestTablet);
  preceding_opid.ToPB(request.mutable_preceding_id());
  return request;
}

void RaftConsensusTest::AddNoOpToConsensusRequest(LWConsensusRequestPB* request,
                                                  const OpId& noop_opid) {
  auto* noop_msg = request->add_ops();
  noop_opid.ToPB(noop_msg->mutable_id());
  noop_msg->set_op_type(NO_OP);
  noop_msg->set_hybrid_time(clock_->Now().ToUint64());
  noop_msg->mutable_noop_request();
}

// Tests that the committed index moves along with the majority replicated
// index when the terms are the same.
TEST_F(RaftConsensusTest, TestCommittedIndexWhenInSameTerm) {
  SetUpConsensus();
  SetUpGeneralExpectations();
  EXPECT_CALL(*peer_manager_, UpdateRaftConfig(_))
      .Times(1);
  EXPECT_CALL(*queue_, Init(_))
      .Times(1);
  EXPECT_CALL(*queue_, SetLeaderMode(_, _, _, _, _))
      .Times(1);
  EXPECT_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
      .Times(1);
  EXPECT_CALL(*consensus_.get(), AppendNewRoundsToQueueUnlocked(_, _))
      .Times(11);
  EXPECT_CALL(*queue_, AppendOperationsMock(_, _, _))
      .Times(22).WillRepeatedly(Return(Status::OK()));

  ConsensusBootstrapInfo info;
  ASSERT_OK(consensus_->Start(info));
  ASSERT_OK(consensus_->EmulateElection());

  // Commit the first noop round, created on EmulateElection();
  OpId committed_index;
  OpId last_applied_op_id;
  consensus_->TEST_UpdateMajorityReplicated(
      rounds_[0]->id(), &committed_index, &last_applied_op_id);
  ASSERT_EQ(rounds_[0]->id(), committed_index);
  ASSERT_EQ(last_applied_op_id, rounds_[0]->id());

  // Append 10 rounds
  for (int i = 0; i < 10; i++) {
    scoped_refptr<ConsensusRound> round = AppendNoOpRound();
    // queue reports majority replicated index in the leader's term
    // committed index should move accordingly.
    consensus_->TEST_UpdateMajorityReplicated(
        round->id(), &committed_index, &last_applied_op_id);
    ASSERT_EQ(last_applied_op_id, round->id());
  }
}

// Tests that, when terms change, the commit index only advances when the majority
// replicated index is in the current term.
TEST_F(RaftConsensusTest, TestCommittedIndexWhenTermsChange) {
  SetUpConsensus();
  SetUpGeneralExpectations();
  EXPECT_CALL(*peer_manager_, UpdateRaftConfig(_))
      .Times(2);
  EXPECT_CALL(*queue_, Init(_))
      .Times(1);
  EXPECT_CALL(*queue_, SetLeaderMode(_, _, _, _, _))
      .Times(2);
  EXPECT_CALL(*consensus_.get(), AppendNewRoundsToQueueUnlocked(_, _))
      .Times(3);
  EXPECT_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
      .Times(2);
  EXPECT_CALL(*queue_, AppendOperationsMock(_, _, _))
      .Times(5).WillRepeatedly(Return(Status::OK()));;

  ConsensusBootstrapInfo info;
  ASSERT_OK(consensus_->Start(info));
  ASSERT_OK(consensus_->EmulateElection());

  OpId committed_index;
  OpId last_applied_op_id;
  consensus_->TEST_UpdateMajorityReplicated(
      rounds_[0]->id(), &committed_index, &last_applied_op_id);
  ASSERT_EQ(rounds_[0]->id(), committed_index);
  ASSERT_EQ(last_applied_op_id, rounds_[0]->id());

  // Append another round in the current term (besides the original config round).
  scoped_refptr<ConsensusRound> round = AppendNoOpRound();

  // Now emulate an election, the same guy will be leader but the term
  // will change.
  ASSERT_OK(consensus_->EmulateElection());

  // Now tell consensus that 'round' has been majority replicated, this _shouldn't_
  // advance the committed index, since that belongs to a previous term.
  OpId new_committed_index;
  OpId new_last_applied_op_id;
  consensus_->TEST_UpdateMajorityReplicated(
      round->id(), &new_committed_index, &new_last_applied_op_id);
  ASSERT_EQ(committed_index, new_committed_index);
  ASSERT_EQ(last_applied_op_id, new_last_applied_op_id);

  const scoped_refptr<ConsensusRound>& last_config_round = rounds_[2];

  // Now notify that the last change config was committed, this should advance the
  // commit index to the id of the last change config.
  consensus_->TEST_UpdateMajorityReplicated(
      last_config_round->id(), &committed_index, &last_applied_op_id);

  DumpRounds();
  ASSERT_EQ(last_config_round->id(), committed_index);
  ASSERT_EQ(last_applied_op_id, last_config_round->id());
}

// Asserts that a ConsensusRound has an OpId set in its ReplicateMsg.
MATCHER(HasOpId, "") { return !arg->id().empty(); }

// These matchers assert that a Status object is of a certain type.
MATCHER(IsOk, "") { return arg.ok(); }
MATCHER(IsAborted, "") { return arg.IsAborted(); }

// Tests that consensus is able to handle pending operations. It tests this in two ways:
// - It tests that consensus does the right thing with pending transactions from the WAL.
// - It tests that when a follower gets promoted to leader it does the right thing
//   with the pending operations.
TEST_F(RaftConsensusTest, TestPendingOperations) {
  SetUpConsensus(10);

  // Emulate a stateful system by having a bunch of operations in flight when consensus starts.
  // Specifically we emulate we're on term 10, with 10 operations that have not been committed yet.
  ConsensusBootstrapInfo info;
  info.last_id.term = 10;
  for (int i = 0; i < 10; i++) {
    auto replicate = rpc::MakeSharedMessage<LWReplicateMsg>();
    replicate->set_op_type(NO_OP);
    info.last_id.index = 100 + i;
    info.last_id.ToPB(replicate->mutable_id());
    info.orphaned_replicates.push_back(replicate);
  }

  info.last_committed_id = OpId(10, 99);

  {
    InSequence dummy;
    // On start we expect 10 NO_OPs to be enqueued.
    EXPECT_CALL(*consensus_.get(), StartConsensusOnlyRoundUnlocked(_))
        .Times(10);

    // Queue gets initted when the peer starts.
    EXPECT_CALL(*queue_, Init(_))
        .Times(1);
  }
  ASSERT_OK(consensus_->Start(info));

  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(queue_));
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(operation_factory_.get()));
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(peer_manager_));
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(consensus_.get()));

  // Now we test what this peer does with the pending operations once it's elected leader.
  {
    InSequence dummy;
    // Peer manager gets updated with the new set of peers to send stuff to.
    EXPECT_CALL(*peer_manager_, UpdateRaftConfig(_))
        .Times(1);
    // The no-op should be appended to the queue.
    EXPECT_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
        .Times(1);
    // One more op will be appended for the election.
    EXPECT_CALL(*queue_, AppendOperationsMock(_, _, _))
        .Times(1).WillRepeatedly(Return(Status::OK()));;
  }

  // Emulate an election, this will make this peer become leader and trigger the
  // above set expectations.
  ASSERT_OK(consensus_->EmulateElection());

  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(queue_));
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(operation_factory_.get()));
  ASSERT_TRUE(testing::Mock::VerifyAndClearExpectations(peer_manager_));

  // Commit the 10 no-ops from the previous term, along with the one pushed to
  // assert leadership.
  EXPECT_CALL(*consensus_.get(), NonTrackedRoundReplicationFinished(HasOpId(), _, IsOk()))
      .Times(11);
  EXPECT_CALL(*peer_manager_, SignalRequest(_))
      .Times(AnyNumber());
  // In the end peer manager and the queue get closed.
  EXPECT_CALL(*peer_manager_, Close())
      .Times(AtLeast(1));
  EXPECT_CALL(*queue_, Close())
      .Times(1);

  // Now tell consensus all original orphaned replicates were majority replicated.
  // This should not advance the committed index because we haven't replicated
  // anything in the current term.
  OpId committed_index;
  OpId last_applied_op_id;
  consensus_->TEST_UpdateMajorityReplicated(
      OpId::FromPB(info.orphaned_replicates.back()->id()), &committed_index, &last_applied_op_id);
  // Should still be the last committed in the wal.
  ASSERT_EQ(committed_index, info.last_committed_id);
  ASSERT_EQ(last_applied_op_id, info.last_committed_id);

  // Now mark the last operation (the no-op round) as committed.
  // This should advance the committed index, since that round in on our current term,
  // and we should be able to commit all previous rounds.
  OpId cc_round_id = OpId::FromPB(info.orphaned_replicates.back()->id());
  cc_round_id.term = 11;

  // +1 here because index is incremented during emulated election.
  ++cc_round_id.index;
  consensus_->TEST_UpdateMajorityReplicated(cc_round_id, &committed_index, &last_applied_op_id);
  ASSERT_EQ(committed_index, cc_round_id);
  ASSERT_EQ(last_applied_op_id, cc_round_id);
}

MATCHER_P2(RoundHasOpId, term, index, "") {
  LOG(INFO) << "expected: " << MakeOpId(term, index) << ", actual: " << arg->id();
  return arg->id().term == term && arg->id().index == index;
}

// Tests the case where a leader is elected and pushed a sequence of
// operations of which some never get committed. Eventually a new leader in a higher
// term pushes operations that overwrite some of the original indexes.
TEST_F(RaftConsensusTest, TestAbortOperations) {
  SetUpConsensus(1, 2);

  EXPECT_CALL(*consensus_.get(), AppendNewRoundToQueueUnlocked(_))
      .Times(AnyNumber());

  EXPECT_CALL(*peer_manager_, SignalRequest(_))
      .Times(AnyNumber());
  EXPECT_CALL(*peer_manager_, Close())
      .Times(AtLeast(1));
  EXPECT_CALL(*queue_, Close())
      .Times(1);
  EXPECT_CALL(*queue_, Init(_))
      .Times(1);
  EXPECT_CALL(*peer_manager_, UpdateRaftConfig(_))
      .Times(1);

  // We'll append to the queue 12 times, the initial noop txn + 10 initial ops while leader
  // and the new leader's update, when we're overwriting operations.
  EXPECT_CALL(*queue_, AppendOperationsMock(_, _, _))
      .Times(13);

  // .. but those will be overwritten later by another
  // leader, which will push and commit 5 ops.
  // Only these five should start as replica rounds.
  EXPECT_CALL(*consensus_.get(), StartConsensusOnlyRoundUnlocked(_))
      .Times(4);

  ConsensusBootstrapInfo info;
  ASSERT_OK(consensus_->Start(info));
  ASSERT_OK(consensus_->EmulateElection());

  // Append 10 rounds: 2.2 - 2.11
  for (int i = 0; i < 10; i++) {
    AppendNoOpRound();
  }

  // Expectations for what gets committed and what gets aborted:
  // (note: the aborts may be triggered before the commits)
  // 5 OK's for the 2.1-2.5 ops.
  // 6 Aborts for the 2.6-2.11 ops.
  // 1 OK for the 3.6 op.
  for (int index = 1; index < 6; index++) {
    EXPECT_CALL(*consensus_.get(),
                NonTrackedRoundReplicationFinished(RoundHasOpId(2, index), _, IsOk())).Times(1);
  }
  for (int index = 6; index < 12; index++) {
    EXPECT_CALL(*consensus_.get(),
                NonTrackedRoundReplicationFinished(
                    RoundHasOpId(2, index), _, IsAborted())).Times(1);
  }
  EXPECT_CALL(*consensus_.get(),
              NonTrackedRoundReplicationFinished(RoundHasOpId(3, 6), _, IsOk())).Times(1);

  // Nothing's committed so far, so now just send an Update() message
  // emulating another guy got elected leader and is overwriting a suffix
  // of the previous messages.
  // In particular this request has:
  // - Op 2.5 from the previous leader's term
  // - Ops 3.6-3.9 from the new leader's term
  // - A new committed index of 3.6
  auto request_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
  auto& request = *request_ptr;
  request.set_caller_term(3);
  const string PEER_0_UUID = "peer-0";
  request.ref_caller_uuid(PEER_0_UUID);
  request.ref_tablet_id(kTestTablet);
  request.mutable_preceding_id()->CopyFrom(MakeOpId(2, 4));

  auto* replicate = request.add_ops();
  replicate->mutable_id()->CopyFrom(MakeOpId(2, 5));
  replicate->set_op_type(NO_OP);

  auto* noop_msg = request.add_ops();
  noop_msg->mutable_id()->CopyFrom(MakeOpId(3, 6));
  noop_msg->set_op_type(NO_OP);
  noop_msg->set_hybrid_time(clock_->Now().ToUint64());
  noop_msg->mutable_noop_request();

  // Overwrite another 3 of the original rounds for a total of 4 overwrites.
  for (int i = 7; i < 10; i++) {
    auto* replicate = request.add_ops();
    replicate->mutable_id()->CopyFrom(MakeOpId(3, i));
    replicate->set_op_type(NO_OP);
    replicate->set_hybrid_time(clock_->Now().ToUint64());
  }

  request.mutable_committed_op_id()->CopyFrom(MakeOpId(3, 6));

  LWConsensusResponsePB response(&request.arena());
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.has_error());

  ASSERT_TRUE(Mock::VerifyAndClearExpectations(consensus_.get()));

  // Now we expect to commit ops 3.7 - 3.9.
  for (int index = 7; index < 10; index++) {
    EXPECT_CALL(*consensus_.get(),
                NonTrackedRoundReplicationFinished(RoundHasOpId(3, index), _, IsOk())).Times(1);
  }

  request.mutable_ops()->clear();
  request.mutable_preceding_id()->CopyFrom(MakeOpId(3, 9));
  request.mutable_committed_op_id()->CopyFrom(MakeOpId(3, 9));

  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.has_error());
}

TEST_F(RaftConsensusTest, TestReceivedIdIsInittedBeforeStart) {
  SetUpConsensus();
  OpIdPB opid;
  consensus_->GetLastReceivedOpId().ToPB(&opid);
  ASSERT_TRUE(opid.IsInitialized());
  ASSERT_OPID_EQ(opid, MinimumOpId());
}

// Ensure that followers reset their "last_received_current_leader"
// ConsensusStatusPB field when a new term is encountered. This is a
// correctness test for the logic on the follower side that allows the
// leader-side queue to determine which op to send next in various scenarios.
TEST_F(RaftConsensusTest, TestResetRcvdFromCurrentLeaderOnNewTerm) {
  SetUpConsensus(kMinimumTerm, 3);
  SetUpGeneralExpectations();
  ConsensusBootstrapInfo info;
  ASSERT_OK(consensus_->Start(info));

  auto request_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
  auto& request = *request_ptr;
  LWConsensusResponsePB response(&request.arena());
  int64_t caller_term = 0;
  int64_t log_index = 0;

  caller_term = 1;
  string caller_uuid = config_.peers(0).permanent_uuid();
  OpId preceding_opid = OpId::Min();

  // Heartbeat. This will cause the term to increment on the follower.
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), OpId::Min());
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), OpId::Min());

  // Replicate a no-op.
  OpId noop_opid(caller_term, ++log_index);
  AddNoOpToConsensusRequest(&request, noop_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), noop_opid);

  // New leader heartbeat. Term increase to 2.
  // Expect current term replicated to be nothing (MinimumOpId) but log
  // replicated to be everything sent so far.
  caller_term = 2;
  caller_uuid = config_.peers(1).permanent_uuid();
  preceding_opid = noop_opid;
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), preceding_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), preceding_opid);

  // Append a no-op.
  noop_opid = OpId(caller_term, ++log_index);
  AddNoOpToConsensusRequest(&request, noop_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), noop_opid);

  // New leader heartbeat. The term should rev but we should get an LMP mismatch.
  caller_term = 3;
  caller_uuid = config_.peers(0).permanent_uuid();
  preceding_opid = OpId(caller_term, log_index + 1); // Not replicated yet.
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid); // Not preceding this time.
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), OpId::Min());
  ASSERT_TRUE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(ConsensusErrorPB::PRECEDING_ENTRY_DIDNT_MATCH, response.status().error().code());

  // Decrement preceding and append a no-op.
  preceding_opid = OpId(2, log_index);
  noop_opid = OpId(caller_term, ++log_index);
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  AddNoOpToConsensusRequest(&request, noop_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid)
      << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), noop_opid)
      << response.ShortDebugString();

  // Happy case. New leader with new no-op to append right off the bat.
  // Response should be OK with all last_received* fields equal to the new no-op.
  caller_term = 4;
  caller_uuid = config_.peers(1).permanent_uuid();
  preceding_opid = noop_opid;
  noop_opid = OpId(caller_term, ++log_index);
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  AddNoOpToConsensusRequest(&request, noop_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), noop_opid);
}

TEST_F(RaftConsensusTest, TestLastLeaderReceivedNotMinimum) {
  SetUpConsensus(kMinimumTerm, 3);
  SetUpGeneralExpectations();
  ConsensusBootstrapInfo info;
  ASSERT_OK(consensus_->Start(info));

  auto request_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
  auto& request = *request_ptr;
  LWConsensusResponsePB response(&request.arena());
  int64_t caller_term = 0;
  int64_t log_index = 0;

  caller_term = 1;
  string caller_uuid = config_.peers(0).permanent_uuid();
  OpId preceding_opid = OpId::Min();

  // Heartbeat. This will cause the term to increment on the follower.
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), OpId::Min());
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), OpId::Min());

  // Replicate ops 0 -> 2000 from peer 0
  OpIdPB noop_opid_pb;
  OpId noop_opid;
  for (int i = 0; i < 2000; ++i) {
    noop_opid_pb = MakeOpId(caller_term, ++log_index);
    noop_opid = OpId::FromPB(noop_opid_pb);
    AddNoOpToConsensusRequest(&request, noop_opid);
  }
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()),  noop_opid);

  // Heartbeat from peer 1 to establish new leader
  caller_term = 2;
  caller_uuid = config_.peers(1).permanent_uuid();
  request = MakeConsensusRequest(caller_term, caller_uuid, preceding_opid);
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(caller_term, response.responder_term());
  ASSERT_EQ(OpId::FromPB(response.status().last_received()), noop_opid);
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()), OpId::Min());

  // Re-replicate ops 1->100 from peer 1 as the new leader
  log_index = 1;
  OpIdPB replicating_op_id_pb = MakeOpId(caller_term - 1, log_index);
  OpId replicating_op_id;
  request = MakeConsensusRequest(caller_term, caller_uuid, replicating_op_id);
  for (int i = 0; i < 100; ++i) {
    replicating_op_id_pb = MakeOpId(caller_term - 1, log_index++);
    replicating_op_id = OpId::FromPB(replicating_op_id_pb);
    AddNoOpToConsensusRequest(&request, replicating_op_id);
  }
  response.Clear();
  ASSERT_OK(consensus_->Update(request_ptr, &response, CoarseBigDeadline()));
  ASSERT_FALSE(response.status().has_error()) << response.ShortDebugString();
  ASSERT_EQ(OpId::FromPB(response.status().last_received_current_leader()),  replicating_op_id);
}

// Proxy for acking the RunLeaderElection RPC sent on leadership transfer.
class NoOpElectionPeerProxy : public PeerProxy {
 public:
  void UpdateAsync(
      const LWConsensusRequestPB* request, RequestTriggerMode trigger_mode,
      LWConsensusResponsePB* response, rpc::RpcController* controller,
      const rpc::ResponseCallback& callback) override {}

  void RequestConsensusVoteAsync(
      const VoteRequestPB* request, VoteResponsePB* response, rpc::RpcController* controller,
      const rpc::ResponseCallback& callback) override {}

  void RunLeaderElectionAsync(
      const RunLeaderElectionRequestPB* request, RunLeaderElectionResponsePB* response,
      rpc::RpcController* controller, const rpc::ResponseCallback& callback) override {
    callback();
  }
};

class NoOpElectionPeerProxyFactory : public PeerProxyFactory {
 public:
  NoOpElectionPeerProxyFactory()
      : messenger_(
            rpc::CreateAutoShutdownMessengerHolder(
                CHECK_RESULT(rpc::MessengerBuilder("stepdown-test").Build()))) {}

  PeerProxyPtr NewProxy(const RaftPeerPB& peer_pb) override {
    return std::make_unique<NoOpElectionPeerProxy>();
  }

  rpc::Messenger* messenger() const override { return messenger_.get(); }

 private:
  // The messenger is real (not just a stub) because RaftConsensus schedules CheckDelayedStepDown
  // on peer_proxy_factory_->messenger()->scheduler().
  rpc::AutoShutdownMessengerHolder messenger_;
};

class RaftConsensusLeaderTransferTest : public RaftConsensusTest {
 public:
  // Starts a 3-peer config as leader, with one appended op the protege (peer-0) has not received.
  void StartLeaderWithLaggingProtege() {
    SetUpConsensus(
        kMinimumTerm, /* num_peers = */ 3, std::make_unique<NoOpElectionPeerProxyFactory>());
    // These tests only assert on role changes; allow all other queue and peer manager traffic.
    SetUpGeneralExpectations();
    EXPECT_CALL(*peer_manager_, UpdateRaftConfig(_)).Times(AnyNumber());
    EXPECT_CALL(*queue_, Init(_)).Times(AnyNumber());
    EXPECT_CALL(*queue_, SetLeaderMode(_, _, _, _, _)).Times(AnyNumber());
    EXPECT_CALL(*queue_, SetNonLeaderMode()).Times(AnyNumber());
    EXPECT_CALL(*consensus_.get(), AppendNewRoundsToQueueUnlocked(_, _)).Times(AnyNumber());
    EXPECT_CALL(*queue_, AppendOperationsMock(_, _, _)).Times(AnyNumber());

    ConsensusBootstrapInfo info;
    ASSERT_OK(consensus_->Start(info));
    ASSERT_OK(consensus_->EmulateElection());

    protege_ = config_.peers(0).permanent_uuid();
    EXPECT_CALL(*queue_, CanPeerBecomeLeader(protege_)).WillRepeatedly(Return(true));

    const auto protege_op = AppendNoOpRound()->id();
    SetProtegeLastReceivedOp(protege_op);
    leader_last_op_ = AppendNoOpRound()->id();
  }

  void SetProtegeLastReceivedOp(const OpId& op_id) {
    EXPECT_CALL(*queue_, PeerLastReceivedOpId(protege_)).WillRepeatedly(Return(op_id));
  }

  void RequestStepDownToProtege() {
    LeaderStepDownRequestPB req;
    req.set_tablet_id(kTestTablet);
    req.set_new_leader_uuid(protege_);
    LeaderStepDownResponsePB resp;
    ASSERT_OK(consensus_->StepDown(&req, &resp));
    ASSERT_FALSE(resp.has_error()) << resp.ShortDebugString();
  }

  // Simulates the queue's majority-replicated notification, which completes a pending transfer.
  void DeliverMajorityReplicatedNotification() {
    OpId committed_index;
    OpId last_applied_op_id;
    consensus_->TEST_UpdateMajorityReplicated(
        leader_last_op_, &committed_index, &last_applied_op_id);
  }

 protected:
  std::string protege_;
  OpId leader_last_op_;
};

// A step down must stay pending until the protege's log covers every appended op. Write pipelining
// acks at append time, so transferring leadership too early can discard ops.
TEST_F(RaftConsensusLeaderTransferTest, TransfersOnlyToSynchronizedProtege) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_protege_synchronization_timeout_ms) = 3600 * 1000;
  ASSERT_NO_FATALS(StartLeaderWithLaggingProtege());
  ASSERT_NO_FATALS(RequestStepDownToProtege());
  ASSERT_EQ(consensus_->GetActiveRole(), PeerRole::LEADER);
  ASSERT_NOK(TryReplicateNoOpRound());

  // If the protege is lagging, ensure that we don't stepdown to it yet.
  ASSERT_NO_FATALS(DeliverMajorityReplicatedNotification());
  ASSERT_EQ(consensus_->GetActiveRole(), PeerRole::LEADER);

  // Once the protege has the whole log, the next notification completes the transfer.
  SetProtegeLastReceivedOp(leader_last_op_);
  ASSERT_NO_FATALS(DeliverMajorityReplicatedNotification());
  ASSERT_EQ(consensus_->GetActiveRole(), PeerRole::FOLLOWER);
}

// If the protege never catches up, the protege_synchronization_timeout_ms transfers leadership
// unconditionally, so a step down cannot get stuck behind a stream of async writes.
TEST_F(RaftConsensusLeaderTransferTest, TransfersToLaggingProtegeAfterTimeout) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_protege_synchronization_timeout_ms) = 500;
  ASSERT_NO_FATALS(StartLeaderWithLaggingProtege());
  ASSERT_NO_FATALS(RequestStepDownToProtege());
  ASSERT_EQ(consensus_->GetActiveRole(), PeerRole::LEADER);
  ASSERT_NOK(TryReplicateNoOpRound());

  ASSERT_OK(WaitFor(
      [this]() -> Result<bool> { return consensus_->GetActiveRole() == PeerRole::FOLLOWER; },
      MonoDelta::FromSeconds(10), "Leadership transferred after timeout"));
}

namespace {

class CountingVotePeerProxy : public TestPeerProxy {
 public:
  CountingVotePeerProxy(ThreadPool* pool, std::atomic<int>* vote_requests)
      : TestPeerProxy(pool), vote_requests_(vote_requests) {}

  void UpdateAsync(const LWConsensusRequestPB* request,
                   RequestTriggerMode trigger_mode,
                   LWConsensusResponsePB* response,
                   rpc::RpcController* controller,
                   const rpc::ResponseCallback& callback) override {
    RegisterCallbackAndRespond(Method::kUpdate, callback);
  }

  void RequestConsensusVoteAsync(const VoteRequestPB* request,
                                 VoteResponsePB* response,
                                 rpc::RpcController* controller,
                                 const rpc::ResponseCallback& callback) override {
    vote_requests_->fetch_add(1, std::memory_order_acq_rel);
    response->set_responder_uuid(request->dest_uuid());
    response->set_preelection(request->preelection());
    response->set_responder_term(
        request->preelection() ? request->candidate_term() - 1 : request->candidate_term());
    response->set_vote_granted(false);
    RegisterCallbackAndRespond(Method::kRequestVote, callback);
  }

 private:
  std::atomic<int>* vote_requests_;
};

class CountingVotePeerProxyFactory : public PeerProxyFactory {
 public:
  CountingVotePeerProxyFactory(ThreadPool* pool, std::atomic<int>* vote_requests)
      : pool_(pool),
        vote_requests_(vote_requests),
        messenger_(rpc::CreateAutoShutdownMessengerHolder(
            CHECK_RESULT(rpc::MessengerBuilder("lmp-snooze-test").Build()))) {}

  PeerProxyPtr NewProxy(const RaftPeerPB& peer_pb) override {
    return std::make_unique<CountingVotePeerProxy>(pool_, vote_requests_);
  }

  rpc::Messenger* messenger() const override {
    return messenger_.get();
  }

 private:
  ThreadPool* pool_;
  std::atomic<int>* vote_requests_;
  rpc::AutoShutdownMessengerHolder messenger_;
};

class ToggleableWriteStopOperationFactory : public MockOperationFactory {
 public:
  bool AreWritesStopped() override {
    return writes_stopped_.load(std::memory_order_acquire);
  }

  void SetWritesStopped(bool stopped) {
    writes_stopped_.store(stopped, std::memory_order_release);
  }

 private:
  std::atomic<bool> writes_stopped_{false};
};

} // namespace

class RaftConsensusLmpSnoozeTest : public RaftConsensusTest {
 public:
  void SetUp() override {
    RaftConsensusTest::SetUp();
    saved_fd_ = FLAGS_enable_leader_failure_detection;
    saved_hb_ms_ = FLAGS_raft_heartbeat_interval_ms;
    saved_missed_periods_ = FLAGS_leader_failure_max_missed_heartbeat_periods;
    saved_max_lmp_snoozes_ = FLAGS_raft_max_consecutive_lmp_mismatch_snoozes;

    // 100 ms * kTimeMultiplier * 6 = 600 ms * kTimeMultiplier election timeout.
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_leader_failure_detection) = true;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_heartbeat_interval_ms) = 100 * kTimeMultiplier;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_failure_max_missed_heartbeat_periods) = 6.0;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 2;

    ASSERT_OK(ThreadPoolBuilder("counting-vote-proxy").set_max_threads(2).Build(&vote_proxy_pool_));
    auto write_stop_factory = std::make_unique<ToggleableWriteStopOperationFactory>();
    write_stop_factory_ = write_stop_factory.get();
    operation_factory_ = std::move(write_stop_factory);
  }

  void TearDown() override {
    if (consensus_) {
      consensus_->Shutdown();
    }
    if (vote_proxy_pool_) {
      // Execute all queued vote callbacks before Shutdown() so no in-flight LeaderElection is
      // destroyed undecided (which hits DCHECK(has_responded_) in ~LeaderElection).
      vote_proxy_pool_->Wait();
      vote_proxy_pool_->Shutdown();
    }
    consensus_.reset();
    vote_proxy_pool_.reset();
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_enable_leader_failure_detection) = saved_fd_;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_heartbeat_interval_ms) = saved_hb_ms_;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_leader_failure_max_missed_heartbeat_periods) =
        saved_missed_periods_;
    ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) =
        saved_max_lmp_snoozes_;
    RaftConsensusTest::TearDown();
  }

  void StartFollowerAtTerm1Committed1() {
    SetUpConsensus(kMinimumTerm, /* num_peers= */ 3,
                   std::make_unique<CountingVotePeerProxyFactory>(
                       vote_proxy_pool_.get(), &vote_requests_));
    SetUpGeneralExpectations();
    ConsensusBootstrapInfo info;
    ASSERT_OK(consensus_->Start(info));

    leader_uuid_ = config_.peers(0).permanent_uuid();
    other_follower_uuid_ = config_.peers(1).permanent_uuid();

    // Accept and commit OpId(1, 1) from the leader so the follower is established in term 1.
    auto req_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
    *req_ptr = MakeConsensusRequest(/* caller_term= */ 1, leader_uuid_, OpId::Min());
    AddNoOpToConsensusRequest(req_ptr.get(), OpId(1, 1));
    OpId(1, 1).ToPB(req_ptr->mutable_committed_op_id());
    LWConsensusResponsePB resp(&req_ptr->arena());
    ASSERT_OK(consensus_->Update(req_ptr, &resp, CoarseBigDeadline()));
    ASSERT_FALSE(resp.status().has_error()) << resp.ShortDebugString();
    ASSERT_EQ(consensus_->GetLastCommittedOpId(), OpId(1, 1));
  }

  void SendAcceptedHeartbeat(int64_t caller_term, const OpId& op_id) {
    auto req_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
    *req_ptr = MakeConsensusRequest(caller_term, leader_uuid_, op_id);
    op_id.ToPB(req_ptr->mutable_committed_op_id());
    LWConsensusResponsePB resp(&req_ptr->arena());
    ASSERT_OK(consensus_->Update(req_ptr, &resp, CoarseBigDeadline()));
    ASSERT_FALSE(resp.status().has_error()) << resp.ShortDebugString();
  }

  void SendLmpProbe(
      int64_t caller_term, const OpId& preceding_id, const OpId& committed_id,
      ConsensusErrorPB::Code expected_error = ConsensusErrorPB::PRECEDING_ENTRY_DIDNT_MATCH,
      std::optional<uint32_t> lease_duration_ms = std::nullopt) {
    auto req_ptr = rpc::MakeSharedMessage<LWConsensusRequestPB>();
    *req_ptr = MakeConsensusRequest(caller_term, leader_uuid_, preceding_id);
    committed_id.ToPB(req_ptr->mutable_committed_op_id());
    if (lease_duration_ms) {
      req_ptr->set_leader_lease_duration_ms(*lease_duration_ms);
    }
    LWConsensusResponsePB resp(&req_ptr->arena());
    ASSERT_OK(consensus_->Update(req_ptr, &resp, CoarseBigDeadline()));
    ASSERT_TRUE(resp.status().has_error()) << resp.ShortDebugString();
    ASSERT_EQ(resp.status().error().code(), expected_error) << resp.ShortDebugString();
  }

 protected:
  std::unique_ptr<ThreadPool> vote_proxy_pool_;
  std::atomic<int> vote_requests_{0};
  ToggleableWriteStopOperationFactory* write_stop_factory_ = nullptr;
  std::string leader_uuid_;
  std::string other_follower_uuid_;
  bool saved_fd_ = false;
  int32_t saved_hb_ms_ = 500;
  double saved_missed_periods_ = 6.0;
  int32_t saved_max_lmp_snoozes_ = 2;
};

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchWithCommittedProgressSnoozesWithoutWithholdingVotes) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 0;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  // Repeated 0-op probes whose committed_op_id keeps advancing prove the leader holds a quorum.
  // Span > 2x the 600 ms election timeout while injecting a large lease to ensure LMP probes do
  // not record leader leases or extend withhold_votes_until_.
  const auto probe_interval = MonoDelta::FromMilliseconds(200 * kTimeMultiplier);
  for (int i = 2; i <= 8; ++i) {
    SleepFor(probe_interval);
    ASSERT_NO_FATALS(SendLmpProbe(
        /* caller_term= */ 1, OpId(1, 100), OpId(1, i),
        ConsensusErrorPB::PRECEDING_ENTRY_DIDNT_MATCH, /* lease_duration_ms= */ 60000));
    ASSERT_EQ(vote_requests_.load(), 0)
        << "Follower started election despite leader committed_op_id advancing to " << i;
  }

  // Original accepted update's 600 ms withhold_votes_until_ window has long expired; LMP probes
  // must not have extended it, so a pre-election RequestVote must NOT fail with LEADER_IS_ALIVE
  // and must NOT report the 60 s lease carried on the LMP probe.
  VoteRequestPB vote_req;
  vote_req.set_dest_uuid(consensus_->peer_uuid());
  vote_req.set_tablet_id(kTestTablet);
  vote_req.set_candidate_uuid(other_follower_uuid_);
  vote_req.set_candidate_term(2);
  vote_req.set_preelection(true);
  vote_req.set_ignore_live_leader(false);
  OpId(1, 100).ToPB(vote_req.mutable_candidate_status()->mutable_last_received());

  VoteResponsePB vote_resp;
  ASSERT_OK(consensus_->RequestVote(&vote_req, &vote_resp));
  ASSERT_TRUE(vote_resp.vote_granted()) << vote_resp.ShortDebugString();
  ASSERT_EQ(vote_resp.remaining_leader_lease_duration_ms_size(), 0);
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchWithoutProgressBoundedAndAllowsFailover) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 2;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  const auto step = MonoDelta::FromMilliseconds(250 * kTimeMultiplier);
  // First two probes without committed progress snooze the failure detector (covering transient
  // slow-transfer retries before the entry reaches quorum).
  for (int i = 0; i < 2; ++i) {
    SleepFor(step);
    ASSERT_NO_FATALS(SendLmpProbe(/* caller_term= */ 1, OpId(1, 5), OpId(1, 1)));
    ASSERT_EQ(vote_requests_.load(), 0);
  }
  // 750 ms * kTimeMultiplier have elapsed (> 600 ms timeout) with 2nd probe still keeping FD alive.
  SleepFor(step);
  ASSERT_EQ(vote_requests_.load(), 0);

  // Subsequent probes with no committed progress must stop snoozing so a permanently blackholed
  // or leaseless leader cannot suppress failover forever.
  ASSERT_OK(WaitFor(
      [&]() -> Result<bool> {
        SendLmpProbe(/* caller_term= */ 1, OpId(1, 5), OpId(1, 1));
        return vote_requests_.load() > 0;
      },
      MonoDelta::FromSeconds(10),
      "Follower triggers election once consecutive no-progress LMP snooze budget is exhausted",
      MonoDelta::FromMilliseconds(100 * kTimeMultiplier)));
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchStuckHighCommittedIndexAllowsFailover) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 1;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  // Even when the leader's committed_op_id (10) is ahead of the follower's (1), if it stops
  // advancing (e.g., leader lost quorum after committing 10), only the first probe advances the
  // watermark; subsequent probes consume the bounded budget and then allow failover.
  ASSERT_OK(WaitFor(
      [&]() -> Result<bool> {
        SendLmpProbe(/* caller_term= */ 1, OpId(1, 20), OpId(1, 10));
        return vote_requests_.load() > 0;
      },
      MonoDelta::FromSeconds(10),
      "Follower triggers election when leader's high committed_op_id stops advancing",
      MonoDelta::FromMilliseconds(150 * kTimeMultiplier)));
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchBudgetResetsAfterAcceptedUpdate) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 1;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  const auto step = MonoDelta::FromMilliseconds(250 * kTimeMultiplier);
  // Consume the single no-progress snooze budget.
  SleepFor(step);
  ASSERT_NO_FATALS(SendLmpProbe(/* caller_term= */ 1, OpId(1, 5), OpId(1, 1)));
  ASSERT_EQ(vote_requests_.load(), 0);

  // An accepted update resets the consecutive LMP snooze counter.
  ASSERT_NO_FATALS(SendAcceptedHeartbeat(/* caller_term= */ 1, OpId(1, 1)));

  // A subsequent no-progress LMP probe gets a fresh snooze budget and keeps FD alive past timeout.
  SleepFor(step);
  ASSERT_NO_FATALS(SendLmpProbe(/* caller_term= */ 1, OpId(1, 5), OpId(1, 1)));
  SleepFor(MonoDelta::FromMilliseconds(400 * kTimeMultiplier));
  ASSERT_EQ(vote_requests_.load(), 0);
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchInvalidTermNeverSnoozes) {
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  // Advance follower to term 2 via an accepted heartbeat.
  ASSERT_NO_FATALS(SendAcceptedHeartbeat(/* caller_term= */ 2, OpId(1, 1)));

  // Probes from stale term 1 must return INVALID_TERM and must NOT snooze the failure detector,
  // even if they carry a high committed_op_id.
  ASSERT_OK(WaitFor(
      [&]() -> Result<bool> {
        SendLmpProbe(
            /* caller_term= */ 1, OpId(1, 100), OpId(1, 100), ConsensusErrorPB::INVALID_TERM);
        return vote_requests_.load() > 0;
      },
      MonoDelta::FromSeconds(10),
      "Follower triggers election despite stale-term UpdateConsensus probes",
      MonoDelta::FromMilliseconds(100 * kTimeMultiplier)));
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchKillSwitchDisablesSnooze) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = -1;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());

  int committed_idx = 2;
  ASSERT_OK(WaitFor(
      [&]() -> Result<bool> {
        SendLmpProbe(/* caller_term= */ 1, OpId(1, 100), OpId(1, committed_idx++));
        return vote_requests_.load() > 0;
      },
      MonoDelta::FromSeconds(10),
      "Follower triggers election when LMP-mismatch snoozing is disabled",
      MonoDelta::FromMilliseconds(100 * kTimeMultiplier)));
}

TEST_F(RaftConsensusLmpSnoozeTest, LmpMismatchWriteStoppedFollowerSnoozes) {
  ANNOTATE_UNPROTECTED_WRITE(FLAGS_raft_max_consecutive_lmp_mismatch_snoozes) = 0;
  ASSERT_NO_FATALS(StartFollowerAtTerm1Committed1());
  write_stop_factory_->SetWritesStopped(true);

  // Even with max_consecutive_lmp_mismatch_snoozes == 0 and no committed progress, a follower
  // rejecting writes locally due to RocksDB write stop snoozes on valid-leader LMP probes.
  const auto probe_interval = MonoDelta::FromMilliseconds(200 * kTimeMultiplier);
  for (int i = 0; i < 6; ++i) {
    SleepFor(probe_interval);
    ASSERT_NO_FATALS(SendLmpProbe(/* caller_term= */ 1, OpId(1, 10), OpId(1, 1)));
    ASSERT_EQ(vote_requests_.load(), 0);
  }
}

} // namespace yb::consensus
