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

#include "yb/ash/wait_state.h"

#include <algorithm>
#include <bit>
#include <functional>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "yb/common/common.pb.h"

#include "yb/gutil/casts.h"
#include "yb/gutil/sysinfo.h"

#include "yb/util/debug.h"
#include "yb/util/format.h"
#include "yb/util/lanes.h"
#include "yb/util/random_util.h"
#include "yb/util/test_thread_holder.h"
#include "yb/util/test_util.h"
#include "yb/util/tsan_util.h"

namespace yb {

using yb::ash::AshAuxInfo;
using yb::ash::AshMetadata;
using yb::ash::RpcRequestIdBlock;
using yb::ash::WaitStateCode;
using yb::ash::WaitStateInfo;
using yb::ash::WaitStateInfoPtr;
using yb::ash::WaitStateRegistration;
using yb::ash::WaitStateTracker;
using yb::ash::WaitStateTrackerMode;

class WaitStateTest : public YBTest {};

HostPort RandomHostPort() {
  return HostPort(
      Format("host-$0", RandomUniformInt<uint16_t>(0, 10)), RandomUniformInt<uint16_t>());
}

AshMetadata GenerateRandomMetadata() {
  return AshMetadata{
      .root_request_id{Uuid::Generate()},
      .top_level_node_id{Uuid::Generate()},
      .query_id = RandomUniformInt<uint64_t>(),
      .plan_id = RandomUniformInt<uint64_t>(),
      .pid = RandomUniformInt<pid_t>(),
      .database_id = RandomUniformInt<uint32_t>(),
      .user_id = RandomUniformInt<uint32_t>(),
      .rpc_request_id = RandomUniformInt<int64_t>(),
      .client_host_port = RandomHostPort()};
}

void testToAndFromPB() {
  AshMetadata meta1 = GenerateRandomMetadata();
  AshMetadataPB pb;
  meta1.ToPB(&pb);
  ASSERT_EQ(pb.root_request_id().size(), kUuidSize);
  ASSERT_EQ(pb.top_level_node_id().size(), kUuidSize);
  AshMetadata meta2 = AshMetadata::FromPB(pb);
  ASSERT_EQ(meta1.root_request_id, meta2.root_request_id);
  ASSERT_EQ(meta1.top_level_node_id, meta2.top_level_node_id);
  ASSERT_EQ(meta1.query_id, meta2.query_id);
  ASSERT_EQ(meta1.plan_id, meta2.plan_id);
  ASSERT_EQ(meta1.pid, meta2.pid);
  ASSERT_EQ(meta1.database_id, meta2.database_id);
  ASSERT_EQ(meta1.user_id, meta2.user_id);
  ASSERT_EQ(meta1.rpc_request_id, meta2.rpc_request_id);
  ASSERT_EQ(meta1.client_host_port, meta2.client_host_port);
}

TEST(WaitStateTest, TestToAndFromPB) {
  testToAndFromPB();
}

TEST(WaitStateTest, TestUpdate) {
  AshMetadata meta1 = GenerateRandomMetadata();
  const AshMetadata meta1_copy = meta1;
  // Update 4 fields, rest unset.
  AshMetadataPB pb1;
  auto pb1_root_request_id = Uuid::Generate();
  pb1_root_request_id.ToBytes(pb1.mutable_root_request_id());
  pb1.set_query_id(RandomUniformInt<uint64_t>());
  pb1.set_plan_id(RandomUniformInt<uint64_t>());
  pb1.set_pid(RandomUniformInt<pid_t>());
  HostPortToPB(RandomHostPort(), pb1.mutable_client_host_port());
  meta1.UpdateFrom(AshMetadata::FromPB(pb1));
  ASSERT_EQ(meta1.root_request_id, pb1_root_request_id);
  ASSERT_EQ(meta1.top_level_node_id, meta1_copy.top_level_node_id);
  ASSERT_EQ(meta1.query_id, pb1.query_id());
  ASSERT_EQ(meta1.plan_id, pb1.plan_id());
  ASSERT_EQ(meta1.pid, pb1.pid());
  ASSERT_EQ(meta1.database_id, meta1_copy.database_id);
  ASSERT_EQ(meta1.user_id, meta1_copy.user_id);
  ASSERT_EQ(meta1.rpc_request_id, meta1_copy.rpc_request_id);
  ASSERT_EQ(meta1.client_host_port, HostPortFromPB(pb1.client_host_port()));

  meta1 = meta1_copy;
  // Update 2 other fields, rest unset.
  AshMetadataPB pb2;
  auto pb2_top_level_node_id = Uuid::Generate();
  pb2_top_level_node_id.ToBytes(pb2.mutable_top_level_node_id());
  pb2.set_rpc_request_id(RandomUniformInt<int64_t>());
  meta1.UpdateFrom(AshMetadata::FromPB(pb2));
  ASSERT_EQ(meta1.root_request_id, meta1_copy.root_request_id);
  ASSERT_EQ(meta1.top_level_node_id, pb2_top_level_node_id);
  ASSERT_EQ(meta1.query_id, meta1_copy.query_id);
  ASSERT_EQ(meta1.plan_id, meta1_copy.plan_id);
  ASSERT_EQ(meta1.pid, meta1_copy.pid);
  ASSERT_EQ(meta1.user_id, meta1_copy.user_id);
  ASSERT_EQ(meta1.rpc_request_id, pb2.rpc_request_id());
  ASSERT_EQ(meta1.client_host_port, meta1_copy.client_host_port);
}

namespace {

// num_lanes lanes over fake 2-CPU domains. Affinity is off, so a thread given a lane keeps its CPU
// mask and the fake CPUs need not exist.
LaneTopology FakeLaneTopology(size_t num_lanes) {
  std::vector<CpuSet> domains;
  for (size_t i = 0; i != num_lanes; ++i) {
    CpuSet domain;
    domain.Set(2 * i);
    domain.Set(2 * i + 1);
    domains.push_back(domain);
  }
  return LaneTopology::Build(LaneTopologyOptions{
      .domains = std::move(domains),
      .process_cpuset = CpuSet::FirstN(2 * num_lanes),
      .requested_lanes = num_lanes,
      .affinity_enabled = false,
  });
}

WaitStateInfoPtr NewWaitState() {
  auto result = std::make_shared<WaitStateInfo>();
  SET_WAIT_STATUS_TO(result, OnCpu_Active);
  return result;
}

// Runs f on a new thread with the given lane and waits for it.
void RunInLane(LaneId lane, const std::function<void()>& f) {
  TestThreadHolder holder;
  holder.AddThread([lane, &f] {
    SetThisThreadLane(lane);
    f();
  });
  holder.JoinAll();
}

std::unordered_multiset<WaitStateInfo*> Enumerate(const WaitStateTracker& tracker) {
  std::unordered_multiset<WaitStateInfo*> result;
  for (const auto& wait_state : tracker.GetWaitStates()) {
    result.insert(wait_state.get());
  }
  return result;
}

} // namespace

TEST(WaitStateTest, LaneShardSelection) {
  constexpr size_t kLanes = 3;
  constexpr size_t kPerThread = 2;
  TEST_SetLaneTopology scope(FakeLaneTopology(kLanes));
  ASSERT_TRUE(LaneModeActive());
  ASSERT_EQ(GetLaneTopology().num_lanes(), kLanes);

  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  std::vector<WaitStateInfoPtr> wait_states;
  std::vector<WaitStateRegistration> registrations;
  for (size_t lane = 0; lane != kLanes; ++lane) {
    RunInLane(narrow_cast<LaneId>(lane), [&] {
      for (size_t i = 0; i != kPerThread; ++i) {
        auto& wait_state = wait_states.emplace_back(NewWaitState());
        auto& registration = registrations.emplace_back(tracker.Track(wait_state));
        ASSERT_EQ(tracker.TEST_LaneShardIndex(registration), lane);
        ASSERT_EQ(tracker.TEST_HashedShardIndex(registration), std::nullopt);
      }
    });
  }
  ASSERT_EQ(tracker.TEST_NumLaneSlots(), kLanes * kPerThread);
  ASSERT_EQ(tracker.TEST_NumHashedSlots(), 0);

  // Unlaned threads, and a lane past the lane count, use hashed shards; a thread keeps its shard.
  for (auto lane : {kNoLane, narrow_cast<LaneId>(kLanes), narrow_cast<LaneId>(kLanes + 5)}) {
    RunInLane(lane, [&] {
      std::optional<size_t> first_shard;
      for (size_t i = 0; i != kPerThread; ++i) {
        auto& wait_state = wait_states.emplace_back(NewWaitState());
        auto& registration = registrations.emplace_back(tracker.Track(wait_state));
        ASSERT_EQ(tracker.TEST_LaneShardIndex(registration), std::nullopt);
        auto shard = tracker.TEST_HashedShardIndex(registration);
        ASSERT_TRUE(shard.has_value());
        ASSERT_LT(*shard, tracker.TEST_NumHashedShards());
        if (first_shard) {
          ASSERT_EQ(shard, first_shard);
        }
        first_shard = shard;
      }
    });
  }
  ASSERT_EQ(tracker.TEST_NumLaneSlots(), kLanes * kPerThread);
  ASSERT_EQ(tracker.TEST_NumHashedSlots(), 3 * kPerThread);
  ASSERT_EQ(tracker.GetWaitStates().size(), wait_states.size());

  // With lane mode off, a laned thread uses a hashed shard, and entries already in lane shards
  // are still listed.
  {
    TEST_SetLaneTopology lanes_off(LaneTopology{});
    ASSERT_FALSE(LaneModeActive());
    std::unordered_multiset<WaitStateInfo*> expected;
    for (const auto& wait_state : wait_states) {
      expected.insert(wait_state.get());
    }
    ASSERT_EQ(Enumerate(tracker), expected);
    RunInLane(0, [&] {
      auto& wait_state = wait_states.emplace_back(NewWaitState());
      auto& registration = registrations.emplace_back(tracker.Track(wait_state));
      ASSERT_TRUE(tracker.TEST_HashedShardIndex(registration).has_value());
    });
    ASSERT_EQ(tracker.TEST_NumLaneSlots(), kLanes * kPerThread);
    expected.insert(wait_states.back().get());
    ASSERT_EQ(Enumerate(tracker), expected);

    WaitStateTracker unlaned_tracker(WaitStateTrackerMode::kSharded);
    RunInLane(0, [&] {
      auto registration = unlaned_tracker.Track(NewWaitState());
      ASSERT_TRUE(unlaned_tracker.TEST_HashedShardIndex(registration).has_value());
    });
    ASSERT_EQ(unlaned_tracker.TEST_NumLaneSlots(), 0);
  }
}

TEST(WaitStateTest, UntrackFromOtherThread) {
  TEST_SetLaneTopology scope(FakeLaneTopology(2));
  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  auto laned = NewWaitState();
  auto unlaned = NewWaitState();
  WaitStateRegistration laned_registration;
  WaitStateRegistration unlaned_registration;
  RunInLane(1, [&] { laned_registration = tracker.Track(laned); });
  RunInLane(kNoLane, [&] { unlaned_registration = tracker.Track(unlaned); });
  ASSERT_EQ(tracker.TEST_LaneShardIndex(laned_registration), 1);
  ASSERT_TRUE(tracker.TEST_HashedShardIndex(unlaned_registration).has_value());
  ASSERT_EQ(Enumerate(tracker), (std::unordered_multiset<WaitStateInfo*>{
      laned.get(), unlaned.get()}));

  const auto laned_slot = laned_registration.TEST_slot();
  RunInLane(0, [&] { laned_registration.Reset(); });
  RunInLane(kNoLane, [&] { unlaned_registration.Reset(); });
  ASSERT_TRUE(laned_registration.empty());
  ASSERT_TRUE(unlaned_registration.empty());
  ASSERT_TRUE(tracker.GetWaitStates().empty());
  // The tracker no longer holds a reference.
  ASSERT_EQ(laned.use_count(), 1);
  ASSERT_EQ(unlaned.use_count(), 1);

  // The slot freed from lane 0's thread is reused by lane 1.
  RunInLane(1, [&] {
    auto registration = tracker.Track(laned);
    ASSERT_EQ(tracker.TEST_LaneShardIndex(registration), 1);
    ASSERT_EQ(registration.TEST_slot(), laned_slot);
  });
  ASSERT_EQ(tracker.TEST_NumLaneSlots(), 1);
}

TEST(WaitStateTest, LegacyModeUsesOneShard) {
  TEST_SetLaneTopology scope(FakeLaneTopology(2));
  WaitStateTracker legacy(WaitStateTrackerMode::kLegacySingleShard);
  ASSERT_EQ(legacy.TEST_NumHashedShards(), 1);
  std::vector<WaitStateRegistration> registrations;
  for (auto lane : {LaneId{0}, LaneId{1}, kNoLane}) {
    RunInLane(lane, [&] {
      auto& registration = registrations.emplace_back(legacy.Track(NewWaitState()));
      ASSERT_EQ(legacy.TEST_HashedShardIndex(registration), 0);
      ASSERT_EQ(legacy.TEST_LaneShardIndex(registration), std::nullopt);
    });
  }
  ASSERT_EQ(legacy.TEST_NumLaneSlots(), 0);
  ASSERT_EQ(legacy.TEST_NumHashedSlots(), 3);
  ASSERT_EQ(legacy.GetWaitStates().size(), 3);

  WaitStateTracker sharded(WaitStateTrackerMode::kSharded);
  const auto expected_shards = std::clamp<size_t>(
      std::bit_ceil(static_cast<size_t>(std::max(base::NumCPUs() / 8, 1))), 8, 64);
  ASSERT_EQ(sharded.TEST_NumHashedShards(), expected_shards);
}

TEST(WaitStateTest, VisibilityAtQuiescence) {
  constexpr size_t kLanes = 2;
  constexpr size_t kPerThread = 30;
  TEST_SetLaneTopology scope(FakeLaneTopology(kLanes));
  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  std::vector<WaitStateInfoPtr> wait_states;
  std::vector<WaitStateRegistration> registrations;
  for (auto lane : {LaneId{0}, LaneId{1}, kNoLane, kNoLane}) {
    RunInLane(lane, [&] {
      for (size_t i = 0; i != kPerThread; ++i) {
        registrations.push_back(tracker.Track(wait_states.emplace_back(NewWaitState())));
      }
    });
  }
  const auto total = wait_states.size();
  ASSERT_EQ(tracker.TEST_NumSlots(), total);

  // Untrack every third entry, from this thread.
  std::unordered_multiset<WaitStateInfo*> expected;
  for (size_t i = 0; i != total; ++i) {
    if (i % 3 == 0) {
      registrations[i].Reset();
    } else {
      expected.insert(wait_states[i].get());
    }
  }
  ASSERT_EQ(Enumerate(tracker), expected);

  // Retrack them from this thread, whose hashed shard may be new to them, then cycle them once
  // more: the second cycle reuses the freed slots, so the high-water mark stays.
  for (size_t i = 0; i < total; i += 3) {
    registrations[i] = tracker.Track(wait_states[i]);
    expected.insert(wait_states[i].get());
  }
  ASSERT_EQ(Enumerate(tracker), expected);
  const auto high_water = tracker.TEST_NumSlots();
  ASSERT_GE(high_water, total);
  ASSERT_LE(high_water, total + total / 3);
  for (size_t i = 0; i < total; i += 3) {
    registrations[i].Reset();
  }
  for (size_t i = 0; i < total; i += 3) {
    registrations[i] = tracker.Track(wait_states[i]);
  }
  ASSERT_EQ(Enumerate(tracker), expected);
  ASSERT_EQ(tracker.TEST_NumSlots(), high_water);

  registrations.clear();
  ASSERT_TRUE(tracker.GetWaitStates().empty());
  ASSERT_EQ(tracker.TEST_NumSlots(), high_water);
  for (const auto& wait_state : wait_states) {
    ASSERT_EQ(wait_state.use_count(), 1);
  }
}

TEST(WaitStateTest, RegistrationMoveAndReset) {
  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  auto first = NewWaitState();
  auto second = NewWaitState();

  WaitStateRegistration empty;
  ASSERT_TRUE(empty.empty());
  empty.Reset();
  ASSERT_TRUE(empty.empty());

  auto registration = tracker.Track(first);
  ASSERT_FALSE(registration.empty());
  WaitStateRegistration moved(std::move(registration));
  ASSERT_TRUE(registration.empty());  // NOLINT(bugprone-use-after-move)
  ASSERT_FALSE(moved.empty());
  registration.Reset();
  ASSERT_EQ(Enumerate(tracker), (std::unordered_multiset<WaitStateInfo*>{first.get()}));

  // Move assignment untracks the target's entry.
  auto other = tracker.Track(second);
  ASSERT_EQ(tracker.GetWaitStates().size(), 2);
  other = std::move(moved);
  ASSERT_TRUE(moved.empty());  // NOLINT(bugprone-use-after-move)
  ASSERT_EQ(Enumerate(tracker), (std::unordered_multiset<WaitStateInfo*>{first.get()}));

  other.Reset();
  ASSERT_TRUE(other.empty());
  ASSERT_TRUE(tracker.GetWaitStates().empty());
  other.Reset();
  ASSERT_TRUE(tracker.GetWaitStates().empty());

  // Destroying a moved-from registration leaves the entry tracked.
  {
    auto source = tracker.Track(second);
    other = std::move(source);
  }
  ASSERT_EQ(Enumerate(tracker), (std::unordered_multiset<WaitStateInfo*>{second.get()}));
  other.Reset();

  // A registration held by a copyable callback is untracked by the last copy, even if the callback
  // is never called.
  {
    auto shared = std::make_shared<WaitStateRegistration>(tracker.Track(first));
    std::function<void()> callback = [shared] { shared->Reset(); };
    shared.reset();
    auto copy = callback;
    callback = nullptr;
    ASSERT_EQ(tracker.GetWaitStates().size(), 1);
  }
  ASSERT_TRUE(tracker.GetWaitStates().empty());
  ASSERT_EQ(first.use_count(), 1);
}

TEST(WaitStateTest, TrackNullIsEmpty) {
  if (kIsDebug) {
    GTEST_SKIP() << "Tracking null is a DFATAL in debug builds";
  }
  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  auto registration = tracker.Track(nullptr);
  ASSERT_TRUE(registration.empty());
  ASSERT_EQ(tracker.TEST_NumSlots(), 0);
  ASSERT_TRUE(tracker.GetWaitStates().empty());
}

namespace {

// Producers repeatedly track a fresh wait state, update it, untrack it and drop it, while an
// enumerator lists the tracker and builds a protobuf of every entry. Each producer also holds one
// entry for the whole run, which every enumeration must list exactly once.
void RunTrackerStress(const std::vector<LaneId>& producer_lanes) {
  WaitStateTracker tracker(WaitStateTrackerMode::kSharded);
  std::vector<WaitStateInfoPtr> persistent(producer_lanes.size());
  std::vector<WaitStateRegistration> persistent_registrations(producer_lanes.size());
  std::atomic<size_t> num_started{0};
  std::atomic<size_t> num_ops{0};
  std::atomic<size_t> num_enumerations{0};
  TestThreadHolder holder;
  for (size_t i = 0; i != producer_lanes.size(); ++i) {
    holder.AddThreadFunctor([&, i, lane = producer_lanes[i]] {
      SetThisThreadLane(lane);
      persistent[i] = NewWaitState();
      persistent_registrations[i] = tracker.Track(persistent[i]);
      ++num_started;
      while (!holder.stop_flag().load(std::memory_order_acquire)) {
        auto wait_state = NewWaitState();
        auto registration = tracker.Track(wait_state);
        SET_WAIT_STATUS_TO(wait_state, OnCpu_Passive);
        SET_WAIT_STATUS_TO(wait_state, Idle);
        registration.Reset();
        wait_state.reset();
        num_ops.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  holder.AddThreadFunctor([&] {
    while (num_started.load(std::memory_order_acquire) != producer_lanes.size()) {
      std::this_thread::yield();
    }
    while (!holder.stop_flag().load(std::memory_order_acquire)) {
      std::unordered_map<WaitStateInfo*, size_t> counts;
      for (const auto& wait_state : tracker.GetWaitStates()) {
        ASSERT_NE(wait_state, nullptr);
        WaitStateInfoPB pb;
        wait_state->ToPB(&pb, /* export_wait_state_names= */ true);
        ++counts[wait_state.get()];
      }
      for (const auto& [wait_state, count] : counts) {
        ASSERT_EQ(count, 1);
      }
      for (const auto& wait_state : persistent) {
        ASSERT_EQ(counts[wait_state.get()], 1);
      }
      num_enumerations.fetch_add(1, std::memory_order_relaxed);
    }
  });
  holder.WaitAndStop(2s * kTimeMultiplier);
  LOG(INFO) << "Producer ops: " << num_ops.load() << ", enumerations: " << num_enumerations.load()
            << ", slots: " << tracker.TEST_NumSlots();
  ASSERT_GT(num_ops.load(), 0);
  ASSERT_GT(num_enumerations.load(), 0);

  std::unordered_multiset<WaitStateInfo*> expected;
  for (const auto& wait_state : persistent) {
    expected.insert(wait_state.get());
  }
  ASSERT_EQ(Enumerate(tracker), expected);
  persistent_registrations.clear();
  ASSERT_TRUE(tracker.GetWaitStates().empty());
  // At most two entries per producer are ever tracked at once.
  ASSERT_LE(tracker.TEST_NumSlots(), 2 * producer_lanes.size());
  for (const auto& wait_state : persistent) {
    ASSERT_EQ(wait_state.use_count(), 1);
  }
}

} // namespace

TEST(WaitStateTest, StressLanesOff) {
  TEST_SetLaneTopology scope(LaneTopology{});
  ASSERT_FALSE(LaneModeActive());
  RunTrackerStress(std::vector<LaneId>(16, kNoLane));
}

TEST(WaitStateTest, StressLanesOn) {
  constexpr size_t kLanes = 4;
  constexpr size_t kProducers = 20;
  TEST_SetLaneTopology scope(FakeLaneTopology(kLanes));
  ASSERT_TRUE(LaneModeActive());
  // Every fifth producer is unlaned; the others are spread over the lanes.
  std::vector<LaneId> lanes;
  for (size_t i = 0; i != kProducers; ++i) {
    lanes.push_back(i % 5 == 4 ? kNoLane : narrow_cast<LaneId>(i % kLanes));
  }
  RunTrackerStress(lanes);
}

TEST(WaitStateTest, RpcIdUniqueAcrossThreadsAndBlocks) {
  constexpr size_t kThreads = 16;
  constexpr size_t kIdsPerThread = 1000;
  constexpr int64_t kBlockSize = 3;
  std::atomic<int64_t> source{0};
  std::vector<std::vector<int64_t>> ids(kThreads);
  std::vector<std::vector<int64_t>> pg_ids(kThreads);
  {
    TestThreadHolder holder;
    for (size_t i = 0; i != kThreads; ++i) {
      holder.AddThread([&, i] {
        RpcRequestIdBlock block;
        for (size_t j = 0; j != kIdsPerThread; ++j) {
          ids[i].push_back(ash::NextRpcRequestId(&source, &block, kBlockSize));
        }
        // More than two blocks of the process-wide allocator.
        for (int64_t j = 0; j != 2 * ash::kPgSharedMemoryRpcRequestIdBlockSize + 10; ++j) {
          pg_ids[i].push_back(ash::NextPgSharedMemoryRpcRequestId());
        }
      });
    }
    holder.JoinAll();
  }

  for (const auto* all_ids : {&ids, &pg_ids}) {
    std::unordered_set<int64_t> unique;
    size_t count = 0;
    for (const auto& thread_ids : *all_ids) {
      unique.insert(thread_ids.begin(), thread_ids.end());
      count += thread_ids.size();
    }
    ASSERT_EQ(unique.size(), count);
  }

  // Each refill reserves a whole block, so only the last block of each thread can be unused.
  ASSERT_EQ(source.load() % kBlockSize, 0);
  ASSERT_GE(source.load(), static_cast<int64_t>(kThreads * kIdsPerThread));
  ASSERT_LE(source.load(), static_cast<int64_t>(kThreads * (kIdsPerThread + kBlockSize)));
  for (const auto& thread_ids : ids) {
    for (auto id : thread_ids) {
      ASSERT_LT(id, source.load());
    }
  }

  // A thread's ids are consecutive within a block, and blocks start at multiples of the size.
  for (const auto& thread_ids : pg_ids) {
    for (size_t j = 0; j != thread_ids.size(); ++j) {
      if (j % ash::kPgSharedMemoryRpcRequestIdBlockSize == 0) {
        ASSERT_EQ(thread_ids[j] % ash::kPgSharedMemoryRpcRequestIdBlockSize, 0);
      } else {
        ASSERT_EQ(thread_ids[j], thread_ids[j - 1] + 1);
      }
    }
  }
}

TEST(WaitStateTest, RpcIdLegacyMode) {
  // Legacy mode uses a block size of 1: one increment of the source per id, so ids are dense and
  // ordered across threads.
  std::atomic<int64_t> source{0};
  RpcRequestIdBlock first;
  RpcRequestIdBlock second;
  ASSERT_EQ(ash::NextRpcRequestId(&source, &first, 1), 0);
  ASSERT_EQ(ash::NextRpcRequestId(&source, &second, 1), 1);
  ASSERT_EQ(ash::NextRpcRequestId(&source, &first, 1), 2);
  ASSERT_EQ(ash::NextRpcRequestId(&source, &first, 1), 3);
  ASSERT_EQ(ash::NextRpcRequestId(&source, &second, 1), 4);
  ASSERT_EQ(source.load(), 5);

  constexpr size_t kThreads = 8;
  constexpr size_t kIdsPerThread = 1000;
  std::mutex mutex;
  std::vector<int64_t> ids;
  {
    TestThreadHolder holder;
    for (size_t i = 0; i != kThreads; ++i) {
      holder.AddThread([&] {
        RpcRequestIdBlock block;
        std::vector<int64_t> thread_ids;
        for (size_t j = 0; j != kIdsPerThread; ++j) {
          thread_ids.push_back(ash::NextRpcRequestId(&source, &block, 1));
        }
        std::lock_guard lock(mutex);
        ids.insert(ids.end(), thread_ids.begin(), thread_ids.end());
      });
    }
    holder.JoinAll();
  }
  std::sort(ids.begin(), ids.end());
  ASSERT_EQ(ids.size(), kThreads * kIdsPerThread);
  for (size_t i = 0; i != ids.size(); ++i) {
    ASSERT_EQ(ids[i], static_cast<int64_t>(i + 5));
  }
  ASSERT_EQ(source.load(), static_cast<int64_t>(kThreads * kIdsPerThread + 5));
}

}  // namespace yb
