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

// Contention benchmark for ASH wait state tracking on the per-request path of PG requests that
// arrive over shared memory. Each producer iteration does what that path does per request:
// allocate a wait state, give it an RPC request id, track it, update its wait code, untrack it and
// drop it. Meanwhile an enumerator, like the ASH collector, periodically lists the tracker and
// builds a protobuf of every entry.
//
// Variants:
// - Sharded: WaitStateTracker in its default mode, with 1024-id RPC request id blocks;
// - ShardedLegacyMode: WaitStateTracker with one shard and one shared id increment per request,
//   as with --ash_use_legacy_wait_state_tracker;
// - BaselineCopy: a copy of the tracker the sharded one replaced (one mutex and an unordered_set),
//   with one shared id increment per request.
// Each runs with lanes off and with a fake lane topology whose producers take lanes round robin.
//
// items_per_second is producer operations per second over all threads. enum_mean_us and
// enum_max_us are the enumerator's latency per enumeration, enumerations its count.
//
// The numbers are meaningful only on large hosts and in release or LTO builds; on a small host
// this only shows that the benchmark runs.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "yb/ash/wait_state.h"

#include "yb/common/common.pb.h"

#include "yb/gutil/casts.h"

#include "yb/util/benchmark_main.h"
#include "yb/util/flags.h"
#include "yb/util/format.h"
#include "yb/util/lanes.h"
#include "yb/util/status_log.h"
#include "yb/util/thread.h"

DEFINE_NON_RUNTIME_int32(wait_state_benchmark_enumeration_interval_ms, 1000,
    "Time between two enumerations of the tracker, like the ASH sampling interval.");
DEFINE_NON_RUNTIME_int32(wait_state_benchmark_max_threads, 16,
    "Largest producer thread count; counts sweep powers of two from 1 up to it.");
DEFINE_NON_RUNTIME_int32(wait_state_benchmark_lanes, 4,
    "Lane count of the fake topology of the runs with lanes on.");
DEFINE_NON_RUNTIME_int32(wait_state_benchmark_idle_entries, 1000,
    "Idle entries tracked for the whole run, like the raft log's idle entries, which every "
    "enumeration lists and converts.");

namespace yb::ash {
namespace {

// The tracker that WaitStateTracker replaced, kept here as the reference.
class BaselineWaitStateTracker {
 public:
  void Track(const WaitStateInfoPtr& wait_state) {
    std::lock_guard lock(mutex_);
    entries_.emplace(wait_state);
  }

  void Untrack(const WaitStateInfoPtr& wait_state) {
    std::lock_guard lock(mutex_);
    entries_.erase(wait_state);
  }

  std::vector<WaitStateInfoPtr> GetWaitStates() const {
    std::lock_guard lock(mutex_);
    return {entries_.begin(), entries_.end()};
  }

 private:
  mutable std::mutex mutex_;
  std::unordered_set<WaitStateInfoPtr> entries_;
};

YB_DEFINE_ENUM(Variant, (kSharded)(kShardedLegacyMode)(kBaselineCopy));

// One interface over both trackers, so that the producer loop is the same code for every variant.
class TrackerAdapter {
 public:
  explicit TrackerAdapter(Variant variant)
      : variant_(variant),
        sharded_(variant == Variant::kShardedLegacyMode ? WaitStateTrackerMode::kLegacySingleShard
                                                        : WaitStateTrackerMode::kSharded) {}

  // Holds the registration for the sharded tracker, the pointer for the baseline.
  class Handle {
   public:
    Handle(TrackerAdapter* adapter, const WaitStateInfoPtr& wait_state) : adapter_(adapter) {
      if (adapter->variant_ == Variant::kBaselineCopy) {
        adapter->baseline_.Track(wait_state);
        wait_state_ = wait_state;
      } else {
        registration_ = adapter->sharded_.Track(wait_state);
      }
    }

    ~Handle() {
      if (wait_state_) {
        adapter_->baseline_.Untrack(wait_state_);
      }
    }

    Handle(const Handle&) = delete;
    void operator=(const Handle&) = delete;

   private:
    TrackerAdapter* adapter_;
    WaitStateInfoPtr wait_state_;
    WaitStateRegistration registration_;
  };

  std::vector<WaitStateInfoPtr> GetWaitStates() const {
    return variant_ == Variant::kBaselineCopy ? baseline_.GetWaitStates()
                                              : sharded_.GetWaitStates();
  }

  int64_t id_block_size() const {
    return variant_ == Variant::kSharded ? kPgSharedMemoryRpcRequestIdBlockSize : 1;
  }

  std::atomic<int64_t>* id_source() {
    return &id_source_;
  }

 private:
  const Variant variant_;
  WaitStateTracker sharded_;
  BaselineWaitStateTracker baseline_;
  std::atomic<int64_t> id_source_{0};
};

class Enumerator {
 public:
  explicit Enumerator(const TrackerAdapter& tracker) : tracker_(tracker) {
    CHECK_OK(Thread::Create("ash", "wait_state_enumerator", [this] { Run(); }, &thread_));
  }

  ~Enumerator() {
    Stop();
  }

  void Stop() {
    {
      std::lock_guard lock(mutex_);
      if (stop_) {
        return;
      }
      stop_ = true;
    }
    cond_.notify_all();
    thread_->Join();
  }

  size_t count() const {
    return count_;
  }

  double mean_us() const {
    return count_ ? total_us_ / count_ : 0;
  }

  double max_us() const {
    return max_us_;
  }

 private:
  void Run() {
    const auto interval =
        std::chrono::milliseconds(FLAGS_wait_state_benchmark_enumeration_interval_ms);
    std::unique_lock lock(mutex_);
    while (!cond_.wait_for(lock, interval, [this] { return stop_; })) {
      lock.unlock();
      const auto start = std::chrono::steady_clock::now();
      for (const auto& wait_state : tracker_.GetWaitStates()) {
        WaitStateInfoPB pb;
        wait_state->ToPB(&pb, /* export_wait_state_names= */ true);
        benchmark::DoNotOptimize(pb);
      }
      const double us = std::chrono::duration<double, std::micro>(
          std::chrono::steady_clock::now() - start).count();
      lock.lock();
      ++count_;
      total_us_ += us;
      max_us_ = std::max(max_us_, us);
    }
  }

  const TrackerAdapter& tracker_;
  scoped_refptr<Thread> thread_;
  std::mutex mutex_;
  std::condition_variable cond_;
  bool stop_ = false;
  // Written by the enumerator under mutex_, read after Stop.
  size_t count_ = 0;
  double total_us_ = 0;
  double max_us_ = 0;
};

LaneTopology FakeLaneTopology(size_t num_lanes) {
  std::vector<CpuSet> domains;
  for (size_t i = 0; i != num_lanes; ++i) {
    CpuSet domain;
    domain.Set(2 * i);
    domain.Set(2 * i + 1);
    domains.push_back(domain);
  }
  // Affinity off: producers take a lane without moving to fake CPUs.
  return LaneTopology::Build(LaneTopologyOptions{
      .domains = std::move(domains),
      .process_cpuset = CpuSet::FirstN(2 * num_lanes),
      .requested_lanes = num_lanes,
      .affinity_enabled = false,
  });
}

// State of the running benchmark, created by Setup before producer threads start and destroyed
// by Teardown after they finish.
struct Run {
  Run(Variant variant, bool lanes) : tracker(variant) {
    if (lanes) {
      topology_scope.emplace(FakeLaneTopology(FLAGS_wait_state_benchmark_lanes));
      CHECK(LaneModeActive());
    } else {
      topology_scope.emplace(LaneTopology());
    }
    for (int i = 0; i != FLAGS_wait_state_benchmark_idle_entries; ++i) {
      auto wait_state = std::make_shared<WaitStateInfo>();
      SET_WAIT_STATUS_TO(wait_state, Idle);
      idle_entries.emplace_back(&tracker, wait_state);
    }
    enumerator.emplace(tracker);
  }

  ~Run() {
    enumerator.reset();
    idle_entries.clear();
  }

  std::optional<TEST_SetLaneTopology> topology_scope;
  TrackerAdapter tracker;
  std::deque<TrackerAdapter::Handle> idle_entries;
  std::optional<Enumerator> enumerator;
};

Run* current_run = nullptr;

void TrackUntrack(benchmark::State& state, bool lanes) {
  auto& run = *current_run;
  SetThisThreadLane(
      lanes ? narrow_cast<LaneId>(state.thread_index() % GetLaneTopology().num_lanes())
            : kNoLane);
  auto* id_source = run.tracker.id_source();
  const auto id_block_size = run.tracker.id_block_size();
  RpcRequestIdBlock id_block;
  for (auto _ : state) {
    auto wait_state = std::make_shared<WaitStateInfo>();
    wait_state->UpdateMetadata(
        {.rpc_request_id = NextRpcRequestId(id_source, &id_block, id_block_size)});
    TrackerAdapter::Handle handle(&run.tracker, wait_state);
    SET_WAIT_STATUS_TO(wait_state, OnCpu_Active);
  }
  state.SetItemsProcessed(state.iterations());
  SetThisThreadLane(kNoLane);
  if (state.thread_index() == 0) {
    // Every producer has left its loop: the run ends at a barrier of all threads.
    auto& enumerator = *run.enumerator;
    enumerator.Stop();
    state.counters["enumerations"] = static_cast<double>(enumerator.count());
    state.counters["enum_mean_us"] = enumerator.mean_us();
    state.counters["enum_max_us"] = enumerator.max_us();
  }
}

void RegisterBenchmarks() {
  for (auto variant : {Variant::kSharded, Variant::kShardedLegacyMode, Variant::kBaselineCopy}) {
    for (bool lanes : {false, true}) {
      auto name = Format(
          "BM_TrackUntrack/$0/lanes:$1", std::string(ToString(variant)).substr(1), lanes);
      benchmark::RegisterBenchmark(
          name, [lanes](benchmark::State& state) { TrackUntrack(state, lanes); })
          ->Setup([variant, lanes](const benchmark::State&) {
            current_run = new Run(variant, lanes);
          })
          ->Teardown([](const benchmark::State&) {
            delete current_run;
            current_run = nullptr;
          })
          ->ThreadRange(1, FLAGS_wait_state_benchmark_max_threads)
          ->UseRealTime();
    }
  }
}

} // namespace
} // namespace yb::ash

namespace yb {

bool BenchmarkInit(int argc, char** argv) {
  if (!DefaultBenchmarkInit(argc, argv)) {
    return false;
  }
  // Registered after flag parsing, so that the thread sweep follows the flag.
  ash::RegisterBenchmarks();
  return true;
}

} // namespace yb
