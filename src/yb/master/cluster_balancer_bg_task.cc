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

#include "yb/master/cluster_balancer_bg_task.h"

#include "yb/master/catalog_manager.h"
#include "yb/master/cluster_balance.h"
#include "yb/master/master.h"
#include "yb/master/master_defaults.h"
#include "yb/master/scoped_leader_shared_lock.h"

#include "yb/util/background_task.h"
#include "yb/util/debug-util.h"
#include "yb/util/flags.h"
#include "yb/util/metrics.h"
#include "yb/util/monotime.h"

using namespace std::literals;

METRIC_DEFINE_event_stats(
    server, load_balancer_duration, "Cluster balancer duration",
    yb::MetricUnit::kMilliseconds, "Duration of one cluster balancer run (in milliseconds)");

DEFINE_RUNTIME_int32(load_balancer_bg_task_wait_ms, 1000,
    "Amount of time the cluster balancer thread waits between runs");

DEFINE_RUNTIME_int32(load_balancer_initial_delay_secs, yb::master::kDelayAfterFailoverSecs,
             "Amount of time to wait between becoming master leader and enabling the load "
             "balancer.");

DEFINE_test_flag(bool, pause_load_balancer_bg_loop_start, false,
                 "Pause the cluster balancer thread at the beginning of the loop.");

DEFINE_test_flag(bool, pause_load_balancer_bg_loop_end, false,
                 "Pause the cluster balancer thread at the end of the loop.");

namespace yb::master {

ClusterBalancerBgTask::ClusterBalancerBgTask(Master* master)
    : catalog_manager_(master->catalog_manager_impl()),
      cluster_balancer_duration_(METRIC_load_balancer_duration.Instantiate(
          master->metric_entity())) {}

ClusterBalancerBgTask::~ClusterBalancerBgTask() = default;

Status ClusterBalancerBgTask::Init() {
  task_ = std::make_unique<BackgroundTask>(
      [this] { Run(); },
      "catalog manager",
      "balancer",
      std::chrono::milliseconds(FLAGS_load_balancer_bg_task_wait_ms));
  Status s = task_->Init();
  if (!s.ok()) {
    task_.reset();
    return s;
  }
  s = task_->Wake();
  if (!s.ok()) {
    task_->Shutdown();
    task_.reset();
    return s;
  }
  return Status::OK();
}

void ClusterBalancerBgTask::Shutdown() {
  if (!task_) {
    return;
  }
  task_->Shutdown();
  task_.reset();
}

void ClusterBalancerBgTask::RunOnceAsLeader(const LeaderEpoch& epoch) {
  if (catalog_manager_->TimeSinceElectedLeader() <=
      MonoDelta::FromSeconds(FLAGS_load_balancer_initial_delay_secs)) {
    return;
  }
  auto start = CoarseMonoClock::Now();
  catalog_manager_->load_balance_policy_->RunClusterBalancer(epoch);
  cluster_balancer_duration_->Increment(ToMilliseconds(CoarseMonoClock::now() - start));
}

void ClusterBalancerBgTask::Run() {
  task_->SetInterval(std::chrono::milliseconds(FLAGS_load_balancer_bg_task_wait_ms));

  TEST_PAUSE_IF_FLAG(TEST_pause_load_balancer_bg_loop_start);
  {
    SCOPED_LEADER_SHARED_LOCK(l, catalog_manager_);
    if (!l.catalog_status().ok()) {
      LOG(WARNING) << "Cluster balancer thread going to sleep: "
                   << l.catalog_status().ToString();
    } else if (l.leader_status().ok()) {
      RunOnceAsLeader(l.epoch());
      was_leader_ = true;
    } else if (was_leader_) {
      cluster_balancer_duration_->Reset();
      was_leader_ = false;
    }
  }
  TEST_PAUSE_IF_FLAG(TEST_pause_load_balancer_bg_loop_end);
}

}  // namespace yb::master
