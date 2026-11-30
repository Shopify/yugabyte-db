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

#pragma once

#include <cstdint>
#include <utility>

namespace yb::ash {

class WaitStateTracker;
class WaitStateTrackerShard;

// A wait state's entry in a WaitStateTracker, returned by WaitStateTracker::Track. The entry stays
// visible to GetWaitStates until Reset or destruction, which may run on any thread. Being
// move-only, a registration untracks its entry at most once. Shards live as long as their tracker
// and trackers are never destroyed, so a registration never dangles.
//
// Kept to forward declarations so that headers holding a registration as a member stay light.
class WaitStateRegistration {
 public:
  WaitStateRegistration() = default;

  ~WaitStateRegistration() {
    Reset();
  }

  WaitStateRegistration(WaitStateRegistration&& rhs) noexcept
      : shard_(std::exchange(rhs.shard_, nullptr)), slot_(rhs.slot_) {}

  WaitStateRegistration& operator=(WaitStateRegistration&& rhs) noexcept {
    if (this != &rhs) {
      Reset();
      shard_ = std::exchange(rhs.shard_, nullptr);
      slot_ = rhs.slot_;
    }
    return *this;
  }

  WaitStateRegistration(const WaitStateRegistration&) = delete;
  void operator=(const WaitStateRegistration&) = delete;

  // Untracks the entry, if any, and leaves the registration empty.
  void Reset() {
    if (shard_) {
      Untrack();
    }
  }

  bool empty() const {
    return shard_ == nullptr;
  }

  WaitStateTrackerShard* TEST_shard() const {
    return shard_;
  }

  uint32_t TEST_slot() const {
    return slot_;
  }

 private:
  friend class WaitStateTracker;

  WaitStateRegistration(WaitStateTrackerShard* shard, uint32_t slot) : shard_(shard), slot_(slot) {}

  void Untrack();

  WaitStateTrackerShard* shard_ = nullptr;
  uint32_t slot_ = 0;
};

}  // namespace yb::ash
