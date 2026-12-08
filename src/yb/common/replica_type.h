//--------------------------------------------------------------------------------------------------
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
//--------------------------------------------------------------------------------------------------

#pragma once

#include "yb/util/enums.h"

namespace yb {

// The kind of replica a cluster balancer pass manages, which is also the placement it is balanced
// against: kLive for the voters on the live tservers, kReadOnly for the observers on the tservers
// of a read replica cluster (timeline consistent), and kNonVoting for observers on the live
// tservers.
YB_DEFINE_ENUM(ReplicaType, (kLive)(kReadOnly)(kNonVoting));

}  // namespace yb
