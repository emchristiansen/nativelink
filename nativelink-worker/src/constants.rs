// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// Fetch slots per execution slot when `max_fetching_tasks` is unset: a
/// worker with `max_inflight_tasks` N may hold 2N more actions that are
/// still materializing their inputs, so a burst of slow input fetches
/// cannot leave its execution slots idle.
pub const DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK: u64 = 2;
