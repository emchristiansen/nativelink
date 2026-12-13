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

/// How often the worker reports its memory capacity while the scheduler runs
/// the Memory-Admission (gate-362).
///
/// Provenance: the build master's design of 2026-12-12 for the proposal in
/// Blackboard's `docs/proposals/memory-admission.md`, approved by Eric as
/// gate-362 (MG 0, 16:02 PST 2026-12-12). Available memory fell by up to
/// 97 GiB between two samples 30 s apart on 2026-12-12, and a Rust compile
/// grows to 3 to 6 GiB within about half a minute of starting, so the room
/// has to be read far more often than that; one reading of `/proc/meminfo`
/// and one small message a second cost nothing measurable. Before changing
/// it, measure how fast available memory moves at one-second resolution.
pub const MEMORY_CAPACITY_REPORT_INTERVAL: core::time::Duration =
    core::time::Duration::from_secs(1);
