// Copyright 2024 Trace Machina, Inc. All rights reserved.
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

/// On 2026-12-13 the io-investigator chose five seconds for an operator's
/// change to reach the next matching pass without restarting NativeLink.
/// This period controls the frequency of file reads.
pub(crate) const MEMORY_ADMISSION_SETTINGS_REREAD_INTERVAL: core::time::Duration =
    core::time::Duration::from_secs(5);

/// Existing SimpleSpec kill grace period, in seconds, from the scheduler configuration.
pub(crate) const DEFAULT_UNACKNOWLEDGED_KILL_TIMEOUT_S: u64 = 60;

/// How long past an action's `Action.timeout` the scheduler waits for the
/// worker's own result before it ends the attempt itself.
///
/// The worker is the authority on an action it runs: its clock starts when
/// the command starts (it reports that moment with `ExecuteStarted`, which
/// the scheduler counts from), it kills the command at `Action.timeout`,
/// waits up to `kill_grace_ms` (default 5 s) between SIGTERM and SIGKILL,
/// uploads the outputs and sends a `DEADLINE_EXCEEDED` result. This grace
/// covers that whole kill and report, so a live worker always reports
/// first and the client sees a timeout; the scheduler's backstop only ends
/// an attempt whose worker is wedged (an unkillable child, a hung upload).
///
/// Chosen by the build master on 2026-12-12 from operation
/// 80c7b6e0-35bf-47c7-a30c-3253e7c56a21 on the workstation: the worker
/// killed the command at 21:55:00.13Z and its result reached the scheduler
/// at 21:55:06.30Z, 6.2 s. 120 s is about twenty times that, and above the
/// 60 s floor for timeouts. Before this the grace was the configured
/// `no_event_action_timeout` (10 s there), unrelated to the kill and report,
/// and counted from the assignment rather than the command start, so a
/// 68 s input fetch let the scheduler pre-empt the worker's own result.
/// Re-measure the kill-to-result time (the `Command timed out` worker log
/// line against the `Action ended by a kill` scheduler log line) on actions
/// with large outputs before lowering it.
pub const ACTION_TIMEOUT_REPORT_GRACE: core::time::Duration = core::time::Duration::from_secs(120);

/// The matcher wakes when a worker reports at least this much additional room in KiB.
/// A smaller rise wakes it only when the first action waiting for memory now fits.
///
/// Provenance: the io-investigator's read of nativelink PR #51 on
/// 2026-12-12 (item 4): a report arrives every second, and waking a full
/// pass for any rise, even 1 KiB, runs the matcher about once a second when
/// nothing can start.
/// Keep the original 256 MiB wake threshold independent of reservation tuning.
/// Before changing it, measure the matcher’s pass cost and the distribution of reported rises.
pub const MEMORY_ADMISSION_WAKE_RISE_KB: u64 = 256 * 1024;

/// io-investigator, 2026-12-24, p50-lean-waits: admit predictions strictly
/// below one second to cover ~300 ms Lean compiles. Recheck the runtime tail.
pub(crate) const SHORT_LANE_THRESHOLD: core::time::Duration = core::time::Duration::from_secs(1);

/// io-investigator, 2026-12-24: nativelink-build-server, 17:15:45–21:45 PST.
/// Across 67 four-minute windows (p50-lean-waits), median subsecond
/// completions were 26/3/512 at priorities 100/50/0 by known invocation.
/// Completions proxy arrivals. Replaying eight-sample predictions and
/// assigning all unknowns to the busiest class gives median 801. Leave
/// one pass at that point (<802 predicted worker-seconds per long).
/// Recheck arrival rates, long waits and prediction errors before tuning.
pub(crate) const SHORT_LANE_PASS_BUDGET: usize = 802;

/// io-investigator, 2026-12-24, p50-lean-waits: retain a slow outlier for
/// eight builds without permanent demotion. Recheck per-target variability.
pub(crate) const SHORT_LANE_SAMPLES: usize = 8;

/// io-investigator, 2026-12-24, p50-lean-waits: room for over 300 disjoint
/// 50-module chains. Measure working set and evictions before resizing.
pub(crate) const SHORT_LANE_HISTORY_KEYS: usize = 16_384;

/// io-investigator, 2026-12-24, p50-lean-waits: allow deep package paths
/// while capping all key text at 16 MiB total. Recheck key lengths.
pub(crate) const SHORT_LANE_KEY_BYTES: usize = 1024;

/// io-investigator, 2026-12-25: eight UUID/wait pairs keep a typical
/// warning under a kilobyte. Revisit if omissions hinder deadline analysis.
pub(crate) const SHORT_LANE_LOG_LIMIT: usize = 8;
