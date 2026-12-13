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
pub const ACTION_TIMEOUT_REPORT_GRACE: core::time::Duration =
    core::time::Duration::from_secs(120);

/// The Memory-Reservation, in KiB, given to an action that carries none
/// while the Memory-Admission (gate-363) is on: 0.25 GiB.
///
/// Provenance: rule 0 of the design, Blackboard's
/// `docs/design/memory-admission.md` (PR #8921, section 3, "Any other
/// action, and one that carries none"), approved by Eric with gate-363 on
/// 2026-12-12. The actions seen without a kind of their own on the
/// workstation that day, `python3` and `clang`, held 0.02 to 0.03 GiB each;
/// 0.25 GiB covers them with room and is still small beside a Rust compile
/// (4 GiB). It is a placeholder like the other reservations: before
/// changing it, read the recorded `peak_memory_kb` of actions that carry no
/// `memory_kb` over at least a working day and take their 95th percentile.
pub const MEMORY_ADMISSION_DEFAULT_RESERVATION_KB: u64 = 256 * 1024;

/// The least rise in a worker's room, in KiB, that wakes the matcher on a
/// Memory-Admission capacity report; a smaller rise wakes it only when it
/// brings the room up to the reservation of the oldest waiting action.
///
/// Provenance: the io-investigator's read of nativelink PR #51 on
/// 2026-12-12 (item 4): a report arrives every second, and waking a full
/// pass for any rise, even 1 KiB, runs the matcher about once a second when
/// nothing can start. The smallest reservation any action carries is the
/// default above, so a rise smaller than it cannot by itself make room for
/// an action that had none, except one already that close, which the
/// oldest-waiter rule covers for the head. Before changing it, measure the
/// matcher's pass cost and how often reports rise by less than this.
pub const MEMORY_ADMISSION_WAKE_RISE_KB: u64 = MEMORY_ADMISSION_DEFAULT_RESERVATION_KB;
