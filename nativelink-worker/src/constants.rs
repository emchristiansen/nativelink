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

/// The `tracing` target of the one record each finished action logs
/// (`crate::action_usage`). A name, not a tuning: the workstation's
/// `RUST_LOG` names it (`nativelink_worker::action_usage=info`) to let the
/// record through a `warn` default. Chosen by the build master on
/// 2026-12-12 for step 0 of the memory-admission proposal (Blackboard
/// #8921); renaming it means changing nix-config's `RUST_LOG` with it.
pub const ACTION_USAGE_LOG_TARGET: &str = "nativelink_worker::action_usage";

/// How often the worker reports its memory capacity while the scheduler runs
/// the Memory-Admission (gate-363).
///
/// Provenance: the build master's design of 2026-12-12 for the proposal in
/// Blackboard's `docs/design/memory-admission.md`, approved by Eric as
/// gate-363 (MG 0, 16:02 PST 2026-12-12). Available memory fell by up to
/// 97 GiB between two samples 30 s apart on 2026-12-12, and a Rust compile
/// grows to 3 to 6 GiB within about half a minute of starting, so the room
/// has to be read far more often than that; one reading of `/proc/meminfo`
/// and one small message a second cost nothing measurable. Before changing
/// it, measure how fast available memory moves at one-second resolution.
pub const MEMORY_CAPACITY_REPORT_INTERVAL: core::time::Duration =
    core::time::Duration::from_secs(1);

pub use nativelink_config::constants::LANDING_PRIORITY_THRESHOLD;

/// The I/O investigator chose Linux's largest nice on 2026-12-13.
/// With a nice 10 worker this gives landing actions about seven times the CPU weight under contention.
/// All actions can still use idle CPU.
/// Recheck execution_stage_duration_seconds by execution_priority on :9464 before changing it.
pub const BELOW_LANDING_NICE: i32 = 19;

/// The out-of-memory score adjustment of every action below the landing threshold, Linux's highest.
/// Eric approved J 23 on 2026-12-24 07:36:47: at the memory limit the kernel ends ordinary build actions first, the largest
/// first, and landing last; the Orchestrator restated that order in n3355 on 2026-12-28 after the several-limits floor
/// cut landing slots at 23:46:52 on 2026-12-27. The io-investigator chose 1000 on 2026-12-28: landing actions keep the
/// adjustment `LANDING_OOM_SCORE_ADJ`, and the kernel adds adjustment / 1000 of the limit to each process's size, so an
/// ordinary process outranks a landing one unless that landing process alone holds more than 90% of the group's limit
/// beyond the ordinary process (`mm/oom_kill.c` oom_badness); among ordinary processes the largest goes first.
pub const ORDINARY_OOM_SCORE_ADJ: i32 = 1000;

/// The out-of-memory score adjustment of every landing action: the lowest an action may set here.
/// Without CAP_SYS_RESOURCE a process cannot go below the adjustment a privileged writer last set, which is the user
/// manager's 100 (set by PID 1); a probe on 2026-12-28 by the io-investigator set 100 and was refused 50 and 0.
/// A strictly landing-last order would need a landing adjustment near -1000, which needs that capability.
pub const LANDING_OOM_SCORE_ADJ: i32 = 100;

/// How long startup waits for processes an earlier server left in an action leaf to exit after they are ended.
/// At least 60 seconds under Eric's timeout rule of 2026-12-09; a killed process normally exits within milliseconds.
pub const LEFTOVER_EXIT_WAIT: core::time::Duration = core::time::Duration::from_secs(60);

/// How often startup looks whether those leftover processes have exited; short, since it runs once per leaf at startup.
pub const LEFTOVER_EXIT_POLL: core::time::Duration = core::time::Duration::from_millis(100);

// Non-landing actions keep Linux's normal scheduling class at BELOW_LANDING_NICE (io-investigator, 2026-12-18).
// From 2026-12-14 to 2026-12-18 compiles and other non-test actions ran in SCHED_IDLE, chosen on 2026-12-14 at 20:10 PST
// under Eric's 2026-12-13 11:09 landing-rate ruling (n1938) to give landing actions more than the 60% of CPU nice 19 left them at load 947.
// On 2026-12-17 at 23:21-23:24 121 tasks and PID 1 waited behind one directory lock whose holder was not among them, which is what a
// runnable SCHED_IDLE holder starved of CPU looks like (suspected priority inversion), and the hardware watchdog reset the host.
// A nice 19 task always gets a small steady share, so it releases a kernel lock promptly; what is given up is the extra landing share.

/// Read the ZFS ARC size and minimum here to credit the cache above c_min as room (n2064; removed and restored 2026-12-28, n3425).
/// The io-investigator chose this source on 2026-12-15 under ruling n2064 to credit it as room; that credit reached host memory
/// safety and the Orchestrator reversed n2064 on 2026-12-28 (n3387, n3388), restoring the room Eric approved in MG 0.
pub const ZFS_ARCSTATS_PATH: &str = "/proc/spl/kstat/zfs/arcstats";

/// Environment variable set by a systemd unit beside `Delegate=yes` to declare
/// that its service cgroup is delegated.
///
/// Systemd's user manager sets no `user.delegate` or `trusted.delegate` xattr on
/// user service cgroups even when `Delegate=` is configured, so the worker
/// accepts either the delegation xattr or `NATIVELINK_CGROUP_DELEGATED=1` as
/// proof of delegation (build-master, 2026-12-19).
pub const CGROUP_DELEGATED_ENV_VAR: &str = "NATIVELINK_CGROUP_DELEGATED";

/// Exact value of [`CGROUP_DELEGATED_ENV_VAR`] that enables delegated cgroup setup.
pub const CGROUP_DELEGATED_ENV_VALUE: &str = "1";

/// An action whose input-directory walk (`collect_download_links_ms` on its
/// "Action finished" record) takes longer than this also logs one
/// "Slow input walk" line with its slowest `input_directory` calls.
///
/// Provenance: chosen by the io-investigator on 2026-12-27 while tracing
/// slow input staging. Under that day's load (load average about 600) the
/// walk took 33 to 54 s for trees of about 5,500 directories, against 3 to
/// 20 s of execution, while an ordinary walk takes well under a second. 10 s
/// keeps the line to the actions whose staging rivals their execution and
/// off the ordinary ones. Measurement only: nothing waits on or reads the
/// line. Before changing it, count how many actions a day exceed it from
/// the "Action finished" records' `collect_download_links_ms`.
pub const SLOW_INPUT_WALK_TRACE_THRESHOLD: core::time::Duration =
    core::time::Duration::from_secs(10);

/// How many of a walk's slowest `input_directory` calls the "Slow input
/// walk" line names.
///
/// Provenance: chosen by the io-investigator on 2026-12-27 with
/// [`SLOW_INPUT_WALK_TRACE_THRESHOLD`]. Five show whether one directory or a
/// spread of them holds the walk up while keeping the line short; keeping
/// them costs one atomic comparison per directory once five are held.
/// Before changing it, check whether the fifth slowest call on real slow
/// lines still differs from the walk's typical call.
pub const SLOW_INPUT_WALK_TRACE_DIRECTORIES: usize = 5;

/// The io-investigator, 2026-12-28 05:4x. The busiest minute in the journal
/// since midnight was 05:35 with 1,387 "Action finished" lines (about 23/s).
/// At 23/s × 60 s, 1,380 groups await reuse. A 1.5× margin gives 2,070,
/// plus up to 384 running actions per leaf. Re-measure peak turnover before
/// lowering this cap.
pub const MAX_IDLE_ACTION_GROUPS_PER_LEAF: usize = 3_000;

/// The io-investigator, 2026-12-28. A victim may exit before either counter
/// advances. The same oom_kill_process call selects the victim and scans
/// its group, so a scan still pending after a minute implies a minute-long
/// OOM killer stall and wider host trouble. Waiting narrows the race but
/// cannot prove that no scan remains.
pub const REUSE_QUARANTINE: core::time::Duration = core::time::Duration::from_secs(60);

/// Admit all 384 worker action slots while leaving 128 of Tokio's default
/// 512 blocking threads available for input I/O and other work (n3456).
pub const MAX_BLOCKING_SPAWNS: usize = 384;

/// Allow slow namespace setup twice the 60-second starvation test gate,
/// but prevent a stuck child or inherited pipe writer from holding the
/// shutdown read lock and a blocking thread indefinitely (n3456).
#[cfg(target_os = "linux")]
pub const LAUNCHER_EXEC_TIMEOUT: core::time::Duration = core::time::Duration::from_secs(120);
