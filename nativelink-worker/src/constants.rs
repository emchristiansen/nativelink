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

/// Basenames of `argv[0]` that only interpret a script: for these the
/// action's program is the first later argument that is not a flag.
/// Provenance: the build master's tally of 43,397 `Executing command` lines
/// on the workstation's worker, 2026-12-09 15:00 to 2026-12-10 03:00 PST,
/// read on 2026-12-12: 39,914 (92%) had a Nix `python3` as `argv[0]`, with
/// Buck2's prelude scripts (`rustc_action.py`, the libtest runner) as
/// `argv[1]`. Re-tally before changing; `nu` and `bash` (2,001 and 182)
/// ran checks we have no kind for, so they are left out.
pub const INTERPRETER_PROGRAMS: &[&str] = &["python3", "python"];

/// Program basenames with a kind of their own; every other program is
/// `Other`. Provenance, the same tally (2026-12-12): Buck2 compiles and
/// links Rust through `rustc_action.py` (22,493 runs) and runs tests
/// through `libtest_process_runner_main.py` (3,820), the test binary
/// following `--`. `rustc` and the lld names are the direct forms a
/// non-Buck2 client sends; none appeared in the tally. A `cc` driver used
/// as a linker is not told apart from a compile and stays `Other`.
pub const PROGRAM_KINDS: &[(&str, crate::action_usage::ActionKind)] = &[
    ("rustc", crate::action_usage::ActionKind::RustCompile),
    ("rustc_action.py", crate::action_usage::ActionKind::RustCompile),
    ("rust-lld", crate::action_usage::ActionKind::Link),
    ("ld.lld", crate::action_usage::ActionKind::Link),
    ("lld", crate::action_usage::ActionKind::Link),
    (
        "libtest_process_runner_main.py",
        crate::action_usage::ActionKind::Test,
    ),
];

/// The suffixes of a rustc run's `@` argument file name, each naming what
/// the run emits; the case decides the kind (`RustcArgumentFile::kind`). A
/// rustc run with no matching file stays `RustCompile` and has no argument
/// file in its record. Provenance, the same tally (2026-12-12), over the
/// 4,594 `rustc_action.py` runs of 2026-12-09 23:50 to 2026-12-10 00:05:
/// `-link-diag.args` 1,644 (binaries and test binaries),
/// `-metadata-fast-diag.args` 1,297, `-metadata-full-diag.args` 622,
/// `-rlib-diag.args` 863 (compiles), and `-rustdoc-json.args` 168 (rustdoc,
/// not a compile). All five are listed so the record can split
/// `RustCompile` by metadata and rlib (the io-investigator, 2026-12-12).
pub const RUSTC_ARGUMENT_FILE_SUFFIXES: &[(&str, crate::action_usage::RustcArgumentFile)] = &[
    (
        "-metadata-fast-diag.args",
        crate::action_usage::RustcArgumentFile::MetadataFastDiag,
    ),
    (
        "-metadata-full-diag.args",
        crate::action_usage::RustcArgumentFile::MetadataFullDiag,
    ),
    (
        "-rlib-diag.args",
        crate::action_usage::RustcArgumentFile::RlibDiag,
    ),
    (
        "-link-diag.args",
        crate::action_usage::RustcArgumentFile::LinkDiag,
    ),
    (
        "-rustdoc-json.args",
        crate::action_usage::RustcArgumentFile::RustdocJson,
    ),
];

/// How often the worker reports its memory capacity while the scheduler runs
/// the Memory-Admission (gate-362).
///
/// Provenance: the build master's design of 2026-12-12 for the proposal in
/// Blackboard's `docs/design/memory-admission.md`, approved by Eric as
/// gate-362 (MG 0, 16:02 PST 2026-12-12). Available memory fell by up to
/// 97 GiB between two samples 30 s apart on 2026-12-12, and a Rust compile
/// grows to 3 to 6 GiB within about half a minute of starting, so the room
/// has to be read far more often than that; one reading of `/proc/meminfo`
/// and one small message a second cost nothing measurable. Before changing
/// it, measure how fast available memory moves at one-second resolution.
pub const MEMORY_CAPACITY_REPORT_INTERVAL: core::time::Duration =
    core::time::Duration::from_secs(1);
