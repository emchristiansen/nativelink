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

use jiff::Timestamp;
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, ResourceOutcome,
};
use nativelink_util::action_kind::TargetKey;
use nativelink_util::action_messages::OperationId;
use nativelink_util::common::DigestInfo;
use nativelink_worker::action_usage::{
    ActionExecution, ActionIdentity, ActionKind, ActionRequest, InputDirectoryPath, InputTreeUsage,
    InputWalkUsage, PrepareUsage, RustcArgumentFile, SlowDirectoryFetch, classify,
    record_finished_action, record_slow_input_walk,
};

const PYTHON: &str = "/nix/store/lcfvy379m5j0parmzhs1icf6g0prck1q-python3-3.15.0/bin/python3";
const RUSTC_ACTION: &str = "buck-out/whole-build/art/prelude/rust/tools/__rustc_action__/82d3c6af577ed295/__rustc_action__/rustc_action.py";

fn argv(arguments: &[&str]) -> Vec<String> {
    arguments.iter().map(ToString::to_string).collect()
}

fn kind_of(arguments: &[&str]) -> ActionKind {
    classify(&argv(arguments)).expect("non-empty argv").kind
}

// The argv shapes below are copied from the workstation worker's
// `Executing command` lines of 2026-12-09/10.

#[test]
fn buck2_rustc_argument_files_name_the_kind() {
    for (file, argument_file, kind, suffix) in [
        (
            "@buck-out/whole-build/art/root/bootstrap/auth_startup/__bootstrap_auth_startup-test__/e4a41f447abf5733/LPPM/bootstrap_auth_startup-metadata-fast-diag.args",
            RustcArgumentFile::MetadataFastDiag,
            ActionKind::RustCompile,
            "metadata-fast-diag",
        ),
        (
            "@buck-out/x/conductor_nushell-metadata-full-diag.args",
            RustcArgumentFile::MetadataFullDiag,
            ActionKind::RustCompile,
            "metadata-full-diag",
        ),
        (
            "@buck-out/x/blackboard_model_call-rlib-diag.args",
            RustcArgumentFile::RlibDiag,
            ActionKind::RustCompile,
            "rlib-diag",
        ),
        (
            "@buck-out/x/blackboard_service-link-diag.args",
            RustcArgumentFile::LinkDiag,
            ActionKind::Link,
            "link-diag",
        ),
        (
            "@buck-out/x/blackboard_protocol-rustdoc-json.args",
            RustcArgumentFile::RustdocJson,
            ActionKind::Other,
            "rustdoc-json",
        ),
    ] {
        assert_eq!(
            classify(&argv(&[PYTHON, RUSTC_ACTION, file])),
            Some(ActionIdentity {
                argv0: "python3",
                program: "rustc_action.py",
                target: (argument_file == RustcArgumentFile::MetadataFastDiag).then(|| TargetKey(
                    "bootstrap/auth_startup:bootstrap_auth_startup-test".into()
                )),
                argument_file: Some(argument_file),
                kind,
            }),
            "{file}"
        );
        assert_eq!(argument_file.as_str(), suffix);
    }
}

#[test]
fn rustc_without_a_known_argument_file_is_rust_compile() {
    assert_eq!(
        classify(&argv(&[
            PYTHON,
            RUSTC_ACTION,
            "@buck-out/x/foo-unknown.args"
        ])),
        Some(ActionIdentity {
            argv0: "python3",
            program: "rustc_action.py",
            target: None,
            argument_file: None,
            kind: ActionKind::RustCompile,
        })
    );
}

#[test]
fn argument_files_count_only_for_rustc() {
    assert_eq!(
        classify(&argv(&["/nix/store/x/bin/nu", "@x/foo-link-diag.args"])),
        Some(ActionIdentity {
            argv0: "nu",
            program: "foo-link-diag.args",
            target: None,
            argument_file: None,
            kind: ActionKind::Other,
        })
    );
}

#[test]
fn buck2_test_runner_is_test() {
    let arguments = argv(&[
        PYTHON,
        "buck-out/whole-build/art/toolchains/970ad65c1ba56423/__libtest_process_runner__/__libtest_process_runner__/libtest_process_runner_main.py",
        "--",
        "buck-out/whole-build/art/root/970ad65c1ba56423/conductor-sketch/__real_run_fixes_2__/real_run_fixes_2",
    ]);
    assert_eq!(
        classify(&arguments),
        Some(ActionIdentity {
            argv0: "python3",
            program: "libtest_process_runner_main.py",
            target: Some(TargetKey("conductor-sketch:real_run_fixes_2".into())),
            argument_file: None,
            kind: ActionKind::Test,
        })
    );
}

#[test]
fn direct_rustc_and_linkers() {
    assert_eq!(
        kind_of(&["/usr/bin/rustc", "--crate-type=lib", "src/lib.rs"]),
        ActionKind::RustCompile
    );
    for linker in ["rust-lld", "/nix/store/x/bin/ld.lld", "lld"] {
        assert_eq!(
            kind_of(&[linker, "-o", "out"]),
            ActionKind::Link,
            "{linker}"
        );
    }
}

#[test]
fn first_target_path_after_the_launcher_identifies_the_action() {
    let link = "@buck-out/whole-build/art/root/conductor-runtime/__offline_admissions__/offline_admissions-link-diag.args";
    let compile =
        "buck-out/whole-build/art/root/blackboard-model-call/__blackboard_model_call__/out";
    for (args, expected) in [
        (
            argv(&[PYTHON, RUSTC_ACTION, link, compile]),
            Some("conductor-runtime:offline_admissions"),
        ),
        (
            argv(&["nu", "nested/pkg/__check__/check.nu", compile]),
            Some("nested/pkg:check"),
        ),
        (
            argv(&["rustc", compile]),
            Some("blackboard-model-call:blackboard_model_call"),
        ),
        (
            argv(&["rustc", "pkg/__missing_end/file", "pkg/____/file"]),
            None,
        ),
    ] {
        let id = classify(&args).unwrap();
        assert_eq!(id.target.as_ref().map(|key| key.0.as_ref()), expected);
    }
}

#[test]
fn interpreter_skips_flags_to_find_the_script() {
    assert_eq!(
        classify(&argv(&[
            "python3",
            "-I",
            "tools/rustc_action.py",
            "@a-rlib-diag.args"
        ])),
        Some(ActionIdentity {
            argv0: "python3",
            program: "rustc_action.py",
            target: None,
            argument_file: Some(RustcArgumentFile::RlibDiag),
            kind: ActionKind::RustCompile,
        })
    );
}

#[test]
fn everything_else_is_other() {
    assert_eq!(
        kind_of(&[
            PYTHON,
            "buck-out/x/transitive_dependency_symlinks.py",
            "--name=x"
        ]),
        ActionKind::Other
    );
    assert_eq!(
        classify(&argv(&[
            "/nix/store/x/bin/nu",
            "--no-config-file",
            "tools/quint-check.nu"
        ])),
        Some(ActionIdentity {
            argv0: "nu",
            program: "quint-check.nu",
            target: None,
            argument_file: None,
            kind: ActionKind::Other,
        })
    );
    assert_eq!(
        kind_of(&["buck-out/x/error_types_check", "check"]),
        ActionKind::Other
    );
    assert_eq!(kind_of(&["sh", "-c", "echo hi"]), ActionKind::Other);
}

#[test]
fn empty_argv_has_no_identity() {
    assert_eq!(classify(&[]), None);
}

#[nativelink_test]
async fn record_names_every_field() -> Result<(), Box<dyn core::error::Error>> {
    let operation_id = OperationId::from("op-record-names-every-field");
    let usage = ActionResourceUsage {
        peak_memory_kb: 123_456,
        cpu_time_ms: 789,
        wall_time_ms: 1_011,
        sampled: true,
        outcome: ResourceOutcome::KilledMemory.into(),
        ..Default::default()
    };
    record_finished_action(
        ActionRequest {
            operation_id: &operation_id,
            digest: DigestInfo::new([0xab; 32], 123),
            metadata: Some(&RequestMetadata {
                tool_invocation_id: "buck2-invocation".into(),
                action_id: "link-action".into(),
                ..Default::default()
            }),
        },
        Some(ActionExecution {
            pid: Some(4242),
            start: Timestamp::new(1_123_456_789, 123_456_789)?,
            end: Timestamp::new(1_123_456_790, 134_000_000)?,
        }),
        &argv(&[PYTHON, "x/rustc_action.py", "@x/__foo__/foo-link-diag.args"]),
        137,
        Some(&usage),
        &PrepareUsage {
            tree: InputTreeUsage {
                input_files: 20,
                input_directories: 21,
                collect_download_links_ms: 22,
                resolve_files_ms: 23,
                create_dir_many_ms: 24,
                materialize_inline_nodes_ms: 25,
                materialize_links_ms: 26,
                walk: InputWalkUsage {
                    dir_permit_wait_ms: 40,
                    dir_fetch_ms: 41,
                    dir_fetch_count: 42,
                    dir_fetch_max_ms: 43,
                    dir_cache_hit_ms: 44,
                    dir_cache_hit_count: 45,
                    dir_decode_fast_ms: 46,
                    dir_decode_fast_count: 47,
                    dir_fill_slow_ms: 48,
                    dir_fill_slow_count: 49,
                    dir_joined_ms: 50,
                    dir_joined_count: 51,
                    mounts_prepare_ms: 52,
                    mounts_prepare_count: 53,
                    walk_max_depth: 54,
                },
            },
            input_bytes: 27,
            input_cached_bytes: 28,
            input_fetch_ms: 29,
            select_input_mounts_ms: 30,
            create_work_directory_ms: 31,
            fetch_with_retry_ms: 32,
            prepare_output_directories_ms: 33,
            file_permit_wait_ms: 34,
            blocking_queue_wait_ms: 35,
            blocking_run_ms: 36,
        },
    );
    logs_assert(|lines: &[&str]| {
        let records: Vec<&&str> = lines
            .iter()
            .filter(|line| line.contains("nativelink_worker::action_usage"))
            .collect();
        if records.len() != 1 {
            return Err(format!("expected one record, got {}", records.len()));
        }
        let mut record = *records[0];
        for field in [
            "kind=Link",
            "peak_memory_kb=123456",
            "cpu_time_ms=789",
            "wall_time_ms=1011",
            "sampled=true",
            "exit_code=137",
            "outcome=\"KILLED_MEMORY\"",
            "operation_id=op-record-names-every-field",
            "argv0=\"python3\"",
            "program=\"rustc_action.py\"",
            "args_suffix=\"link-diag\"",
            "target=\"x:foo\"",
            "input_files=20",
            "input_directories=21",
            "input_bytes=27",
            "input_cached_bytes=28",
            "input_fetch_ms=29",
            "select_input_mounts_ms=30",
            "create_work_directory_ms=31",
            "fetch_with_retry_ms=32",
            "collect_download_links_ms=22",
            "resolve_files_ms=23",
            "create_dir_many_ms=24",
            "materialize_inline_nodes_ms=25",
            "materialize_links_ms=26",
            "dir_permit_wait_ms=40",
            "dir_fetch_ms=41",
            "dir_fetch_count=42",
            "dir_fetch_max_ms=43",
            "dir_cache_hit_ms=44",
            "dir_cache_hit_count=45",
            "dir_decode_fast_ms=46",
            "dir_decode_fast_count=47",
            "dir_fill_slow_ms=48",
            "dir_fill_slow_count=49",
            "dir_joined_ms=50",
            "dir_joined_count=51",
            "mounts_prepare_ms=52",
            "mounts_prepare_count=53",
            "walk_max_depth=54",
            "prepare_output_directories_ms=33",
            "file_permit_wait_ms=34",
            "blocking_queue_wait_ms=35",
            "blocking_run_ms=36",
            "tool_invocation_id=\"buck2-invocation\"",
            "action_id=\"link-action\"",
            "execution_start=\"2005-08-07T23:19:49.123456Z\"",
            "execution_end=\"2005-08-07T23:19:50.134000Z\"",
            "digest=\"abababababababababababababababababababababababababababababababab-123\"",
            "pid=4242",
        ] {
            let Some((_, rest)) = record.split_once(field) else {
                return Err(format!("{field} missing or out of order in {}", records[0]));
            };
            record = rest;
        }
        Ok(())
    });
    Ok(())
}

#[nativelink_test]
async fn record_without_an_argument_file_has_no_args_suffix()
-> Result<(), Box<dyn core::error::Error>> {
    record_finished_action(
        ActionRequest {
            operation_id: &OperationId::from("op-record-without-an-argument-file"),
            digest: DigestInfo::new([0; 32], 0),
            metadata: Some(&RequestMetadata::default()),
        },
        None,
        &argv(&["sh", "-c", "true"]),
        0,
        None,
        &PrepareUsage {
            input_bytes: 42,
            ..Default::default()
        },
    );
    logs_assert(|lines: &[&str]| {
        match lines
            .iter()
            .filter(|line| line.contains("nativelink_worker::action_usage"))
            .collect::<Vec<_>>()
            .as_slice()
        {
            [record]
                if record.contains("kind=Other")
                    && !record.contains("args_suffix=")
                    && !record.contains("target=")
                    && !record.contains("pid=")
                    && !record.contains("tool_invocation_id=")
                    && !record.contains("action_id=")
                    && !record.contains("execution_start=")
                    && !record.contains("execution_end=")
                    && record.contains("input_bytes=42") =>
            {
                Ok(())
            }
            other => Err(format!(
                "expected one record without args_suffix, got {other:?}"
            )),
        }
    });
    Ok(())
}

#[nativelink_test]
async fn slow_input_walk_names_its_slowest_directory_fetches()
-> Result<(), Box<dyn core::error::Error>> {
    use core::time::Duration;

    let slowest = [
        SlowDirectoryFetch {
            path: "third-party/rust".into(),
            digest: DigestInfo::new([0xcd; 32], 512),
            path_taken: InputDirectoryPath::FillSlow,
            elapsed: Duration::from_millis(812),
        },
        SlowDirectoryFetch {
            path: ".".into(),
            digest: DigestInfo::new([0xef; 32], 77),
            path_taken: InputDirectoryPath::Joined,
            elapsed: Duration::from_millis(9),
        },
    ];
    let slow_tree = InputTreeUsage {
        input_directories: 5_500,
        collect_download_links_ms: 10_001,
        walk: InputWalkUsage {
            dir_permit_wait_ms: 61,
            dir_fetch_ms: 62,
            dir_fetch_count: 63,
            dir_fetch_max_ms: 812,
            walk_max_depth: 64,
            ..Default::default()
        },
        ..Default::default()
    };
    let operation_id = OperationId::from("op-slow-input-walk");
    let request = || ActionRequest {
        operation_id: &operation_id,
        digest: DigestInfo::new([0xab; 32], 123),
        metadata: None,
    };
    record_slow_input_walk(request(), &slow_tree, &slowest);
    // At the threshold itself nothing is logged: the walk must exceed it.
    record_slow_input_walk(
        request(),
        &InputTreeUsage {
            collect_download_links_ms: 10_000,
            ..slow_tree
        },
        &slowest,
    );
    logs_assert(|lines: &[&str]| {
        let records: Vec<&&str> = lines
            .iter()
            .filter(|line| line.contains("Slow input walk"))
            .collect();
        if records.len() != 1 {
            return Err(format!("expected one slow-walk line, got {records:?}"));
        }
        let mut record = *records[0];
        for field in [
            "nativelink_worker::action_usage",
            "operation_id=op-slow-input-walk",
            "digest=\"abababababababababababababababababababababababababababababababab-123\"",
            "collect_download_links_ms=10001",
            "input_directories=5500",
            "dir_permit_wait_ms=61",
            "dir_fetch_ms=62",
            "dir_fetch_count=63",
            "dir_fetch_max_ms=812",
            "walk_max_depth=64",
            "slowest_dir_fetches=[\"third-party/rust\":cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd-512:fill_slow:812ms, \".\":efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef-77:joined:9ms]",
        ] {
            let Some((_, rest)) = record.split_once(field) else {
                return Err(format!("{field} missing or out of order in {}", records[0]));
            };
            record = rest;
        }
        Ok(())
    });
    Ok(())
}
