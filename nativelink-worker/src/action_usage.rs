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

//! One record per finished action: what kind of action it was and what it
//! used. Measurement only: nothing reads the record back, nothing waits on
//! it, and it changes neither scheduling, enforcement nor caching.

use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ActionResourceUsage, ResourceOutcome,
};
use nativelink_util::action_messages::OperationId;
use tracing::info;

use crate::constants::{
    ACTION_USAGE_LOG_TARGET, INTERPRETER_PROGRAMS, PROGRAM_KINDS, RUSTC_ARGUMENT_FILE_SUFFIXES,
};

/// What an action does, as far as its arguments say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionKind {
    /// rustc compiling a crate (metadata or rlib).
    RustCompile,
    /// A link: rustc producing a binary, or a linker run directly.
    Link,
    /// A test binary run through the test runner.
    Test,
    /// Anything else.
    Other,
}

/// What a rustc run emits, named by the suffix of its `@` argument file
/// (Buck2's prelude names them; the suffixes are in
/// `RUSTC_ARGUMENT_FILE_SUFFIXES`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RustcArgumentFile {
    /// `-metadata-fast-diag.args`: crate metadata for pipelining.
    MetadataFastDiag,
    /// `-metadata-full-diag.args`: full crate metadata.
    MetadataFullDiag,
    /// `-rlib-diag.args`: the rlib.
    RlibDiag,
    /// `-link-diag.args`: a binary or test binary.
    LinkDiag,
    /// `-rustdoc-json.args`: rustdoc's JSON output.
    RustdocJson,
}

impl RustcArgumentFile {
    /// The kind of the rustc run that reads this file.
    #[must_use]
    pub const fn kind(self) -> ActionKind {
        match self {
            Self::MetadataFastDiag | Self::MetadataFullDiag | Self::RlibDiag => {
                ActionKind::RustCompile
            }
            Self::LinkDiag => ActionKind::Link,
            Self::RustdocJson => ActionKind::Other,
        }
    }

    /// The suffix as the record names it, without its leading `-` and its
    /// `.args`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MetadataFastDiag => "metadata-fast-diag",
            Self::MetadataFullDiag => "metadata-full-diag",
            Self::RlibDiag => "rlib-diag",
            Self::LinkDiag => "link-diag",
            Self::RustdocJson => "rustdoc-json",
        }
    }
}

/// How an action's arguments were read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActionIdentity<'a> {
    /// Basename of `argv[0]`.
    pub argv0: &'a str,
    /// Basename of the program that does the work: `argv[0]` itself, or the
    /// script an interpreter in `argv[0]` runs.
    pub program: &'a str,
    /// For a rustc run, the argument file that matched a known suffix.
    pub argument_file: Option<RustcArgumentFile>,
    pub kind: ActionKind,
}

fn basename(argument: &str) -> &str {
    argument.rsplit('/').next().unwrap_or(argument)
}

/// Reads an action's kind from its arguments; `None` for an empty argv.
pub fn classify(arguments: &[String]) -> Option<ActionIdentity<'_>> {
    let (first, rest) = arguments.split_first()?;
    let argv0 = basename(first);
    let program = if INTERPRETER_PROGRAMS.contains(&argv0) {
        rest.iter()
            .find(|argument| !argument.starts_with('-'))
            .map_or(argv0, |script| basename(script))
    } else {
        argv0
    };
    let program_kind = PROGRAM_KINDS
        .iter()
        .find(|(name, _)| *name == program)
        .map_or(ActionKind::Other, |(_, kind)| *kind);
    // rustc's arguments sit in an `@` argument file whose name says what
    // the invocation emits; a link is a rustc run too.
    let argument_file = if program_kind == ActionKind::RustCompile {
        rest.iter()
            .filter_map(|argument| argument.strip_prefix('@'))
            .find_map(|file| {
                let file = basename(file);
                RUSTC_ARGUMENT_FILE_SUFFIXES
                    .iter()
                    .find(|(suffix, _)| file.ends_with(suffix))
                    .map(|(_, argument_file)| *argument_file)
            })
    } else {
        None
    };
    Some(ActionIdentity {
        argv0,
        program,
        argument_file,
        kind: argument_file.map_or(program_kind, RustcArgumentFile::kind),
    })
}

/// Logs the one record of a finished action. Usage fields are left out when
/// the action carried no usage, and `args_suffix` when no rustc argument
/// file matched.
pub fn record_finished_action(
    operation_id: &OperationId,
    arguments: &[String],
    exit_code: i32,
    resource_usage: Option<&ActionResourceUsage>,
) {
    let identity = classify(arguments);
    let kind = identity.map_or(ActionKind::Other, |identity| identity.kind);
    let outcome = resource_usage.map(|usage| {
        ResourceOutcome::try_from(usage.outcome)
            .unwrap_or(ResourceOutcome::Unknown)
            .as_str_name()
    });
    info!(
        target: ACTION_USAGE_LOG_TARGET,
        ?kind,
        peak_memory_kb = resource_usage.map(|usage| usage.peak_memory_kb),
        cpu_time_ms = resource_usage.map(|usage| usage.cpu_time_ms),
        wall_time_ms = resource_usage.map(|usage| usage.wall_time_ms),
        sampled = resource_usage.map(|usage| usage.sampled),
        exit_code,
        outcome,
        %operation_id,
        argv0 = identity.map(|identity| identity.argv0),
        program = identity.map(|identity| identity.program),
        args_suffix = identity
            .and_then(|identity| identity.argument_file)
            .map(RustcArgumentFile::as_str),
        "Action finished",
    );
}
