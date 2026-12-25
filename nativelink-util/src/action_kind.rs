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

//! Classify commands identically for worker measurements and scheduling.

use serde::{Deserialize, Serialize};

/// What an action does, as far as its arguments say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ActionKind {
    /// rustc compiling a crate (metadata or rlib).
    RustCompile,
    /// A link: rustc producing a binary, or a linker run directly.
    Link,
    /// A test binary run through the test runner.
    Test,
    /// Anything else.
    #[default]
    Other,
    /// Classification was unnecessary or the Command could not be read.
    Unclassified,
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

/// The program basename used to look up a memory reservation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProgramName(pub Box<str>);

/// Lean's mode flags and module source for execution-time prediction. The binary
/// compiles modules, scans dependencies and runs arbitrary user scripts.
/// Other programs have different option grammars (including response files).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeanFlags(pub Box<str>);

impl LeanFlags {
    #[must_use]
    pub fn from_command(arguments: &[String]) -> Option<Self> {
        let (first, rest) = arguments.split_first()?;
        if basename(first) != "lean" {
            return None;
        }
        // Keep only known mode switches, never operands or script arguments.
        // Crystal also requests C output for some modules. That is still
        // the same module compile, so omit the auxiliary output switches.
        let mut flags = Vec::new();
        for arg in rest {
            let name = arg.split_once('=').map_or(arg.as_str(), |(key, _)| key);
            let flag = match name {
                "--" => break,
                "--run" => {
                    flags.push("--run");
                    break;
                }
                "--setup" | "--deps" | "--deps-json" | "--stdin" | "--server" | "--worker"
                | "--print-prefix" | "--print-libdir" | "--version" | "--help" | "--json" => name,
                "-v" => "--version",
                "-h" => "--help",
                "--o" => "-o",
                _ if name.starts_with("-o") => "-o",
                _ => continue,
            };
            if !flags.contains(&flag) {
                flags.push(flag);
            }
        }
        flags.sort_unstable();
        let mut signature = flags.join(" ");
        // buck2/lean.bzl puts the action-relative source last. Setup, olean
        // and optional C paths carry build-specific prefixes, so ignore them.
        if flags.contains(&"--setup")
            && flags.contains(&"-o")
            && !flags.contains(&"--run")
            && let Some(source) = rest.last()
            && std::path::Path::new(source)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("lean"))
        {
            signature.push(' ');
            signature.push_str(module_source(source));
        }
        Some(Self(signature.into()))
    }
}

// A generated input can itself be a Buck artifact. Drop its isolation
// directory and configuration just as for target lookup, retaining the package.
fn module_source(source: &str) -> &str {
    let path = source.trim_start_matches("./");
    if path.starts_with("buck-out/")
        && let Some((_, package)) = path.split_once("/art/root/")
    {
        return without_configuration(package);
    }
    path
}

fn without_configuration(package: &str) -> &str {
    match package.split_once('/') {
        Some((hash, rest))
            if hash.len() == crate::constants::BUCK2_CONFIG_HASH_LEN
                && hash.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            rest
        }
        _ => package,
    }
}

/// Buck2 package and target name, independent of the build configuration.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TargetKey(pub Box<str>);

impl TargetKey {
    fn from_argument(argument: &str) -> Option<Self> {
        let path = argument.strip_prefix('@').unwrap_or(argument);
        // Buck2 puts the cell and sometimes a configuration hash before the package.
        let path = if let Some((_, artifact)) = path.split_once("/art/") {
            let (cell, package) = artifact.split_once('/')?;
            // Buck2's compiler and test launchers are artifacts too.
            // Their paths precede the project's target in the same command.
            if matches!(
                (cell, basename(package)),
                ("prelude", "rustc_action.py") | ("toolchains", "libtest_process_runner_main.py")
            ) {
                return None;
            }
            without_configuration(package)
        } else {
            path.trim_start_matches('/')
        };
        for (end, _) in path.match_indices('/') {
            let (package, segment) = path[..end].rsplit_once('/').unwrap_or(("", &path[..end]));
            if let Some(name) = segment
                .strip_prefix("__")
                .and_then(|s| s.strip_suffix("__"))
                && !name.is_empty()
            {
                return Some(Self(format!("{package}:{name}").into()));
            }
        }
        None
    }
}

/// How an action's arguments were read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionIdentity<'a> {
    /// Basename of `argv[0]`.
    pub argv0: &'a str,
    /// Basename of the program that does the work: `argv[0]` itself, or the
    /// script an interpreter in `argv[0]` runs.
    pub program: &'a str,
    /// For a rustc run, the argument file that matched a known suffix.
    pub argument_file: Option<RustcArgumentFile>,
    pub kind: ActionKind,
    pub target: Option<TargetKey>,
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
        target: arguments
            .iter()
            .find_map(|arg| TargetKey::from_argument(arg)),
        argument_file,
        kind: argument_file.map_or(program_kind, RustcArgumentFile::kind),
    })
}

/// Basenames of `argv[0]` that only interpret a script: for these the
/// action's program is the first later argument that is not a flag.
/// Provenance: the build master's tally of 43,397 `Executing command` lines
/// on the workstation's worker, 2026-12-09 15:00 to 2026-12-10 03:00 PST,
/// read on 2026-12-12: 39,914 (92%) had a Nix `python3` as `argv[0]`, with
/// Buck2's prelude scripts (`rustc_action.py`, the libtest runner) as
/// `argv[1]`.
/// Nushell scripts such as `quint-check.nu` can have individual reservations
/// even when their kind is `Other`.
pub const INTERPRETER_PROGRAMS: &[&str] = &["python3", "python", "nu"];

/// Program basenames with a kind of their own; every other program is
/// `Other`. Provenance, the same tally (2026-12-12): Buck2 compiles and
/// links Rust through `rustc_action.py` (22,493 runs) and runs tests
/// through `libtest_process_runner_main.py` (3,820), the test binary
/// following `--`. `rustc` and the lld names are the direct forms a
/// non-Buck2 client sends; none appeared in the tally. A `cc` driver used
/// as a linker is not told apart from a compile and stays `Other`.
pub const PROGRAM_KINDS: &[(&str, ActionKind)] = &[
    ("rustc", ActionKind::RustCompile),
    ("rustc_action.py", ActionKind::RustCompile),
    ("rust-lld", ActionKind::Link),
    ("ld.lld", ActionKind::Link),
    ("lld", ActionKind::Link),
    ("libtest_process_runner_main.py", ActionKind::Test),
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
pub const RUSTC_ARGUMENT_FILE_SUFFIXES: &[(&str, RustcArgumentFile)] = &[
    (
        "-metadata-fast-diag.args",
        RustcArgumentFile::MetadataFastDiag,
    ),
    (
        "-metadata-full-diag.args",
        RustcArgumentFile::MetadataFullDiag,
    ),
    ("-rlib-diag.args", RustcArgumentFile::RlibDiag),
    ("-link-diag.args", RustcArgumentFile::LinkDiag),
    ("-rustdoc-json.args", RustcArgumentFile::RustdocJson),
];
