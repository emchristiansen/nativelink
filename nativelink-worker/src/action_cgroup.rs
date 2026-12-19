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

//! Cgroup v2 separation for the NativeLink build server and its actions.
//!
//! When systemd delegates the service cgroup (`Delegate=yes` for `memory`,
//! `cpu`, and `pids`), the server moves all of its own threads into
//! `<service>/scheduler`, enables `+memory +cpu +pids` on `<service>` and
//! `<service>/actions`, and places each spawned action into
//! `<service>/actions/<operation-id>`.
//!
//! No resource limits or protective values (`memory.low/min/high/max`,
//! `cpu.weight`, `pids.max`) are set anywhere here, and actions are never
//! frozen or killed via `cgroup.freeze` or `cgroup.kill`.
//!
//! If the process is not in a delegated cgroup v2 hierarchy (non-Linux,
//! cgroup v1, missing `Delegate=yes`, or insufficient permissions), setup logs
//! one line and leaves the server and all actions running in the service
//! cgroup exactly as before.

use core::fmt;
use core::sync::atomic::{AtomicU64, Ordering};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use nativelink_util::action_messages::OperationId;
use parking_lot::Mutex;
use tracing::{debug, info, warn};

/// Default cgroup v2 mount root on Linux.
#[cfg(target_os = "linux")]
const CGROUP_MOUNT_ROOT: &str = "/sys/fs/cgroup";

/// Leaf cgroup name holding the NativeLink server (scheduler + in-process worker).
pub const SCHEDULER_LEAF_NAME: &str = "scheduler";

/// Parent cgroup name holding per-action child cgroups.
pub const ACTIONS_DIR_NAME: &str = "actions";

/// Controllers delegated to the scheduler leaf and per-action cgroups.
const SUBTREE_CONTROLLERS: &str = "+memory +cpu +pids\n";

/// Maximum length of a sanitized operation-id directory name (below Linux NAME_MAX 255).
const MAX_ACTION_DIR_NAME_LEN: usize = 180;

/// Cap on deferred cgroup removal paths retained in memory.
const MAX_PENDING_REMOVALS: usize = 4096;

/// Errors encountered while initializing delegated cgroup v2 separation.
#[derive(Debug)]
pub enum CgroupSetupError {
    UnsupportedPlatform,
    ReadSelfCgroup(std::io::Error),
    NotCgroupV2,
    MissingServiceParent {
        path: PathBuf,
    },
    CreateSchedulerLeaf {
        path: PathBuf,
        source: std::io::Error,
    },
    MoveSelfToLeaf {
        path: PathBuf,
        source: std::io::Error,
    },
    EnableServiceSubtreeControl {
        path: PathBuf,
        source: std::io::Error,
    },
    CreateActionsDir {
        path: PathBuf,
        source: std::io::Error,
    },
    EnableActionsSubtreeControl {
        path: PathBuf,
        source: std::io::Error,
    },
}

impl fmt::Display for CgroupSetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedPlatform => write!(f, "delegated cgroup v2 is only supported on Linux"),
            Self::ReadSelfCgroup(err) => write!(f, "failed to read /proc/self/cgroup: {err}"),
            Self::NotCgroupV2 => write!(f, "/proc/self/cgroup has no cgroup v2 (0::) entry"),
            Self::MissingServiceParent { path } => {
                write!(f, "scheduler leaf cgroup {} has no parent directory", path.display())
            }
            Self::CreateSchedulerLeaf { path, source } => {
                write!(f, "failed to create scheduler leaf {}: {source}", path.display())
            }
            Self::MoveSelfToLeaf { path, source } => {
                write!(f, "failed to move server PID into {}: {source}", path.display())
            }
            Self::EnableServiceSubtreeControl { path, source } => {
                write!(f, "failed to enable controllers in {}: {source}", path.display())
            }
            Self::CreateActionsDir { path, source } => {
                write!(f, "failed to create actions cgroup {}: {source}", path.display())
            }
            Self::EnableActionsSubtreeControl { path, source } => {
                write!(f, "failed to enable controllers in {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for CgroupSetupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadSelfCgroup(err)
            | Self::CreateSchedulerLeaf { source: err, .. }
            | Self::MoveSelfToLeaf { source: err, .. }
            | Self::EnableServiceSubtreeControl { source: err, .. }
            | Self::CreateActionsDir { source: err, .. }
            | Self::EnableActionsSubtreeControl { source: err, .. } => Some(err),
            Self::UnsupportedPlatform
            | Self::NotCgroupV2
            | Self::MissingServiceParent { .. } => None,
        }
    }
}

/// Errors encountered while managing an individual action's child cgroup.
#[derive(Debug)]
pub enum ActionCgroupError {
    CreateDir {
        path: PathBuf,
        source: std::io::Error,
    },
    AttachPid {
        path: PathBuf,
        pid: u32,
        source: std::io::Error,
    },
    RemoveDir {
        path: PathBuf,
        source: std::io::Error,
    },
}

impl ActionCgroupError {
    /// Returns true if attaching failed because the process already exited (`ESRCH`).
    #[cfg(target_os = "linux")]
    pub fn is_process_gone(&self) -> bool {
        matches!(
            self,
            Self::AttachPid { source, .. } if source.raw_os_error() == Some(libc::ESRCH)
        )
    }

    #[cfg(not(target_os = "linux"))]
    pub const fn is_process_gone(&self) -> bool {
        false
    }
}

impl fmt::Display for ActionCgroupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CreateDir { path, source } => {
                write!(f, "failed to create action cgroup {}: {source}", path.display())
            }
            Self::AttachPid { path, pid, source } => {
                write!(f, "failed to attach pid {pid} to {}: {source}", path.display())
            }
            Self::RemoveDir { path, source } => {
                write!(f, "failed to remove action cgroup {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for ActionCgroupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CreateDir { source, .. }
            | Self::AttachPid { source, .. }
            | Self::RemoveDir { source, .. } => Some(source),
        }
    }
}

/// Initialized delegated cgroup v2 layout for the NativeLink service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegatedCgroupRoot {
    pub service_dir: PathBuf,
    pub scheduler_dir: PathBuf,
    pub actions_dir: PathBuf,
}

impl DelegatedCgroupRoot {
    /// Sets up `<service>/scheduler` and `<service>/actions` given this process's
    /// current cgroup directory and PID.
    ///
    /// Moves `pid` into `<service>/scheduler/cgroup.procs` first because cgroup v2
    /// forbids enabling controllers in `cgroup.subtree_control` while processes
    /// remain directly in `<service>`.
    pub fn setup_in_dir(own_dir: &Path, pid: u32) -> Result<Self, CgroupSetupError> {
        let already_in_leaf = own_dir.file_name() == Some(OsStr::new(SCHEDULER_LEAF_NAME));
        let service_dir = if already_in_leaf {
            own_dir
                .parent()
                .ok_or_else(|| CgroupSetupError::MissingServiceParent {
                    path: own_dir.to_path_buf(),
                })?
                .to_path_buf()
        } else {
            own_dir.to_path_buf()
        };

        let scheduler_dir = service_dir.join(SCHEDULER_LEAF_NAME);
        create_dir_if_missing(&scheduler_dir).map_err(|source| {
            CgroupSetupError::CreateSchedulerLeaf {
                path: scheduler_dir.clone(),
                source,
            }
        })?;

        if !already_in_leaf {
            let procs_path = scheduler_dir.join("cgroup.procs");
            std::fs::write(&procs_path, format!("{pid}\n")).map_err(|source| {
                CgroupSetupError::MoveSelfToLeaf {
                    path: procs_path,
                    source,
                }
            })?;
        }

        let service_subtree = service_dir.join("cgroup.subtree_control");
        std::fs::write(&service_subtree, SUBTREE_CONTROLLERS).map_err(|source| {
            CgroupSetupError::EnableServiceSubtreeControl {
                path: service_subtree,
                source,
            }
        })?;

        let actions_dir = service_dir.join(ACTIONS_DIR_NAME);
        create_dir_if_missing(&actions_dir).map_err(|source| CgroupSetupError::CreateActionsDir {
            path: actions_dir.clone(),
            source,
        })?;

        let actions_subtree = actions_dir.join("cgroup.subtree_control");
        std::fs::write(&actions_subtree, SUBTREE_CONTROLLERS).map_err(|source| {
            CgroupSetupError::EnableActionsSubtreeControl {
                path: actions_subtree,
                source,
            }
        })?;

        Ok(Self {
            service_dir,
            scheduler_dir,
            actions_dir,
        })
    }
}

fn create_dir_if_missing(path: &Path) -> Result<(), std::io::Error> {
    match std::fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

static DELEGATED_ROOT: OnceLock<Option<DelegatedCgroupRoot>> = OnceLock::new();
static ACTION_DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static PENDING_REMOVALS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Attempts to initialize delegated cgroup v2 separation once at server startup.
///
/// Logs a single line describing either the active layout or why delegation was
/// skipped. Never fails startup or any subsequent action.
pub fn setup_delegated_cgroups() {
    let _ = DELEGATED_ROOT.get_or_init(|| match try_setup_delegated_cgroups() {
        Ok(root) => {
            info!(
                service_cgroup = %root.service_dir.display(),
                scheduler_cgroup = %root.scheduler_dir.display(),
                actions_cgroup = %root.actions_dir.display(),
                "Delegated cgroup v2 enabled: scheduler moved to leaf, actions will run in child cgroups"
            );
            Some(root)
        }
        Err(error) => {
            info!(
                %error,
                "Delegated cgroup v2 not active; scheduler and actions will share the service cgroup"
            );
            None
        }
    });
}

#[cfg(target_os = "linux")]
fn try_setup_delegated_cgroups() -> Result<DelegatedCgroupRoot, CgroupSetupError> {
    let self_cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .map_err(CgroupSetupError::ReadSelfCgroup)?;
    let rel_path = crate::capacity::parse_self_cgroup(&self_cgroup)
        .ok_or(CgroupSetupError::NotCgroupV2)?;
    let own_dir = Path::new(CGROUP_MOUNT_ROOT).join(rel_path.trim_start_matches('/'));
    DelegatedCgroupRoot::setup_in_dir(&own_dir, std::process::id())
}

#[cfg(not(target_os = "linux"))]
fn try_setup_delegated_cgroups() -> Result<DelegatedCgroupRoot, CgroupSetupError> {
    Err(CgroupSetupError::UnsupportedPlatform)
}

/// Returns the service cgroup directory if the server moved itself into `<service>/scheduler`.
pub fn service_cgroup_dir() -> Option<&'static Path> {
    DELEGATED_ROOT
        .get()
        .and_then(Option::as_ref)
        .map(|root| root.service_dir.as_path())
}

/// Sanitizes an operation identifier into a single safe cgroup directory name.
pub fn sanitize_operation_id(raw: &str) -> String {
    let mut name: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    while name.starts_with('.') {
        name.remove(0);
    }
    if name.len() > MAX_ACTION_DIR_NAME_LEN {
        name.truncate(MAX_ACTION_DIR_NAME_LEN);
    }
    if name.is_empty() {
        "action".to_string()
    } else {
        name
    }
}

/// Resource usage read from an action's cgroup v2 accounting files.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ActionCgroupUsage {
    pub peak_memory_kb: Option<u64>,
    pub cpu_time_ms: Option<u64>,
}

/// Parses `memory.peak` (bytes) into KiB.
pub fn parse_memory_peak_kb(text: &str) -> Option<u64> {
    text.trim().parse::<u64>().ok().map(|bytes| bytes / 1024)
}

/// Parses `usage_usec` from cgroup v2 `cpu.stat` into milliseconds.
pub fn parse_cpu_stat_ms(text: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let rest = line.strip_prefix("usage_usec")?;
        if !rest.starts_with(char::is_whitespace) {
            return None;
        }
        rest.split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()
            .map(|usec| usec / 1000)
    })
}

/// Guard owning a single action's child cgroup `<service>/actions/<operation-id>`.
///
/// On drop (after the action's process group has exited), attempts `rmdir`. If
/// a leaked grandchild keeps the cgroup populated, removal is logged and
/// deferred for retry later without failing the action or using `cgroup.kill`
/// / `cgroup.freeze`.
#[derive(Debug)]
pub struct ActionCgroup {
    dir: PathBuf,
}

impl ActionCgroup {
    /// Creates a child cgroup for `operation_id` when delegated cgroups are active.
    /// Returns `None` if delegation is off or directory creation fails (never fails the action).
    pub fn create(operation_id: &OperationId) -> Option<Self> {
        let root = DELEGATED_ROOT.get().and_then(Option::as_ref)?;
        drain_pending_removals();
        match Self::create_in_actions_dir(&root.actions_dir, &operation_id.to_string()) {
            Ok(cgroup) => Some(cgroup),
            Err(error) => {
                warn!(
                    %error,
                    %operation_id,
                    "Could not create action cgroup; action will stay in scheduler cgroup"
                );
                None
            }
        }
    }

    /// Creates a unique child directory under `actions_dir` for `operation_id`.
    pub fn create_in_actions_dir(
        actions_dir: &Path,
        operation_id: &str,
    ) -> Result<Self, ActionCgroupError> {
        let base = sanitize_operation_id(operation_id);
        let first = actions_dir.join(&base);
        match std::fs::create_dir(&first) {
            Ok(()) => Ok(Self { dir: first }),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                let seq = ACTION_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
                let fallback = actions_dir.join(format!("{base}-{seq}"));
                std::fs::create_dir(&fallback).map_err(|source| ActionCgroupError::CreateDir {
                    path: fallback.clone(),
                    source,
                })?;
                Ok(Self { dir: fallback })
            }
            Err(source) => Err(ActionCgroupError::CreateDir {
                path: first,
                source,
            }),
        }
    }

    /// Path to this action's cgroup directory.
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Moves `pid` (and all its threads) into this action's cgroup by writing
    /// to `cgroup.procs`.
    pub fn attach_pid(&self, pid: u32) -> Result<(), ActionCgroupError> {
        let procs = self.dir.join("cgroup.procs");
        std::fs::write(&procs, format!("{pid}\n")).map_err(|source| {
            ActionCgroupError::AttachPid {
                path: procs,
                pid,
                source,
            }
        })
    }

    /// Reads `memory.peak` and `cpu.stat` from this action's cgroup.
    pub fn read_usage(&self) -> ActionCgroupUsage {
        let peak_memory_kb = std::fs::read_to_string(self.dir.join("memory.peak"))
            .ok()
            .and_then(|text| parse_memory_peak_kb(&text));
        let cpu_time_ms = std::fs::read_to_string(self.dir.join("cpu.stat"))
            .ok()
            .and_then(|text| parse_cpu_stat_ms(&text));
        ActionCgroupUsage {
            peak_memory_kb,
            cpu_time_ms,
        }
    }
}

impl Drop for ActionCgroup {
    fn drop(&mut self) {
        remove_or_defer(&self.dir);
        drain_pending_removals();
    }
}

/// Attempts `rmdir` on `dir`; if still populated or busy, logs and queues it
/// for later removal. Never freezes or kills by cgroup.
pub fn remove_or_defer(dir: &Path) {
    match std::fs::remove_dir(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(source) => {
            let error = ActionCgroupError::RemoveDir {
                path: dir.to_path_buf(),
                source,
            };
            warn!(
                %error,
                "Action cgroup could not be removed at exit (likely populated by a surviving child); will retry later"
            );
            let mut pending = PENDING_REMOVALS.lock();
            if pending.len() < MAX_PENDING_REMOVALS && !pending.iter().any(|p| p == dir) {
                pending.push(dir.to_path_buf());
            }
        }
    }
}

/// Retries `rmdir` on any previously deferred action cgroup directories.
pub fn drain_pending_removals() {
    let candidates = {
        let mut pending = PENDING_REMOVALS.lock();
        if pending.is_empty() {
            return;
        }
        core::mem::take(&mut *pending)
    };
    let mut still_busy = Vec::new();
    for dir in candidates {
        match std::fs::remove_dir(&dir) {
            Ok(()) => {
                debug!(path = %dir.display(), "Removed deferred action cgroup");
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(_) => {
                still_busy.push(dir);
            }
        }
    }
    if !still_busy.is_empty() {
        let mut pending = PENDING_REMOVALS.lock();
        for dir in still_busy {
            if pending.len() < MAX_PENDING_REMOVALS && !pending.iter().any(|p| p == &dir) {
                pending.push(dir);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn setup_in_dir_creates_scheduler_leaf_moves_pid_and_enables_controllers() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        std::fs::create_dir(&service).unwrap();

        let root = DelegatedCgroupRoot::setup_in_dir(&service, 4242).unwrap();
        assert_eq!(root.service_dir, service);
        assert_eq!(root.scheduler_dir, service.join("scheduler"));
        assert_eq!(root.actions_dir, service.join("actions"));

        assert_eq!(
            std::fs::read_to_string(root.scheduler_dir.join("cgroup.procs")).unwrap(),
            "4242\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.service_dir.join("cgroup.subtree_control")).unwrap(),
            "+memory +cpu +pids\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.actions_dir.join("cgroup.subtree_control")).unwrap(),
            "+memory +cpu +pids\n"
        );
        // No limits or protective values are written.
        for forbidden in [
            "memory.low",
            "memory.min",
            "memory.high",
            "memory.max",
            "cpu.weight",
            "pids.max",
        ] {
            assert!(!root.service_dir.join(forbidden).exists());
            assert!(!root.scheduler_dir.join(forbidden).exists());
            assert!(!root.actions_dir.join(forbidden).exists());
        }
    }

    #[test]
    fn setup_in_dir_is_idempotent_when_already_in_scheduler_leaf() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        let leaf = service.join("scheduler");
        std::fs::create_dir_all(&leaf).unwrap();

        let root = DelegatedCgroupRoot::setup_in_dir(&leaf, 9999).unwrap();
        assert_eq!(root.service_dir, service);
        assert_eq!(root.scheduler_dir, leaf);
        assert_eq!(root.actions_dir, service.join("actions"));
        assert!(!leaf.join("cgroup.procs").exists());
    }

    #[test]
    fn sanitize_operation_id_keeps_safe_chars_and_prevents_traversal() {
        assert_eq!(sanitize_operation_id("abc-123_def.456"), "abc-123_def.456");
        assert_eq!(sanitize_operation_id("../escape/dir"), "_escape_dir");
        assert_eq!(sanitize_operation_id("..."), "action");
        assert_eq!(sanitize_operation_id(""), "action");
    }

    #[test]
    fn parse_memory_peak_and_cpu_stat() {
        assert_eq!(parse_memory_peak_kb("1048576\n"), Some(1024));
        assert_eq!(parse_memory_peak_kb("not-a-number"), None);

        let stat = "usage_usec 123456\nuser_usec 100000\nsystem_usec 23456\n";
        assert_eq!(parse_cpu_stat_ms(stat), Some(123));
        assert_eq!(parse_cpu_stat_ms("usage_usec_extra 999999\n"), None);
    }

    #[test]
    fn action_cgroup_attaches_reads_usage_and_removes_on_drop() {
        let tmp = tempdir().unwrap();
        let actions = tmp.path().join("actions");
        std::fs::create_dir(&actions).unwrap();

        let cgroup_path = {
            let cgroup = ActionCgroup::create_in_actions_dir(&actions, "op-42").unwrap();
            let path = cgroup.path().to_path_buf();
            cgroup.attach_pid(12345).unwrap();
            assert_eq!(
                std::fs::read_to_string(path.join("cgroup.procs")).unwrap(),
                "12345\n"
            );
            std::fs::write(path.join("memory.peak"), "2097152\n").unwrap();
            std::fs::write(path.join("cpu.stat"), "usage_usec 45000\n").unwrap();

            let usage = cgroup.read_usage();
            assert_eq!(usage.peak_memory_kb, Some(2048));
            assert_eq!(usage.cpu_time_ms, Some(45));

            // Remove our mock files so rmdir succeeds on drop.
            std::fs::remove_file(path.join("cgroup.procs")).unwrap();
            std::fs::remove_file(path.join("memory.peak")).unwrap();
            std::fs::remove_file(path.join("cpu.stat")).unwrap();
            path
        };

        assert!(!cgroup_path.exists());
    }

    #[test]
    fn populated_action_cgroup_is_deferred_and_removed_when_empty() {
        let tmp = tempdir().unwrap();
        let actions = tmp.path().join("actions");
        std::fs::create_dir(&actions).unwrap();

        let dir = actions.join("leaked-op");
        std::fs::create_dir(&dir).unwrap();
        let marker = dir.join("still-populated");
        std::fs::write(&marker, "1").unwrap();

        // Directory is non-empty, so removal defers without panicking.
        remove_or_defer(&dir);
        assert!(dir.exists());

        // Once the leaked process leaves (marker removed), drain removes it.
        std::fs::remove_file(&marker).unwrap();
        drain_pending_removals();
        assert!(!dir.exists());
    }
}
