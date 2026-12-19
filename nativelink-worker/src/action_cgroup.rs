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

//! Cgroup v2 separation for the `NativeLink` build server and its actions.
//!
//! When systemd delegates the service cgroup (`Delegate=yes` for `memory`,
//! `cpu`, and `pids`), the server verifies that its cgroup sits on a cgroup v2
//! mount, is delegated either via systemd's delegation xattr (`user.delegate`
//! or `trusted.delegate`) or via the unit environment marker
//! `NATIVELINK_CGROUP_DELEGATED=1` (systemd user managers set no delegate
//! xattr), and exposes the required controllers before mutating the hierarchy.
//! It then moves all of its own threads into `<service>/scheduler`, enables
//! `+memory +cpu +pids` on `<service>` and `<service>/actions`, and places each
//! spawned action into `<service>/actions/<operation-id>`.
//!
//! No resource limits or protective values (`memory.low/min/high/max`,
//! `cpu.weight`, `pids.max`) are set anywhere here, and actions are never
//! frozen or killed via `cgroup.freeze` or `cgroup.kill`.
//!
//! If the process is not in a delegated cgroup v2 hierarchy (non-Linux,
//! cgroup v1, non-cgroup2 mount, missing `Delegate=yes`, unavailable
//! controllers, or insufficient permissions), setup logs one line and leaves
//! the server and all actions running in the service cgroup exactly as before.

use core::fmt;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{HashSet, VecDeque};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, LazyLock, Mutex, Once, OnceLock};
use std::time::Instant;

use nativelink_util::action_messages::OperationId;
use tracing::{debug, info, warn};

/// Default cgroup v2 mount root on Linux.
#[cfg(target_os = "linux")]
const CGROUP_MOUNT_ROOT: &str = "/sys/fs/cgroup";

/// Linux `CGROUP2_SUPER_MAGIC` filesystem magic returned by `statfs(2)`.
#[cfg(target_os = "linux")]
const CGROUP2_SUPER_MAGIC: u64 = 0x6367_7270;

/// Leaf cgroup name holding the `NativeLink` server (scheduler + in-process worker).
pub const SCHEDULER_LEAF_NAME: &str = "scheduler";

/// Parent cgroup name holding per-action child cgroups.
pub const ACTIONS_DIR_NAME: &str = "actions";

/// Controllers required in `<service>/cgroup.controllers` and enabled in
/// `cgroup.subtree_control`.
const REQUIRED_CONTROLLERS: [&str; 3] = ["memory", "cpu", "pids"];

/// Controllers delegated to the scheduler leaf and per-action cgroups.
const SUBTREE_CONTROLLERS: &str = "+memory +cpu +pids\n";

/// Maximum length of a sanitized operation-id directory name (below Linux `NAME_MAX` 255).
const MAX_ACTION_DIR_NAME_LEN: usize = 180;

/// Cap on deferred cgroup removal paths retained in memory.
const MAX_PENDING_REMOVALS: usize = 4096;

/// Maximum number of due deferred directories retried synchronously on an
/// action start or drop.
const RETRY_BATCH_SIZE: usize = 8;

/// Initial backoff before retrying a directory that was still populated at drop.
const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// Maximum per-entry retry backoff for stubbornly populated leftover cgroups.
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);

/// Interval between idle cleanup sweeps when deferred cgroups remain queued.
///
/// Set to 60 seconds to satisfy the >= 60 s timer floor (keeping idle wakeups
/// low-overhead) while still guaranteeing that the last leftover action cgroup
/// is removed even when no further actions arrive.
pub const IDLE_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// Errors encountered while initializing delegated cgroup v2 separation.
#[derive(Debug)]
pub enum CgroupSetupError {
    UnsupportedPlatform,
    ReadSelfCgroup(std::io::Error),
    NotCgroupV2,
    MissingServiceParent {
        path: PathBuf,
    },
    StatCgroupMount {
        path: PathBuf,
        source: std::io::Error,
    },
    NotCgroupV2Mount {
        path: PathBuf,
    },
    ReadDelegateXattr {
        path: PathBuf,
        source: std::io::Error,
    },
    NotDelegated {
        path: PathBuf,
    },
    ReadServiceControllers {
        path: PathBuf,
        source: std::io::Error,
    },
    MissingControllers {
        path: PathBuf,
        missing: Vec<&'static str>,
    },
    ReadServiceSubtreeControl {
        path: PathBuf,
        source: std::io::Error,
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
            Self::UnsupportedPlatform => {
                write!(f, "delegated cgroup v2 is only supported on Linux")
            }
            Self::ReadSelfCgroup(err) => write!(f, "failed to read /proc/self/cgroup: {err}"),
            Self::NotCgroupV2 => write!(f, "/proc/self/cgroup has no cgroup v2 (0::) entry"),
            Self::MissingServiceParent { path } => {
                write!(
                    f,
                    "scheduler leaf cgroup {} has no parent directory",
                    path.display()
                )
            }
            Self::StatCgroupMount { path, source } => {
                write!(
                    f,
                    "failed to stat filesystem for cgroup {}: {source}",
                    path.display()
                )
            }
            Self::NotCgroupV2Mount { path } => {
                write!(f, "path {} is not on a cgroup v2 mount", path.display())
            }
            Self::ReadDelegateXattr { path, source } => {
                write!(
                    f,
                    "failed to read delegation xattr on {}: {source}",
                    path.display()
                )
            }
            Self::NotDelegated { path } => {
                write!(
                    f,
                    "cgroup {} is not delegated by systemd (missing user.delegate / trusted.delegate xattr and {}={})",
                    path.display(),
                    crate::constants::CGROUP_DELEGATED_ENV_VAR,
                    crate::constants::CGROUP_DELEGATED_ENV_VALUE,
                )
            }
            Self::ReadServiceControllers { path, source } => {
                write!(f, "failed to read {}: {source}", path.display())
            }
            Self::ReadServiceSubtreeControl { path, source } => {
                write!(f, "failed to read {}: {source}", path.display())
            }
            Self::MissingControllers { path, missing } => {
                write!(
                    f,
                    "required controllers missing from {}: {}",
                    path.display(),
                    missing.join(", ")
                )
            }
            Self::CreateSchedulerLeaf { path, source } => {
                write!(
                    f,
                    "failed to create scheduler leaf {}: {source}",
                    path.display()
                )
            }
            Self::MoveSelfToLeaf { path, source } => {
                write!(
                    f,
                    "failed to move server PID into {}: {source}",
                    path.display()
                )
            }
            Self::EnableServiceSubtreeControl { path, source }
            | Self::EnableActionsSubtreeControl { path, source } => {
                write!(
                    f,
                    "failed to enable controllers in {}: {source}",
                    path.display()
                )
            }
            Self::CreateActionsDir { path, source } => {
                write!(
                    f,
                    "failed to create actions cgroup {}: {source}",
                    path.display()
                )
            }
        }
    }
}

impl std::error::Error for CgroupSetupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadSelfCgroup(err)
            | Self::StatCgroupMount { source: err, .. }
            | Self::ReadDelegateXattr { source: err, .. }
            | Self::ReadServiceControllers { source: err, .. }
            | Self::ReadServiceSubtreeControl { source: err, .. }
            | Self::CreateSchedulerLeaf { source: err, .. }
            | Self::MoveSelfToLeaf { source: err, .. }
            | Self::EnableServiceSubtreeControl { source: err, .. }
            | Self::CreateActionsDir { source: err, .. }
            | Self::EnableActionsSubtreeControl { source: err, .. } => Some(err),
            Self::UnsupportedPlatform
            | Self::NotCgroupV2
            | Self::MissingServiceParent { .. }
            | Self::NotCgroupV2Mount { .. }
            | Self::NotDelegated { .. }
            | Self::MissingControllers { .. } => None,
        }
    }
}

/// Failure details from attempting delegated cgroup setup.
///
/// If a failure occurred after moving the process into `<service>/scheduler`
/// and unwinding could not move it back, `retained_service_dir` preserves the
/// original `<service>` path so `capacity.rs` still sees `<service>/memory.max`.
#[derive(Debug)]
pub struct CgroupSetupFailure {
    pub error: CgroupSetupError,
    pub retained_service_dir: Option<PathBuf>,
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
                write!(
                    f,
                    "failed to create action cgroup {}: {source}",
                    path.display()
                )
            }
            Self::AttachPid { path, pid, source } => {
                write!(
                    f,
                    "failed to attach pid {pid} to {}: {source}",
                    path.display()
                )
            }
            Self::RemoveDir { path, source } => {
                write!(
                    f,
                    "failed to remove action cgroup {}: {source}",
                    path.display()
                )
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

/// Which proof authorized delegated cgroup setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegationProof {
    /// `user.delegate` or `trusted.delegate` xattr on the service cgroup.
    Xattr,
    /// `NATIVELINK_CGROUP_DELEGATED=1` set in the service environment.
    EnvMarker,
}

impl DelegationProof {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Xattr => "xattr",
            Self::EnvMarker => "env:NATIVELINK_CGROUP_DELEGATED=1",
        }
    }
}

/// Probe used to verify that a candidate service directory sits on a real
/// cgroup v2 mount and is explicitly delegated by systemd.
pub trait DelegationProbe {
    fn is_cgroup2_mount(&self, path: &Path) -> Result<bool, std::io::Error>;
    fn has_delegate_xattr(&self, path: &Path) -> Result<bool, std::io::Error>;
    /// Reads the unit-declared delegation marker (`NATIVELINK_CGROUP_DELEGATED`).
    fn delegation_env_marker(&self) -> Option<String>;
}

/// Live OS probe backed by `statfs(2)` and `getxattr(2)` on Linux.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemDelegationProbe;

#[cfg(target_os = "linux")]
impl DelegationProbe for SystemDelegationProbe {
    fn is_cgroup2_mount(&self, path: &Path) -> Result<bool, std::io::Error> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|err| std::io::Error::new(ErrorKind::InvalidInput, err))?;
        let mut stat: libc::statfs = unsafe { core::mem::zeroed() };
        if unsafe { libc::statfs(c_path.as_ptr(), &raw mut stat) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(u64::try_from(stat.f_type).ok() == Some(CGROUP2_SUPER_MAGIC))
    }

    fn has_delegate_xattr(&self, path: &Path) -> Result<bool, std::io::Error> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|err| std::io::Error::new(ErrorKind::InvalidInput, err))?;
        let mut buf = [0u8; 64];
        for name in [c"user.delegate", c"trusted.delegate"] {
            let len = unsafe {
                libc::getxattr(
                    c_path.as_ptr(),
                    name.as_ptr(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                )
            };
            if len > 0 {
                let n = usize::try_from(len).unwrap_or(0).min(buf.len());
                let mut value = &buf[..n];
                while let Some((&first, rest)) = value.split_first() {
                    if first.is_ascii_whitespace() || first == 0 {
                        value = rest;
                    } else {
                        break;
                    }
                }
                while let Some((&last, rest)) = value.split_last() {
                    if last.is_ascii_whitespace() || last == 0 {
                        value = rest;
                    } else {
                        break;
                    }
                }
                if !value.is_empty() && value != b"0" {
                    return Ok(true);
                }
            } else if len < 0 {
                let err = std::io::Error::last_os_error();
                if matches!(
                    err.raw_os_error(),
                    Some(libc::ENODATA | libc::EOPNOTSUPP | libc::EPERM | libc::EACCES)
                ) {
                    continue;
                }
                return Err(err);
            }
        }
        Ok(false)
    }

    fn delegation_env_marker(&self) -> Option<String> {
        std::env::var(crate::constants::CGROUP_DELEGATED_ENV_VAR).ok()
    }
}

#[cfg(not(target_os = "linux"))]
impl DelegationProbe for SystemDelegationProbe {
    fn is_cgroup2_mount(&self, _path: &Path) -> Result<bool, std::io::Error> {
        Ok(false)
    }

    fn has_delegate_xattr(&self, _path: &Path) -> Result<bool, std::io::Error> {
        Ok(false)
    }

    fn delegation_env_marker(&self) -> Option<String> {
        None
    }
}

/// Returns any controllers from [`REQUIRED_CONTROLLERS`] missing from
/// `cgroup.controllers` text.
pub fn missing_required_controllers(controllers_text: &str) -> Vec<&'static str> {
    let available: HashSet<&str> = controllers_text.split_whitespace().collect();
    REQUIRED_CONTROLLERS
        .into_iter()
        .filter(|controller| !available.contains(controller))
        .collect()
}

/// Formats a `cgroup.subtree_control` delta string (e.g. `"+cpu +pids\n"` or
/// `"-cpu -pids\n"`). Returns `None` when `controllers` is empty.
fn format_controller_delta(op: char, controllers: &[&str]) -> Option<String> {
    if controllers.is_empty() {
        return None;
    }
    let mut out = String::new();
    for (idx, controller) in controllers.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        out.push(op);
        out.push_str(controller);
    }
    out.push('\n');
    Some(out)
}

/// Initialized delegated cgroup v2 layout for the `NativeLink` service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegatedCgroupRoot {
    pub service_dir: PathBuf,
    pub scheduler_dir: PathBuf,
    pub actions_dir: PathBuf,
    pub proof: DelegationProof,
}

impl DelegatedCgroupRoot {
    /// Sets up `<service>/scheduler` and `<service>/actions` given this process's
    /// current cgroup directory and PID, gating on real cgroup v2 mount and
    /// systemd delegation via [`SystemDelegationProbe`].
    pub fn setup_in_dir(own_dir: &Path, pid: u32) -> Result<Self, CgroupSetupFailure> {
        Self::setup_in_dir_with(own_dir, pid, &SystemDelegationProbe)
    }

    /// Sets up `<service>/scheduler` and `<service>/actions` using `probe` to
    /// verify the cgroup v2 mount and systemd delegation (via delegation xattr
    /// or `NATIVELINK_CGROUP_DELEGATED=1`) before touching the hierarchy.
    ///
    /// Checks `cgroup.controllers` before moving `pid` into
    /// `<service>/scheduler/cgroup.procs`. If any step after the move fails,
    /// unwinds best-effort and retains `service_dir` in [`CgroupSetupFailure`]
    /// whenever the process remains in `<service>/scheduler`.
    pub fn setup_in_dir_with(
        own_dir: &Path,
        pid: u32,
        probe: &dyn DelegationProbe,
    ) -> Result<Self, CgroupSetupFailure> {
        let already_in_leaf = own_dir.file_name() == Some(OsStr::new(SCHEDULER_LEAF_NAME));
        let service_dir = if already_in_leaf {
            own_dir
                .parent()
                .ok_or_else(|| CgroupSetupFailure {
                    error: CgroupSetupError::MissingServiceParent {
                        path: own_dir.to_path_buf(),
                    },
                    retained_service_dir: None,
                })?
                .to_path_buf()
        } else {
            own_dir.to_path_buf()
        };

        let fail_before_move = |error: CgroupSetupError| CgroupSetupFailure {
            error,
            retained_service_dir: already_in_leaf.then(|| service_dir.clone()),
        };

        let on_cgroup2 = probe.is_cgroup2_mount(&service_dir).map_err(|source| {
            fail_before_move(CgroupSetupError::StatCgroupMount {
                path: service_dir.clone(),
                source,
            })
        })?;
        if !on_cgroup2 {
            return Err(fail_before_move(CgroupSetupError::NotCgroupV2Mount {
                path: service_dir.clone(),
            }));
        }

        let has_xattr = probe.has_delegate_xattr(&service_dir).map_err(|source| {
            fail_before_move(CgroupSetupError::ReadDelegateXattr {
                path: service_dir.clone(),
                source,
            })
        })?;
        let proof = if has_xattr {
            DelegationProof::Xattr
        } else if probe.delegation_env_marker().as_deref()
            == Some(crate::constants::CGROUP_DELEGATED_ENV_VALUE)
        {
            DelegationProof::EnvMarker
        } else {
            return Err(fail_before_move(CgroupSetupError::NotDelegated {
                path: service_dir.clone(),
            }));
        };

        let controllers_path = service_dir.join("cgroup.controllers");
        let controllers_text = std::fs::read_to_string(&controllers_path).map_err(|source| {
            fail_before_move(CgroupSetupError::ReadServiceControllers {
                path: controllers_path.clone(),
                source,
            })
        })?;
        let missing = missing_required_controllers(&controllers_text);
        if !missing.is_empty() {
            return Err(fail_before_move(CgroupSetupError::MissingControllers {
                path: controllers_path,
                missing,
            }));
        }

        // Snapshot the controllers already enabled before anything changes, so a rollback undoes only this attempt's
        // additions. A snapshot that cannot be read skips setup: guessing it empty could later disable a controller
        // that was on before (the PR #75 re-read, 2026-12-19).
        let service_subtree = service_dir.join("cgroup.subtree_control");
        let original_service_subtree =
            std::fs::read_to_string(&service_subtree).map_err(|source| {
                fail_before_move(CgroupSetupError::ReadServiceSubtreeControl {
                    path: service_subtree.clone(),
                    source,
                })
            })?;

        let scheduler_dir = service_dir.join(SCHEDULER_LEAF_NAME);
        let created_scheduler = create_dir_if_missing(&scheduler_dir).map_err(|source| {
            fail_before_move(CgroupSetupError::CreateSchedulerLeaf {
                path: scheduler_dir.clone(),
                source,
            })
        })?;

        let moved_self = if already_in_leaf {
            false
        } else {
            let procs_path = scheduler_dir.join("cgroup.procs");
            if let Err(source) = std::fs::write(&procs_path, format!("{pid}\n")) {
                if created_scheduler {
                    drop(std::fs::remove_dir(&scheduler_dir));
                }
                return Err(fail_before_move(CgroupSetupError::MoveSelfToLeaf {
                    path: procs_path,
                    source,
                }));
            }
            true
        };

        let actions_dir = service_dir.join(ACTIONS_DIR_NAME);
        let controllers_to_enable = missing_required_controllers(&original_service_subtree);
        let mut added_service_controllers: Vec<&'static str> = Vec::new();
        let mut created_actions = false;

        let post_move_result = (|| -> Result<(), CgroupSetupError> {
            if let Some(enable_delta) = format_controller_delta('+', &controllers_to_enable) {
                std::fs::write(&service_subtree, enable_delta).map_err(|source| {
                    CgroupSetupError::EnableServiceSubtreeControl {
                        path: service_subtree.clone(),
                        source,
                    }
                })?;
                added_service_controllers = controllers_to_enable;
            }

            created_actions = create_dir_if_missing(&actions_dir).map_err(|source| {
                CgroupSetupError::CreateActionsDir {
                    path: actions_dir.clone(),
                    source,
                }
            })?;

            let actions_subtree = actions_dir.join("cgroup.subtree_control");
            std::fs::write(&actions_subtree, SUBTREE_CONTROLLERS).map_err(|source| {
                CgroupSetupError::EnableActionsSubtreeControl {
                    path: actions_subtree,
                    source,
                }
            })?;
            Ok(())
        })();

        if let Err(error) = post_move_result {
            let still_in_scheduler = unwind_after_move(
                &service_dir,
                &scheduler_dir,
                &actions_dir,
                pid,
                UnwindState {
                    created_scheduler,
                    moved_self,
                    added_service_controllers,
                    created_actions,
                },
            );
            return Err(CgroupSetupFailure {
                error,
                retained_service_dir: still_in_scheduler.then_some(service_dir),
            });
        }

        Ok(Self {
            service_dir,
            scheduler_dir,
            actions_dir,
            proof,
        })
    }
}

struct UnwindState {
    created_scheduler: bool,
    moved_self: bool,
    added_service_controllers: Vec<&'static str>,
    created_actions: bool,
}

/// Best-effort rollback when a step after moving into `<service>/scheduler`
/// fails. Undoes only controllers added by this attempt (never disabling
/// controllers that were already enabled before setup). Returns `true` if the
/// process remains in `<service>/scheduler`.
fn unwind_after_move(
    service_dir: &Path,
    scheduler_dir: &Path,
    actions_dir: &Path,
    pid: u32,
    state: UnwindState,
) -> bool {
    if state.created_actions {
        drop(std::fs::remove_dir(actions_dir));
    }
    if let Some(disable_delta) = format_controller_delta('-', &state.added_service_controllers) {
        drop(std::fs::write(
            service_dir.join("cgroup.subtree_control"),
            disable_delta,
        ));
    }
    if state.moved_self {
        match std::fs::write(service_dir.join("cgroup.procs"), format!("{pid}\n")) {
            Ok(()) => {
                if state.created_scheduler {
                    drop(std::fs::remove_dir(scheduler_dir));
                }
                false
            }
            Err(_) => true,
        }
    } else {
        // Process started in `scheduler` leaf already.
        true
    }
}

/// Returns `Ok(true)` if the directory was created, `Ok(false)` if it already existed.
fn create_dir_if_missing(path: &Path) -> Result<bool, std::io::Error> {
    match std::fs::create_dir(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::AlreadyExists && path.is_dir() => Ok(false),
        Err(err) => Err(err),
    }
}

#[derive(Debug)]
struct SetupState {
    delegated: Option<DelegatedCgroupRoot>,
    /// Preserved whenever this process is in `<service>/scheduler` (both on
    /// full setup and on partial setup where unwinding could not move it back).
    service_dir: Option<PathBuf>,
}

static SETUP_STATE: OnceLock<SetupState> = OnceLock::new();
static ACTION_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Attempts to initialize delegated cgroup v2 separation once at server startup.
///
/// Logs a single line describing either the active layout or why delegation was
/// skipped. Never fails startup or any subsequent action.
pub fn setup_delegated_cgroups() {
    let _ = SETUP_STATE.get_or_init(|| match try_setup_delegated_cgroups() {
        Ok(root) => {
            info!(
                delegation_proof = root.proof.as_str(),
                service_cgroup = %root.service_dir.display(),
                scheduler_cgroup = %root.scheduler_dir.display(),
                actions_cgroup = %root.actions_dir.display(),
                "Delegated cgroup v2 enabled: scheduler moved to leaf, actions will run in child cgroups"
            );
            let service_dir = Some(root.service_dir.clone());
            SetupState {
                delegated: Some(root),
                service_dir,
            }
        }
        Err(failure) => {
            info!(
                error = %failure.error,
                retained_service_cgroup = ?failure.retained_service_dir,
                "Delegated cgroup v2 not active; scheduler and actions will share the service cgroup"
            );
            SetupState {
                delegated: None,
                service_dir: failure.retained_service_dir,
            }
        }
    });
}

#[cfg(target_os = "linux")]
fn try_setup_delegated_cgroups() -> Result<DelegatedCgroupRoot, CgroupSetupFailure> {
    let self_cgroup =
        std::fs::read_to_string("/proc/self/cgroup").map_err(|err| CgroupSetupFailure {
            error: CgroupSetupError::ReadSelfCgroup(err),
            retained_service_dir: None,
        })?;
    let rel_path = crate::capacity::parse_self_cgroup(&self_cgroup).ok_or(CgroupSetupFailure {
        error: CgroupSetupError::NotCgroupV2,
        retained_service_dir: None,
    })?;
    let own_dir = Path::new(CGROUP_MOUNT_ROOT).join(rel_path.trim_start_matches('/'));
    DelegatedCgroupRoot::setup_in_dir(&own_dir, std::process::id())
}

#[cfg(not(target_os = "linux"))]
fn try_setup_delegated_cgroups() -> Result<DelegatedCgroupRoot, CgroupSetupFailure> {
    Err(CgroupSetupFailure {
        error: CgroupSetupError::UnsupportedPlatform,
        retained_service_dir: None,
    })
}

/// Returns the service cgroup directory whenever the server is running in
/// `<service>/scheduler` (including after a partial setup that could not
/// unwind), so `capacity.rs` still sees `<service>/memory.max`.
pub fn service_cgroup_dir() -> Option<&'static Path> {
    SETUP_STATE
        .get()
        .and_then(|state| state.service_dir.as_deref())
}

fn delegated_root() -> Option<&'static DelegatedCgroupRoot> {
    SETUP_STATE.get().and_then(|state| state.delegated.as_ref())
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

/// Combined action resource usage after applying cgroup accounting with
/// per-field procfs fallback.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MergedActionUsage {
    pub peak_memory_kb: u64,
    pub cpu_time_ms: u64,
    pub sampled: bool,
}

/// Combines optional cgroup usage (present only when the action PID was
/// actually attached) with procfs fallback metrics.
///
/// Uses nonzero cgroup metrics when available, falls back per-field to procfs
/// otherwise, and marks `sampled` true only when at least one final metric is
/// nonzero.
pub const fn merge_action_usage(
    procfs_peak_memory_kb: u64,
    procfs_cpu_time_ms: u64,
    procfs_peak_disk_kb: u64,
    cgroup: Option<ActionCgroupUsage>,
) -> MergedActionUsage {
    let peak_memory_kb = match cgroup {
        Some(ActionCgroupUsage {
            peak_memory_kb: Some(kb),
            ..
        }) if kb > 0 => kb,
        _ => procfs_peak_memory_kb,
    };
    let cpu_time_ms = match cgroup {
        Some(ActionCgroupUsage {
            cpu_time_ms: Some(ms),
            ..
        }) if ms > 0 => ms,
        _ => procfs_cpu_time_ms,
    };
    let sampled = peak_memory_kb > 0 || cpu_time_ms > 0 || procfs_peak_disk_kb > 0;
    MergedActionUsage {
        peak_memory_kb,
        cpu_time_ms,
        sampled,
    }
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
/// deferred for bounded rotating retry with backoff and idle cleanup, without
/// failing the action or using `cgroup.kill` / `cgroup.freeze`.
#[derive(Debug)]
pub struct ActionCgroup {
    dir: PathBuf,
    attached: AtomicBool,
}

impl ActionCgroup {
    /// Creates a child cgroup for `operation_id` when delegated cgroups are active.
    /// Returns `None` if delegation is off or directory creation fails (never fails the action).
    pub fn create(operation_id: &OperationId) -> Option<Self> {
        let root = delegated_root()?;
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
            Ok(()) => Ok(Self {
                dir: first,
                attached: AtomicBool::new(false),
            }),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                let seq = ACTION_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
                let fallback = actions_dir.join(format!("{base}-{seq}"));
                std::fs::create_dir(&fallback).map_err(|source| ActionCgroupError::CreateDir {
                    path: fallback.clone(),
                    source,
                })?;
                Ok(Self {
                    dir: fallback,
                    attached: AtomicBool::new(false),
                })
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

    /// Returns `true` only if [`Self::attach_pid`] succeeded.
    pub fn is_attached(&self) -> bool {
        self.attached.load(Ordering::Acquire)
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
        })?;
        self.attached.store(true, Ordering::Release);
        Ok(())
    }

    /// Reads `memory.peak` and `cpu.stat` from this action's cgroup when the
    /// action PID was actually attached. Returns `None` if attachment never
    /// succeeded (e.g. `ESRCH` or permission denied) so callers keep the procfs
    /// fallback instead of reading zeroes from an empty cgroup.
    pub fn read_usage(&self) -> Option<ActionCgroupUsage> {
        if !self.is_attached() {
            return None;
        }
        let peak_memory_kb = std::fs::read_to_string(self.dir.join("memory.peak"))
            .ok()
            .and_then(|text| parse_memory_peak_kb(&text));
        let cpu_time_ms = std::fs::read_to_string(self.dir.join("cpu.stat"))
            .ok()
            .and_then(|text| parse_cpu_stat_ms(&text));
        Some(ActionCgroupUsage {
            peak_memory_kb,
            cpu_time_ms,
        })
    }
}

impl Drop for ActionCgroup {
    fn drop(&mut self) {
        remove_or_defer(&self.dir);
        drain_pending_removals();
    }
}

/// Outcome of queuing a populated cgroup directory for deferred removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Queued,
    AlreadyQueued,
    EvictedOldest { evicted: PathBuf },
}

#[derive(Debug, Clone)]
struct PendingRemoval {
    path: PathBuf,
    next_retry_at: Instant,
    attempts: u32,
}

const fn retry_backoff(attempts: u32) -> Duration {
    let shift = if attempts > 6 { 6 } else { attempts };
    let secs = INITIAL_RETRY_BACKOFF
        .as_secs()
        .saturating_mul(1u64 << shift);
    let capped = if secs > MAX_RETRY_BACKOFF.as_secs() {
        MAX_RETRY_BACKOFF.as_secs()
    } else {
        secs
    };
    Duration::from_secs(capped)
}

/// Bounded, rotating retry queue for populated leftover action cgroup
/// directories with exponential per-entry backoff and O(1) deduplication.
#[derive(Debug)]
pub struct PendingRemovals {
    queue: VecDeque<PendingRemoval>,
    queued: HashSet<PathBuf>,
    max_pending: usize,
    batch_size: usize,
    overflow_count: u64,
}

impl PendingRemovals {
    pub fn new(max_pending: usize, batch_size: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            queued: HashSet::new(),
            max_pending: max_pending.max(1),
            batch_size: batch_size.max(1),
            overflow_count: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub const fn overflow_count(&self) -> u64 {
        self.overflow_count
    }

    pub fn enqueue(&mut self, path: PathBuf, now: Instant) -> EnqueueOutcome {
        self.enqueue_entry(PendingRemoval {
            path,
            next_retry_at: now + INITIAL_RETRY_BACKOFF,
            attempts: 0,
        })
    }

    fn enqueue_entry(&mut self, entry: PendingRemoval) -> EnqueueOutcome {
        if self.queued.contains(&entry.path) {
            return EnqueueOutcome::AlreadyQueued;
        }
        let outcome = if self.queue.len() >= self.max_pending
            && let Some(oldest) = self.queue.pop_front()
        {
            self.queued.remove(&oldest.path);
            self.overflow_count = self.overflow_count.saturating_add(1);
            warn!(
                evicted = %oldest.path.display(),
                queued = %entry.path.display(),
                max_pending = self.max_pending,
                overflow_count = self.overflow_count,
                "Deferred action cgroup removal queue overflow; evicting oldest entry"
            );
            EnqueueOutcome::EvictedOldest {
                evicted: oldest.path,
            }
        } else {
            EnqueueOutcome::Queued
        };
        self.queued.insert(entry.path.clone());
        self.queue.push_back(entry);
        outcome
    }

    /// Pops up to `batch_size` due entries while rotating non-due entries to
    /// the back of the queue. Bounded to scanning at most `4 * batch_size`
    /// entries so each call does `O(batch_size)` work even when the queue is full.
    fn take_due_batch(&mut self, now: Instant) -> Vec<PendingRemoval> {
        let scan_limit = self
            .queue
            .len()
            .min(self.batch_size.saturating_mul(4).max(self.batch_size));
        let mut due = Vec::with_capacity(self.batch_size.min(scan_limit));
        for _ in 0..scan_limit {
            let Some(entry) = self.queue.pop_front() else {
                break;
            };
            if entry.next_retry_at <= now {
                self.queued.remove(&entry.path);
                due.push(entry);
                if due.len() >= self.batch_size {
                    break;
                }
            } else {
                self.queue.push_back(entry);
            }
        }
        due
    }
}

/// Retries at most one rotating batch of due entries from `pending`, releasing
/// the mutex during `rmdir` I/O and requeuing still-busy entries with backoff.
/// Notifies `wake` if requeuing transitions the queue from empty to non-empty.
fn retry_due_batch_with(
    pending: &Mutex<PendingRemovals>,
    wake: Option<&Condvar>,
    now: Instant,
    mut remove_dir: impl FnMut(&Path) -> Result<(), std::io::Error>,
) -> usize {
    let candidates = {
        let Ok(mut guard) = pending.lock() else {
            return 0;
        };
        guard.take_due_batch(now)
    };
    if candidates.is_empty() {
        return 0;
    }

    let mut removed = 0usize;
    let mut still_busy = Vec::new();
    for mut entry in candidates {
        match remove_dir(&entry.path) {
            Ok(()) => {
                debug!(path = %entry.path.display(), "Removed deferred action cgroup");
                removed += 1;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                removed += 1;
            }
            Err(_) => {
                entry.attempts = entry.attempts.saturating_add(1);
                entry.next_retry_at = now + retry_backoff(entry.attempts);
                still_busy.push(entry);
            }
        }
    }

    if !still_busy.is_empty() {
        let became_non_empty = if let Ok(mut guard) = pending.lock() {
            let was_empty = guard.is_empty();
            for entry in still_busy {
                drop(guard.enqueue_entry(entry));
            }
            was_empty && !guard.is_empty()
        } else {
            false
        };
        if became_non_empty && let Some(wake) = wake {
            wake.notify_one();
        }
    }

    removed
}

struct PendingRemovalScheduler {
    pending: Mutex<PendingRemovals>,
    wake: Condvar,
    idle_started: Once,
    #[cfg(test)]
    idle_waiting: AtomicBool,
}

impl PendingRemovalScheduler {
    fn new(max_pending: usize, batch_size: usize) -> Self {
        Self {
            pending: Mutex::new(PendingRemovals::new(max_pending, batch_size)),
            wake: Condvar::new(),
            idle_started: Once::new(),
            #[cfg(test)]
            idle_waiting: AtomicBool::new(false),
        }
    }

    fn enqueue(&self, path: PathBuf, now: Instant) -> EnqueueOutcome {
        let (was_empty, outcome) = match self.pending.lock() {
            Ok(mut guard) => {
                let was_empty = guard.is_empty();
                let outcome = guard.enqueue(path, now);
                (was_empty, outcome)
            }
            Err(_) => return EnqueueOutcome::AlreadyQueued,
        };
        if was_empty {
            self.wake.notify_one();
        }
        outcome
    }

    fn retry_due_batch_with(
        &self,
        now: Instant,
        remove_dir: impl FnMut(&Path) -> Result<(), std::io::Error>,
    ) -> usize {
        retry_due_batch_with(&self.pending, Some(&self.wake), now, remove_dir)
    }

    fn retry_due_batch(&self, now: Instant) {
        let _removed = self.retry_due_batch_with(now, |path| std::fs::remove_dir(path));
    }

    fn run_idle_cleanup_loop(&self, interval: Duration, stop: Option<&AtomicBool>) {
        loop {
            if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                return;
            }
            let Ok(mut guard) = self.pending.lock() else {
                return;
            };
            while guard.is_empty() {
                if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                    return;
                }
                #[cfg(test)]
                self.idle_waiting.store(true, Ordering::Release);
                let waited = self.wake.wait(guard);
                #[cfg(test)]
                self.idle_waiting.store(false, Ordering::Release);
                match waited {
                    Ok(next) => guard = next,
                    Err(_) => return,
                }
            }
            match self.wake.wait_timeout(guard, interval) {
                Ok((next, _)) => drop(next),
                Err(_) => return,
            }
            self.retry_due_batch(Instant::now());
        }
    }

    fn ensure_idle_cleanup_started(&'static self) {
        self.idle_started.call_once(|| {
            #[expect(
                clippy::disallowed_methods,
                reason = "dedicated blocking condvar thread for >= 60s idle cgroup cleanup"
            )]
            let spawn_result = std::thread::Builder::new()
                .name("cgroup-idle-cleanup".to_string())
                .spawn(move || {
                    self.run_idle_cleanup_loop(IDLE_CLEANUP_INTERVAL, None);
                });
            if let Err(error) = spawn_result {
                warn!(
                    %error,
                    "Could not spawn idle cgroup cleanup thread; deferred removals will retry on worker traffic"
                );
            }
        });
    }
}

static PENDING_REMOVALS: LazyLock<PendingRemovalScheduler> =
    LazyLock::new(|| PendingRemovalScheduler::new(MAX_PENDING_REMOVALS, RETRY_BATCH_SIZE));

/// Attempts `rmdir` on `dir`; if still populated or busy, logs and queues it
/// for later removal with backoff and idle cleanup. Never freezes or kills by
/// cgroup.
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
            drop(PENDING_REMOVALS.enqueue(dir.to_path_buf(), Instant::now()));
            PENDING_REMOVALS.ensure_idle_cleanup_started();
        }
    }
}

/// Retries `rmdir` on a bounded rotating batch of due deferred action cgroup
/// directories.
pub fn drain_pending_removals() {
    PENDING_REMOVALS.retry_due_batch(Instant::now());
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::tempdir;

    use super::*;

    struct MockProbe {
        cgroup2: bool,
        delegated: bool,
        env_marker: Option<&'static str>,
    }

    impl DelegationProbe for MockProbe {
        fn is_cgroup2_mount(&self, _path: &Path) -> Result<bool, std::io::Error> {
            Ok(self.cgroup2)
        }

        fn has_delegate_xattr(&self, _path: &Path) -> Result<bool, std::io::Error> {
            Ok(self.delegated)
        }

        fn delegation_env_marker(&self) -> Option<String> {
            self.env_marker.map(str::to_owned)
        }
    }

    fn write_controllers(service: &Path, controllers: &str) {
        std::fs::write(service.join("cgroup.controllers"), controllers).unwrap();
        // A real cgroup always has cgroup.subtree_control; setup reads it before changing anything.
        let subtree = service.join("cgroup.subtree_control");
        if !subtree.exists() {
            std::fs::write(subtree, "").unwrap();
        }
    }

    #[test]
    fn setup_skips_writable_directory_that_is_not_delegated_or_not_cgroup2() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        std::fs::create_dir(&service).unwrap();
        write_controllers(&service, "memory cpu pids\n");

        // Real probe against a writable ordinary directory: not on a cgroup2 mount.
        let failure = DelegatedCgroupRoot::setup_in_dir(&service, 4242).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::NotCgroupV2Mount { .. }
        ));
        assert!(failure.retained_service_dir.is_none());
        assert!(!service.join("scheduler").exists());
        assert!(!service.join("actions").exists());
        assert_eq!(
            std::fs::read_to_string(service.join("cgroup.subtree_control")).unwrap(),
            ""
        );

        // Writable directory on a cgroup2 mount, with neither delegate xattr nor env marker.
        let not_delegated_probe = MockProbe {
            cgroup2: true,
            delegated: false,
            env_marker: None,
        };
        let failure = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &not_delegated_probe)
            .unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::NotDelegated { .. }
        ));
        assert!(failure.retained_service_dir.is_none());
        assert!(!service.join("scheduler").exists());
        assert!(!service.join("actions").exists());
        assert_eq!(
            std::fs::read_to_string(service.join("cgroup.subtree_control")).unwrap(),
            ""
        );

        // Non-"1" values of NATIVELINK_CGROUP_DELEGATED must not enable setup.
        for bad_value in ["", "0", "true", "yes", " 1", "1 "] {
            let bad_env_probe = MockProbe {
                cgroup2: true,
                delegated: false,
                env_marker: Some(bad_value),
            };
            let failure = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &bad_env_probe)
                .unwrap_err();
            assert!(
                matches!(failure.error, CgroupSetupError::NotDelegated { .. }),
                "expected NotDelegated for env value {bad_value:?}, got {:?}",
                failure.error
            );
            assert!(failure.retained_service_dir.is_none());
            assert!(!service.join("scheduler").exists());
            assert!(!service.join("actions").exists());
        }
    }

    #[test]
    fn setup_succeeds_with_env_marker_alone_without_delegate_xattr() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        std::fs::create_dir(&service).unwrap();
        write_controllers(&service, "memory cpu pids\n");

        let probe = MockProbe {
            cgroup2: true,
            delegated: false,
            env_marker: Some("1"),
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &probe).unwrap();
        assert_eq!(root.service_dir, service);
        assert_eq!(root.scheduler_dir, service.join("scheduler"));
        assert_eq!(root.actions_dir, service.join("actions"));
        assert_eq!(root.proof, DelegationProof::EnvMarker);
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
    }

    #[test]
    fn setup_preflights_controllers_before_moving() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        std::fs::create_dir(&service).unwrap();
        write_controllers(&service, "memory cpu\n");

        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let failure = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::MissingControllers { ref missing, .. } if missing == &["pids"]
        ));
        assert!(failure.retained_service_dir.is_none());
        assert!(!service.join("scheduler").exists());
    }

    #[test]
    fn setup_in_dir_creates_scheduler_leaf_moves_pid_and_enables_controllers() {
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("nativelink-build-server.service");
        std::fs::create_dir(&service).unwrap();
        write_controllers(&service, "cpuset cpu io memory pids\n");

        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &probe).unwrap();
        assert_eq!(root.service_dir, service);
        assert_eq!(root.scheduler_dir, service.join("scheduler"));
        assert_eq!(root.actions_dir, service.join("actions"));
        assert_eq!(root.proof, DelegationProof::Xattr);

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
        write_controllers(&service, "memory cpu pids\n");

        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(&leaf, 9999, &probe).unwrap();
        assert_eq!(root.service_dir, service);
        assert_eq!(root.scheduler_dir, leaf);
        assert_eq!(root.actions_dir, service.join("actions"));
        assert!(!leaf.join("cgroup.procs").exists());
    }

    #[test]
    fn post_move_failure_unwinds_when_possible_and_retains_service_dir_when_stuck() {
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };

        // Case 1: service subtree_control fails (blocked by directory), but
        // moving back to service/cgroup.procs succeeds -> unwound cleanly.
        let tmp = tempdir().unwrap();
        let service = tmp.path().join("service-unwound");
        std::fs::create_dir(&service).unwrap();
        write_controllers(&service, "memory cpu pids\n");
        // Readable but not writable, so the snapshot succeeds and the controller write fails.
        std::fs::set_permissions(
            service.join("cgroup.subtree_control"),
            std::os::unix::fs::PermissionsExt::from_mode(0o400),
        )
        .unwrap();

        let failure = DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::EnableServiceSubtreeControl { .. }
        ));
        assert!(failure.retained_service_dir.is_none());
        assert_eq!(
            std::fs::read_to_string(service.join("cgroup.procs")).unwrap(),
            "4242\n"
        );

        // Case 2: actions/cgroup.subtree_control fails AND service/cgroup.procs
        // cannot be written (blocked by directory) -> process stays in scheduler,
        // so retained_service_dir preserves the service path for capacity.rs.
        let service_stuck = tmp.path().join("service-stuck");
        std::fs::create_dir(&service_stuck).unwrap();
        write_controllers(&service_stuck, "memory cpu pids\n");
        std::fs::create_dir(service_stuck.join("cgroup.procs")).unwrap();
        std::fs::create_dir_all(service_stuck.join("actions/cgroup.subtree_control")).unwrap();

        let failure =
            DelegatedCgroupRoot::setup_in_dir_with(&service_stuck, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::EnableActionsSubtreeControl { .. }
        ));
        assert_eq!(failure.retained_service_dir, Some(service_stuck));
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
            assert!(!cgroup.is_attached());
            assert_eq!(cgroup.read_usage(), None);

            cgroup.attach_pid(12345).unwrap();
            assert!(cgroup.is_attached());
            assert_eq!(
                std::fs::read_to_string(path.join("cgroup.procs")).unwrap(),
                "12345\n"
            );
            std::fs::write(path.join("memory.peak"), "2097152\n").unwrap();
            std::fs::write(path.join("cpu.stat"), "usage_usec 45000\n").unwrap();

            let usage = cgroup.read_usage().unwrap();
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
    fn failed_attach_keeps_procfs_fallback_and_zero_metrics_are_not_sampled() {
        let tmp = tempdir().unwrap();
        let actions = tmp.path().join("actions");
        std::fs::create_dir(&actions).unwrap();

        let cgroup = ActionCgroup::create_in_actions_dir(&actions, "op-unattached").unwrap();
        let path = cgroup.path().to_path_buf();
        // Block cgroup.procs with a directory so attach_pid fails (simulating denied/ESRCH attach).
        std::fs::create_dir(path.join("cgroup.procs")).unwrap();
        // Empty cgroup still exposes zero accounting files on Linux.
        std::fs::write(path.join("memory.peak"), "0\n").unwrap();
        std::fs::write(path.join("cpu.stat"), "usage_usec 0\n").unwrap();

        assert!(cgroup.attach_pid(99999).is_err());
        assert!(!cgroup.is_attached());
        assert_eq!(cgroup.read_usage(), None);

        // With procfs fallback empty, sampled must stay false.
        let empty_merged = merge_action_usage(0, 0, 0, cgroup.read_usage());
        assert_eq!(
            empty_merged,
            MergedActionUsage {
                peak_memory_kb: 0,
                cpu_time_ms: 0,
                sampled: false,
            }
        );

        // With procfs fallback present, procfs values are kept and sampled is true.
        let fallback_merged = merge_action_usage(512, 17, 0, cgroup.read_usage());
        assert_eq!(
            fallback_merged,
            MergedActionUsage {
                peak_memory_kb: 512,
                cpu_time_ms: 17,
                sampled: true,
            }
        );

        // Even when attached, all-zero final cgroup and procfs metrics must not mark sampled.
        let zero_attached = merge_action_usage(
            0,
            0,
            0,
            Some(ActionCgroupUsage {
                peak_memory_kb: Some(0),
                cpu_time_ms: Some(0),
            }),
        );
        assert!(!zero_attached.sampled);

        // Nonzero cgroup metric overrides procfs per-field and marks sampled.
        let mixed = merge_action_usage(
            256,
            33,
            0,
            Some(ActionCgroupUsage {
                peak_memory_kb: Some(4096),
                cpu_time_ms: Some(0),
            }),
        );
        assert_eq!(
            mixed,
            MergedActionUsage {
                peak_memory_kb: 4096,
                cpu_time_ms: 33,
                sampled: true,
            }
        );

        // Clean up mock entries so Drop removes the directory cleanly.
        std::fs::remove_dir(path.join("cgroup.procs")).unwrap();
        std::fs::remove_file(path.join("memory.peak")).unwrap();
        std::fs::remove_file(path.join("cpu.stat")).unwrap();
    }

    #[test]
    fn pending_removals_retries_rotating_batch_with_backoff() {
        let queue = Mutex::new(PendingRemovals::new(16, 2));
        let t0 = Instant::now();
        {
            let mut guard = queue.lock().unwrap();
            for i in 0..5 {
                assert_eq!(
                    guard.enqueue(PathBuf::from(format!("/cg/op-{i}")), t0),
                    EnqueueOutcome::Queued
                );
            }
        }

        // Immediately at t0, nothing is due yet (initial backoff prevents immediate retry on drop).
        let mut attempted = Vec::new();
        let removed = retry_due_batch_with(&queue, None, t0, |p| {
            attempted.push(p.to_path_buf());
            Ok(())
        });
        assert_eq!(removed, 0);
        assert!(attempted.is_empty());

        // At t0 + 1s, only a batch of 2 is retried (not all 5).
        let t1 = t0 + INITIAL_RETRY_BACKOFF;
        let removed = retry_due_batch_with(&queue, None, t1, |p| {
            attempted.push(p.to_path_buf());
            Err(std::io::Error::from_raw_os_error(libc::EBUSY))
        });
        assert_eq!(removed, 0);
        assert_eq!(
            attempted,
            vec![PathBuf::from("/cg/op-0"), PathBuf::from("/cg/op-1")]
        );

        // Immediately at t1 again, op-0 and op-1 are backed off (2s), so the
        // rotating batch retries op-2 and op-3 next.
        attempted.clear();
        let removed = retry_due_batch_with(&queue, None, t1, |p| {
            attempted.push(p.to_path_buf());
            Ok(())
        });
        assert_eq!(removed, 2);
        assert_eq!(
            attempted,
            vec![PathBuf::from("/cg/op-2"), PathBuf::from("/cg/op-3")]
        );
        assert_eq!(queue.lock().unwrap().len(), 3);
    }

    #[test]
    fn pending_removals_handles_overflow_explicitly() {
        let mut pending = PendingRemovals::new(2, 2);
        let t0 = Instant::now();
        assert_eq!(
            pending.enqueue(PathBuf::from("/cg/a"), t0),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            pending.enqueue(PathBuf::from("/cg/b"), t0),
            EnqueueOutcome::Queued
        );
        // Duplicate is ignored without overflow.
        assert_eq!(
            pending.enqueue(PathBuf::from("/cg/a"), t0),
            EnqueueOutcome::AlreadyQueued
        );
        assert_eq!(pending.overflow_count(), 0);

        // Third distinct entry explicitly evicts the oldest and increments overflow_count.
        assert_eq!(
            pending.enqueue(PathBuf::from("/cg/c"), t0),
            EnqueueOutcome::EvictedOldest {
                evicted: PathBuf::from("/cg/a"),
            }
        );
        assert_eq!(pending.overflow_count(), 1);
        assert_eq!(pending.len(), 2);
    }

    #[test]
    fn idle_cleanup_removes_last_leftover_without_further_traffic() {
        assert!(IDLE_CLEANUP_INTERVAL >= Duration::from_secs(60));

        let tmp = tempdir().unwrap();
        let leftover = tmp.path().join("last-leftover");
        std::fs::create_dir(&leftover).unwrap();
        let marker = leftover.join("still-populated");
        std::fs::write(&marker, "1").unwrap();

        let scheduler = Arc::new(PendingRemovalScheduler::new(16, 4));
        // Enqueue with a timestamp already in the past so the next sweep retries it.
        let past = Instant::now()
            .checked_sub(INITIAL_RETRY_BACKOFF + Duration::from_secs(1))
            .unwrap_or_else(Instant::now);
        assert_eq!(
            scheduler.enqueue(leftover.clone(), past),
            EnqueueOutcome::Queued
        );

        // Simulate the leaked grandchild exiting while no further worker traffic arrives.
        std::fs::remove_file(&marker).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let worker_scheduler = Arc::clone(&scheduler);
        let worker_stop = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            worker_scheduler.run_idle_cleanup_loop(Duration::from_millis(5), Some(&worker_stop));
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while leftover.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        {
            let _guard = scheduler.pending.lock().unwrap();
            stop.store(true, Ordering::Release);
        }
        scheduler.wake.notify_all();
        handle.join().unwrap();

        assert!(!leftover.exists());
        assert!(scheduler.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn post_move_failure_preserves_pre_enabled_controllers_on_rollback() {
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let tmp = tempdir().unwrap();

        // Case 1: Start in an existing `scheduler` leaf with `memory` already
        // enabled in `cgroup.subtree_control`; fail creating `actions` (blocked
        // by a regular file). Rollback must undo only `cpu` and `pids`, never
        // disabling `memory`.
        let service_partial = tmp.path().join("service-pre-enabled-partial");
        let leaf_partial = service_partial.join("scheduler");
        std::fs::create_dir_all(&leaf_partial).unwrap();
        write_controllers(&service_partial, "memory cpu pids\n");
        std::fs::write(service_partial.join("cgroup.subtree_control"), "memory\n").unwrap();
        std::fs::write(service_partial.join("actions"), "not-a-dir").unwrap();

        let failure =
            DelegatedCgroupRoot::setup_in_dir_with(&leaf_partial, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::CreateActionsDir { .. }
        ));
        assert_eq!(failure.retained_service_dir, Some(service_partial.clone()));
        assert_eq!(
            std::fs::read_to_string(service_partial.join("cgroup.subtree_control")).unwrap(),
            "-cpu -pids\n"
        );

        // Case 2: Start in an existing `scheduler` leaf with all three
        // controllers already enabled; fail creating `actions`. Rollback must
        // not touch `cgroup.subtree_control` at all.
        let service_all = tmp.path().join("service-pre-enabled-all");
        let leaf_all = service_all.join("scheduler");
        std::fs::create_dir_all(&leaf_all).unwrap();
        write_controllers(&service_all, "memory cpu pids\n");
        std::fs::write(
            service_all.join("cgroup.subtree_control"),
            "memory cpu pids\n",
        )
        .unwrap();
        std::fs::write(service_all.join("actions"), "not-a-dir").unwrap();

        let failure = DelegatedCgroupRoot::setup_in_dir_with(&leaf_all, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::CreateActionsDir { .. }
        ));
        assert_eq!(failure.retained_service_dir, Some(service_all.clone()));
        assert_eq!(
            std::fs::read_to_string(service_all.join("cgroup.subtree_control")).unwrap(),
            "memory cpu pids\n"
        );
    }

    #[test]
    fn unreadable_subtree_snapshot_skips_setup_without_writing_controllers() {
        use std::os::unix::fs::PermissionsExt;

        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let tmp = tempdir().unwrap();

        // Start in an existing `scheduler` leaf with `memory` already enabled, and make
        // `cgroup.subtree_control` writable but unreadable: the snapshot read fails while a
        // controller write would still succeed. Setup must stop before writing anything.
        let service = tmp.path().join("service-unreadable-snapshot");
        let leaf = service.join("scheduler");
        std::fs::create_dir_all(&leaf).unwrap();
        write_controllers(&service, "memory cpu pids\n");
        let subtree = service.join("cgroup.subtree_control");
        std::fs::write(&subtree, "memory\n").unwrap();
        std::fs::set_permissions(&subtree, std::fs::Permissions::from_mode(0o200)).unwrap();

        let failure = DelegatedCgroupRoot::setup_in_dir_with(&leaf, 4242, &probe).unwrap_err();
        assert!(matches!(
            failure.error,
            CgroupSetupError::ReadServiceSubtreeControl { .. }
        ));
        assert_eq!(failure.retained_service_dir, Some(service.clone()));
        assert!(!service.join("actions").exists());

        std::fs::set_permissions(&subtree, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(std::fs::read_to_string(&subtree).unwrap(), "memory\n");
    }

    #[test]
    fn foreground_ebusy_requeue_wakes_sleeping_idle_worker() {
        let tmp = tempdir().unwrap();
        let leftover = tmp.path().join("requeue-leftover");
        std::fs::create_dir(&leftover).unwrap();

        let scheduler = Arc::new(PendingRemovalScheduler::new(16, 4));
        let past = Instant::now()
            .checked_sub(Duration::from_secs(10))
            .unwrap_or_else(Instant::now);
        assert_eq!(
            scheduler.enqueue(leftover.clone(), past),
            EnqueueOutcome::Queued
        );

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        // Foreground drain pops the only due entry and pauses inside `remove_dir`
        // (outside the mutex) while the idle worker sees an empty queue and sleeps.
        let fg_scheduler = Arc::clone(&scheduler);
        let fg_now = past + INITIAL_RETRY_BACKOFF;
        let fg_handle = std::thread::spawn(move || {
            fg_scheduler.retry_due_batch_with(fg_now, |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Err(std::io::Error::from_raw_os_error(libc::EBUSY))
            })
        });

        entered_rx.recv().unwrap();
        assert!(scheduler.pending.lock().unwrap().is_empty());

        let stop = Arc::new(AtomicBool::new(false));
        let worker_scheduler = Arc::clone(&scheduler);
        let worker_stop = Arc::clone(&stop);
        let worker_handle = std::thread::spawn(move || {
            worker_scheduler.run_idle_cleanup_loop(Duration::from_millis(5), Some(&worker_stop));
        });

        // Wait until the idle worker has entered untimed `wait()` and released the mutex.
        let sleep_deadline = Instant::now() + Duration::from_secs(5);
        while !scheduler.idle_waiting.load(Ordering::Acquire) && Instant::now() < sleep_deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(scheduler.idle_waiting.load(Ordering::Acquire));
        // Acquiring and releasing `pending` after `idle_waiting == true` guarantees
        // the worker is now blocked inside `wake.wait(guard)`.
        drop(scheduler.pending.lock().unwrap());

        // Release foreground to return EBUSY and requeue; no further traffic arrives.
        release_tx.send(()).unwrap();
        assert_eq!(fg_handle.join().unwrap(), 0);

        let remove_deadline = Instant::now() + Duration::from_secs(5);
        while leftover.exists() && Instant::now() < remove_deadline {
            std::thread::sleep(Duration::from_millis(10));
        }

        {
            let _guard = scheduler.pending.lock().unwrap();
            stop.store(true, Ordering::Release);
        }
        scheduler.wake.notify_all();
        worker_handle.join().unwrap();

        assert!(!leftover.exists());
        assert!(scheduler.pending.lock().unwrap().is_empty());
    }
}
