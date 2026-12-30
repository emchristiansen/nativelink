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
//! `+memory +cpu +pids` on `<service>` and `<service>/actions`, and places actions
//! at or above `LANDING_PRIORITY_THRESHOLD` in `<service>/actions/landing`.
//! All other actions run in `<service>/actions/shared`.
//! If the landing leaf cannot be created or weighted, delegation stays on
//! and all actions run in `<service>/actions/shared`.
//!
//! Eric, 2026-12-07: "We really should prioritize landing PRs over anything
//! else that's a part of the build system."
//! Only `landing/cpu.weight` is set to 10000. The shared leaf keeps the kernel
//! default of 100. These weights divide CPU time under contention and let
//! either leaf use idle CPU. We set no limits or memory protections and use
//! `cgroup.kill` to drain leftovers at startup and after actions end.
//!
//! If the process is not in a delegated cgroup v2 hierarchy (non-Linux,
//! cgroup v1, non-cgroup2 mount, missing `Delegate=yes`, unavailable
//! controllers, or insufficient permissions), setup logs one line and leaves
//! the server and all actions running in the service cgroup exactly as before.

use core::fmt;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tracing::{info, warn};

use crate::constants::{
    LANDING_PRIORITY_THRESHOLD, LEFTOVER_EXIT_POLL, LEFTOVER_EXIT_WAIT,
    MAX_IDLE_ACTION_GROUPS_PER_LEAF, REUSE_QUARANTINE,
};

#[cfg(target_os = "linux")]
pub mod launcher;

#[cfg(target_os = "linux")]
pub(crate) const VFORK_SLOTS: usize = 16;

// A vfork suspends its calling thread until exec or exit. Keep capacity
// for checkout and ordinary clone3 even if every vfork stalls indefinitely.
#[cfg(target_os = "linux")]
pub(crate) const PLACEMENT_THREADS: usize = VFORK_SLOTS + 2;

/// Checkout and clone share kernel locks with thread creation. Tokio grows
/// its blocking pool under the submission lock, so a burst of these jobs
/// can stall workers submitting unrelated filesystem operations.
#[cfg(target_os = "linux")]
pub(crate) async fn placement<T: Send + 'static>(
    job: impl FnOnce() -> T + Send + 'static,
) -> std::io::Result<T> {
    use std::io;
    use std::sync::{Arc, mpsc};
    use tokio::sync::{OnceCell, oneshot};

    type Job = Box<dyn FnOnce() + Send>;
    static QUEUE: OnceCell<mpsc::Sender<Job>> = OnceCell::const_new();

    // Bound queued work even if the submitting future is cancelled.
    static SLOTS: tokio::sync::Semaphore =
        tokio::sync::Semaphore::const_new(crate::constants::MAX_BLOCKING_SPAWNS);
    let slot = SLOTS.acquire().await.expect("placement stays open");
    let queue = QUEUE
        .get_or_try_init(|| async {
            nativelink_util::spawn_blocking!("start_placement_pool", || {
                let (tx, rx) = mpsc::channel::<Job>();
                let rx = Arc::new(Mutex::new(rx));
                for _ in 0..PLACEMENT_THREADS {
                    let rx = rx.clone();
                    std::thread::Builder::new()
                        .name("action-placement".into())
                        .spawn(move || {
                            loop {
                                let next = rx.lock().recv();
                                let Ok(job) = next else { break };
                                // A panicking job closes its reply channel.
                                drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
                            }
                        })?;
                }
                Ok::<_, io::Error>(tx)
            })
            .await?
        })
        .await?;

    // Register the child's descriptors on the submitting runtime and
    // discard cancelled jobs before they create a process.
    let runtime = tokio::runtime::Handle::current();
    let (tx, rx) = oneshot::channel();
    queue
        .send(Box::new(move || {
            let _slot = slot;
            if !tx.is_closed() {
                let _entered = runtime.enter();
                drop(tx.send(job()));
            }
        }))
        .map_err(|_| io::Error::other("placement pool stopped"))?;
    rx.await
        .map_err(|_| io::Error::other("placement job failed"))
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn launcher_placement_does_not_need_an_idle_blocking_thread() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        placement(|| ()).await.unwrap();
        let (ready, started) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let occupied = nativelink_util::spawn_blocking!("occupy_pool", move || {
            ready.send(()).unwrap();
            let _ = gate.recv_timeout(Duration::from_secs(30));
        });
        started.await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), placement(|| 42)).await;
        drop(release);
        occupied.await.unwrap();
        assert_eq!(result.unwrap().unwrap(), 42);
    });
}

/// Default cgroup v2 mount root on Linux.
#[cfg(target_os = "linux")]
const CGROUP_MOUNT_ROOT: &str = "/sys/fs/cgroup";

/// Linux `CGROUP2_SUPER_MAGIC` filesystem magic returned by `statfs(2)`.
#[cfg(target_os = "linux")]
const CGROUP2_SUPER_MAGIC: u64 = 0x6367_7270;

/// Leaf cgroup name holding the `NativeLink` server (scheduler + in-process worker).
pub const SCHEDULER_LEAF_NAME: &str = "scheduler";

/// Parent of the shared and landing action leaves.
pub const ACTIONS_DIR_NAME: &str = "actions";

/// Controllers required in `<service>/cgroup.controllers` and enabled in
/// `cgroup.subtree_control`.
const REQUIRED_CONTROLLERS: [&str; 3] = ["memory", "cpu", "pids"];

/// Controllers delegated to both action leaves.
const SUBTREE_CONTROLLERS: &str = "+memory +cpu +pids\n";

/// Keep the existing actions parent and its delegated controllers intact on upgrade.
const ACTIONS_LEAF_NAME: &str = "shared";
const LANDING_LEAF_NAME: &str = "landing";

/// Linux's maximum weight gives landing about 99% of contended action CPU
/// against shared's default 100, regardless of how many ordinary actions run.
/// Shared can still use any CPU time that landing cannot use.
const LANDING_CPU_WEIGHT: u32 = 10_000;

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
    SetLandingCpuWeight {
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
            Self::SetLandingCpuWeight { path, source } => {
                write!(
                    f,
                    "failed to set landing CPU weight in {}: {source}",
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
            | Self::EnableActionsSubtreeControl { source: err, .. }
            | Self::SetLandingCpuWeight { source: err, .. } => Some(err),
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
    pub actions_leaf: PathBuf,
    /// Present only after the landing CPU weight has been set.
    landing_leaf: Option<PathBuf>,
    /// Whether each action of the shared leaf gets its own cgroup.
    shared_placement: ActionPlacement,
    /// Whether each action of the landing leaf gets its own cgroup.
    landing_placement: ActionPlacement,
    pub proof: DelegationProof,
}

impl DelegatedCgroupRoot {
    fn leaf_for_priority(&self, priority: i32) -> &Path {
        if priority >= LANDING_PRIORITY_THRESHOLD
            && let Some(landing) = &self.landing_leaf
        {
            return landing;
        }
        &self.actions_leaf
    }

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
    /// `<service>/scheduler/cgroup.procs`. If a required step after the move fails,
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
        let actions_leaf = actions_dir.join(ACTIONS_LEAF_NAME);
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
            create_dir_if_missing(&actions_leaf).map_err(|source| {
                CgroupSetupError::CreateActionsDir {
                    path: actions_leaf.clone(),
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

        // Shared placement is ready. The optional landing leaf must never
        // unwind the scheduler move or disable the delegated controllers.
        let landing_leaf = match setup_landing_leaf(&actions_dir) {
            Ok(landing) => {
                info!(
                    delegation_proof = proof.as_str(),
                    service_cgroup = %service_dir.display(),
                    scheduler_cgroup = %scheduler_dir.display(),
                    actions_cgroup = %actions_leaf.display(),
                    landing_cgroup = %landing.display(),
                    "Delegated cgroup v2 enabled with separate scheduler, shared and landing leaves"
                );
                Some(landing)
            }
            Err(error) => {
                info!(
                    %error,
                    delegation_proof = proof.as_str(),
                    service_cgroup = %service_dir.display(),
                    scheduler_cgroup = %scheduler_dir.display(),
                    actions_cgroup = %actions_leaf.display(),
                    "Delegated cgroup v2 enabled with all actions in actions/shared"
                );
                None
            }
        };

        Ok(Self {
            service_dir,
            scheduler_dir,
            actions_dir,
            shared_placement: enable_per_action(&actions_leaf),
            landing_placement: landing_leaf
                .as_deref()
                .map_or(ActionPlacement::Leaf, enable_per_action),
            actions_leaf,
            landing_leaf,
            proof,
        })
    }
}

fn setup_landing_leaf(actions_dir: &Path) -> Result<PathBuf, CgroupSetupError> {
    let landing = actions_dir.join(LANDING_LEAF_NAME);
    let created =
        create_dir_if_missing(&landing).map_err(|source| CgroupSetupError::CreateActionsDir {
            path: landing.clone(),
            source,
        })?;
    let path = landing.join("cpu.weight");
    if let Err(source) = std::fs::write(&path, format!("{LANDING_CPU_WEIGHT}\n")) {
        if created {
            drop(std::fs::remove_dir(&landing));
        }
        return Err(CgroupSetupError::SetLandingCpuWeight { path, source });
    }
    Ok(landing)
}

/// Where an action ranks when the kernel chooses a process to end at a memory limit.
/// The rank follows the action's priority alone, whichever leaf it runs in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OomRank {
    /// A landing action lowers its adjustment to `LANDING_OOM_SCORE_ADJ`, so it ranks below every ordinary one
    /// except where one of its processes is larger than an ordinary process by more than nine tenths of the limit.
    Landing,
    /// Every other action raises its adjustment to `ORDINARY_OOM_SCORE_ADJ`; the kernel chooses by single process,
    /// so the action holding the largest ordinary process goes first, not necessarily the largest action.
    Ordinary,
}

impl OomRank {
    pub const fn of_priority(priority: i32) -> Self {
        if priority >= LANDING_PRIORITY_THRESHOLD {
            Self::Landing
        } else {
            Self::Ordinary
        }
    }
}

/// Whether the actions of one leaf share it or each get a cgroup of their own beneath it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionPlacement {
    /// Setup could not let the leaf delegate memory; each action retries that, and fails while it cannot.
    Leaf,
    /// Each action runs in its own `<leaf>/<name>` with `memory.oom.group` set,
    /// so an out-of-memory kill ends the whole action (J 23, n3355).
    PerAction,
}

/// Lets each action of `leaf` have its own memory cgroup.
/// At startup the leaf holds only what an earlier server left: its empty groups are removed, and processes still in the
/// leaf itself, whose actions that server's end already lost, are ended so the leaf can delegate the memory controller.
fn enable_per_action(leaf: &Path) -> ActionPlacement {
    if let Ok(children) = std::fs::read_dir(leaf) {
        for child in children.flatten() {
            if child.file_type().is_ok_and(|kind| kind.is_dir()) {
                if std::fs::remove_dir(child.path()).is_ok() {
                    record_churn(leaf, |counts| counts.removed += 1);
                }
            }
        }
    }
    let path = leaf.join("cgroup.subtree_control");
    let mut result = std::fs::write(&path, "+memory\n");
    if result
        .as_ref()
        .is_err_and(|e| e.raw_os_error() == Some(libc::EBUSY))
    {
        drop(std::fs::write(leaf.join("cgroup.kill"), "1\n"));
        let started = Instant::now();
        while started.elapsed() < LEFTOVER_EXIT_WAIT && populated(leaf) != Some(false) {
            std::thread::sleep(LEFTOVER_EXIT_POLL);
        }
        result = std::fs::write(&path, "+memory\n");
    }
    match result {
        Ok(()) => ActionPlacement::PerAction,
        Err(error) => {
            warn!(%error, path = %path.display(), "This leaf cannot delegate memory yet; its actions fail until it can");
            ActionPlacement::Leaf
        }
    }
}

/// Names per-action cgroups uniquely within one server process.
static NEXT_ACTION_GROUP: AtomicU64 = AtomicU64::new(0);

struct IdleGroup {
    dir: PathBuf,
    returned_at: Instant,
    oom: (u64, u64),
}

// The server has two leaves. Keep filesystem operations outside the locks.
static IDLE_GROUPS: Mutex<BTreeMap<PathBuf, VecDeque<IdleGroup>>> = Mutex::new(BTreeMap::new());
type RemovalQueue = BTreeSet<(Instant, u32, PathBuf)>;
static PENDING: Mutex<BTreeMap<PathBuf, RemovalQueue>> = Mutex::new(BTreeMap::new());

#[derive(Default)]
struct Churn {
    made: u64,
    reused: u64,
    removed: u64,
}

static CHURN: Mutex<BTreeMap<PathBuf, Churn>> = Mutex::new(BTreeMap::new());

fn record_churn(leaf: &Path, update: impl FnOnce(&mut Churn)) {
    let mut churn = CHURN.lock();
    if let Some(counts) = churn.get_mut(leaf) {
        update(counts);
    } else {
        update(churn.entry(leaf.to_owned()).or_default());
    }
}

fn take_churn(leaf: &Path) -> Churn {
    CHURN.lock().remove(leaf).unwrap_or_default()
}

/// Report each delegated leaf even during quiet minutes.
pub async fn log_group_churn() {
    let Some(root) = SETUP_STATE.get().and_then(|state| state.delegated.as_ref()) else {
        return;
    };
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        for leaf in std::iter::once(&root.actions_leaf).chain(&root.landing_leaf) {
            let counts = take_churn(leaf);
            info!(
                leaf = %leaf.display(),
                made = counts.made,
                reused = counts.reused,
                removed = counts.removed,
                "Action cgroup churn since last report"
            );
        }
    }
}

fn oom_counts(dir: &Path) -> Option<(u64, u64)> {
    let events = std::fs::read_to_string(dir.join("memory.events")).ok()?;
    let count = |prefix: &str| {
        events
            .lines()
            .find_map(|line| line.strip_prefix(prefix))?
            .parse()
            .ok()
    };
    Some((count("oom_kill ")?, count("oom_group_kill ")?))
}

fn populated(dir: &Path) -> Option<bool> {
    std::fs::read_to_string(dir.join("cgroup.events"))
        .ok()?
        .lines()
        .find_map(|line| match line {
            "populated 0" => Some(false),
            "populated 1" => Some(true),
            _ => None,
        })
}

/// Exclusive use of an OOM group. Its memory counters span all uses;
/// the worker samples the action's processes for its individual peak.
#[derive(Debug)]
pub struct ActionGroup {
    dir: PathBuf,
    rank: OomRank,
    initial_oom: Option<(u64, u64)>,
    reusable: bool,
}

impl ActionGroup {
    pub fn make(dir: PathBuf, rank: OomRank) -> std::io::Result<Self> {
        std::fs::create_dir(&dir)?;
        if let Some(leaf) = dir.parent() {
            record_churn(leaf, |counts| counts.made += 1);
        }
        let initial_oom = oom_counts(&dir);
        let group = Self::checkout(dir, rank, initial_oom);
        std::fs::write(group.dir.join("memory.oom.group"), "1\n")?;
        Ok(group)
    }

    fn checkout(dir: PathBuf, rank: OomRank, initial_oom: Option<(u64, u64)>) -> Self {
        Self {
            initial_oom,
            dir,
            rank,
            reusable: false,
        }
    }

    /// Until the launcher confirms exec, cancellation can leave a
    /// partially initialized launcher. Retire that path.
    pub(crate) fn launched(&mut self) {
        self.reusable = true;
    }

    /// The directory in which clone3 creates the launcher.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub const fn rank(&self) -> OomRank {
        self.rank
    }
}

impl Drop for ActionGroup {
    fn drop(&mut self) {
        let dir = core::mem::take(&mut self.dir);
        // The victim can exit before the kernel counts and scans the OOM
        // group. Check oom_kill too, after observing the empty group.
        if self.reusable
            && populated(&dir) == Some(false)
            && let Some(oom) = oom_counts(&dir)
            && Some(oom) == self.initial_oom
        {
            recycle(dir, oom);
        } else {
            retire(dir);
        }
    }
}

fn retire(dir: PathBuf) {
    drop(std::fs::write(dir.join("cgroup.kill"), "1\n"));
    schedule_removal(dir, 0, Instant::now());
}

fn schedule_removal(dir: PathBuf, attempt: u32, now: Instant) {
    let due = now + Duration::from_millis(100 << attempt);
    if let Some(leaf) = dir.parent() {
        PENDING
            .lock()
            .entry(leaf.to_owned())
            .or_default()
            .insert((due, attempt, dir));
    }
}

fn recycle(dir: PathBuf, oom: (u64, u64)) {
    if let Some(leaf) = dir.parent() {
        let mut idle = IDLE_GROUPS.lock();
        let groups = idle.entry(leaf.to_owned()).or_default();
        if groups.len() < MAX_IDLE_ACTION_GROUPS_PER_LEAF {
            // Timestamp under the lock so concurrent returns stay in FIFO order.
            groups.push_back(IdleGroup {
                dir,
                returned_at: Instant::now(),
                oom,
            });
            return;
        }
    }
    remove_or_retry(dir, 0, Instant::now());
}

// Leave persistent failures for the startup sweep.
fn remove_or_retry(dir: PathBuf, attempt: u32, now: Instant) {
    const MAX_ATTEMPTS: u32 = 8;
    match std::fs::remove_dir(&dir) {
        Ok(()) => {
            if let Some(leaf) = dir.parent() {
                record_churn(leaf, |counts| counts.removed += 1);
            }
        }
        Err(e) if e.kind() != ErrorKind::NotFound && attempt + 1 < MAX_ATTEMPTS => {
            schedule_removal(dir, attempt + 1, now);
        }
        Err(_) => {}
    }
}

fn retry_unremoved_groups(leaf: &Path, now: Instant) {
    let next = {
        let mut pending = PENDING.lock();
        let Some(queue) = pending.get_mut(leaf) else {
            return;
        };
        if queue.first().is_none_or(|(due, _, _)| *due > now) {
            return;
        }
        queue.pop_first()
    };
    if let Some((_, attempt, dir)) = next {
        remove_or_retry(dir, attempt, now);
    }
}

fn take_idle(leaf: &Path, now: Instant) -> Option<IdleGroup> {
    IDLE_GROUPS
        .lock()
        .get_mut(leaf)?
        .pop_front_if(|group| now.duration_since(group.returned_at) >= REUSE_QUARANTINE)
}

impl DelegatedCgroupRoot {
    /// A failure to make the action's own group fails the action, which the scheduler retries: in a leaf that delegates
    /// memory the action could not join the leaf itself, and an action outside its own group would escape the actions
    /// group's limit or its whole-action kill (J 23, n3355).
    fn group_for_priority(&self, priority: i32) -> std::io::Result<ActionGroup> {
        self.group_for_priority_at(priority, Instant::now())
    }

    fn group_for_priority_at(&self, priority: i32, now: Instant) -> std::io::Result<ActionGroup> {
        let leaf = self.leaf_for_priority(priority);
        let placement = if self.landing_leaf.as_deref() == Some(leaf) {
            self.landing_placement
        } else {
            self.shared_placement
        };
        if placement == ActionPlacement::Leaf {
            // Setup could not delegate memory here yet; every action tries again, and fails until the leaf can.
            std::fs::write(leaf.join("cgroup.subtree_control"), "+memory\n")?;
        }
        retry_unremoved_groups(leaf, now);
        let rank = OomRank::of_priority(priority);
        while let Some(idle) = take_idle(leaf, now) {
            // Only the worker assigns these groups. Recheck emptiness before
            // sampling both counters for the next action.
            if populated(&idle.dir) == Some(false) && oom_counts(&idle.dir) == Some(idle.oom) {
                record_churn(leaf, |counts| counts.reused += 1);
                return Ok(ActionGroup::checkout(idle.dir, rank, Some(idle.oom)));
            }
            retire(idle.dir);
        }
        let name = format!(
            "{}-{}",
            std::process::id(),
            NEXT_ACTION_GROUP.fetch_add(1, Ordering::Relaxed)
        );
        ActionGroup::make(leaf.join(name), rank)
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

/// Attempts to initialize delegated cgroup v2 separation once at server startup.
///
/// Logs a single line describing either the active layout or why delegation was
/// skipped. Never fails startup or any subsequent action.
pub fn setup_delegated_cgroups() {
    let _ = SETUP_STATE.get_or_init(|| match try_setup_delegated_cgroups() {
        Ok(root) => {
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

/// The cgroup the launcher puts an action in, from the layout created at startup; None without delegation.
pub fn action_group(priority: i32) -> Option<std::io::Result<ActionGroup>> {
    SETUP_STATE
        .get()?
        .delegated
        .as_ref()
        .map(|root| root.group_for_priority(priority))
}

#[cfg(test)]
mod tests {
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
            let failure =
                DelegatedCgroupRoot::setup_in_dir_with(&service, 4242, &bad_env_probe).unwrap_err();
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
        assert_eq!(root.actions_leaf, service.join("actions/shared"));
        assert!(root.actions_leaf.is_dir());
        assert_eq!(
            std::fs::read_to_string(root.actions_leaf.join("cgroup.subtree_control")).unwrap(),
            "+memory\n"
        );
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
        assert_eq!(root.actions_leaf, service.join("actions/shared"));
        assert!(root.actions_leaf.is_dir());
        assert_eq!(
            std::fs::read_to_string(root.actions_leaf.join("cgroup.subtree_control")).unwrap(),
            "+memory\n"
        );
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
        let landing = root.landing_leaf.as_ref().unwrap();
        assert_eq!(landing, &service.join("actions/landing"));
        for priority in [0, 50, 99] {
            assert_eq!(
                root.leaf_for_priority(priority),
                service.join("actions/shared")
            );
        }
        for priority in [100, 101] {
            assert_eq!(
                root.leaf_for_priority(priority),
                service.join("actions/landing")
            );
        }
        assert_eq!(
            std::fs::read_to_string(landing.join("cpu.weight")).unwrap(),
            "10000\n"
        );

        // The mock hierarchy contains only the files we write. Reject any
        // limits, memory protections or changes to weights outside landing.
        for (dir, expected) in [
            (
                &root.service_dir,
                &["cgroup.controllers", "cgroup.subtree_control"][..],
            ),
            (&root.scheduler_dir, &["cgroup.procs"][..]),
            (&root.actions_dir, &["cgroup.subtree_control"][..]),
            (&root.actions_leaf, &["cgroup.subtree_control"][..]),
            (landing, &["cpu.weight", "cgroup.subtree_control"][..]),
        ] {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                assert!(
                    path.is_dir() || expected.iter().any(|name| path == dir.join(name)),
                    "unexpected cgroup write to {}",
                    path.display()
                );
            }
        }
    }

    #[test]
    fn each_action_gets_its_own_out_of_memory_group_ranked_by_landing() {
        let tmp = tempdir().unwrap();
        let service = tmp.path();
        write_controllers(service, "memory cpu pids\n");
        // A group an earlier server left is removed at setup.
        std::fs::create_dir_all(service.join("actions/shared/1-0")).unwrap();
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(service, 4242, &probe).unwrap();
        assert!(!service.join("actions/shared/1-0").exists());
        for (priority, leaf, rank) in [
            (50, "actions/shared", OomRank::Ordinary),
            (100, "actions/landing", OomRank::Landing),
        ] {
            let group = root.group_for_priority(priority).unwrap();
            assert_eq!(group.rank(), rank);
            let dir = group.dir();
            assert_eq!(dir.parent().unwrap(), service.join(leaf));
            assert_eq!(
                std::fs::read_to_string(dir.join("memory.oom.group")).unwrap(),
                "1\n"
            );
        }
    }

    fn pool_root(service: &Path) -> DelegatedCgroupRoot {
        write_controllers(service, "memory cpu pids\n");
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        DelegatedCgroupRoot::setup_in_dir_with(service, 4242, &probe).unwrap()
    }

    // Ordinary directories lack the kernel-provided counters at creation.
    fn fake_group(root: &DelegatedCgroupRoot) -> ActionGroup {
        let mut group = root.group_for_priority(0).unwrap();
        std::fs::write(
            group.dir().join("memory.events"),
            "oom_kill 7\noom_group_kill 2\n",
        )
        .unwrap();
        group.initial_oom = oom_counts(group.dir());
        group
    }

    fn finish_group(mut group: ActionGroup, events: &str) -> PathBuf {
        group.launched();
        std::fs::write(group.dir().join("cgroup.events"), events).unwrap();
        group.dir().to_owned()
    }

    fn after_quarantine() -> Instant {
        Instant::now() + REUSE_QUARANTINE
    }

    #[test]
    fn unchanged_counters_do_not_allow_early_reuse() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        let before_return = Instant::now();
        let dir = finish_group(fake_group(&root), "populated 0\n");
        let early = before_return + REUSE_QUARANTINE - Duration::from_millis(1);
        assert_ne!(root.group_for_priority_at(0, early).unwrap().dir(), dir);
        assert!(!dir.join("cgroup.kill").exists());
    }

    #[test]
    fn oldest_clean_group_is_reused_after_quarantine() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        let first = finish_group(fake_group(&root), "populated 0\n");
        let second = finish_group(fake_group(&root), "populated 0\n");
        let now = after_quarantine();
        assert_eq!(root.group_for_priority_at(0, now).unwrap().dir(), first);
        assert_eq!(root.group_for_priority_at(0, now).unwrap().dir(), second);
    }

    #[test]
    fn counter_change_during_quarantine_retires_group() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        for events in [
            // The victim exited before the kernel found an mm to kill.
            "oom_kill 7\noom_group_kill 3\n",
            "oom_kill 8\noom_group_kill 2\n",
        ] {
            let dir = finish_group(fake_group(&root), "populated 0\n");
            std::fs::write(dir.join("memory.events"), events).unwrap();
            let next = root.group_for_priority_at(0, after_quarantine()).unwrap();
            assert_ne!(next.dir(), dir);
            assert!(dir.join("cgroup.kill").exists());
        }
    }

    #[test]
    fn idle_groups_are_exclusive_and_stay_in_their_leaf() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        let dir = finish_group(fake_group(&root), "populated 0\nfrozen 0\n");
        let landing = root.group_for_priority_at(100, after_quarantine()).unwrap();
        assert_ne!(landing.dir(), dir);
        let reused = root.group_for_priority_at(50, after_quarantine()).unwrap();
        assert_eq!(reused.dir(), dir);
        assert_ne!(
            root.group_for_priority_at(0, after_quarantine())
                .unwrap()
                .dir(),
            dir
        );
        // Cancellation before the launcher confirms entry retires the path.
        drop(reused);
        assert_ne!(
            root.group_for_priority_at(0, after_quarantine())
                .unwrap()
                .dir(),
            dir
        );
    }

    #[test]
    fn oom_changes_retire_even_empty_groups() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        for events in [
            // Victim gone, group scan still pending.
            "oom_kill 8\noom_group_kill 2\n",
            "oom_kill 7\noom_group_kill 3\n",
            "oom_kill 7\n",
        ] {
            let dir = finish_group(fake_group(&root), "populated 0\n");
            let group = root.group_for_priority_at(0, after_quarantine()).unwrap();
            assert_eq!(group.dir(), dir);
            std::fs::write(dir.join("memory.events"), events).unwrap();
            finish_group(group, "populated 0\n");
            assert!(dir.join("cgroup.kill").exists());
            assert!(take_idle(&root.actions_leaf, after_quarantine()).is_none());
        }
    }

    #[test]
    fn only_confirmed_empty_groups_can_be_reused() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        for events in ["populated 1\n", "frozen 0\n"] {
            let dir = finish_group(fake_group(&root), events);
            std::fs::write(dir.join("cgroup.events"), "populated 0\n").unwrap();
            assert_ne!(
                root.group_for_priority_at(0, after_quarantine())
                    .unwrap()
                    .dir(),
                dir
            );
        }
        let dir = finish_group(fake_group(&root), "populated 0\n");
        std::fs::write(dir.join("cgroup.events"), "populated 1\n").unwrap();
        assert_ne!(
            root.group_for_priority_at(0, after_quarantine())
                .unwrap()
                .dir(),
            dir
        );
    }

    #[test]
    fn cleanup_retries_one_removal_with_backoff_and_never_rekills() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        let leaf = &root.actions_leaf;
        let dirs = [0, 1].map(|_| finish_group(fake_group(&root), "populated 1\n"));
        for dir in &dirs {
            assert_eq!(
                std::fs::read_to_string(dir.join("cgroup.kill")).unwrap(),
                "1\n"
            );
            std::fs::remove_file(dir.join("cgroup.kill")).unwrap();
        }
        let mut now = Instant::now() + Duration::from_secs(1);
        for attempt in 0..8 {
            retry_unremoved_groups(leaf, now);
            assert_eq!(PENDING.lock()[leaf].first().unwrap().1, attempt);
            retry_unremoved_groups(leaf, now);
            retry_unremoved_groups(leaf, now);
            if attempt < 7 {
                let pending = PENDING.lock();
                assert_eq!(pending[leaf].len(), 2);
                assert!(
                    pending[leaf]
                        .iter()
                        .all(|(due, n, _)| *n == attempt + 1 && *due > now)
                );
                now = pending[leaf].first().unwrap().0;
            }
        }
        assert!(PENDING.lock()[leaf].is_empty());
        for dir in dirs {
            assert!(!dir.join("cgroup.kill").exists());
        }
    }

    #[test]
    fn excess_returns_are_retired() {
        let tmp = tempdir().unwrap();
        let root = pool_root(tmp.path());
        let groups: Vec<_> = (0..=MAX_IDLE_ACTION_GROUPS_PER_LEAF)
            .map(|_| fake_group(&root))
            .collect();
        let dirs: Vec<_> = groups
            .into_iter()
            .map(|group| finish_group(group, "populated 0\n"))
            .collect();
        // Ordinary files block rmdir in this mock hierarchy. Remove them
        // and verify that the excess group is retried for removal only.
        let excess = dirs.last().unwrap();
        for name in ["memory.oom.group", "cgroup.events", "memory.events"] {
            std::fs::remove_file(excess.join(name)).unwrap();
        }
        retry_unremoved_groups(&root.actions_leaf, Instant::now() + Duration::from_secs(1));
        assert!(!excess.exists());
        let counts = take_churn(&root.actions_leaf);
        assert_eq!(counts.made, dirs.len() as u64);
        assert_eq!(counts.reused, 0);
        assert_eq!(counts.removed, 1);
        // Check out another full burst without returning any groups.
        let burst: Vec<_> = (0..MAX_IDLE_ACTION_GROUPS_PER_LEAF)
            .map(|_| root.group_for_priority_at(0, after_quarantine()).unwrap())
            .collect();
        let counts = take_churn(&root.actions_leaf);
        assert_eq!(counts.made, 0);
        assert_eq!(counts.reused, burst.len() as u64);
        assert_eq!(counts.removed, 0);
        for group in burst {
            assert!(dirs.iter().any(|dir| dir == group.dir()));
            finish_group(group, "populated 0\n");
        }
        for _ in 0..MAX_IDLE_ACTION_GROUPS_PER_LEAF {
            assert!(take_idle(&root.actions_leaf, after_quarantine()).is_some());
        }
        assert!(take_idle(&root.actions_leaf, after_quarantine()).is_none());
    }

    #[test]
    fn a_leaf_that_cannot_delegate_memory_fails_its_actions() {
        let tmp = tempdir().unwrap();
        let service = tmp.path();
        write_controllers(service, "memory cpu pids\n");
        // A non-empty directory survives the sweep and refuses the write.
        std::fs::create_dir_all(service.join("actions/shared/cgroup.subtree_control/x")).unwrap();
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(service, 4242, &probe).unwrap();
        assert!(root.group_for_priority(50).is_err());
        assert!(
            std::fs::read_dir(service.join("actions/shared"))
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == "cgroup.subtree_control")
        );
    }

    fn assert_shared_placement(service: &Path) {
        let probe = MockProbe {
            cgroup2: true,
            delegated: true,
            env_marker: None,
        };
        let root = DelegatedCgroupRoot::setup_in_dir_with(service, 4242, &probe).unwrap();
        assert!(service.join("actions/shared").is_dir());
        assert!(!service.join("actions/shared/cpu.weight").exists());
        for priority in [0, 50, 99, 100, 101] {
            assert_eq!(
                root.leaf_for_priority(priority),
                service.join("actions/shared")
            );
        }
        assert!(!service.join("cgroup.procs").exists());
        assert_eq!(
            std::fs::read_to_string(service.join("scheduler/cgroup.procs")).unwrap(),
            "4242\n"
        );
        for dir in [service, &service.join("actions")] {
            assert_eq!(
                std::fs::read_to_string(dir.join("cgroup.subtree_control")).unwrap(),
                "+memory +cpu +pids\n"
            );
        }
    }

    #[test]
    fn failed_weight_write_keeps_all_priorities_in_shared() {
        let tmp = tempdir().unwrap();
        let service = tmp.path();
        write_controllers(service, "memory cpu pids\n");
        let blocked = service.join("actions/landing/cpu.weight");
        std::fs::create_dir_all(&blocked).unwrap();

        assert_shared_placement(service);
        assert!(blocked.is_dir());
    }

    #[test]
    fn failed_landing_creation_keeps_all_priorities_in_shared() {
        let tmp = tempdir().unwrap();
        let service = tmp.path();
        write_controllers(service, "memory cpu pids\n");
        std::fs::create_dir(service.join("actions")).unwrap();
        let blocked = service.join("actions/landing");
        std::fs::write(&blocked, "").unwrap();

        assert_shared_placement(service);
        assert!(blocked.is_file());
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
        assert_eq!(root.actions_leaf, service.join("actions/shared"));
        assert!(root.actions_leaf.is_dir());
        assert_eq!(
            std::fs::read_to_string(root.actions_leaf.join("cgroup.subtree_control")).unwrap(),
            "+memory\n"
        );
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
}
