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

use std::ffi::CString;
use std::fs::OpenOptions;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;

use tokio::io::unix::AsyncFd;
use tokio::process::{ChildStderr, ChildStdout};

#[derive(Debug)]
pub enum PlacementError {
    Open { leaf: PathBuf, source: io::Error },
    Clone { leaf: PathBuf, source: io::Error },
}

impl core::fmt::Display for PlacementError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Open { leaf, source } => {
                write!(f, "open action cgroup {}: {source}", leaf.display())
            }
            Self::Clone { leaf, source } => write!(
                f,
                "clone3(CLONE_INTO_CGROUP) into {}: {source}",
                leaf.display()
            ),
        }
    }
}

impl core::error::Error for PlacementError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Open { source, .. } | Self::Clone { source, .. } => Some(source),
        }
    }
}

#[derive(Debug)]
pub struct Launcher {
    pub(super) leaf: PathBuf,
    pub(super) argv: Vec<CString>,
    pub(super) stdin: UnixStream,
}

#[derive(Debug)]
pub struct Child {
    pub stdout: Option<ChildStdout>,
    pub stderr: Option<ChildStderr>,
    process: Process,
    ready: AsyncFd<OwnedFd>,
}

#[derive(Debug)]
struct Process {
    pid: libc::pid_t,
    status: Option<ExitStatus>,
    #[cfg(test)]
    kill_signal: i32,
}

impl Process {
    fn collect(&mut self, flags: i32) -> io::Result<Option<ExitStatus>> {
        while self.status.is_none() {
            let mut status = 0;
            // SAFETY: This is our child and status is writable for the call.
            match unsafe { libc::waitpid(self.pid, &raw mut status, flags) } {
                0 => break,
                -1 => {
                    let error = io::Error::last_os_error();
                    if error.kind() != io::ErrorKind::Interrupted {
                        return Err(error);
                    }
                }
                _ => self.status = Some(ExitStatus::from_raw(status)),
            }
        }
        Ok(self.status)
    }

    fn terminate(&self) -> io::Result<()> {
        // SAFETY: The child remains registered and unreaped until collect succeeds.
        #[cfg(test)]
        let signal = self.kill_signal;
        #[cfg(not(test))]
        let signal = libc::SIGKILL;
        if self.status.is_none() && unsafe { libc::kill(self.pid, signal) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.status.is_none() {
            drop(self.terminate());
            if let Ok(None) = self.collect(libc::WNOHANG) {
                // SIGKILL may be pending behind uninterruptible I/O. Transfer
                // only the wait, never signal the PID again after handoff.
                let pid = self.pid;
                let reap = move || {
                    // SAFETY: This is our child, and we discard its status.
                    while unsafe { libc::waitpid(pid, core::ptr::null_mut(), 0) } == -1
                        && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
                    {
                    }
                };
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    drop(runtime.spawn_blocking(reap));
                } else {
                    drop(std::thread::Builder::new().spawn(reap));
                }
            }
        }
    }
}

impl Child {
    pub fn id(&self) -> Option<u32> {
        self.process
            .status
            .is_none()
            .then_some(self.process.pid as u32)
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.collect(libc::WNOHANG)
    }

    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        let _ready = self.ready.readable().await?;
        self.process
            .collect(0)?
            .ok_or(io::ErrorKind::WouldBlock.into())
    }

    pub async fn kill(&mut self) -> io::Result<()> {
        self.process.terminate()?;
        self.wait().await.map(drop)
    }
}

impl Launcher {
    /// Spawn a process group leader with empty environment and piped output.
    pub fn spawn(self, cwd: &Path) -> io::Result<Child> {
        self.spawn_with(cwd, || Ok(()))
    }

    /// The namespace hook must be fork-safe, just like Command::pre_exec.
    pub(crate) fn spawn_with(
        self,
        cwd: &Path,
        namespace: impl Fn() -> io::Result<()>,
    ) -> io::Result<Child> {
        let cwd = CString::new(cwd.as_os_str().as_encoded_bytes())?;
        let mut argv: Vec<_> = self.argv.iter().map(|s| s.as_ptr()).collect();
        argv.push(core::ptr::null());
        let executable = argv[0];
        let (stdout, out) = io::pipe()?;
        let (stderr, err) = io::pipe()?;
        // CLOEXEC closes the writer when the launcher image loads.
        let (mut errors, report) = io::pipe()?;
        let fds = [self.stdin.as_raw_fd(), out.as_raw_fd(), err.as_raw_fd()];
        let leaf = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_PATH)
            .open(&self.leaf)
            .map_err(|source| {
                io::Error::new(
                    source.kind(),
                    PlacementError::Open {
                        leaf: self.leaf.clone(),
                        source,
                    },
                )
            })?;
        let mut pidfd: libc::c_int = -1;
        // Linux uapi/linux/sched.h, clone_args version 2. libc exposes
        // CLONE_INTO_CGROUP as a truncated c_int on some targets.
        const CLONE_INTO_CGROUP: u64 = 1 << 33;
        // SAFETY: Unused clone_args fields must be zero.
        let mut args: libc::clone_args = unsafe { core::mem::zeroed() };
        args.flags = CLONE_INTO_CGROUP | libc::CLONE_PIDFD as u64;
        args.cgroup = leaf.as_raw_fd() as u64;
        args.pidfd = (&raw mut pidfd) as u64;
        args.exit_signal = libc::SIGCHLD as u64;
        // SAFETY: fork semantics (no shared VM or stack), live directory fd
        // and writable pidfd. Only fork-safe operations until exec or _exit.
        let pid = unsafe { libc::syscall(libc::SYS_clone3, &raw const args, size_of_val(&args)) };
        if pid < 0 {
            // An action outside its group would escape the actions group's memory limit.
            let source = io::Error::last_os_error();
            return Err(io::Error::new(
                source.kind(),
                PlacementError::Clone {
                    leaf: self.leaf,
                    source,
                },
            ));
        }
        if pid == 0 {
            // SAFETY: All strings, descriptor numbers and pointer vectors were
            // prepared in the parent. No allocation or Rust teardown here.
            unsafe {
                let setup = || {
                    for (target, source) in fds.into_iter().enumerate() {
                        if libc::dup2(source, target as i32) < 0 {
                            return Err(io::Error::last_os_error());
                        }
                    }
                    if libc::chdir(cwd.as_ptr()) < 0
                        || libc::setpgid(0, 0) < 0
                        || libc::signal(libc::SIGPIPE, libc::SIG_DFL) == libc::SIG_ERR
                    {
                        return Err(io::Error::last_os_error());
                    }
                    namespace()?;
                    libc::execve(executable, argv.as_ptr(), [core::ptr::null()].as_ptr());
                    Err::<(), _>(io::Error::last_os_error())
                };
                let errno = setup()
                    .err()
                    .and_then(|e| e.raw_os_error())
                    .unwrap_or(libc::EIO);
                // A blocking pipe write smaller than PIPE_BUF is atomic.
                // EINTR before delivery must not look like exec's clean EOF.
                while libc::write(
                    report.as_raw_fd(),
                    (&raw const errno).cast(),
                    size_of_val(&errno),
                ) < 0
                    && *libc::__errno_location() == libc::EINTR
                {}
                libc::_exit(127);
            }
        }
        let process = Process {
            pid: pid as libc::pid_t,
            status: None,
            #[cfg(test)]
            kill_signal: libc::SIGKILL,
        };
        // SAFETY: CLONE_PIDFD returned a new descriptor owned by this parent.
        // OwnedFd keeps it open and stable throughout registration.
        let ready = unsafe { AsyncFd::register(OwnedFd::from_raw_fd(pidfd)) }?;
        drop(report);
        let mut errno = Vec::new();
        errors.read_to_end(&mut errno)?;
        if !errno.is_empty() {
            return Err(io::Error::from_raw_os_error(i32::from_ne_bytes(
                errno.try_into().map_err(|_| io::ErrorKind::InvalidData)?,
            )));
        }
        Ok(Child {
            stdout: Some(ChildStdout::from_std(OwnedFd::from(stdout).into())?),
            stderr: Some(ChildStderr::from_std(OwnedFd::from(stderr).into())?),
            process,
            ready,
        })
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_returns_before_the_child_can_exit() -> io::Result<()> {
    use core::time::Duration;
    use std::process::{Command, Stdio};

    let mut child = Command::new("/bin/sh")
        .args(["-c", "read -r release"])
        .stdin(Stdio::piped())
        .spawn()?;
    let pid = child.id();
    let process = Process {
        pid: pid as libc::pid_t,
        status: None,
        // Signal zero checks the PID but leaves the child blocked on the
        // pipe, simulating a kill that cannot take effect until I/O ends.
        kill_signal: 0,
    };
    let path = format!("/proc/{pid}");
    tokio::time::timeout(Duration::from_secs(120), async {
        tokio::spawn(async move { drop(process) }).await?;
        assert!(Path::new(&path).exists());
        drop(child.stdin.take());
        // A zombie still has a proc entry until the background wait succeeds.
        while Path::new(&path).try_exists()? {
            tokio::task::yield_now().await;
        }
        Ok::<_, io::Error>(())
    })
    .await?
}
