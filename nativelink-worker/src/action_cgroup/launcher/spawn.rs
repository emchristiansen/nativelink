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
use std::sync::{Arc, Mutex, Once};
use std::thread;
use std::time::Duration;

use tokio::io::unix::AsyncFd;
use tokio::process::{ChildStderr, ChildStdout};

#[derive(Debug)]
pub enum PlacementError {
    ExecTimeout,
    Reaper { source: io::Error },
    Open { leaf: PathBuf, source: io::Error },
    Clone { leaf: PathBuf, source: io::Error },
}

impl core::fmt::Display for PlacementError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::ExecTimeout => write!(f, "timed out waiting for launcher exec"),
            Self::Reaper { source } => write!(f, "start launcher reaper: {source}"),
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
            Self::ExecTimeout => None,
            Self::Reaper { source } | Self::Open { source, .. } | Self::Clone { source, .. } => {
                Some(source)
            }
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
    ready: AsyncFd<PidFd>,
}

#[derive(Debug)]
struct PidFd(Arc<OwnedFd>);

impl AsRawFd for PidFd {
    fn as_raw_fd(&self) -> i32 {
        self.0.as_raw_fd()
    }
}

#[derive(Debug)]
struct Process {
    pidfd: Arc<OwnedFd>,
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

struct Reaper {
    pending: Vec<Arc<OwnedFd>>,
    worker: Option<thread::Thread>,
}

static REAPER: Mutex<Reaper> = Mutex::new(Reaper {
    pending: Vec::new(),
    worker: None,
});

fn start_reaper() -> io::Result<thread::Thread> {
    let handle = thread::Builder::new()
        .name("launcher-reaper".into())
        .spawn(reap)?;
    Ok(handle.thread().clone())
}

// Serialize startup, but release the queue lock before creating any child.
fn launch<T>(
    queue: &Mutex<Reaper>,
    start: impl FnOnce() -> io::Result<thread::Thread>,
    spawn: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let mut reaper = queue.lock().unwrap();
    if reaper.worker.is_none() {
        let worker = start()
            .map_err(|source| io::Error::new(source.kind(), PlacementError::Reaper { source }))?;
        reaper.worker = Some(worker);
    }
    drop(reaper);
    spawn()
}

fn hand_off(pidfd: Arc<OwnedFd>) {
    let mut reaper = REAPER.lock().unwrap();
    reaper.pending.push(pidfd);
    reaper
        .worker
        .as_ref()
        .expect("started before clone3")
        .unpark();
}

fn reap() {
    let mut children = Vec::new();
    loop {
        children.append(&mut REAPER.lock().unwrap().pending);
        // Never hold the handoff lock during a sweep. An unpark racing
        // with the sweep leaves a token for the following park.
        children.retain(|pidfd| {
            // SAFETY: waitid writes siginfo and the owned pidfd stays open.
            let mut info: libc::siginfo_t = unsafe { core::mem::zeroed() };
            let result = unsafe {
                libc::waitid(
                    libc::P_PIDFD,
                    pidfd.as_raw_fd() as libc::id_t,
                    &raw mut info,
                    libc::WEXITED | libc::WNOHANG,
                )
            };
            if result == 0 {
                // SAFETY: WEXITED reports a child PID, or zero for no exit.
                return unsafe { info.si_pid() } == 0;
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::ECHILD) => false,
                Some(libc::EINTR) => true,
                _ => {
                    static LOG_WAIT_FAILURE: Once = Once::new();
                    LOG_WAIT_FAILURE.call_once(|| {
                        tracing::error!(?error, "Failed to reap launcher, will retry");
                    });
                    true
                }
            }
        });
        if children.is_empty() {
            thread::park();
        } else {
            thread::park_timeout(Duration::from_millis(50));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.status.is_none() {
            drop(self.terminate());
            if let Ok(None) = self.collect(libc::WNOHANG) {
                // SIGKILL may be pending behind uninterruptible I/O.
                hand_off(self.pidfd.clone());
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
        launch(&REAPER, start_reaper, || {
            self.clone_into_cgroup(cwd, namespace)
        })
    }

    fn clone_into_cgroup(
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
        // SAFETY: CLONE_PIDFD returned a new descriptor owned by this parent.
        let pidfd = Arc::new(unsafe { OwnedFd::from_raw_fd(pidfd) });
        let process = Process {
            pidfd: pidfd.clone(),
            pid: pid as libc::pid_t,
            status: None,
            #[cfg(test)]
            kill_signal: libc::SIGKILL,
        };
        // SAFETY: Both owners keep the same descriptor stable, including
        // during cancellation and failed registration.
        let ready = unsafe { AsyncFd::register(PidFd(pidfd)) }?;
        drop(report);
        // On timeout Process::drop sends SIGKILL and hands any pending
        // wait to the pidfd reaper before the shutdown guard is released.
        wait_for_exec(&mut errors, crate::constants::LAUNCHER_EXEC_TIMEOUT)?;
        Ok(Child {
            stdout: Some(ChildStdout::from_std(OwnedFd::from(stdout).into())?),
            stderr: Some(ChildStderr::from_std(OwnedFd::from(stderr).into())?),
            process,
            ready,
        })
    }
}

fn wait_for_exec(errors: &mut io::PipeReader, timeout: Duration) -> io::Result<()> {
    let start = std::time::Instant::now();
    let mut event = libc::pollfd {
        fd: errors.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, PlacementError::ExecTimeout));
        }
        let millis = i32::try_from(remaining.as_millis()).unwrap_or(i32::MAX).max(1);
        // SAFETY: The sole reader owns this fd and event is writable.
        let ready = unsafe { libc::poll(&raw mut event, 1, millis) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        } else if ready > 0 {
            // The child writes one atomic errno or closes on exec. Never
            // wait for inherited writers to close after an error.
            let mut errno = [0; size_of::<i32>()];
            match errors.read(&mut errno) {
                Ok(0) => return Ok(()),
                Ok(n) if n == errno.len() => {
                    return Err(io::Error::from_raw_os_error(i32::from_ne_bytes(errno)));
                }
                Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
#[test]
fn inherited_writer_cannot_hold_exec_wait_forever() -> io::Result<()> {
    let (mut reader, _writer) = io::pipe()?;
    let error = wait_for_exec(&mut reader, Duration::from_millis(10)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(matches!(
        error.get_ref().and_then(|e| e.downcast_ref::<PlacementError>()),
        Some(PlacementError::ExecTimeout)
    ));
    Ok(())
}

#[cfg(test)]
#[test]
fn failed_reaper_start_prevents_child_and_next_launch_retries() -> io::Result<()> {
    let queue = Mutex::new(Reaper {
        pending: Vec::new(),
        worker: None,
    });
    let attempts = std::cell::Cell::new(0);
    let spawn = || {
        attempts.set(attempts.get() + 1);
        std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .spawn()
    };
    let fail = || Err(io::Error::from_raw_os_error(libc::EAGAIN));
    let error = launch(&queue, fail, spawn).unwrap_err();
    assert!(matches!(
        error.get_ref().and_then(|e| e.downcast_ref::<PlacementError>()),
        Some(PlacementError::Reaper { source }) if source.raw_os_error() == Some(libc::EAGAIN)
    ));
    assert_eq!(attempts.get(), 0);

    let start = || {
        thread::Builder::new()
            .spawn(|| {})
            .map(|h| h.thread().clone())
    };
    let mut child = launch(&queue, start, spawn)?;
    assert!(child.wait()?.success());
    assert_eq!(attempts.get(), 1);
    assert!(queue.lock().unwrap().worker.is_some());
    Ok(())
}

#[cfg(test)]
#[test]
fn cancellation_reaps_out_of_order_across_runtime_shutdown() -> io::Result<()> {
    use std::process::{Command, Stdio};
    use std::time::Instant;

    launch(&REAPER, start_reaper, || Ok(()))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()?;
    let mut children = Vec::new();
    for _ in 0..5 {
        let child = Command::new("/bin/sh")
            .args(["-c", "read -r release"])
            .stdin(Stdio::piped())
            .spawn()?;
        let pid = child.id() as libc::pid_t;
        // SAFETY: pid is our unreaped child and flags are zero.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let process = Process {
            // SAFETY: pidfd_open returned a new owned descriptor.
            pidfd: Arc::new(unsafe { OwnedFd::from_raw_fd(fd as i32) }),
            pid,
            status: None,
            // Signal zero leaves the child blocked on its input pipe.
            kill_signal: 0,
        };
        children.push((child, process));
    }

    let (mut pipes, processes): (Vec<_>, Vec<_>) = children.into_iter().unzip();
    let (done, shutdown) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        runtime.block_on(async move { drop(processes) });
        drop(runtime);
        let _ = done.send(());
    });
    let watchdog = Duration::from_secs(120);
    shutdown
        .recv_timeout(watchdog)
        .expect("cancellation or runtime shutdown stalled");
    worker.join().unwrap();

    let release = |mut child: std::process::Child| -> io::Result<()> {
        let path = format!("/proc/{}", child.id());
        assert!(Path::new(&path).try_exists()?);
        drop(child.stdin.take());
        let deadline = Instant::now() + watchdog;
        // A zombie still has a proc entry until the reaper collects it.
        while Path::new(&path).try_exists()? {
            assert!(Instant::now() < deadline, "unreaped child at {path}");
            thread::yield_now();
        }
        Ok(())
    };
    // The last handoff must be collected while all earlier children are stuck.
    release(pipes.pop().unwrap())?;
    pipes.into_iter().try_for_each(release)
}
