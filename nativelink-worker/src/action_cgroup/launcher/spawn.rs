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
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::thread;
use std::time::Duration;

use tokio::io::unix::AsyncFd;
use tokio::process::{ChildStderr, ChildStdout};

#[cfg(target_arch = "x86_64")]
mod vfork;

// -1 before publication, -2 if cancellation has won. Once clone returns,
// retain ownership through registration so cancellation cannot race fd reuse.
#[derive(Debug)]
pub(crate) struct Pending {
    published: AtomicI32,
    before_exec: AtomicBool,
    start: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<tokio::time::Instant>>>,
    owner: parking_lot::Mutex<Option<Arc<OwnedFd>>>,
}

impl Default for Pending {
    fn default() -> Self {
        Self {
            published: AtomicI32::new(-1),
            before_exec: AtomicBool::new(false),
            start: Default::default(),
            owner: Default::default(),
        }
    }
}

impl Pending {
    fn starting_clone(&self) {
        if let Some(start) = self.start.lock().take() {
            let _ = start.send(tokio::time::Instant::now());
        }
    }

    pub(crate) fn cancel(&self) {
        let _owner = self.owner.lock();
        let fd = self.published.swap(-2, Ordering::AcqRel);
        if fd >= 0 {
            // SAFETY: either the parent is still in clone3 or owner holds
            // the original pidfd. No PID lookup or descriptor reuse window.
            if unsafe {
                libc::syscall(libc::SYS_pidfd_send_signal, fd, libc::SIGKILL, 0usize, 0u32)
            } < 0
            {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    tracing::warn!(%error, "Could not kill pending launcher");
                }
            }
        }
    }
}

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
    pub(crate) pending: Arc<Pending>,
    pub(super) leaf: PathBuf,
    pub(super) argv: Vec<CString>,
    pub(super) stdin: UnixStream,
    #[cfg(test)]
    pub(super) exec_gate: Option<(io::PipeWriter, io::PipeReader)>,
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

const SETUP: u8 = 0;
const CHDIR: u8 = 1;
const EXEC: u8 = 2;

impl Launcher {
    #[cfg(test)]
    pub(crate) fn gate_exec(&mut self) -> io::Result<(ChildStdout, io::PipeWriter)> {
        let (ready, signal) = io::pipe()?;
        let (gate, release) = io::pipe()?;
        self.exec_gate = Some((signal, gate));
        Ok((ChildStdout::from_std(OwnedFd::from(ready).into())?, release))
    }

    /// Spawn a process group leader with empty environment and piped output.
    pub async fn spawn(self, cwd: &Path) -> io::Result<Child> {
        let cwd = cwd.to_owned();
        spawn_and_wait(self.pending.clone(), move || {
            let (errors, report) = io::pipe()?;
            self.clone_with(&cwd, report, None::<fn() -> io::Result<()>>)
                .map(|child| (child, errors))
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn spawn_with(
        self,
        cwd: &Path,
        namespace: impl Fn() -> io::Result<()> + Send + 'static,
    ) -> io::Result<Child> {
        let cwd = cwd.to_owned();
        spawn_and_wait(self.pending.clone(), move || {
            let (errors, report) = io::pipe()?;
            self.clone_with(&cwd, report, Some(namespace))
                .map(|child| (child, errors))
        })
        .await
    }

    /// The namespace hook must be fork-safe, just like Command::pre_exec.
    pub(crate) fn clone_with(
        self,
        cwd: &Path,
        report: io::PipeWriter,
        namespace: Option<impl Fn() -> io::Result<()>>,
    ) -> io::Result<Child> {
        launch(&REAPER, start_reaper, || {
            self.clone_into_cgroup(cwd, report, namespace)
        })
    }

    fn clone_into_cgroup(
        self,
        cwd: &Path,
        report: io::PipeWriter,
        namespace: Option<impl Fn() -> io::Result<()>>,
    ) -> io::Result<Child> {
        let cwd = CString::new(cwd.as_os_str().as_encoded_bytes())?;
        let mut argv: Vec<_> = self.argv.iter().map(|s| s.as_ptr()).collect();
        argv.push(core::ptr::null());
        let executable = argv[0];
        let (stdout, out) = io::pipe()?;
        let (stderr, err) = io::pipe()?;
        let fds = [self.stdin.as_raw_fd(), out.as_raw_fd(), err.as_raw_fd()];
        // A simultaneous clone can inherit another launcher's report writer.
        // CLOEXEC alone leaves that launch waiting on us if our setup stalls.
        // Sort in the parent so the child only needs raw close_range syscalls.
        let mut keep = [
            fds[0],
            fds[1],
            fds[2],
            report.as_raw_fd(),
            #[cfg(test)]
            self.exec_gate
                .as_ref()
                .map_or(-1, |(ready, _)| ready.as_raw_fd()),
            #[cfg(test)]
            self.exec_gate
                .as_ref()
                .map_or(-1, |(_, gate)| gate.as_raw_fd()),
        ];
        keep.sort_unstable();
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
        #[cfg(target_arch = "x86_64")]
        let permit = {
            static VFORK: tokio::sync::Semaphore =
                tokio::sync::Semaphore::const_new(crate::action_cgroup::VFORK_SLOTS);
            namespace
                .is_none()
                .then(|| VFORK.try_acquire().ok())
                .flatten()
        };
        #[cfg(target_arch = "x86_64")]
        let fast = permit.is_some();
        #[cfg(not(target_arch = "x86_64"))]
        let fast = false;
        let pid = if fast {
            #[cfg(target_arch = "x86_64")]
            {
                self.pending.before_exec.store(true, Ordering::Relaxed);
                let setup = vfork::Setup {
                    before_exec: &self.pending.before_exec,
                    keep: &keep,
                    stdio: fds,
                    report: report.as_raw_fd(),
                    cwd: cwd.as_ptr(),
                    argv: argv.as_ptr(),
                    published: &self.pending.published,
                    #[cfg(test)]
                    gate: self
                        .exec_gate
                        .as_ref()
                        .map(|(w, r)| (w.as_raw_fd(), r.as_raw_fd())),
                };
                self.pending.starting_clone();
                // SAFETY: setup, its borrowed storage and pidfd outlive vfork.
                unsafe { vfork::spawn(&mut args, &setup) }
            }
            #[cfg(not(target_arch = "x86_64"))]
            unreachable!()
        } else {
            // Never wait for a vfork permit on a placement thread. Overflow
            // uses the same private address space as namespace callbacks.
            self.pending.starting_clone();
            // SAFETY: all child setup below is fork-safe.
            let result =
                unsafe { libc::syscall(libc::SYS_clone3, &raw const args, size_of_val(&args)) };
            if result < 0 {
                -i64::from(
                    io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                )
            } else {
                i64::from(result)
            }
        };
        if pid < 0 {
            // An action outside its group would escape the actions group's memory limit.
            let source = io::Error::from_raw_os_error((-pid) as i32);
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
                let mut stage = SETUP;
                let setup = || {
                    let mut first = 0;
                    for fd in keep {
                        if fd < first {
                            continue;
                        }
                        if first < fd
                            && libc::syscall(
                                libc::SYS_close_range,
                                first as u32,
                                (fd - 1) as u32,
                                0u32,
                            ) < 0
                        {
                            return Err(io::Error::last_os_error());
                        }
                        first = fd + 1;
                    }
                    if libc::syscall(libc::SYS_close_range, first as u32, u32::MAX, 0u32) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    for (target, source) in fds.into_iter().enumerate() {
                        if libc::dup2(source, target as i32) < 0 {
                            return Err(io::Error::last_os_error());
                        }
                        if source > libc::STDERR_FILENO {
                            libc::close(source);
                        }
                    }
                    stage = CHDIR;
                    if libc::chdir(cwd.as_ptr()) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    stage = SETUP;
                    if libc::setpgid(0, 0) < 0
                        || libc::signal(libc::SIGPIPE, libc::SIG_DFL) == libc::SIG_ERR
                    {
                        return Err(io::Error::last_os_error());
                    }
                    if let Some(configure) = namespace {
                        configure()?;
                    }
                    #[cfg(test)]
                    if let Some((ready, gate)) = &self.exec_gate {
                        let mut byte = 1u8;
                        if libc::write(ready.as_raw_fd(), (&raw const byte).cast(), 1) != 1 {
                            return Err(io::Error::last_os_error());
                        }
                        while libc::read(gate.as_raw_fd(), (&raw mut byte).cast(), 1) < 0 {
                            if *libc::__errno_location() != libc::EINTR {
                                return Err(io::Error::last_os_error());
                            }
                        }
                    }
                    stage = EXEC;
                    libc::execve(executable, argv.as_ptr(), [core::ptr::null()].as_ptr());
                    Err::<(), _>(io::Error::last_os_error())
                };
                let errno = setup()
                    .err()
                    .and_then(|e| e.raw_os_error())
                    .unwrap_or(libc::EIO);
                let [a, b, c, d] = errno.to_ne_bytes();
                let failure = [stage, a, b, c, d];
                // A blocking pipe write smaller than PIPE_BUF is atomic.
                // EINTR before delivery must not look like exec's clean EOF.
                while libc::write(report.as_raw_fd(), failure.as_ptr().cast(), failure.len()) < 0
                    && *libc::__errno_location() == libc::EINTR
                {}
                libc::_exit(127);
            }
        }
        // SAFETY: CLONE_PIDFD returned a new descriptor owned by this parent.
        let pidfd = Arc::new(unsafe { OwnedFd::from_raw_fd(pidfd) });
        *self.pending.owner.lock() = Some(pidfd.clone());
        Self::register(pid as i32, pidfd, stdout, stderr)
    }

    fn register(
        pid: i32,
        pidfd: Arc<OwnedFd>,
        stdout: io::PipeReader,
        stderr: io::PipeReader,
    ) -> io::Result<Child> {
        let process = Process {
            pidfd: pidfd.clone(),
            pid,
            status: None,
            #[cfg(test)]
            kill_signal: libc::SIGKILL,
        };
        // SAFETY: Both owners keep the same descriptor stable, including
        // during cancellation and failed registration.
        let ready = unsafe { AsyncFd::register(PidFd(pidfd)) }?;
        // The namespace path can return before the exec handshake.
        // Establish the group from both sides of the fork so shutdown can
        // signal it immediately. EACCES means the child already execed.
        // SAFETY: process owns this unreaped child.
        if unsafe { libc::setpgid(process.pid, process.pid) } < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EACCES) {
                return Err(error);
            }
        }
        Ok(Child {
            stdout: Some(ChildStdout::from_std(OwnedFd::from(stdout).into())?),
            stderr: Some(ChildStderr::from_std(OwnedFd::from(stderr).into())?),
            process,
            ready,
        })
    }
}

/// Keep the kill-on-drop child and any registration alive across the
/// CLOEXEC handshake. A vfork can suspend the placement thread itself.
pub(crate) async fn spawn_and_wait<T, E>(
    pending: Arc<Pending>,
    spawn: impl FnOnce() -> Result<(T, io::PipeReader), E> + Send + 'static,
) -> Result<T, E>
where
    T: Send + 'static,
    E: From<io::Error> + Send + 'static,
{
    spawn_with_timeout(pending, spawn, crate::constants::LAUNCHER_EXEC_TIMEOUT).await
}

async fn spawn_with_timeout<T, E>(
    pending: Arc<Pending>,
    spawn: impl FnOnce() -> Result<(T, io::PipeReader), E> + Send + 'static,
    timeout: Duration,
) -> Result<T, E>
where
    T: Send + 'static,
    E: From<io::Error> + Send + 'static,
{
    let cancel = scopeguard::guard(pending, |pending| pending.cancel());
    // Start the clock on the placement thread immediately before clone3.
    // Queue admission, checkout and parent preparation consume no exec time.
    let (start, started) = tokio::sync::oneshot::channel();
    *cancel.start.lock() = Some(start);
    let launch = async {
        let (child, errors) = crate::action_cgroup::placement(spawn).await??;
        read_exec_report(errors).await?;
        Ok::<_, E>(child)
    };
    let child = tokio::select! {
        result = launch => result?,
        () = async {
            let at = started.await.expect("pending owns the sender until clone");
            tokio::time::sleep_until(at + timeout).await;
        } => return Err(io::Error::new(io::ErrorKind::TimedOut, PlacementError::ExecTimeout).into()),
    };
    // A fatal fault also closes the report pipe. Check after decoding any
    // explicit setup error so it retains its stage and errno.
    if cancel.before_exec.load(Ordering::Acquire) {
        return Err(io::Error::other("launcher died before execve").into());
    }
    drop(scopeguard::ScopeGuard::into_inner(cancel));
    Ok(child)
}

async fn read_exec_report(errors: io::PipeReader) -> io::Result<()> {
    // SAFETY: This is the owned read end of a fresh pipe. The child writes
    // to a separate open file description, which must remain blocking.
    if unsafe { libc::fcntl(errors.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: The owned reader stays open and is never replaced during registration.
    let mut errors = unsafe { AsyncFd::register(errors) }?;
    // The child writes one atomic stage and errno or closes on exec. Never
    // wait for inherited writers to close after an error.
    let mut failure = [0; 5];
    loop {
        let read = errors
            .async_io_mut(tokio::io::Interest::READABLE, |pipe| {
                pipe.read(&mut failure)
            })
            .await;
        match read {
            Ok(0) => return Ok(()),
            Ok(n) if n == failure.len() => {
                let [stage, a, b, c, d] = failure;
                let source = io::Error::from_raw_os_error(i32::from_ne_bytes([a, b, c, d]));
                let operation = match stage {
                    CHDIR => "chdir before launcher exec",
                    EXEC => "execve launcher",
                    _ => return Err(source),
                };
                return Err(io::Error::new(
                    source.kind(),
                    format!("{operation}: {source}"),
                ));
            }
            Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn launcher_rejects_eof_before_vfork_child_reaches_exec() {
    let pending = Arc::new(Pending::default());
    let error = spawn_and_wait(pending.clone(), move || {
        let (errors, _report) = io::pipe()?;
        pending.before_exec.store(true, Ordering::Relaxed);
        pending.starting_clone();
        Ok::<_, io::Error>(((), errors))
    })
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "launcher died before execve");
}

#[cfg(test)]
#[tokio::test]
async fn launcher_exec_budget_excludes_full_placement_backlog() -> io::Result<()> {
    use crate::constants::MAX_BLOCKING_SPAWNS;
    use tokio::time::{sleep, timeout};

    let Some(leaf) = super::scratch_leaf()? else {
        return Ok(());
    };
    let path = which::which("true").expect("true on PATH");
    let budget = Duration::from_secs(2);
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new(Mutex::new(gate));
    let mut jobs = Vec::new();
    // Delay the whole queue before clone. The last two jobs exercise a
    // healthy exec and a child stalled before exec respectively.
    let mut ready = None;
    let mut writer = None;
    for index in 0..MAX_BLOCKING_SPAWNS {
        let gate = gate.clone();
        let (mut command, _status) =
            super::Launch::prepare(&path, &leaf, super::OomRank::Landing, &path, &[])?;
        if index == MAX_BLOCKING_SPAWNS - 1 {
            let (reader, release) = command.gate_exec()?;
            ready = Some(reader);
            writer = Some(release);
        }
        let launch = spawn_with_timeout(
            command.pending.clone(),
            move || {
                let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(30));
                let (errors, report) = io::pipe()?;
                let child =
                    command.clone_with(Path::new("/"), report, None::<fn() -> io::Result<()>>)?;
                Ok::<_, io::Error>((child, errors))
            },
            budget,
        );
        let mut launch = Box::pin(launch);
        assert!(futures::poll!(tokio::task::unconstrained(&mut launch)).is_pending());
        jobs.push(tokio::spawn(launch));
    }
    sleep(budget + Duration::from_millis(100)).await;
    assert!(jobs.iter().all(|job| !job.is_finished()));
    drop(release);
    let stalled = jobs.pop().unwrap();
    timeout(Duration::from_secs(60), async {
        use tokio::io::AsyncReadExt;
        for job in jobs {
            let mut child = job.await??;
            assert!(child.wait().await?.success());
        }
        assert_eq!(ready.unwrap().read_u8().await?, 1);
        let error = timeout(Duration::from_secs(5), stalled)
            .await??
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        // Cancellation must empty the leaf even with the gate still held.
        while crate::action_cgroup::populated(&leaf) == Some(true) {
            sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, io::Error>(())
    })
    .await??;
    drop(writer);
    std::fs::remove_dir(leaf)
}

#[cfg(test)]
#[tokio::test]
async fn launcher_exec_completes_while_sibling_waits_before_exec() -> io::Result<()> {
    use tokio::io::AsyncReadExt;

    let Some(leaf) = super::scratch_leaf()? else {
        return Ok(());
    };
    let path = which::which("true").expect("true on PATH");
    let prepare = || super::Launch::prepare(&path, &leaf, super::OomRank::Landing, &path, &[]);
    // Open A's report pipe first so B necessarily inherits its writer.
    let (errors, report) = io::pipe()?;
    let (mut b, _status_b) = prepare()?;
    let (mut ready, _release) = b.gate_exec()?;
    let (_errors_b, report_b) = io::pipe()?;
    let pending = b.pending.clone();
    let blocked = tokio::spawn(async move {
        crate::action_cgroup::placement(move || {
            b.clone_with(Path::new("/"), report_b, None::<fn() -> io::Result<()>>)
        })
        .await?
    });
    tokio::time::timeout(Duration::from_secs(10), ready.read_u8()).await??;

    let (a, _status_a) = prepare()?;
    let mut healthy = crate::action_cgroup::placement(move || {
        a.clone_with(Path::new("/"), report, None::<fn() -> io::Result<()>>)
    })
    .await??;
    tokio::time::timeout(Duration::from_secs(5), read_exec_report(errors)).await??;
    assert!(healthy.wait().await?.success());
    #[cfg(target_arch = "x86_64")]
    assert!(!blocked.is_finished());
    pending.cancel();
    let mut child = tokio::time::timeout(Duration::from_secs(5), blocked).await???;
    child.kill().await?;
    std::fs::remove_dir(leaf)
}

#[cfg(test)]
#[tokio::test]
async fn exec_error_does_not_wait_for_inherited_writer() -> io::Result<()> {
    use std::io::Write;

    let (reader, mut writer) = io::pipe()?;
    writer.write_all(&[&[EXEC][..], &libc::ENOENT.to_ne_bytes()].concat())?;
    let error = tokio::time::timeout(Duration::from_secs(1), read_exec_report(reader))
        .await?
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error.to_string().contains("execve launcher"));
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn inherited_writer_cannot_hold_exec_wait_forever() -> io::Result<()> {
    let (reader, _writer) = io::pipe()?;
    let pending = Arc::new(Pending::default());
    let error = spawn_with_timeout(
        pending.clone(),
        move || {
            pending.starting_clone();
            Ok::<_, io::Error>(((), reader))
        },
        Duration::from_millis(10),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(matches!(
        error
            .get_ref()
            .and_then(|e| e.downcast_ref::<PlacementError>()),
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

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delayed_exec_allows_input_io() -> io::Result<()> {
    use std::process::Command;
    use std::time::Instant;

    use crate::constants::MAX_BLOCKING_SPAWNS;

    async fn probe() -> Duration {
        let start = Instant::now();
        nativelink_util::fs::metadata(".").await.unwrap();
        start.elapsed()
    }

    // Stand in for pre-exec children without requiring delegated cgroups.
    // Each shell holds its error writer on stdout until the gate closes.
    let (gate, release) = io::pipe()?;
    let mut children = Vec::new();
    let mut readers = Vec::new();
    for _ in 0..MAX_BLOCKING_SPAWNS {
        let (reader, writer) = io::pipe()?;
        children.push(
            Command::new("/bin/sh")
                .args(["-c", "read -r gate; exec /bin/sh -c : >&-"])
                .stdin(gate.try_clone()?)
                .stdout(writer)
                .spawn()?,
        );
        readers.push(reader);
    }
    let _ = probe().await;
    let idle = probe().await;
    let (ready, mut started) = tokio::sync::mpsc::unbounded_channel();
    let mut launches = tokio::task::JoinSet::new();
    for reader in readers {
        let ready = ready.clone();
        launches.spawn(async move {
            spawn_and_wait(Default::default(), move || {
                launch(&REAPER, start_reaper, || {
                    ready.send(()).unwrap();
                    Ok::<_, io::Error>(((), reader))
                })
            })
            .await
        });
    }
    for _ in 0..MAX_BLOCKING_SPAWNS {
        started.recv().await.unwrap();
    }
    let loaded = probe().await;

    // Occupy the remaining slots in Tokio's default pool with unrelated work.
    let mut background = Vec::new();
    for _ in MAX_BLOCKING_SPAWNS..512 {
        let (stop, done) = std::sync::mpsc::channel::<()>();
        let ready = ready.clone();
        let job = nativelink_util::spawn_blocking!("other_work", move || {
            ready.send(()).unwrap();
            let _ = done.recv_timeout(Duration::from_secs(30));
        });
        background.push((stop, job));
    }
    for _ in &background {
        started.recv().await.unwrap();
    }
    let delay = Duration::from_secs(3);
    let (contended, ()) = tokio::join!(probe(), async {
        tokio::time::sleep(delay).await;
        drop(release);
    });
    eprintln!("metadata idle={idle:?} launches={loaded:?} launches+background={contended:?}");
    for (stop, job) in background {
        drop(stop);
        job.await?;
    }
    while let Some(result) = launches.join_next().await {
        result??;
    }
    for mut child in children {
        assert!(child.wait()?.success());
    }
    assert!(loaded < delay / 2 && contended < delay / 2);
    Ok(())
}
