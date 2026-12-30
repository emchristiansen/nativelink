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

//! Enter an action cgroup before any action code can fork.

mod spawn;
pub(crate) use spawn::spawn_and_wait;
pub use spawn::{Child, Launcher, PlacementError};
use std::collections::BTreeMap;
use std::ffi::{CString, OsStr, OsString};
use std::io::{self, BufReader, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::warn;

pub const SUBCOMMAND: &str = "__enter-cgroup";

const EXECUTE: u8 = 1;

/// The launcher argument that leaves the inherited out-of-memory score alone.
pub const INHERIT_OOM_SCORE: &str = "inherit";

pub use super::OomRank;

fn rank_argument(rank: OomRank) -> OsString {
    match rank {
        OomRank::Landing => crate::constants::LANDING_OOM_SCORE_ADJ.to_string().into(),
        OomRank::Ordinary => crate::constants::ORDINARY_OOM_SCORE_ADJ.to_string().into(),
    }
}

/// The worker passes the launcher a private socket in place of the action's null stdin.
/// This keeps the spawn free of descriptor hooks and diagnostics out of the action's output.
#[derive(Debug)]
pub struct Launch<'a> {
    leaf: &'a Path,
    status: tokio::net::UnixStream,
}

impl<'a> Launch<'a> {
    pub fn prepare(
        executable: &Path,
        leaf: &'a Path,
        rank: OomRank,
        program: &Path,
        args: &[&OsStr],
    ) -> io::Result<(Launcher, Self)> {
        let (worker, child) = UnixStream::pair()?;
        worker.set_nonblocking(true)?;
        let status = tokio::net::UnixStream::from_std(worker)?;
        let rank = rank_argument(rank);
        let argv = [
            executable.as_os_str(),
            OsStr::new(SUBCOMMAND),
            &rank,
            program.as_os_str(),
        ]
        .into_iter()
        .chain(args.iter().copied())
        .map(|arg| CString::new(arg.as_encoded_bytes()))
        .collect::<Result<_, _>>()?;
        let command = Launcher {
            leaf: leaf.to_owned(),
            argv,
            stdin: child,
        };
        Ok((command, Self { leaf, status }))
    }

    /// Release the launcher after setting the process group's nice value.
    /// The close-on-exec socket distinguishes an exec error from an action exit.
    pub async fn finish(mut self, environment: &BTreeMap<String, String>) -> io::Result<()> {
        self.prepare_release(environment).await?;
        self.release().await?;
        self.exec_result().await
    }

    // The launcher cannot exec until it receives the single release byte.
    pub(crate) async fn prepare_release(
        &mut self,
        environment: &BTreeMap<String, String>,
    ) -> io::Result<()> {
        let payload = serde_json::to_vec(environment)?;
        self.status.write_all(&payload).await?;
        let errno = self.status.read_i32().await?;
        if errno != 0 {
            // Never released: an action outside its group would escape the actions group's memory limit (J 23, n3355).
            let error = io::Error::from_raw_os_error(errno);
            warn!(%error, path = %self.leaf.display(), "Could not set action out-of-memory score");
            return Err(error);
        }
        Ok(())
    }

    pub(crate) async fn release(&mut self) -> io::Result<()> {
        self.status.write_u8(EXECUTE).await
    }

    // After release, neither a protocol error nor an actual exec error permits a retry.
    pub(crate) async fn exec_result(mut self) -> io::Result<()> {
        let mut failure = [0; 4];
        match self.status.read(&mut failure[..1]).await? {
            0 => Ok(()),
            _ => {
                self.status.read_exact(&mut failure[1..]).await?;
                Err(io::Error::from_raw_os_error(i32::from_be_bytes(failure)))
            }
        }
    }
}

/// Called by the server binary before runtime initialization.
/// The canonical executable and the requested argv[0] can differ.
pub fn enter(mut args: impl Iterator<Item = OsString>) -> io::Result<()> {
    let (Some(oom_score), Some(program), Some(argv0)) = (args.next(), args.next(), args.next())
    else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    // The duplicate is close-on-exec and survives replacing fd 0 with /dev/null.
    let mut status = UnixStream::from(io::stdin().as_fd().try_clone_to_owned()?);
    // Read one JSON object without waiting for EOF on the release channel.
    let mut input = BufReader::new(&status);
    let environment = BTreeMap::<String, String>::deserialize(
        &mut serde_json::Deserializer::from_reader(&mut input),
    )?;
    let result = if oom_score == INHERIT_OOM_SCORE {
        Ok(())
    } else {
        std::fs::OpenOptions::new()
            .write(true)
            .open("/proc/self/oom_score_adj")
            .and_then(|mut file| file.write_all(oom_score.as_encoded_bytes()))
    };
    let errno = result
        .err()
        .map_or(0, |e| e.raw_os_error().unwrap_or(libc::EIO));
    (&status).write_all(&errno.to_be_bytes())?;
    let mut release = [0];
    input.read_exact(&mut release)?;
    if release != [EXECUTE] {
        return Err(io::ErrorKind::InvalidData.into());
    }

    let error = Command::new(program)
        .env_clear()
        .envs(environment)
        .arg0(argv0)
        .args(args)
        .stdin(Stdio::null())
        .exec();
    status.write_all(&error.raw_os_error().unwrap_or(libc::EIO).to_be_bytes())?;
    Err(error)
}

#[cfg(test)]
pub(crate) fn scratch_leaf() -> io::Result<Option<std::path::PathBuf>> {
    // Explicit opt-in makes a missing delegation a hard failure on test hosts.
    if std::env::var_os("NATIVELINK_TEST_DELEGATED_CGROUP").is_none() {
        return Ok(None);
    }
    let membership = std::fs::read_to_string("/proc/self/cgroup")?;
    let relative = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
        .ok_or(io::ErrorKind::Unsupported)?;
    let parent = Path::new("/sys/fs/cgroup").join(relative);
    Ok(Some(
        tempfile::Builder::new()
            .prefix("nl-action-")
            .tempdir_in(parent)?
            .keep(),
    ))
}

#[cfg(test)]
#[tokio::test]
async fn born_in_delegated_leaf_before_exec() -> io::Result<()> {
    let Some(leaf) = scratch_leaf()? else {
        return Ok(());
    };
    let executable = which::which("true").expect("true on PATH");
    let (launcher, _status) = Launch::prepare(
        &executable,
        &leaf,
        OomRank::Landing,
        &executable,
        &[OsStr::new("true")],
    )?;
    // The first child hook runs after dup2/chdir/setpgid and before any
    // namespace setup, launcher code, loader or action can change membership.
    let mut child = launcher
        .spawn_with(Path::new("/"), || {
            let mut buf = [0_u8; 4096];
            // SAFETY: Only async-signal-safe calls on live, bounded storage.
            unsafe {
                let fd = libc::open(
                    c"/proc/self/cgroup".as_ptr(),
                    libc::O_RDONLY | libc::O_CLOEXEC,
                );
                if fd < 0 {
                    return Err(io::Error::last_os_error());
                }
                let n = libc::read(fd, buf.as_mut_ptr().cast(), buf.len());
                if n < 0 || libc::write(1, buf.as_ptr().cast(), n as usize) != n {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        })
        .await?;
    let mut membership = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut membership)
        .await?;
    let status = child.wait().await?;
    std::fs::remove_dir(&leaf)?;
    assert!(status.success());
    let relative = leaf.strip_prefix("/sys/fs/cgroup").unwrap();
    assert!(
        membership
            .lines()
            .any(|line| line == format!("0::/{}", relative.display())),
        "{membership}"
    );
    Ok(())
}

#[cfg(test)]
#[test]
fn grouped_namespace_launches_during_allocation() -> io::Result<()> {
    use std::sync::mpsc;
    use std::thread;

    // Use an independent watchdog in case the runtime stalls.
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
        let outcome = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let Some(leaf) = scratch_leaf()? else {
                    return Ok(());
                };
                let executable = which::which("true").expect("true on PATH");
                let mut stops = Vec::new();
                for _ in 0..2 {
                    let (stop, running) = mpsc::channel::<()>();
                    let (started, ready) = mpsc::channel();
                    thread::spawn(move || {
                        let mut blocks = Vec::new();
                        started.send(()).unwrap();
                        while running.try_recv() == Err(mpsc::TryRecvError::Empty) {
                            blocks.extend((1..128).map(|n| vec![0u8; n * 32]));
                            core::hint::black_box(&blocks);
                            blocks.clear();
                        }
                    });
                    ready.recv().unwrap();
                    stops.push(stop);
                }
                for _ in 0..16 {
                    let (launcher, _status) = Launch::prepare(
                        &executable,
                        &leaf,
                        OomRank::Landing,
                        &executable,
                        &[OsStr::new("true")],
                    )?;
                    let mut child = launcher
                        .spawn_with(Path::new("/"), || {
                            crate::namespace_utils::configure_namespace(false, None, c"/", c"/")
                        })
                        .await?;
                    assert!(child.wait().await?.success());
                }
                std::fs::remove_dir(leaf)
            });
        done.send(outcome).unwrap();
    });
    result
        .recv_timeout(core::time::Duration::from_secs(120))
        .expect("grouped namespace launch stalled or panicked")
}

#[cfg(test)]
#[test]
#[ignore = "subprocess for unreleased_launcher_does_not_delay_exec_eof"]
fn release_waiter() -> io::Result<()> {
    // Run the real launcher protocol in a fresh image of this test binary.
    // Ordinary test runs have no control socket on stdin.
    if std::env::args_os().next().as_deref() == Some(OsStr::new("/proc/self/exe")) {
        enter(
            [INHERIT_OOM_SCORE, "/bin/sh", "sh", "-c", ":"]
                .into_iter()
                .map(OsString::from),
        )?;
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn unreleased_launcher_does_not_delay_exec_eof() -> io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};

    use futures::future::try_join_all;

    async fn release(
        (mut child, mut launch, _): (Child, Launch<'_>, Duration),
    ) -> io::Result<Duration> {
        let start = Instant::now();
        launch.release().await?;
        launch.exec_result().await?;
        let elapsed = start.elapsed();
        assert!(child.wait().await?.success());
        Ok(elapsed)
    }

    let Some(leaf) = scratch_leaf()? else {
        return Ok(());
    };
    for count in [64, 384] {
        // Force the overlap that normally depends on blocking-pool scheduling.
        // The first clone inherits every later launch's error writer.
        let mut pending = Vec::new();
        for _ in 0..count {
            let (mut command, mut launch) = Launch::prepare(
                Path::new("/proc/self/exe"),
                &leaf,
                OomRank::Landing,
                Path::new("/bin/sh"),
                &[],
            )?;
            command.argv.truncate(1);
            command.argv.push(CString::new("--exact")?);
            command.argv.push(CString::new("--ignored")?);
            command.argv.push(CString::new("--test-threads=1")?);
            command
                .argv
                .push(CString::new("action_cgroup::launcher::release_waiter")?);
            let (errors, report) = io::pipe()?;
            for fd in [
                errors.as_raw_fd(),
                report.as_raw_fd(),
                command.stdin.as_raw_fd(),
            ] {
                // SAFETY: These owned descriptors remain live through the query.
                let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
                assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
            }
            pending.push(async move {
                let start = Instant::now();
                let child = spawn_and_wait(move || {
                    let child = command.clone_with(Path::new("/"), report, || Ok(()))?;
                    Ok::<_, io::Error>((child, errors))
                })
                .await?;
                let elapsed = start.elapsed();
                launch.prepare_release(&BTreeMap::new()).await?;
                Ok::<_, io::Error>((child, launch, elapsed))
            });
        }

        let run = async {
            let (mut held, gate, first) = pending.pop().unwrap().await?;
            let ready = try_join_all(pending).await?;
            let spawn_max = ready.iter().map(|item| item.2).max().unwrap().max(first);
            assert!(held.try_wait()?.is_none());
            let mut times = try_join_all(ready.into_iter().map(release)).await?;
            assert!(held.try_wait()?.is_none());
            times.push(release((held, gate, first)).await?);
            times.sort_unstable();
            eprintln!(
                "n={count} spawn-to-EOF max={spawn_max:?} release-to-EOF p50={:?} max={:?}",
                times[count / 2],
                times[count - 1],
            );
            Ok::<_, io::Error>(())
        };
        tokio::time::timeout(crate::constants::LAUNCHER_EXEC_TIMEOUT, run).await??;
    }
    std::fs::remove_dir(leaf)
}
