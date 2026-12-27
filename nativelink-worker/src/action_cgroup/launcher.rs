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

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io::{self, BufReader, Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::warn;

pub const SUBCOMMAND: &str = "__enter-cgroup";

const EXECUTE: u8 = 1;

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
        program: &Path,
        args: &[&OsStr],
    ) -> io::Result<(tokio::process::Command, Self)> {
        let (worker, child) = UnixStream::pair()?;
        worker.set_nonblocking(true)?;
        let status = tokio::net::UnixStream::from_std(worker)?;
        let mut command = tokio::process::Command::new(executable);
        command
            // Even the dynamic loader must run without action-controlled variables.
            .env_clear()
            .arg(SUBCOMMAND)
            .arg(leaf.join("cgroup.procs"))
            .arg(program)
            .args(args)
            .stdin(OwnedFd::from(child));
        Ok((command, Self { leaf, status }))
    }

    /// Release the launcher after setting the process group's nice value.
    /// The close-on-exec socket distinguishes an exec error from an action exit.
    pub async fn finish(mut self, environment: &BTreeMap<String, String>) -> io::Result<()> {
        self.release(environment).await?;
        self.exec_result().await
    }

    // The launcher cannot exec until it receives the single release byte.
    // False means it continued outside the requested leaf.
    pub(crate) async fn release(
        &mut self,
        environment: &BTreeMap<String, String>,
    ) -> io::Result<bool> {
        let payload = serde_json::to_vec(environment)?;
        self.status.write_all(&payload).await?;
        let errno = self.status.read_i32().await?;
        self.status.write_u8(EXECUTE).await?;
        if errno != 0 {
            let error = io::Error::from_raw_os_error(errno);
            warn!(%error, path = %self.leaf.display(), "Could not enter action cgroup, continuing");
        }
        Ok(errno == 0)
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
    let (Some(procs), Some(program), Some(argv0)) = (args.next(), args.next(), args.next()) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    // The duplicate is close-on-exec and survives replacing fd 0 with /dev/null.
    let mut status = UnixStream::from(io::stdin().as_fd().try_clone_to_owned()?);
    // Read one JSON object without waiting for EOF on the release channel.
    let mut input = BufReader::new(&status);
    let environment = BTreeMap::<String, String>::deserialize(
        &mut serde_json::Deserializer::from_reader(&mut input),
    )?;
    let result = std::fs::OpenOptions::new()
        .write(true)
        .open(&procs)
        .and_then(|mut file| file.write_all(b"0\n"));
    if result.is_ok()
        && Path::new(&procs).parent().and_then(Path::file_name)
            == Some(OsStr::new(super::ACTIONS_LEAF_NAME))
    {
        // Only the launcher changes its own score. The action inherits it on exec.
        raise_shared_oom_score(Path::new("/proc/self/oom_score_adj"));
    }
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

// Best effort, like entering the leaf. Leave an unreadable or higher score alone.
fn raise_shared_oom_score(path: &Path) {
    if let Ok(text) = std::fs::read_to_string(path)
        && let Ok(score) = text.trim().parse::<i32>()
        && score < 300
    {
        drop(std::fs::write(path, "300\n"));
    }
}

#[test]
fn shared_oom_score_only_increases() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("oom_score_adj");
    for (before, after) in [("-100", "300"), ("300", "300"), ("500", "500"), ("?", "?")] {
        std::fs::write(&file, before).unwrap();
        raise_shared_oom_score(&file);
        assert_eq!(std::fs::read_to_string(&file).unwrap().trim(), after);
    }
}
