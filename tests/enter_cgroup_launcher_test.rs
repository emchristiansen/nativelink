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

#![cfg(target_os = "linux")]

use core::time::Duration;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use nativelink_macro::nativelink_test;
use nativelink_util::common::make_temp_path;
use nativelink_worker::action_cgroup::launcher::{Launch, OomRank};
use nativelink_worker::constants::BELOW_LANDING_NICE;
use tokio::io::AsyncReadExt;

const SERVER: &str = env!("CARGO_BIN_EXE_nativelink");

fn work_dir() -> PathBuf {
    let leaf = PathBuf::from(make_temp_path("actions")).join("shared");
    std::fs::create_dir_all(&leaf).unwrap();
    leaf
}

struct Leaf(PathBuf);

impl std::ops::Deref for Leaf {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Leaf {
    fn drop(&mut self) {
        std::fs::remove_dir(&self.0).unwrap();
    }
}

// Run with NATIVELINK_TEST_DELEGATED_CGROUP=1 on a delegated v2 host.
// Once requested, any setup or placement failure must fail the test.
fn shared_leaf() -> io::Result<Option<Leaf>> {
    if std::env::var_os("NATIVELINK_TEST_DELEGATED_CGROUP").is_none() {
        return Ok(None);
    }
    let membership = std::fs::read_to_string("/proc/self/cgroup")?;
    let relative = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
        .ok_or(io::ErrorKind::Unsupported)?;
    let leaf = Path::new("/sys/fs/cgroup")
        .join(relative)
        .join(format!("nl-test-{}", rand::random::<u64>()));
    std::fs::create_dir(&leaf)?;
    Ok(Some(Leaf(leaf)))
}

async fn output(
    mut child: nativelink_worker::action_cgroup::launcher::Child,
) -> io::Result<std::process::Output> {
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut out = child.stdout.take().unwrap();
    let mut err = child.stderr.take().unwrap();
    let (status, _, _) = tokio::try_join!(
        child.wait(),
        out.read_to_end(&mut stdout),
        err.read_to_end(&mut stderr)
    )?;
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

#[nativelink_test]
async fn enters_before_exec_and_preserves_the_action_process() -> io::Result<()> {
    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };
    let script = r#"
        read -r pid < cgroup.procs && test "$pid" = "$$" || exit 1
        read -r stat < /proc/self/stat
        set -- ${stat##*) }
        printf '%s %s %s\n' "$$" "$3" "${17}"
        cat /proc/$$/cmdline /proc/$$/environ
        test "$(readlink /proc/$$/fd/0)" = /dev/null
    "#;
    let args = [
        OsStr::new("sh"),
        OsStr::new("-c"),
        OsStr::new(script),
        OsStr::new("--"),
        OsStr::new(""),
        OsStr::from_bytes(b"a b\xff"),
    ];
    let path = std::env::var("PATH").unwrap();
    let (command, launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/bin/sh"),
        &args,
    )?;
    let child = command.spawn(&leaf).await?;
    let pid = child.id().unwrap();
    unsafe extern "C" {
        fn setpriority(which: i32, who: u32, prio: i32) -> i32;
    }
    // SAFETY: process_group(0) made this child the leader of its own process group.
    let result = unsafe { setpriority(1, pid, BELOW_LANDING_NICE) };
    assert_eq!(result, 0);
    launch
        .finish(&BTreeMap::from([("PATH".into(), path.clone())]))
        .await?;
    let output = output(child).await?;
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty());
    let mut expected = format!("{pid} {pid} {BELOW_LANDING_NICE}\n").into_bytes();
    for arg in args {
        expected.extend_from_slice(arg.as_bytes());
        expected.push(0);
    }
    expected.extend_from_slice(format!("PATH={path}\0").as_bytes());
    assert_eq!(output.stdout, expected);

    Ok(())
}

#[nativelink_test]
async fn successive_launches_use_one_shared_leaf() -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };
    let before = std::fs::metadata(&*leaf)?;
    let entries = std::fs::read_dir(&*leaf)?.count();
    for _ in 0..2 {
        let args = [
            "sh",
            "-c",
            r#"read -r pid < cgroup.procs && test "$pid" = "$$""#,
        ]
        .map(OsStr::new);
        let (command, launch) = Launch::prepare(
            Path::new(SERVER),
            &leaf,
            OomRank::Landing,
            Path::new("/bin/sh"),
            &args,
        )?;
        let mut child = command.spawn(&leaf).await?;
        launch.finish(&BTreeMap::new()).await?;
        assert!(child.wait().await?.success());
        let after = std::fs::metadata(&*leaf)?;
        assert_eq!(after.ino(), before.ino());
        assert_eq!(after.modified()?, before.modified()?);
        assert_eq!(std::fs::read_dir(&*leaf)?.count(), entries);
    }
    Ok(())
}

#[nativelink_test]
async fn refused_clone_never_runs_the_action() -> io::Result<()> {
    use nativelink_worker::action_cgroup::launcher::PlacementError;
    let leaf = work_dir();
    let args = ["sh", "-c", "echo started > ran"].map(OsStr::new);
    let (command, _launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/bin/sh"),
        &args,
    )?;
    let error = command.spawn(&leaf).await.unwrap_err();
    let Some(PlacementError::Clone { leaf: path, source }) =
        error.get_ref().and_then(|e| e.downcast_ref())
    else {
        panic!("expected clone refusal, got {error:?}")
    };
    assert_eq!(path, &leaf);
    assert!(source.raw_os_error().is_some());
    assert!(!leaf.join("ran").try_exists()?);
    Ok(())
}

#[nativelink_test]
async fn losing_the_worker_before_release_cannot_start_the_action() -> io::Result<()> {
    use std::io::{Read, Write};
    use std::net::Shutdown;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    let leaf = work_dir();
    let procs = leaf.join("cgroup.procs");
    std::fs::write(&procs, [])?;
    let (mut worker, launcher) = UnixStream::pair()?;
    let child = tokio::process::Command::new(SERVER)
        .env_clear()
        .current_dir(&leaf)
        .arg(nativelink_worker::action_cgroup::launcher::SUBCOMMAND)
        .arg(nativelink_worker::action_cgroup::launcher::INHERIT_OOM_SCORE)
        .args(["/bin/sh", "sh", "-c", "echo started > ran"])
        .stdin(OwnedFd::from(launcher))
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    worker.write_all(b"{}")?;
    worker.shutdown(Shutdown::Write)?;
    let output = child.wait_with_output().await?;
    let mut status = [0; 4];
    worker.read_exact(&mut status)?;
    assert_eq!(i32::from_be_bytes(status), 0);
    assert!(!output.status.success());
    assert!(!leaf.join("ran").try_exists()?);
    assert!(std::fs::read(&procs)?.is_empty());
    std::fs::remove_file(procs)?;
    Ok(())
}

#[nativelink_test]
async fn missing_executable_is_a_spawn_error() -> io::Result<()> {
    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };
    let (command, launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/no/such/action"),
        &[OsStr::new("action")],
    )?;
    let mut child = command.spawn(&leaf).await?;
    assert_eq!(
        launch.finish(&BTreeMap::new()).await.unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(!child.wait().await?.success());
    Ok(())
}

#[nativelink_test]
async fn drop_kills_the_execed_action() -> io::Result<()> {
    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };

    let args = ["sh", "-c", "printf x; exec sleep 300"].map(OsStr::new);
    let (command, launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/bin/sh"),
        &args,
    )?;
    let mut child = command.spawn(&leaf).await?;
    launch
        .finish(&BTreeMap::from([(
            "PATH".into(),
            std::env::var("PATH").unwrap(),
        )]))
        .await?;
    let mut output = child.stdout.take().unwrap();
    assert_eq!(output.read_u8().await?, b'x');
    drop(child);
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(60), output.read(&mut byte)).await??,
        0
    );
    Ok(())
}

// A static launcher cannot expose the pre-main loader race.
#[cfg(not(target_feature = "crt-static"))]
#[nativelink_test]
async fn preload_runs_once_in_the_leaf_with_the_action_environment() -> io::Result<()> {
    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };
    let dir = work_dir();
    let library = dir.join("observe.so");
    let source = dir.join("observe.c");
    std::fs::write(
        &source,
        r#"
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
__attribute__((constructor)) static void observe(void) {
    FILE *procs = fopen("cgroup.procs", "r");
    int moved = 0;
    long pid;
    while (procs && fscanf(procs, "%ld", &pid) == 1) if (pid == getpid()) moved = 1;
    if (procs) fclose(procs);
    const char *value = getenv("OBSERVE_VALUE");
    fprintf(stderr, "%c:%s\n", moved ? 'Y' : 'N', value ? value : "missing");
}
"#,
    )?;
    let compiled = std::process::Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&library)
        .arg(&source)
        .output()?;
    assert!(compiled.status.success(), "{compiled:?}");
    let environment = BTreeMap::from([
        ("LD_PRELOAD".into(), library.to_str().unwrap().to_owned()),
        ("OBSERVE_VALUE".into(), "requested=value".into()),
    ]);
    let args = ["sh", "-c", ":"].map(OsStr::new);
    let (command, launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/bin/sh"),
        &args,
    )?;
    let child = command.spawn(&leaf).await?;
    launch.finish(&environment).await?;
    let output = output(child).await?;
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stderr, b"Y:requested=value\n");
    for path in [source, library] {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

#[nativelink_test]
async fn ordinary_actions_rank_first_and_landing_last() -> io::Result<()> {
    for (rank, expected) in [
        (
            OomRank::Ordinary,
            format!("{}\n", nativelink_worker::constants::ORDINARY_OOM_SCORE_ADJ),
        ),
        (
            OomRank::Landing,
            format!("{}\n", nativelink_worker::constants::LANDING_OOM_SCORE_ADJ),
        ),
    ] {
        let Some(leaf) = shared_leaf()? else {
            return Ok(());
        };

        let args = [
            OsStr::new("sh"),
            OsStr::new("-c"),
            OsStr::new("read -r score < /proc/self/oom_score_adj; printf '%s\\n' \"$score\""),
        ];
        let (command, launch) =
            Launch::prepare(Path::new(SERVER), &leaf, rank, Path::new("/bin/sh"), &args)?;
        let child = command.spawn(&leaf).await?;
        launch.finish(&BTreeMap::new()).await?;
        let output = output(child).await?;
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            expected,
            "{rank:?}"
        );
    }
    Ok(())
}

#[nativelink_test]
async fn spawn_never_opens_cgroup_procs_for_writing() -> io::Result<()> {
    use std::ffi::CString;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd};
    unsafe extern "C" {
        fn inotify_init1(flags: i32) -> i32;
        fn inotify_add_watch(fd: i32, path: *const core::ffi::c_char, mask: u32) -> i32;
    }
    let Some(leaf) = shared_leaf()? else {
        return Ok(());
    };
    let path = CString::new(leaf.join("cgroup.procs").as_os_str().as_bytes())?;
    // SAFETY: Linux IN_NONBLOCK | IN_CLOEXEC. The returned fd has one owner.
    let fd = unsafe { inotify_init1(0o4000 | 0o2000000) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: inotify_init1 succeeded and transfers ownership.
    let mut events = unsafe { std::fs::File::from_raw_fd(fd) };
    const IN_CLOSE_WRITE: u32 = 8;
    // SAFETY: path is NUL terminated and the descriptor is live.
    if unsafe { inotify_add_watch(events.as_raw_fd(), path.as_ptr(), IN_CLOSE_WRITE) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let (command, launch) = Launch::prepare(
        Path::new(SERVER),
        &leaf,
        OomRank::Landing,
        Path::new("/bin/sh"),
        &["sh", "-c", ":"].map(OsStr::new),
    )?;
    let mut child = command.spawn(&leaf).await?;
    launch.finish(&BTreeMap::new()).await?;
    assert!(child.wait().await?.success());
    let mut buf = [0; 256];
    assert_eq!(
        events.read(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    // Positive control: opening and closing without migrating any process
    // must still be visible through this cgroup filesystem's watch.
    drop(
        std::fs::OpenOptions::new()
            .write(true)
            .open(leaf.join("cgroup.procs"))?,
    );
    assert!(events.read(&mut buf)? > 0);
    Ok(())
}

// Exercise the launcher protocol independently of the worker's clone3 placement.
#[nativelink_test]
async fn launcher_preserves_arguments_environment_and_exec_errors_without_delegation()
-> io::Result<()> {
    use std::io::{Read, Write};
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    use nativelink_worker::action_cgroup::launcher::{INHERIT_OOM_SCORE, SUBCOMMAND};

    let dir = work_dir();
    for program in ["/bin/sh", "/no/such/action"] {
        let (mut worker, launcher) = UnixStream::pair()?;
        let child = tokio::process::Command::new(SERVER)
            .env_clear()
            .current_dir(&dir)
            .args([SUBCOMMAND, INHERIT_OOM_SCORE, program, "sh", "-c"])
            .arg(r#"printf '%s:%s' "$ACTION" "$1"; test /proc/self/fd/0 -ef /dev/null"#)
            .arg("--")
            .arg(OsStr::from_bytes(b"a b\xff"))
            .stdin(OwnedFd::from(launcher))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        worker.write_all(br#"{"ACTION":"requested"}"#)?;
        let mut status = [0; 4];
        worker.read_exact(&mut status)?;
        assert_eq!(i32::from_be_bytes(status), 0);
        worker.write_all(&[1])?;
        let output = child.wait_with_output().await?;
        if program == "/bin/sh" {
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, b"requested:a b\xff");
            assert_eq!(worker.read(&mut status)?, 0);
        } else {
            assert!(!output.status.success());
            worker.read_exact(&mut status)?;
            assert_eq!(
                io::Error::from_raw_os_error(i32::from_be_bytes(status)).kind(),
                io::ErrorKind::NotFound
            );
        }
    }
    Ok(())
}
