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
use std::path::Path;
use std::process::Stdio;

use nativelink_macro::nativelink_test;
use nativelink_util::common::make_temp_path;
use nativelink_worker::action_cgroup::{ActionCgroup, launcher::Launch};
use nativelink_worker::constants::BELOW_LANDING_NICE;
use tokio::io::AsyncReadExt;

const SERVER: &str = env!("CARGO_BIN_EXE_nativelink");

fn group() -> ActionCgroup {
    let dir = make_temp_path("actions");
    std::fs::create_dir_all(&dir).unwrap();
    ActionCgroup::create_in_actions_dir(Path::new(&dir), "test").unwrap()
}

#[nativelink_test]
async fn enters_before_exec_and_preserves_the_action_process() -> io::Result<()> {
    let mut group = group();
    let procs = group.path().join("cgroup.procs");
    std::fs::write(&procs, [])?;
    let script = r#"
        read -r moved < cgroup.procs || exit 1
        test "$moved" = 0 || exit 2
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
    let cwd = group.path().to_owned();
    let (mut command, launch) =
        Launch::prepare(Path::new(SERVER), &mut group, Path::new("/bin/sh"), &args)?;
    let child = command
        .current_dir(cwd)
        .process_group(0)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    drop(command);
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
    let output = child.wait_with_output().await?;
    assert!(group.is_attached());
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty());
    let mut expected = format!("{pid} {pid} {BELOW_LANDING_NICE}\n").into_bytes();
    for arg in args {
        expected.extend_from_slice(arg.as_bytes());
        expected.push(0);
    }
    expected.extend_from_slice(format!("PATH={path}\0").as_bytes());
    assert_eq!(output.stdout, expected);
    std::fs::remove_file(procs)?;
    Ok(())
}

#[nativelink_test]
async fn failed_move_runs_action_without_claiming_usage_or_changing_stderr() -> io::Result<()> {
    let mut group = group();
    let args = ["sh", "-c", r#"printf %s "$RESULT" >&2; exit 17"#].map(OsStr::new);
    let (mut command, launch) =
        Launch::prepare(Path::new(SERVER), &mut group, Path::new("/bin/sh"), &args)?;
    let child = command.stderr(Stdio::piped()).spawn()?;
    drop(command);
    launch
        .finish(&BTreeMap::from([("RESULT".into(), "action".into())]))
        .await?;
    let output = child.wait_with_output().await?;
    assert_eq!(output.status.code(), Some(17));
    assert_eq!(output.stderr, b"action");
    assert!(!group.is_attached());
    assert_eq!(group.read_usage(), None);
    Ok(())
}

#[nativelink_test]
async fn losing_the_worker_before_release_cannot_start_the_action() -> io::Result<()> {
    use std::io::{Read, Write};
    use std::net::Shutdown;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    let group = group();
    let procs = group.path().join("cgroup.procs");
    std::fs::write(&procs, [])?;
    let (mut worker, launcher) = UnixStream::pair()?;
    let child = tokio::process::Command::new(SERVER)
        .env_clear()
        .current_dir(group.path())
        .arg(nativelink_worker::action_cgroup::launcher::SUBCOMMAND)
        .arg(&procs)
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
    assert!(!group.path().join("ran").try_exists()?);
    std::fs::remove_file(procs)?;
    Ok(())
}

#[nativelink_test]
async fn missing_executable_is_a_spawn_error() -> io::Result<()> {
    let mut group = group();
    let (mut command, launch) = Launch::prepare(
        Path::new(SERVER),
        &mut group,
        Path::new("/no/such/action"),
        &[OsStr::new("action")],
    )?;
    let mut child = command.stderr(Stdio::null()).spawn()?;
    drop(command);
    assert_eq!(
        launch.finish(&BTreeMap::new()).await.unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(!child.wait().await?.success());
    Ok(())
}

#[nativelink_test]
async fn drop_kills_the_execed_action() -> io::Result<()> {
    let mut group = group();
    let args = ["sh", "-c", "printf x; exec sleep 300"].map(OsStr::new);
    let (mut command, launch) =
        Launch::prepare(Path::new(SERVER), &mut group, Path::new("/bin/sh"), &args)?;
    let mut child = command
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0)
        .spawn()?;
    drop(command);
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
async fn preload_runs_once_after_the_move_with_the_action_environment() -> io::Result<()> {
    let mut group = group();
    let cwd = group.path().to_owned();
    let procs = cwd.join("cgroup.procs");
    let library = cwd.join("observe.so");
    let source = cwd.join("observe.c");
    std::fs::write(&procs, [])?;
    std::fs::write(
        &source,
        r#"
#include <stdio.h>
#include <stdlib.h>
__attribute__((constructor)) static void observe(void) {
    FILE *procs = fopen("cgroup.procs", "r");
    int moved = procs ? fgetc(procs) : EOF;
    if (procs) fclose(procs);
    const char *value = getenv("OBSERVE_VALUE");
    fprintf(stderr, "%c:%s\n", moved == EOF ? '?' : moved, value ? value : "missing");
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
    let (mut command, launch) =
        Launch::prepare(Path::new(SERVER), &mut group, Path::new("/bin/sh"), &args)?;
    let child = command.current_dir(&cwd).stderr(Stdio::piped()).spawn()?;
    drop(command);
    launch.finish(&environment).await?;
    let output = child.wait_with_output().await?;
    assert!(output.status.success(), "{output:?}");
    assert!(group.is_attached());
    assert_eq!(output.stderr, b"0:requested=value\n");
    for path in [source, library, procs] {
        std::fs::remove_file(path)?;
    }
    Ok(())
}
