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

//! The only writable descriptor for an executable input belongs to a short-lived child.
//! A cloned action launcher can retain even close-on-exec descriptors until it calls `close_range`.

use core::fmt;
use std::env;
use std::fs::{File, OpenOptions, Permissions};
use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};

use nativelink_util::owned_child::OwnedChild;

use crate::durability::DurabilityBarrier;

pub const SUBCOMMAND: &str = "__nativelink_write_executable_copy";
const DEST: &str = "NATIVELINK_COPY_DEST";
const MODE: &str = "NATIVELINK_COPY_MODE";
const SIZE: &str = "NATIVELINK_COPY_SIZE";
const EXCLUSIVE: &str = "NATIVELINK_COPY_EXCLUSIVE";

#[derive(Debug)]
struct HelperExit(ExitStatus);

impl fmt::Display for HelperExit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Executable copy helper exited with {}", self.0)
    }
}

impl core::error::Error for HelperExit {}

// Rust panics exit with 101 and NativeLink's abort handler exits with 134.
// Neither exit establishes a filesystem error.
fn is_errno(code: i32) -> bool {
    (1..=254).contains(&code) && !matches!(code, 101 | 134)
}

fn check_exit(status: ExitStatus) -> io::Result<()> {
    match status.code() {
        Some(0) => Ok(()),
        Some(errno) if is_errno(errno) => Err(io::Error::from_raw_os_error(errno)),
        _ => Err(io::Error::other(HelperExit(status))),
    }
}

/// Pass the open CAS file as stdin so a rename cannot change the source.
/// A directory cache can also supply a blob from a store without local files.
#[derive(Debug)]
pub enum Input<'a> {
    File(File),
    Bytes(&'a [u8]),
}

impl Input<'_> {
    pub fn write_to(self, dest: &Path, mode: u32) -> io::Result<()> {
        self.run(dest, mode, false)?;
        // A binary missing the private dispatch may exit successfully without copying.
        dest.metadata().map(|_| ())
    }

    pub(crate) fn create_variant(src: File, dest: &Path) -> io::Result<()> {
        Self::File(src).run(dest, 0o555, true)
    }

    fn run(self, dest: &Path, mode: u32, exclusive: bool) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        let mut command = Command::new("/proc/self/exe");
        #[cfg(not(target_os = "linux"))]
        let mut command = Command::new(env::current_exe()?);

        command
            .arg(SUBCOMMAND)
            .env(DEST, dest)
            .env(MODE, mode.to_string())
            .env(EXCLUSIVE, if exclusive { "1" } else { "0" })
            .stdout(Stdio::null());
        let data = match self {
            Self::File(file) => {
                command.stdin(file).env_remove(SIZE);
                None
            }
            Self::Bytes(bytes) => {
                // A concurrent clone can inherit a pipe writer, so the helper reads an exact length.
                command
                    .stdin(Stdio::piped())
                    .env(SIZE, bytes.len().to_string());
                Some(bytes)
            }
        };
        let mut child = command.spawn()?;
        let _owned = OwnedChild::new(Some(child.id()));
        let sent = data.map_or(Ok(()), |bytes| {
            child.stdin.take().expect("piped input").write_all(bytes)
        });
        // Collect the child even on EPIPE, preserving the original filesystem error.
        check_exit(child.wait()?)?;
        sent
    }
}

/// Dispatch before starting the runtime or any threads that can launch children.
pub fn enter() -> ! {
    match write_input() {
        Ok(()) => std::process::exit(0),
        Err(err) => {
            // Use 255 for errors that have no unambiguous one-byte representation.
            let code = err
                .raw_os_error()
                .filter(|&code| is_errno(code))
                .unwrap_or(255);
            std::process::exit(code);
        }
    }
}

fn number(key: &str) -> io::Result<u64> {
    env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

fn write_input() -> io::Result<()> {
    let dest = env::var_os(DEST).ok_or(io::ErrorKind::InvalidInput)?;
    let mode = u32::try_from(number(MODE)?).map_err(|_| io::ErrorKind::InvalidInput)?;
    let exclusive = number(EXCLUSIVE)? != 0;
    let size = env::var_os(SIZE).map(|_| number(SIZE)).transpose()?;
    let mut src = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .create_new(exclusive)
        .truncate(true)
        .mode(0o600)
        .open(&dest)?;
    let write = || -> io::Result<()> {
        if let Some(size) = size {
            if io::copy(&mut src.take(size), &mut file)? != size {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        } else {
            io::copy(&mut src, &mut file)?;
        }
        file.set_permissions(Permissions::from_mode(mode))?;
        DurabilityBarrier::sync_for_publish(&file)
    };
    let result = write();
    if exclusive && result.is_err() {
        drop(std::fs::remove_file(dest));
    }
    result
}

/// Libtest owns main in each test binary.
/// The same private subcommand selects just this entry point on re-exec.
#[doc(hidden)]
#[macro_export]
macro_rules! executable_copy_test_entry {
    () => {
        #[test]
        fn __nativelink_write_executable_copy() {
            if std::env::args_os().nth(1).as_deref()
                == Some(std::ffi::OsStr::new($crate::executable_copy::SUBCOMMAND))
                && std::env::var_os("NATIVELINK_COPY_DEST").is_some()
            {
                $crate::executable_copy::enter();
            }
        }
    };
}

#[cfg(test)]
crate::executable_copy_test_entry!();

#[cfg(test)]
#[test]
fn panic_and_abort_are_helper_failures() {
    use std::os::unix::process::ExitStatusExt;

    for code in [101, 134] {
        let status = ExitStatus::from_raw(code << 8);
        let error = check_exit(status).unwrap_err();
        assert_eq!(error.raw_os_error(), None);
        assert_eq!(error.downcast::<HelperExit>().unwrap().0, status);
    }
}

#[cfg(test)]
#[test]
fn exclusive_copy_preserves_existing_file_and_errno() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("variant.tmp");
    std::fs::write(&path, b"keep")?;
    let error = Input::create_variant(File::open(&path)?, &path).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&path)?, b"keep");
    Ok(())
}

#[cfg(test)]
#[test]
fn byte_copy_preserves_binary_data_and_non_utf8_paths() -> io::Result<()> {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempfile::tempdir()?;
    let data = [0, 1, 255, 10].repeat(128 * 1024);
    let dest = dir.path().join("file with spaces");
    Input::Bytes(&data).write_to(&dest, 0o555)?;
    assert_eq!(std::fs::read(&dest)?, data);
    assert_eq!(dest.metadata()?.permissions().mode() & 0o777, 0o555);

    // Some filesystems require UTF-8, in which case the helper must return the same errno.
    let raw = dir.path().join(OsStr::from_bytes(b"file\xff"));
    let direct = std::fs::write(&raw, b"");
    let copy = Input::Bytes(&data).write_to(&raw, 0o555);
    if let Err(error) = direct {
        assert_eq!(copy.unwrap_err().raw_os_error(), error.raw_os_error());
    } else {
        copy?;
        assert_eq!(std::fs::read(raw)?, data);
    }
    Ok(())
}
