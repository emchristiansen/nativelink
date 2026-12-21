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

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use futures::future::BoxFuture;
use nativelink_config::cas_server::ReadonlyInput;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_proto::build::bazel::remote::execution::v2::{Command, Directory};
use nativelink_store::ac_utils::get_and_decode_digest;
use nativelink_store::fast_slow_store::FastSlowStore;
use nativelink_util::common::DigestInfo;
use parking_lot::Mutex;
use tracing::debug;

use crate::directory_cache::{DigestLease, DirectoryCache, PreparedDirectory};

/// A selection path component that matches any one name.
const WILDCARD: &str = "*";

/// Selected immutable input subtrees and their cache pins for one action.
/// Pins remain held through cleanup, including after cancelled preparation.
#[derive(Debug)]
pub struct InputMounts {
    cache: Arc<DirectoryCache>,
    /// The same command-compatible selections drive the CAS probe and the input walk.
    pub(crate) paths: Vec<String>,
    root: PathBuf,
    /// Whether a selected subtree is exposed as a symlink to its cache entry
    /// (the directory cache seals its entries) rather than as a bind mount.
    symlinks: bool,
    prepared: Mutex<Vec<(PathBuf, PreparedDirectory)>>,
}

/// How the input walk materializes one directory.
#[derive(Debug, PartialEq, Eq)]
pub enum Selection {
    /// Not selected: materialize it the ordinary way.
    Ordinary,
    /// Selected for a bind mount: leave an empty mount point.
    MountPoint,
    /// Selected for a symlink: create a symlink to this prepared tree.
    Symlink(PathBuf),
}

/// Flatten all groups at startup for overlap validation, or just the groups
/// admitted by this command at execution time.
pub(crate) fn selected_paths(
    selections: &[ReadonlyInput],
    command: Option<&Command>,
) -> Vec<String> {
    let mut result = Vec::new();
    for selection in selections {
        match selection {
            ReadonlyInput::Path(path) => result.push(path.clone()),
            ReadonlyInput::ForCommand { arguments, paths } => {
                if command.is_none_or(|cmd| matches_arguments(arguments, &cmd.arguments)) {
                    result.extend_from_slice(paths);
                }
            }
        }
    }
    result
}

fn matches_arguments(prefix: &[Option<String>], args: &[String]) -> bool {
    prefix.len() <= args.len()
        && prefix.iter().zip(args).all(|(expected, actual)| {
            expected.as_ref().is_none_or(|expected| {
                let mut parts = actual.split('/');
                expected.split('/').all(|part| {
                    parts.next().is_some_and(|value| {
                        if part == WILDCARD {
                            !matches!(value, "" | "." | "..")
                        } else {
                            part == value
                        }
                    })
                }) && parts.next().is_none()
            })
        })
}

/// Validates that mount paths are canonical, nonempty, and non-overlapping.
/// Paths are relative to the action input root. Mounting the whole root would
/// prevent the action from creating outputs. A `*` component matches any one
/// name, so two paths overlap when one's components match a prefix of the
/// other's.
pub fn validate_paths(paths: &[String]) -> Result<(), Error> {
    for (i, path) in paths.iter().enumerate() {
        if !is_canonical_relative(path)
            || paths[..i].iter().any(|other| patterns_overlap(path, other))
        {
            return Err(make_err!(
                Code::InvalidArgument,
                "Read-only input mount paths must be nonempty, canonical, non-overlapping relative paths: {path:?}"
            ));
        }
    }
    Ok(())
}

/// Checks only the ancestors of selected paths, without walking their contents.
/// Actions without a matching directory should keep using the ordinary cache.
/// `paths` must have passed `validate_paths`.
pub async fn has_mountable_inputs(
    cas_store: &FastSlowStore,
    root_digest: DigestInfo,
    paths: &[String],
    lease: Option<&dyn DigestLease>,
) -> Result<bool, Error> {
    for path in paths {
        let components: Vec<&str> = path.split('/').collect();
        if has_match(cas_store, root_digest, &components, lease).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the tree at `digest` has a directory at `components`, where a `*`
/// component matches any child directory.
fn has_match<'a>(
    cas_store: &'a FastSlowStore,
    digest: DigestInfo,
    components: &'a [&'a str],
    lease: Option<&'a dyn DigestLease>,
) -> BoxFuture<'a, Result<bool, Error>> {
    Box::pin(async move {
        let Some((first, rest)) = components.split_first() else {
            return Ok(true);
        };
        if let Some(lease) = lease {
            lease.acquire(&digest);
        }
        let directory = get_and_decode_digest::<Directory>(cas_store, digest.into()).await?;
        for child in directory
            .directories
            .iter()
            .filter(|child| component_matches(first, &child.name))
        {
            let digest = child
                .digest
                .as_ref()
                .err_tip(|| "Missing input directory digest")?
                .try_into()?;
            if has_match(cas_store, digest, rest, lease).await? {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

fn is_canonical_relative(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(['\\', '\0'])
        && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn component_matches(pattern: &str, name: &str) -> bool {
    pattern == WILDCARD || pattern == name
}

/// Whether two selection paths can name a common directory or one can name
/// an ancestor of the other's.
fn patterns_overlap(a: &str, b: &str) -> bool {
    a.split('/')
        .zip(b.split('/'))
        .all(|(a, b)| a == WILDCARD || b == WILDCARD || a == b)
}

/// Whether `path` and `pattern` agree on every component they both have, so
/// that one is, or may be, inside the other.
fn prefix_matches(pattern: &str, path: &Path) -> bool {
    pattern
        .split('/')
        .zip(path.components())
        .all(|(pattern, component)| match component {
            Component::Normal(name) => name
                .to_str()
                .is_some_and(|name| component_matches(pattern, name)),
            _ => false,
        })
}

/// Whether `pattern` selects exactly `path`.
fn selects(pattern: &str, path: &Path) -> bool {
    prefix_matches(pattern, path) && path.components().count() == pattern.split('/').count()
}

/// Whether `path` is a selected directory or lies inside one.
fn inside(pattern: &str, path: &Path) -> bool {
    prefix_matches(pattern, path) && path.components().count() >= pattern.split('/').count()
}

// Outputs are relative to the command's working directory and may use `..`
// (for example Chromium's ../clang-crashreports).
// Report each path before backing out so normalization cannot hide a traversal.
fn resolve_output(cwd: &str, output: &str, mut before_pop: impl FnMut(&Path)) -> Option<PathBuf> {
    if output.contains(['\\', '\0']) {
        return None;
    }
    let mut path = PathBuf::from(cwd);
    for component in Path::new(output).components() {
        match component {
            Component::Normal(part) => path.push(part),
            Component::CurDir => {}
            Component::ParentDir => {
                before_pop(&path);
                if !path.pop() {
                    return None;
                }
            }
            Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(path)
}

impl InputMounts {
    /// Creates mount state for a compatible command, or returns `None` to use
    /// ordinary materialization. Declared outputs must not overlap a selected
    /// subtree: the output collector cannot see the child's private mounts,
    /// and a shared symlinked tree must never receive outputs.
    pub fn for_command(
        cache: Arc<DirectoryCache>,
        paths: &[String],
        root: &Path,
        command: &Command,
    ) -> Option<Arc<Self>> {
        let paths = compatible_paths(paths.to_vec(), command)?;
        let symlinks = cache.seals_entries();
        Some(Arc::new(Self {
            cache,
            paths,
            root: root.to_owned(),
            symlinks,
            prepared: Mutex::new(Vec::new()),
        }))
    }
}

fn compatible_paths(mut paths: Vec<String>, command: &Command) -> Option<Vec<String>> {
    let cwd = &command.working_directory;
    if !cwd.is_empty() && !is_canonical_relative(cwd) {
        return None;
    }
    paths.retain(|pattern| !inside(pattern, Path::new(cwd)));
    for output in command
        .output_paths
        .iter()
        .chain(&command.output_files)
        .chain(&command.output_directories)
    {
        // Empty output paths designate the whole working directory.
        let output = resolve_output(cwd, output, |via| {
            // The worker creates output parents using the original spelling.
            // Following a selected link before `..` would enter the shared cache.
            paths.retain(|pattern| !inside(pattern, via));
        })?;
        paths.retain(|pattern| !prefix_matches(pattern, &output));
    }
    (!paths.is_empty()).then_some(paths)
}

impl InputMounts {
    /// Prepares and pins a selected subtree before the input walk descends into it.
    /// Returns how the caller materializes the directory at `path`: an empty
    /// mount point, a symlink to the prepared tree, or, when the path is not
    /// selected, the ordinary way. A symlinked tree must be self-contained: a
    /// relative symlink in it that leads out of it would resolve against the
    /// cache, not the action's input root, so such a tree is materialized the
    /// ordinary way instead.
    pub async fn prepare(
        &self,
        path: &Path,
        digest: DigestInfo,
        lease: Option<&dyn DigestLease>,
    ) -> Result<Selection, Error> {
        let Ok(relative) = path.strip_prefix(&self.root) else {
            return Ok(Selection::Ordinary);
        };
        if !self.paths.iter().any(|pattern| selects(pattern, relative)) {
            return Ok(Selection::Ordinary);
        }
        let directory = match self.cache.prepare_for_mount(digest, lease).await {
            Ok(directory) => directory,
            // A full sealed cache: stage this subtree the ordinary way.
            Err(error) if self.symlinks && error.code == Code::ResourceExhausted => {
                debug!(
                    ?path,
                    ?digest,
                    ?error,
                    "Directory cache full; materializing it"
                );
                return Ok(Selection::Ordinary);
            }
            Err(error) => return Err(error),
        };
        if !self.symlinks {
            self.prepared.lock().push((path.to_owned(), directory));
            return Ok(Selection::MountPoint);
        }
        if !directory.is_self_contained() {
            debug!(
                ?path,
                ?digest,
                "Selected input directory has a symlink leading out of it; materializing it"
            );
            return Ok(Selection::Ordinary);
        }
        let target = directory.path().to_owned();
        self.prepared.lock().push((path.to_owned(), directory));
        Ok(Selection::Symlink(target))
    }

    /// Resolve a program in a prepared mount before the child namespace exists.
    /// Validate symlinks against the pinned source, then return its path in the
    /// child workspace, not the cache path hidden by namespace setup.
    /// A symlinked tree needs no translation: the program runs through the
    /// symlink, as it would from an ordinary tree.
    #[cfg(target_os = "linux")]
    pub fn executable_path(
        &self,
        cwd: &str,
        program: &std::ffi::OsStr,
    ) -> Result<Option<PathBuf>, Error> {
        if self.symlinks {
            return Ok(None);
        }
        let Some(program) = program.to_str() else {
            return Ok(None);
        };
        let Some(relative) = resolve_output(cwd, program, |_| {}) else {
            return Ok(None);
        };
        let candidate = self.root.join(relative);
        for (target, directory) in self.prepared.lock().iter() {
            let Ok(suffix) = candidate.strip_prefix(target) else {
                continue;
            };
            let source = directory.path().canonicalize()?;
            let executable = source.join(suffix).canonicalize().err_tip(|| {
                format!(
                    "Could not resolve executable in read-only input mount: {}",
                    candidate.display()
                )
            })?;
            let relative = executable.strip_prefix(&source).map_err(|_| {
                make_err!(
                    Code::InvalidArgument,
                    "Executable symlink escapes its read-only input mount: {}",
                    candidate.display()
                )
            })?;
            return Ok(Some(target.join(relative)));
        }
        Ok(None)
    }

    /// Allocates mount paths and reads mount flags before entering pre-exec.
    /// Symlinked trees need no mounts.
    #[cfg(target_os = "linux")]
    pub fn bind_mounts(&self) -> Result<Vec<crate::namespace_utils::ReadOnlyBindMount>, Error> {
        if self.symlinks {
            return Ok(Vec::new());
        }
        self.prepared
            .lock()
            .iter()
            .map(|(target, directory)| {
                crate::namespace_utils::ReadOnlyBindMount::new(directory.path(), target)
                    .map_err(Error::from)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(command: &Command) -> Option<Vec<String>> {
        let groups = [
            ReadonlyInput::Path("toolchain/*/lib".into()),
            ReadonlyInput::ForCommand {
                arguments: vec![None, Some("art/*/check".into()), Some("file".into())],
                paths: vec!["art/*/modules/Board".into()],
            },
        ];
        compatible_paths(selected_paths(&groups, Some(command)), command)
    }

    #[test]
    fn disjoint_selections_survive_output_conflicts() {
        let mut command = Command {
            arguments: vec!["nu".into(), "art/hash/check".into(), "file".into()],
            output_paths: vec!["art/hash/results".into()],
            ..Default::default()
        };
        assert_eq!(selection(&command).unwrap().len(), 2);
        command
            .output_files
            .push("art/hash/modules/Board/a.olean".into());
        assert_eq!(selection(&command).unwrap(), ["toolchain/*/lib"]);
        command.output_files.clear();
        command.output_directories.push("toolchain".into());
        assert_eq!(selection(&command).unwrap(), ["art/*/modules/Board"]);
        command.output_paths.push("art/hash/out/../modules".into());
        assert!(selection(&command).is_none());
    }

    #[test]
    fn backing_out_excludes_only_selections_actually_entered() {
        let mut command = Command {
            arguments: vec!["nu".into(), "art/hash/check".into(), "file".into()],
            output_files: vec!["toolchain/x/../y/result".into()],
            ..Default::default()
        };
        assert_eq!(selection(&command).unwrap().len(), 2);
        command
            .output_directories
            .push("toolchain/x/lib/sub/../../result".into());
        assert_eq!(selection(&command).unwrap(), ["art/*/modules/Board"]);
    }

    #[test]
    fn conditions_and_cwd_apply_independently_and_invalid_outputs_fail_closed() {
        let mut command = Command::default();
        for args in [
            vec!["nu", "art/hash/check", "collect"],
            vec!["nu", "art/hash/check"],
            vec!["nu", "art/hash/other", "file"],
            vec!["nu", "art/a/b/check", "file"],
        ] {
            command.arguments = args.into_iter().map(str::to_owned).collect();
            assert_eq!(selection(&command).unwrap(), ["toolchain/*/lib"]);
        }
        command.arguments = vec!["nu".into(), "art/hash/check".into(), "file".into()];
        command.working_directory = "art/hash/modules/Board".into();
        assert_eq!(selection(&command).unwrap(), ["toolchain/*/lib"]);
        command.output_paths.push("../../../../../bad".into());
        assert!(selection(&command).is_none());
    }
}
