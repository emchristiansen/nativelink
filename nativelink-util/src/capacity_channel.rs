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

//! PROTOTYPE, not for merge or deployment: the records of the "capacity
//! channel" of the admission design (nix-config #1945, section "How an
//! action reaches the worker", open point O 20).
//!
//! Two directories carry host facts, and nobody replies to anybody:
//!
//! - the worker's fact directory, written by the worker runtime alone:
//!   one [`PoolRegistration`] per physical pool, and one immutable
//!   [`WorkerFinal`] per grant, published after upload or terminal cleanup;
//! - the door's record directory, written by the door alone: its committed
//!   view ([`DoorView`]) of generations and grants.
//!
//! The one charge of worker capacity is the door's durable grant. What a
//! generation has left is never stored: it is the registered totals less
//! the claims of its open grants ([`DoorView::free_slots`]).
//!
//! All writes here are blocking and small; callers in async code call them
//! directly, which the prototype accepts and an implementation would not.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Version of every record in this module.
pub const SCHEMA: u32 = 1;

/// One process lifetime, as its reader took it from the kernel.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ProcessLifetime {
    pub boot_id: String,
    pub pid: u32,
    /// Kernel start time of the process, in clock ticks since boot.
    pub start_time: u64,
}

impl ProcessLifetime {
    /// This process's lifetime, read from `/proc`.
    pub fn of_this_process() -> io::Result<Self> {
        let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
            .trim()
            .to_string();
        let stat = fs::read_to_string("/proc/self/stat")?;
        // The command name is in parentheses and may hold spaces; the
        // start time is the 20th field after it.
        let after_name = stat
            .rsplit_once(')')
            .map(|(_, rest)| rest)
            .ok_or_else(|| io::Error::other("unexpected /proc/self/stat"))?;
        let start_time = after_name
            .split_whitespace()
            .nth(19)
            .and_then(|field| field.parse().ok())
            .ok_or_else(|| io::Error::other("no start time in /proc/self/stat"))?;
        Ok(Self {
            boot_id,
            pid: std::process::id(),
            start_time,
        })
    }
}

/// The configuration fields that determine a worker's capacity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchConfig {
    pub single_use: bool,
    pub max_inflight_tasks: u64,
    pub max_fetching_tasks: u64,
}

impl LaunchConfig {
    /// The capacity a worker with this configuration has: 1 if single-use,
    /// execution plus fetch slots if bounded, 0 (unbounded) otherwise.
    ///
    /// This restates `nativelink_worker::action_slots::capacity`, which
    /// this crate cannot call; `nativelink-worker`'s tests hold the two
    /// equal. `default_fetch_per_inflight` is that crate's
    /// `DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK`.
    #[must_use]
    pub const fn capacity(&self, default_fetch_per_inflight: u64) -> u64 {
        if self.single_use {
            return 1;
        }
        if self.max_inflight_tasks == 0 {
            return 0;
        }
        let fetch = if self.max_fetching_tasks == 0 {
            self.max_inflight_tasks
                .saturating_mul(default_fetch_per_inflight)
        } else {
            self.max_fetching_tasks
        };
        self.max_inflight_tasks.saturating_add(fetch)
    }
}

/// R 1: what a worker says of its physical pool, once per pool. The door
/// verifies it against facts it reads itself; nothing here confers
/// capacity by being written.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolRegistration {
    pub schema: u32,
    /// Chosen once, where the pool is built.
    pub pool_instance: String,
    pub process: ProcessLifetime,
    /// A label only.
    pub worker_name: String,
    pub launch_config: LaunchConfig,
    pub stated_capacity: u64,
    /// Every consumable `Minimum` total of the resolved platform vector.
    pub platform_minimums: BTreeMap<String, u64>,
}

/// One attempt of one operation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RequestId {
    pub origin: String,
    pub epoch: u64,
    pub operation: String,
    pub attempt: u32,
}

/// The full dispatch identity: the key of every projection entry and of
/// every final. An operation id alone never matches.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DispatchKey {
    pub worker_generation: u64,
    pub binding_generation: u64,
    pub grant: u64,
    pub request: RequestId,
}

/// What one grant takes from its worker generation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim {
    /// The action's value for every consumable `Minimum`.
    pub minimums: BTreeMap<String, u64>,
}

/// How an admitted attempt ended on the worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinalCategory {
    Completed,
    /// A missing input.
    FailedPrecondition,
    /// The disk guard's `ResourceExhausted`.
    Backpressure,
    InternalError,
    Killed,
    /// The attempt's future ended without reaching its result.
    EndedWithoutResult,
}

/// The pause an outcome carries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pause {
    pub needs_kb: Option<u64>,
}

/// Where a final's result is; committed before the final that names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultRef {
    pub file: String,
    pub len: u64,
}

/// R 4: the durable worker final. One per grant, never replaced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerFinal {
    pub schema: u32,
    pub pool_instance: String,
    pub key: DispatchKey,
    pub category: FinalCategory,
    pub execution_began: bool,
    pub pause: Option<Pause>,
    pub result: Option<ResultRef>,
}

/// The state of a grant in the door's record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GrantState {
    /// Durable; the move has not been witnessed.
    Committed,
    /// The bound process was moved.
    Entered,
    /// A matching final was read.
    Settled { category: FinalCategory },
    /// Never entered; released once on evidence of non-entry.
    ReleasedUnused,
    /// Its pool was verified dead and its group empty, with no final.
    SettledLost,
}

impl GrantState {
    /// Whether the grant still charges its generation.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        matches!(self, Self::Committed | Self::Entered)
    }
}

/// R 3 as the door publishes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantView {
    pub key: DispatchKey,
    pub claim: Claim,
    pub state: GrantState,
    /// Where the result of a settled grant is: the one its final named.
    /// It belongs to this grant's attempt and to no other.
    #[serde(default)]
    pub result: Option<ResultRef>,
}

/// R 2 as the door publishes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationView {
    pub generation: u64,
    pub pool_instance: String,
    /// The capacity the door derived itself; 0 is unbounded.
    pub capacity: u64,
    pub minimums: BTreeMap<String, u64>,
    pub retired: bool,
    pub paused: Option<Pause>,
}

/// The door's committed view. Readers reread it whole; a notification only
/// prompts a reread.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoorView {
    /// Grows with every transition of the door's record.
    pub version: u64,
    pub generations: Vec<GenerationView>,
    pub grants: Vec<GrantView>,
}

impl DoorView {
    /// The generation a pool has now, if it is verified and not retired.
    #[must_use]
    pub fn current_generation(&self, pool_instance: &str) -> Option<&GenerationView> {
        self.generations
            .iter()
            .rev()
            .find(|generation| generation.pool_instance == pool_instance && !generation.retired)
    }

    #[must_use]
    pub fn generation(&self, generation: u64) -> Option<&GenerationView> {
        self.generations
            .iter()
            .find(|view| view.generation == generation)
    }

    /// The grants that still charge `generation`.
    pub fn open_grants(&self, generation: u64) -> impl Iterator<Item = &GrantView> {
        self.grants
            .iter()
            .filter(move |grant| grant.key.worker_generation == generation && grant.state.is_open())
    }

    /// Slots left on `generation`: its capacity less its open grants, each
    /// counted once. `None` for an unbounded generation, and for one that
    /// does not exist.
    #[must_use]
    pub fn free_slots(&self, generation: u64) -> Option<u64> {
        let view = self.generation(generation)?;
        if view.capacity == 0 {
            return None;
        }
        let open = self.open_grants(generation).count() as u64;
        Some(view.capacity.saturating_sub(open))
    }

    /// What is left of each registered `Minimum` on `generation`.
    #[must_use]
    pub fn free_minimums(&self, generation: u64) -> BTreeMap<String, u64> {
        let Some(view) = self.generation(generation) else {
            return BTreeMap::new();
        };
        let mut left = view.minimums.clone();
        for grant in self.open_grants(generation) {
            for (name, value) in &grant.claim.minimums {
                if let Some(total) = left.get_mut(name) {
                    *total = total.saturating_sub(*value);
                }
            }
        }
        left
    }
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn write_temp(dir: &Path, bytes: &[u8]) -> io::Result<PathBuf> {
    let temp = dir.join(format!(
        ".tmp-{}-{}",
        std::process::id(),
        TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = File::create(&temp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(temp)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Publishes a complete record under `name` unless one is already there.
/// Returns whether this call published it. A reader sees the whole record
/// or none, and a published record is never replaced.
pub fn publish_new(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<bool> {
    fs::create_dir_all(dir)?;
    let temp = write_temp(dir, bytes)?;
    let linked = fs::hard_link(&temp, dir.join(name));
    fs::remove_file(&temp)?;
    match linked {
        Ok(()) => {
            sync_dir(dir)?;
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(err) => Err(err),
    }
}

/// Publishes a complete record under `name`, replacing the one before.
pub fn publish_replace(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let temp = write_temp(dir, bytes)?;
    fs::rename(&temp, dir.join(name))?;
    sync_dir(dir)
}

fn to_json<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(io::Error::other)
}

fn from_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(io::Error::other)
}

fn read_all<T: for<'de> Deserialize<'de>>(dir: &Path, prefix: &str) -> io::Result<Vec<T>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(name) = name.to_str()
            && name.starts_with(prefix)
            && name.ends_with(".json")
        {
            names.push(name.to_string());
        }
    }
    names.sort();
    names
        .iter()
        .map(|name| from_json(&fs::read(dir.join(name))?))
        .collect()
}

/// The worker's fact directory.
#[derive(Clone, Debug)]
pub struct WorkerFacts {
    dir: PathBuf,
}

impl WorkerFacts {
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Writes the pool's registration, once. Returns whether this call
    /// wrote it.
    pub fn write_registration(&self, registration: &PoolRegistration) -> io::Result<bool> {
        publish_new(
            &self.dir,
            &format!("registration-{}.json", registration.pool_instance),
            &to_json(registration)?,
        )
    }

    pub fn read_registrations(&self) -> io::Result<Vec<PoolRegistration>> {
        read_all(&self.dir, "registration-")
    }

    fn final_name(key: &DispatchKey) -> String {
        format!("final-{:020}-{:020}.json", key.worker_generation, key.grant)
    }

    /// Publishes the final for one grant, with its result committed first.
    /// Returns whether this call published it: a grant that already has a
    /// final keeps that one.
    pub fn publish_final(
        &self,
        mut worker_final: WorkerFinal,
        result: Option<&[u8]>,
    ) -> io::Result<bool> {
        let name = Self::final_name(&worker_final.key);
        if self.dir.join(&name).exists() {
            return Ok(false);
        }
        if let Some(result) = result {
            let file = format!(
                "result-{:020}-{:020}.bin",
                worker_final.key.worker_generation, worker_final.key.grant
            );
            // The first committed result stands, as the first final does.
            publish_new(&self.dir, &file, result)?;
            let len = fs::metadata(self.dir.join(&file))?.len();
            worker_final.result = Some(ResultRef { file, len });
        }
        publish_new(&self.dir, &name, &to_json(&worker_final)?)
    }

    /// Whether `key`'s grant already has its final.
    #[must_use]
    pub fn has_final(&self, key: &DispatchKey) -> bool {
        self.dir.join(Self::final_name(key)).exists()
    }

    /// Every final in the directory, by generation and grant.
    pub fn read_finals(&self) -> io::Result<Vec<WorkerFinal>> {
        read_all(&self.dir, "final-")
    }

    pub fn read_result(&self, result: &ResultRef) -> io::Result<Vec<u8>> {
        fs::read(self.dir.join(&result.file))
    }
}

const VIEW_NAME: &str = "view.json";

/// Publishes the door's committed view by durable replacement.
pub fn publish_view(record_dir: &Path, view: &DoorView) -> io::Result<()> {
    publish_replace(record_dir, VIEW_NAME, &to_json(view)?)
}

/// The door's committed view, or `None` before the first one.
pub fn read_view(record_dir: &Path) -> io::Result<Option<DoorView>> {
    match fs::read(record_dir.join(VIEW_NAME)) {
        Ok(bytes) => from_json(&bytes).map(Some),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(grant: u64) -> DispatchKey {
        DispatchKey {
            worker_generation: 1,
            binding_generation: 1,
            grant,
            request: RequestId {
                origin: "nativelink".to_string(),
                epoch: 1,
                operation: "op".to_string(),
                attempt: 1,
            },
        }
    }

    fn final_of(grant: u64, category: FinalCategory) -> WorkerFinal {
        WorkerFinal {
            schema: SCHEMA,
            pool_instance: "pool".to_string(),
            key: key(grant),
            category,
            execution_began: true,
            pause: None,
            result: None,
        }
    }

    #[test]
    fn a_published_final_is_never_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let facts = WorkerFacts::new(dir.path());
        assert!(
            facts
                .publish_final(final_of(7, FinalCategory::Completed), Some(b"first"))
                .unwrap()
        );
        assert!(
            !facts
                .publish_final(final_of(7, FinalCategory::InternalError), Some(b"second"))
                .unwrap()
        );
        let finals = facts.read_finals().unwrap();
        assert_eq!(finals.len(), 1);
        assert_eq!(finals[0].category, FinalCategory::Completed);
        let result = finals[0].result.clone().unwrap();
        assert_eq!(facts.read_result(&result).unwrap(), b"first");
    }

    #[test]
    fn free_slots_are_capacity_less_open_grants() {
        let grant = |number, state| GrantView {
            key: key(number),
            claim: Claim::default(),
            state,
            result: None,
        };
        let view = DoorView {
            version: 1,
            generations: vec![GenerationView {
                generation: 1,
                pool_instance: "pool".to_string(),
                capacity: 3,
                minimums: BTreeMap::new(),
                retired: false,
                paused: None,
            }],
            grants: vec![
                grant(1, GrantState::Committed),
                grant(2, GrantState::Entered),
                grant(
                    3,
                    GrantState::Settled {
                        category: FinalCategory::Completed,
                    },
                ),
                grant(4, GrantState::ReleasedUnused),
            ],
        };
        assert_eq!(view.free_slots(1), Some(1));
        assert_eq!(view.free_slots(2), None);
    }

    #[test]
    fn capacity_keeps_the_three_cases() {
        let config = |single_use, inflight, fetching| LaunchConfig {
            single_use,
            max_inflight_tasks: inflight,
            max_fetching_tasks: fetching,
        };
        assert_eq!(config(true, 9, 0).capacity(2), 1);
        assert_eq!(config(false, 0, 5).capacity(2), 0);
        assert_eq!(config(false, 4, 0).capacity(2), 12);
        assert_eq!(config(false, 4, 3).capacity(2), 7);
    }

    #[test]
    fn this_process_has_a_lifetime() {
        let lifetime = ProcessLifetime::of_this_process().unwrap();
        assert_eq!(lifetime.pid, std::process::id());
        assert!(!lifetime.boot_id.is_empty());
    }
}
