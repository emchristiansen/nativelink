// Copyright 2024 Trace Machina, Inc. All rights reserved.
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

use nativelink_util::operation_state_manager::Invocation;
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

const RUNTIME: &str = "XDG_RUNTIME_DIR";
const DIRECTORY: &str = "landing-queue";
const SCHEDULE: &str = "dispatch-v1";

/// The publisher writes a complete, atomic version including all subsequent exchanges.
#[derive(Deserialize)]
struct Schedule {
    version: u64,
    tick: u64,
    initial: Vec<u64>,
    swaps: Vec<(u64, usize)>,
    members: HashMap<String, u64>,
    #[serde(default)]
    demands: HashMap<String, Vec<u64>>,
}

pub(crate) struct Positions {
    pub(crate) version: u64,
    pub(crate) tick: u64,
    ranks: HashMap<u64, usize>,
    members: Arc<Schedule>,
}

impl Positions {
    pub(crate) fn best(&self, ids: &[Invocation]) -> Option<usize> {
        ids.iter()
            .flat_map(|id| {
                self.members.demands.get(&id.attempt).map_or_else(
                    || {
                        self.members
                            .members
                            .get(&id.source)
                            .map_or(&[][..], std::slice::from_ref)
                    },
                    Vec::as_slice,
                )
            })
            .filter_map(|job| self.ranks.get(job))
            .copied()
            .min()
    }
}

impl Schedule {
    fn valid(&self) -> bool {
        let jobs: HashSet<_> = self.initial.iter().copied().collect();
        jobs.len() == self.initial.len()
            && self.members.values().all(|job| jobs.contains(job))
            && self
                .demands
                .iter()
                .all(|(id, values)| !id.is_empty() && values.iter().all(|job| jobs.contains(job)))
            && self
                .swaps
                .iter()
                .all(|&(at, i)| at > self.tick && i < jobs.len().saturating_sub(1))
            && self.swaps.windows(2).all(|w| w[0].0 <= w[1].0)
    }

    fn at(self: &Arc<Self>, tick: u64) -> Option<Positions> {
        if tick < self.tick {
            return None;
        }
        let mut jobs = self.initial.clone();
        for &(at, index) in &self.swaps {
            if at > tick {
                break;
            }
            jobs.swap(index, index + 1);
        }
        let ranks = jobs.into_iter().enumerate().map(|(i, j)| (j, i)).collect();
        Some(Positions {
            version: self.version,
            tick,
            ranks,
            members: self.clone(),
        })
    }
}

#[cfg(target_os = "linux")]
fn tick() -> Option<u64> {
    const CLOCK_MONOTONIC: i32 = 1;
    unsafe extern "C" {
        fn clock_gettime(clock: i32, ts: *mut [std::ffi::c_long; 2]) -> i32;
    }
    let mut t = [0; 2];
    // SAFETY: the workstation Linux timespec holds two signed machine words.
    if unsafe { clock_gettime(CLOCK_MONOTONIC, &mut t) } != 0 {
        return None;
    }
    Some(u64::try_from(t[0]).ok()? * 1000 + u64::try_from(t[1]).ok()? / 1_000_000)
}
#[cfg(not(target_os = "linux"))]
const fn tick() -> Option<u64> {
    None
}

/// Retain the last complete order between matching passes.
#[derive(Default)]
pub(crate) struct Observer {
    current: Mutex<(u64, Option<Arc<Schedule>>)>,
    #[cfg(test)]
    cleared: tokio::sync::Notify,
    #[cfg(test)]
    updated: tokio::sync::Notify,
}

impl Observer {
    fn invalidate(&self) {
        // A dropped plan keeps its version high-water mark.
        // Only a strictly newer publication can restore it.
        nativelink_util::metrics::record_schedule_loaded(false);
        if self.current.lock().1.take().is_some() {
            #[cfg(test)]
            self.cleared.notify_one();
        }
    }
    fn accept(&self, bytes: &[u8]) -> Option<Arc<Schedule>> {
        let Some(plan) = serde_json::from_slice::<Schedule>(bytes)
            .ok()
            .filter(Schedule::valid)
        else {
            self.invalidate();
            return None;
        };
        let mut current = self.current.lock();
        if plan.version > current.0 {
            *current = (plan.version, Some(Arc::new(plan)));
            nativelink_util::metrics::record_schedule_loaded(true);
            #[cfg(test)]
            self.updated.notify_one();
        }
        current.1.clone()
    }
    pub(crate) fn snapshot(&self) -> Option<Positions> {
        let plan = self.current.lock().1.clone()?;
        plan.at(tick()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn versioned_schedule_tracks_crossings_and_shared_work() {
        let call = |id: &str| Invocation {
            source: id.to_owned(),
            attempt: String::new(),
        };
        let observer = Observer::default();
        let raw=br#"{"version":2,"tick":60,"initial":[10,20,30],"swaps":[[83,0],[83,1]],"members":{"a":10,"b":20,"c":30}}"#;
        let plan = observer.accept(raw).unwrap();
        assert_eq!(plan.at(82).unwrap().best(&[call("a")]), Some(0));
        let now = plan.at(83).unwrap();
        assert_eq!(now.best(&[call("a")]), Some(2));
        assert_eq!(now.best(&[call("a"), call("b")]), Some(0));
        assert_eq!(now.best(&[call("a"), call("c")]), Some(1));
        assert_eq!(now.best(&[call("unknown")]), None);
        let older = br#"{"version":1,"tick":60,"initial":[],"swaps":[],"members":{}}"#;
        assert_eq!(observer.accept(older).unwrap().version, 2);
        let invalid = br#"{"version":3,"tick":60,"initial":[10],"swaps":[[90,0]],"members":{}}"#;
        assert!(observer.accept(invalid).is_none());
        assert!(observer.snapshot().is_none());
        assert!(observer.accept(older).is_none());
        assert!(observer.accept(raw).is_none());
    }
}

#[cfg(target_os = "linux")]
impl Observer {
    pub(crate) async fn observe(self: Arc<Self>, root: PathBuf) -> std::io::Result<()> {
        use std::ffi::CString;
        use std::io::{Error, ErrorKind, Read};
        use std::os::fd::{AsRawFd, FromRawFd};
        use std::os::unix::ffi::OsStrExt;
        use tokio::io::unix::AsyncFd;

        // Linux inotify ABI.
        const FLAGS: i32 = 0x80000 | 0x800; // CLOEXEC and NONBLOCK
        const DEPARTED: u32 = 0x40 | 0x200; // MOVED_FROM and DELETE
        const MOVED_TO: u32 = 0x80;
        const CREATE: u32 = 0x100;
        const OVERFLOW: u32 = 0x4000;
        const HEADER: usize = 16;
        unsafe extern "C" {
            fn inotify_init1(flags: i32) -> i32;
            fn inotify_add_watch(fd: i32, path: *const std::ffi::c_char, mask: u32) -> i32;
        }
        let dir = root.join(DIRECTORY);
        let path = dir.join(SCHEDULE);
        // SAFETY: success returns a new owned file descriptor.
        let fd = unsafe { inotify_init1(FLAGS) };
        if fd < 0 {
            return Err(Error::last_os_error());
        }
        // SAFETY: AsyncFd owns this nonblocking descriptor through deregistration.
        let watch = unsafe { AsyncFd::register(std::fs::File::from_raw_fd(fd)) }?;
        let install = |path: &std::path::Path, mask| -> std::io::Result<()> {
            let name = CString::new(path.as_os_str().as_bytes())?;
            // SAFETY: watch owns the descriptor and the string outlives the call.
            if unsafe { inotify_add_watch(watch.as_raw_fd(), name.as_ptr(), mask) } < 0 {
                return Err(Error::last_os_error());
            }
            Ok(())
        };
        // Watch the parent first so replacement of the Lander's runtime directory
        // cannot lose the first publication of a restarted process.
        install(&root, CREATE | MOVED_TO | DEPARTED)?;
        let mut changed = true;
        let mut buffer = [0u8; 4096];
        loop {
            if changed {
                match install(&dir, MOVED_TO | DEPARTED) {
                    Ok(()) => match tokio::fs::read(&path).await {
                        Ok(bytes) => {
                            if self.accept(&bytes).is_none() {
                                tracing::warn!("Invalid remote schedule");
                            }
                        }
                        Err(e) if e.kind() == ErrorKind::NotFound => self.invalidate(),
                        Err(e) => {
                            self.invalidate();
                            tracing::warn!(%e,"Cannot read remote schedule")
                        }
                    },
                    Err(e) if e.kind() == ErrorKind::NotFound => self.invalidate(),
                    Err(e) => return Err(e),
                }
                changed = false;
            }
            let mut ready = watch.readable().await?;
            let Ok(result) = ready.try_io(|fd| fd.get_ref().read(&mut buffer)) else {
                continue;
            };
            drop(ready);
            let mut events = &buffer[..result?];
            while events.len() >= HEADER {
                let mask = u32::from_ne_bytes(events[4..8].try_into().expect("inotify mask"));
                let size =
                    u32::from_ne_bytes(events[12..16].try_into().expect("inotify size")) as usize;
                let name = events[HEADER..HEADER + size]
                    .split(|c| *c == 0)
                    .next()
                    .unwrap_or_default();
                changed |= mask & OVERFLOW != 0
                    || name == DIRECTORY.as_bytes()
                    || name == SCHEDULE.as_bytes();
                events = &events[HEADER + size..];
            }
        }
    }
}

impl Observer {
    pub(crate) fn start(
        self: &Arc<Self>,
    ) -> Option<nativelink_util::task::JoinHandleDropGuard<()>> {
        #[cfg(target_os = "linux")]
        {
            let root = PathBuf::from(std::env::var_os(RUNTIME)?);
            let observer = self.clone();
            Some(nativelink_util::spawn!("remote_schedule", async move {
                nativelink_util::metrics::record_schedule_observer(true);
                let _on_exit = scopeguard::guard((), |()| {
                    observer.invalidate();
                    nativelink_util::metrics::record_schedule_observer(false);
                });
                if let Err(e) = observer.clone().observe(root).await {
                    tracing::warn!(%e,"Remote schedule observer ended");
                }
            }))
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn parent_watch_survives_runtime_replacement() {
    let observer = Arc::new(Observer::default());
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(DIRECTORY);
    let publish = |v: u64| {
        let bytes=serde_json::to_vec(&serde_json::json!({"version":v,"tick":0,"initial":[7],"swaps":[],"members":{"first":7}})).unwrap();
        let tmp = root.path().join("pending");
        std::fs::write(&tmp, bytes).unwrap();
        std::fs::rename(tmp, dir.join(SCHEDULE)).unwrap();
    };
    let watch = tokio::spawn(observer.clone().observe(root.path().to_path_buf()));
    let check = async {
        for v in [1, 2] {
            std::fs::create_dir(&dir).unwrap();
            publish(v);
            observer.updated.notified().await;
            assert_eq!(observer.snapshot().unwrap().version, v);
            std::fs::remove_dir_all(&dir).unwrap();
            observer.cleared.notified().await;
            assert!(observer.snapshot().is_none());
        }
    };
    tokio::time::timeout(std::time::Duration::from_mins(1), check)
        .await
        .unwrap();
    watch.abort();
    assert!(watch.await.unwrap_err().is_cancelled());
}

// A mixed pairwise comparator could make a cycle through an unknown job.
// Keep unknown actions in their credited positions and sort only the known positions.
// Each pair is (destination, source) within one uninterrupted band of classified rows.
pub(crate) fn proposals(ranks: impl Iterator<Item = Option<usize>>) -> Vec<(usize, usize)> {
    let mut candidates: Vec<_> = ranks
        .enumerate()
        .filter_map(|(i, r)| r.map(|rank| (rank, i)))
        .collect();
    let destinations: Vec<_> = candidates.iter().map(|&(_, i)| i).collect();
    candidates.sort_unstable();
    destinations
        .into_iter()
        .zip(candidates.into_iter().map(|(_, i)| i))
        .collect()
}

#[test]
fn missing_jobs_do_not_move_or_break_ties() {
    assert_eq!(
        proposals([Some(2), None, Some(1), Some(1), None].into_iter()),
        vec![(0, 2), (2, 3), (3, 0)]
    );
}

#[test]
fn a_shared_dice_parent_changes_only_its_own_execution() {
    let state = Observer::default();
    let raw=br#"{"version":7,"tick":1,"initial":[2,1],"swaps":[],"members":{"first":1,"other":2},"demands":{"joined":[1,2],"left":[]}}"#;
    let plan = state.accept(raw).unwrap().at(1).unwrap();
    let call = |attempt: &str| Invocation {
        source: "first".into(),
        attempt: attempt.into(),
    };
    assert_eq!(plan.best(&[call("joined")]), Some(0));
    assert_eq!(plan.best(&[call("different")]), Some(1));
    assert_eq!(plan.best(&[call("left")]), None);
}

/// Swap whole listed rows, retaining each action with its own placement metadata.
/// Every source and destination belongs to the same set of known positions.
pub(crate) fn apply_proposals<T>(rows: &mut [T], plan: &[(usize, usize)]) {
    let mut at: Vec<_> = (0..rows.len()).collect();
    let mut position = at.clone();
    for &(destination, original) in plan {
        let source = position[original];
        rows.swap(destination, source);
        at.swap(destination, source);
        position[at[destination]] = destination;
        position[at[source]] = source;
    }
}

#[test]
fn replay_known_positions_and_credit_vacancies() {
    // All bands up to six rows with three distinct ranks and unknowns.
    // Six covers both three-way exchanges and interleaved vacancies.
    for n in 0..=6 {
        for code in 0..4usize.pow(n) {
            let ranks: Vec<_> = (0..n)
                .map(|i| (code / 4usize.pow(i) % 4).checked_sub(1))
                .collect();
            let mut expected: Vec<_> = (0..ranks.len()).collect();
            let mut known: Vec<_> = expected
                .iter()
                .copied()
                .filter(|&i| ranks[i].is_some())
                .collect();
            known.sort_by_key(|&i| ranks[i]);
            let mut known = known.into_iter();
            for (i, row) in expected.iter_mut().enumerate() {
                if ranks[i].is_some() {
                    *row = known.next().unwrap();
                }
            }
            let mut actual: Vec<_> = (0..ranks.len()).collect();
            apply_proposals(&mut actual, &proposals(ranks.iter().copied()));
            assert_eq!(actual, expected, "credit rows {ranks:?}");
        }
    }
}

#[test]
fn replay_twelve_requests_at_each_published_crossing() {
    // Same trace as the publisher test, from the 30 December Funnel record.
    // The first request is time zero and all twelve stay live for this replay.
    let bytes = br#"{"version":1,"tick":19209,"members":{"536076":536076,"536077":536077,"536078":536078,"536081":536081,"536084":536084,"536087":536087,"536088":536088,"536091":536091,"536093":536093,"536094":536094,"536095":536095,"536096":536096},"demands":{},"initial":[536084,536093,536077,536088,536078,536081,536094,536091,536076,536095,536087,536096],"swaps":[[20061,8],[20294,10],[21157,5],[22552,9],[23046,7],[23565,4],[32927,2],[57726,8],[69769,6],[98396,5]]}"#;
    let schedule = Observer::default().accept(bytes).unwrap();
    let mut expected = schedule.initial.clone();
    let check = |at, order: &Vec<u64>| {
        let plan = schedule.at(at).unwrap();
        let mut jobs = order.clone();
        jobs.reverse();
        let map = proposals(jobs.iter().map(|ticket| {
            plan.best(&[Invocation {
                source: ticket.to_string(),
                attempt: String::new(),
            }])
        }));
        apply_proposals(&mut jobs, &map);
        assert_eq!(jobs, *order);
    };
    for &(at, index) in &schedule.swaps {
        check(at - 1, &expected);
        expected.swap(index, index + 1);
        check(at, &expected);
    }
}

#[cfg(test)]
impl Observer {
    pub(crate) fn load_for_test(&self, bytes: &[u8]) {
        assert!(self.accept(bytes).is_some());
    }
}
