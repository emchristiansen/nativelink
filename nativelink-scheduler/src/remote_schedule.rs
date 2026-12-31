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

use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

const RUNTIME: &str = "XDG_RUNTIME_DIR";
const SCHEDULE: &str = "landing-queue/dispatch-v1";

/// The publisher writes a complete, atomic version including all subsequent exchanges.
#[derive(Deserialize)]
struct Schedule {
    version: u64,
    tick: u64,
    initial: Vec<u64>,
    swaps: Vec<(u64, usize)>,
    members: HashMap<String, u64>,
}

pub(crate) struct Positions {
    pub(crate) version: u64,
    pub(crate) tick: u64,
    ranks: HashMap<u64, usize>,
    members: Arc<Schedule>,
}

impl Positions {
    pub(crate) fn best(&self, ids: &[String]) -> Option<usize> {
        ids.iter()
            .filter_map(|id| self.members.members.get(id))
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

/// Observe published order without changing worker grants.
#[derive(Default)]
pub(crate) struct Observer {
    current: Mutex<Option<Arc<Schedule>>>,
}

impl Observer {
    fn accept(&self, bytes: &[u8]) -> Option<Arc<Schedule>> {
        let plan: Schedule = serde_json::from_slice(bytes).ok()?;
        if !plan.valid() {
            return None;
        }
        let mut current = self.current.lock();
        if current
            .as_ref()
            .is_none_or(|prior| prior.version < plan.version)
        {
            *current = Some(Arc::new(plan));
        }
        current.clone()
    }
    pub(crate) async fn snapshot(&self) -> Option<Positions> {
        let path = PathBuf::from(std::env::var_os(RUNTIME)?).join(SCHEDULE);
        let bytes = tokio::fs::read(path).await.ok()?;
        self.accept(&bytes)?.at(tick()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn versioned_schedule_tracks_crossings_and_shared_work() {
        let observer = Observer::default();
        let raw=br#"{"version":2,"tick":60,"initial":[10,20,30],"swaps":[[83,0],[83,1]],"members":{"a":10,"b":20,"c":30}}"#;
        let plan = observer.accept(raw).unwrap();
        assert_eq!(plan.at(82).unwrap().best(&["a".into()]), Some(0));
        let now = plan.at(83).unwrap();
        assert_eq!(now.best(&["a".into()]), Some(2));
        assert_eq!(now.best(&["a".into(), "b".into()]), Some(0));
        assert_eq!(now.best(&["a".into(), "c".into()]), Some(1));
        assert_eq!(now.best(&["unknown".into()]), None);
        let older = br#"{"version":1,"tick":60,"initial":[],"swaps":[],"members":{}}"#;
        assert_eq!(observer.accept(older).unwrap().version, 2);
        let invalid = br#"{"version":3,"tick":60,"initial":[10],"swaps":[[90,0]],"members":{}}"#;
        assert!(observer.accept(invalid).is_none());
        assert_eq!(observer.accept(older).unwrap().version, 2);
    }
}
