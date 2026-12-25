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

//! Fairness theorem for a continuous wait on this scheduler: with identical
//! eligibility and slot opportunities a long starts no later than FIFO plus
//! `SHORT_LANE_PASS_BUDGET` later same-priority short starts. Each predicts
//! under one second, hence <802 predicted worker-seconds in total.
//! Every crossing reserves one credit before another short can cross.
//! A successful send spends it permanently, including on parked replay.
//! At zero credits the long stays ahead of all later shorts. Memory deadlines
//! can protect it sooner. Backfill, concurrent sends and prediction errors
//! preclude a wall-clock guarantee.

use core::num::NonZeroUsize;
use core::ops::Range;
use core::time::Duration;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use lru::LruCache;
use nativelink_util::action_kind::{ActionKind, LeanFlags, ProgramName, TargetKey};
use nativelink_util::action_messages::{ActionInfo, ActionResult, OperationId};
use parking_lot::Mutex;

use crate::constants::{
    SHORT_LANE_HISTORY_KEYS, SHORT_LANE_KEY_BYTES, SHORT_LANE_LOG_LIMIT, SHORT_LANE_PASS_BUDGET,
    SHORT_LANE_SAMPLES, SHORT_LANE_THRESHOLD,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Key(
    ActionKind,
    TargetKey,
    Option<ProgramName>,
    Option<LeanFlags>,
);

impl Key {
    fn from_action(info: &ActionInfo) -> Option<Self> {
        let target = info.target.as_ref()?;
        let bytes = target.0.len()
            + info.program.as_ref().map_or(0, |p| p.0.len())
            + info.lean_flags.as_ref().map_or(0, |flags| flags.0.len());
        (bytes <= SHORT_LANE_KEY_BYTES).then(|| {
            Self(
                info.action_kind,
                target.clone(),
                info.program.clone(),
                info.lean_flags.clone(),
            )
        })
    }
}

#[derive(Default)]
struct Recent {
    samples: [Duration; SHORT_LANE_SAMPLES],
    next: usize,
}

impl Recent {
    const fn record(&mut self, duration: Duration) {
        self.samples[self.next] = duration;
        self.next = (self.next + 1) % SHORT_LANE_SAMPLES;
    }

    fn short_prediction(&self) -> Option<Duration> {
        self.samples
            .iter()
            .copied()
            .max()
            .filter(|d| *d < SHORT_LANE_THRESHOLD)
    }
}

/// Per scheduler, evicted by last completion. Queue scans do not refresh keys.
#[derive(Debug)]
pub(crate) struct History {
    recent: Mutex<LruCache<Key, Recent>>,
    pub(crate) budgets: Budgets,
}

impl Default for History {
    fn default() -> Self {
        Self {
            budgets: Budgets::default(),
            recent: Mutex::new(LruCache::new(
                NonZeroUsize::new(SHORT_LANE_HISTORY_KEYS).expect("nonzero history capacity"),
            )),
        }
    }
}

impl History {
    pub(crate) fn record(&self, info: &ActionInfo, result: &ActionResult) {
        let metadata = &result.execution_metadata;
        let start = metadata.execution_start_timestamp;
        if result.error.is_none()
            && start > UNIX_EPOCH
            && let Ok(duration) = metadata.execution_completed_timestamp.duration_since(start)
            && !duration.is_zero()
            && let Some(key) = Key::from_action(info)
        {
            self.recent
                .lock()
                .get_or_insert_mut(key, Recent::default)
                .record(duration);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.recent.lock().is_empty()
    }

    pub(crate) fn predict(&self, info: &ActionInfo) -> Option<Duration> {
        let key = Key::from_action(info)?;
        self.recent.lock().peek(&key)?.short_prediction()
    }
}

#[derive(Clone)]
pub(crate) struct Waiter {
    pub(crate) id: OperationId,
    pub(crate) inserted: SystemTime,
    pub(crate) bound: Option<Duration>,
}

pub(crate) struct Promotion {
    // Save the oldest prefix in matching order, even for parked replay.
    pub(crate) listed: Vec<Waiter>,
    pub(crate) prediction: Duration,
    passed: Range<usize>,
    starts: Arc<Mutex<Vec<Range<usize>>>>,
}

impl Promotion {
    /// Commit a pass only once the worker was actually notified, including
    /// on parked replay. A fruitless scan spends nothing.
    pub(crate) fn started(self) -> usize {
        let count = self.passed.len();
        if count != 0 {
            self.starts.lock().push(self.passed);
        }
        count
    }
}

/// One entry per passed operation still waiting, across matching passes.
#[derive(Debug, Default)]
pub(crate) struct Budgets(Mutex<HashMap<OperationId, usize>>);

impl Budgets {
    pub(crate) fn spent(&self, id: &OperationId) -> usize {
        self.0.lock().get(id).copied().unwrap_or_default()
    }
}

/// Input is already sorted by descending priority, then FIFO including ties.
/// Drain ready rows before listing more, so a short can dispatch immediately.
pub(crate) struct Lane<T> {
    priority: Option<i32>,
    deferred: VecDeque<T>,
    ready: VecDeque<(T, Option<Promotion>)>,
    seen: HashSet<OperationId>,
    longs: Vec<Waiter>,
    shorts: usize,
    // Short ordinal -> end of the FIFO prefix due before the next short.
    deadlines: BTreeMap<usize, usize>,
    starts: Arc<Mutex<Vec<Range<usize>>>>,
}

impl<T> Lane<T> {
    pub(crate) fn new() -> Self {
        Self {
            priority: None,
            deferred: VecDeque::new(),
            ready: VecDeque::new(),
            seen: HashSet::new(),
            longs: Vec::new(),
            shorts: 0,
            deadlines: BTreeMap::new(),
            starts: Arc::default(),
        }
    }

    pub(crate) fn push(
        &mut self,
        item: T,
        waiter: Waiter,
        priority: i32,
        memory_due: bool,
        prediction: Option<Duration>,
        budgets: &Budgets,
    ) {
        if self.priority.replace(priority) != Some(priority) {
            self.flush();
        }
        let spent = budgets.spent(&waiter.id);
        if spent != 0 {
            self.seen.insert(waiter.id.clone());
        }
        // At a fixed priority and scan time, all earlier rows are due
        // before a due short. They have already left the deferred queue.
        // Guard that invariant explicitly: a crossing could change the
        // first memory waiter or take the last compatible worker slot.
        let barrier = memory_due && (prediction.is_none() || !self.deferred.is_empty());
        if barrier || spent >= SHORT_LANE_PASS_BUDGET {
            self.flush();
            self.ready.push_back((item, None));
        } else if let Some(prediction) = prediction {
            let end = self.longs.len();
            let passed = end - self.deferred.len()..end;
            self.ready.push_back((
                item,
                Some(Promotion {
                    listed: self.longs[passed.clone()]
                        .iter()
                        .take(SHORT_LANE_LOG_LIMIT)
                        .cloned()
                        .collect(),
                    prediction,
                    passed,
                    starts: Arc::clone(&self.starts),
                }),
            ));
            // Reserve one pass even for pending dispatches. Once a long
            // runs out, release it and any earlier longs to preserve FIFO.
            self.shorts += 1;
            if let Some(until) = self.deadlines.remove(&self.shorts) {
                let first = end - self.deferred.len();
                self.ready.extend(
                    self.deferred
                        .drain(..until.saturating_sub(first))
                        .map(|row| (row, None)),
                );
            }
        } else {
            self.longs.push(waiter);
            self.deferred.push_back(item);
            self.deadlines.insert(
                self.shorts + SHORT_LANE_PASS_BUDGET - spent,
                self.longs.len(),
            );
        }
    }

    pub(crate) fn flush(&mut self) {
        self.ready
            .extend(self.deferred.drain(..).map(|row| (row, None)));
        self.deadlines.clear();
    }

    pub(crate) fn pop(&mut self) -> Option<(T, Option<Promotion>)> {
        self.ready.pop_front()
    }

    pub(crate) fn finish(self, budgets: &Budgets, complete: bool) {
        let mut spent = budgets.0.lock();
        if complete {
            spent.retain(|id, _| self.seen.contains(id));
        }
        for passed in self.starts.lock().drain(..) {
            for waiter in &self.longs[passed] {
                *spent.entry(waiter.id.clone()).or_default() += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiter(id: OperationId) -> Waiter {
        Waiter {
            id,
            inserted: UNIX_EPOCH,
            bound: None,
        }
    }

    #[test]
    fn lean_history_follows_the_module_across_builds() {
        use nativelink_util::action_messages::{ActionUniqueKey, ActionUniqueQualifier};
        use nativelink_util::common::DigestInfo;
        use nativelink_util::digest_hasher::DigestHasherFunc;

        let command = |args: &str| {
            let argv = format!("buck-out/art/root/__lean4-root__/bin/lean {args}")
                .split_whitespace()
                .map(String::from)
                .collect::<Vec<_>>();
            let id = nativelink_util::action_kind::classify(&argv).unwrap();
            let digest = DigestInfo::new([1; 32], 1);
            ActionInfo {
                action_kind: id.kind,
                program: Some(ProgramName(id.program.into())),
                lean_flags: LeanFlags::from_command(&argv),
                target: id.target,
                command_digest: digest,
                input_root_digest: digest,
                timeout: Duration::MAX,
                platform_properties: HashMap::new(),
                priority: 50,
                load_timestamp: UNIX_EPOCH,
                insert_timestamp: UNIX_EPOCH,
                unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
                    execution_scope: None,
                    instance_name: String::new(),
                    digest_function: DigestHasherFunc::Sha256,
                    digest,
                }),
            }
        };
        let a =
            command("--setup buck-out/a/setup/A.json -o buck-out/a/modules/A.olean crystal/A.lean");
        let rebuilt = command(
            "--setup=buck-out/b/setup/A.json -o buck-out/b/modules/A.olean -c buck-out/b/A.c ./crystal/A.lean",
        );
        let b = command("--setup setup/A.json -o modules/A.olean crystal/Other/A.lean");
        let generated = |prefix: &str| {
            command(&format!(
                "--setup A.json -o A.olean buck-out/{prefix}/pkg/__src__/A.lean"
            ))
        };
        assert_eq!(
            Key::from_action(&generated("one/art/root/970ad65c1ba56423")),
            Key::from_action(&generated("two/art/root/938fcb2f8aa8537a"))
        );
        let script = command("--run Options.lean lakefile.toml Board -o ignored");
        assert_eq!(a.target, Some(TargetKey(":lean4-root".into())));
        assert_eq!(
            a.lean_flags,
            Some(LeanFlags("--setup -o crystal/A.lean".into()))
        );
        assert_eq!(Key::from_action(&a), Key::from_action(&rebuilt));
        assert_ne!(Key::from_action(&a), Key::from_action(&b));
        assert_ne!(Key::from_action(&a), Key::from_action(&script));
        let history = History::default();
        let fast = Duration::from_millis(300);
        let mut result = ActionResult::default();
        let start = UNIX_EPOCH + fast;
        result.execution_metadata.execution_start_timestamp = start;
        result.execution_metadata.execution_completed_timestamp = start + fast;
        history.record(&a, &result);
        result.execution_metadata.execution_completed_timestamp = start + Duration::from_secs(2);
        assert_eq!(history.predict(&b), None);
        history.record(&b, &result);
        history.record(&script, &result);
        assert_eq!(history.predict(&rebuilt), Some(fast));
        assert_eq!(history.predict(&b), None);
        assert_eq!(history.predict(&script), None);
    }

    #[test]
    fn bounded_log_keeps_oldest_ids_but_spends_every_pass() {
        let budgets = Budgets::default();
        let mut lane = Lane::new();
        for i in 0..=SHORT_LANE_LOG_LIMIT {
            lane.push(
                (),
                waiter(OperationId::String(i.to_string())),
                100,
                false,
                None,
                &budgets,
            );
        }
        lane.push(
            (),
            waiter(OperationId::default()),
            100,
            false,
            Some(Duration::from_millis(1)),
            &budgets,
        );
        let promotion = lane.pop().unwrap().1.unwrap();
        assert_eq!(promotion.listed.len(), SHORT_LANE_LOG_LIMIT);
        for (i, long) in promotion.listed.iter().enumerate() {
            assert_eq!(long.id.to_string(), i.to_string());
        }
        assert_eq!(promotion.started(), SHORT_LANE_LOG_LIMIT + 1);
        lane.finish(&budgets, true);
        assert_eq!(
            budgets.spent(&OperationId::String(SHORT_LANE_LOG_LIMIT.to_string())),
            1
        );
    }

    #[test]
    fn due_short_enters_the_lane_in_place_at_both_priorities() {
        for priority in [50, 100] {
            let budgets = Budgets::default();
            let mut lane = Lane::new();
            for (item, prediction) in [("long", None), ("short", Some(Duration::from_millis(300)))]
            {
                lane.push(
                    item,
                    waiter(OperationId::default()),
                    priority,
                    true,
                    prediction,
                    &budgets,
                );
            }
            assert!(matches!(lane.pop(), Some(("long", None))));
            let (item, promotion) = lane.pop().unwrap();
            assert_eq!(item, "short");
            assert_eq!(promotion.unwrap().started(), 0);
            lane.finish(&budgets, true);
            assert!(budgets.0.lock().is_empty());
        }
    }

    #[test]
    fn due_short_cannot_take_the_first_waiter_or_last_slot() {
        for priority in [50, 100] {
            let budgets = Budgets::default();
            let mut lane = Lane::new();
            lane.push(
                "long",
                waiter(OperationId::default()),
                priority,
                false,
                None,
                &budgets,
            );
            lane.push(
                "short",
                waiter(OperationId::default()),
                priority,
                true,
                Some(Duration::from_millis(300)),
                &budgets,
            );
            assert_eq!(lane.pop().unwrap().0, "long");
            assert!(matches!(lane.pop(), Some(("short", None))));
        }
    }

    #[test]
    fn slowest_recent_sample_must_be_strictly_under_a_second() {
        let mut recent = Recent::default();
        let fast = Duration::from_millis(300);
        recent.record(fast);
        assert_eq!(recent.short_prediction(), Some(fast));
        recent.record(Duration::from_secs(1));
        for _ in 1..SHORT_LANE_SAMPLES {
            recent.record(fast);
            assert_eq!(recent.short_prediction(), None);
        }
        recent.record(fast);
        assert_eq!(recent.short_prediction(), Some(fast));
    }

    #[test]
    fn endless_shorts_spend_only_successful_starts_then_longs_start_in_order() {
        let budgets = Budgets::default();
        let mut waiting = VecDeque::from(["first", "second"]);
        // One slot per pass, with another short always ready. Even repeated
        // failed dispatches on the first pass must leave all credits intact.
        for slot in 0.. {
            let mut lane = Lane::new();
            for &long in &waiting {
                lane.push(
                    long,
                    waiter(OperationId::from(long)),
                    50,
                    false,
                    None,
                    &budgets,
                );
            }
            lane.push(
                "short",
                waiter(OperationId::default()),
                50,
                false,
                Some(Duration::from_millis(300)),
                &budgets,
            );
            lane.flush();
            let (row, promotion) = lane.pop().unwrap();
            if slot <= SHORT_LANE_PASS_BUDGET {
                assert_eq!(row, "short");
                if slot > 0 {
                    assert_eq!(promotion.unwrap().started(), 2);
                }
            } else {
                assert_eq!(Some(row), waiting.pop_front());
            }
            lane.finish(&budgets, true);
            if waiting.is_empty() {
                break;
            }
        }
    }

    #[test]
    fn one_scan_reserves_the_last_pass_and_replay_charges_only_crossed_longs() {
        let budgets = Budgets::default();
        budgets
            .0
            .lock()
            .insert(OperationId::from("a"), SHORT_LANE_PASS_BUDGET - 1);
        let mut lane = Lane::new();
        for id in ["a", "x", "b", "y"] {
            let short = matches!(id, "x" | "y").then_some(Duration::from_millis(300));
            lane.push(
                id,
                waiter(OperationId::from(id)),
                50,
                false,
                short,
                &budgets,
            );
        }
        lane.flush();
        let (x, pending) = lane.pop().unwrap();
        assert_eq!(x, "x");
        assert_eq!(lane.pop().unwrap().0, "a");
        let (y, sent) = lane.pop().unwrap();
        assert_eq!(y, "y");
        assert_eq!(sent.unwrap().started(), 1);
        assert_eq!(pending.unwrap().started(), 1);
        assert_eq!(lane.pop().unwrap().0, "b");
        lane.finish(&budgets, true);
        Lane::<()>::new().finish(&budgets, false);
        assert_eq!(
            budgets.0.lock()[&OperationId::from("a")],
            SHORT_LANE_PASS_BUDGET
        );
        assert_eq!(budgets.0.lock()[&OperationId::from("b")], 1);
        Lane::<()>::new().finish(&budgets, true);
        assert!(budgets.0.lock().is_empty());
    }

    #[test]
    fn stable_inside_each_priority_and_never_pass_a_memory_deadline() {
        let budgets = Budgets::default();
        let mut lane = Lane::new();
        for priority in [100, 50, 0] {
            for id in 0..5 {
                let prediction = (id == 2 || id == 4).then_some(Duration::from_millis(300));
                lane.push(
                    (priority, id),
                    waiter(OperationId::default()),
                    priority,
                    id == 0,
                    prediction,
                    &budgets,
                );
            }
        }
        lane.flush();
        for priority in [100, 50, 0] {
            for id in [0, 2, 4, 1, 3] {
                let (row, promotion) = lane.pop().unwrap();
                assert_eq!(row, (priority, id));
                assert_eq!(
                    promotion.map(Promotion::started),
                    match id {
                        2 => Some(1),
                        4 => Some(2),
                        _ => None,
                    }
                );
            }
        }
    }
}
