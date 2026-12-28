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

//! Memory-Admission (gate-363) starts an action when its reservation fits in the worker's room.
//! Room is MemAvailable plus the ZFS ARC above c_min plus held reservations, less the floor and all running reservations.
//! The ARC credit is n2064 (2026-12-15), removed and restored on 2026-12-28 (n3387, n3425) once the memory floor caps the actions group.
//! The scheduler's minimum ledger subtracts reservations and never adds the reported ARC credit again.
//!
//! An action that does not fit waits in the queue, in the queue's order.
//! Only the action at the head of the waiting queue may start without fitting, at any priority.
//! It may do so once it has waited its bound: `landing_head_max_wait_s` (60 s in the live config) for a landing head, priority 100 or higher, and `max_wait_s` (300 s) for any other head.
//! Such starts go one at a time: the next head may start without fitting only when the previous such start holds its whole reservation or has ended.
//! A started action is never stopped, slowed or killed.
//!
//! Authority: Blackboard's `docs/gates.md`, gate-363, and `docs/design/memory-admission.md`, section 6 ("So the bound belongs to the head of the queue alone"), approved by Eric on 2026-12-12 at 16:02 as MG 0 and MG 1.
//! The 60 s landing-head bound is Eric's of 2026-12-22 09:49, on M 2: "M2 - waiting 300s is implausibly long - 60s is better".
//! Fork PR #89 let every landing action start at its bound; Eric never approved that, and it is reverted here.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use nativelink_config::constants::{LANDING_PRIORITY_THRESHOLD, MIN_MEMORY_ADMISSION_MAX_WAIT_S};
use nativelink_config::schedulers::MemoryAdmissionSpec;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::MemoryAdmission as MemoryAdmissionProto;
use nativelink_util::action_kind::{ActionKind, ProgramName, TargetKey};
use nativelink_util::action_messages::{OperationId, WorkerId};
use nativelink_util::platform_properties::{PlatformProperties, PlatformPropertyValue};
use nativelink_util::task::JoinHandleDropGuard;
use nativelink_util::{spawn, spawn_blocking};
use tokio::sync::{Notify, watch};
use tracing::{info, warn};

use crate::constants::MEMORY_ADMISSION_SETTINGS_REREAD_INTERVAL;
pub use crate::constants::MEMORY_ADMISSION_WAKE_RISE_KB;
use crate::worker::Worker;

/// One complete operator update, read atomically for a matching pass.
#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    enabled: bool,
    pub(crate) floor_kb: u64,
    reservations_kb: Reservations,
    #[serde(default)]
    reservations_by_program_kb: HashMap<ProgramName, u64>,
    /// Under `[reservations_by_target_kb]`, use the worker's kind and quoted target.
    /// Each target has either a single figure or separate figures by program.
    /// ```toml
    /// Link."pkg:bin" = 8000000
    /// Other.":lean4-root"."lean-check.nu" = 5000000
    /// ```
    #[serde(default)]
    reservations_by_target_kb: HashMap<ActionKind, HashMap<TargetKey, TargetReservation>>,
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(untagged)]
enum TargetReservation {
    AllPrograms(u64),
    ByProgram(HashMap<ProgramName, u64>),
}

impl TargetReservation {
    fn for_program(&self, program: Option<&ProgramName>) -> Option<u64> {
        match self {
            Self::AllPrograms(kb) => Some(*kb),
            Self::ByProgram(programs) => programs.get(program?).copied(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Reservations {
    rust_compile: u64,
    link: u64,
    test: u64,
    other: u64,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum SettingsError {
    #[error("could not read settings: {0}")]
    Read(std::io::ErrorKind),
    #[error("invalid settings: {0}")]
    Parse(toml::de::Error),
    #[error("settings reader failed")]
    Reader,
}

impl Settings {
    fn reservation_kb(
        &self,
        kind: ActionKind,
        program: Option<&ProgramName>,
        target: Option<&TargetKey>,
    ) -> u64 {
        // Explicit reservations bypass this lookup.
        if let Some(target) = target
            && let Some(targets) = self.reservations_by_target_kb.get(&kind)
            && let Some(reservation) = targets.get(target)
            && let Some(kb) = reservation.for_program(program)
        {
            return kb;
        }
        if let Some(kb) = program.and_then(|name| self.reservations_by_program_kb.get(name)) {
            return *kb;
        }
        match kind {
            ActionKind::RustCompile | ActionKind::Unclassified => self.reservations_kb.rust_compile,
            ActionKind::Link => self.reservations_kb.link,
            ActionKind::Test => self.reservations_kb.test,
            ActionKind::Other => self.reservations_kb.other,
        }
    }

    fn read(path: &str) -> Result<Self, SettingsError> {
        let contents =
            std::fs::read_to_string(path).map_err(|error| SettingsError::Read(error.kind()))?;
        toml::from_str(&contents).map_err(SettingsError::Parse)
    }
}

/// Dropping the scheduler stops the reader even if the file never changes.
pub(crate) struct AdmissionSettings {
    state: watch::Receiver<Option<Result<Arc<Settings>, SettingsError>>>,
    _reader: JoinHandleDropGuard<()>,
}

impl AdmissionSettings {
    pub(crate) fn new(path: String, matcher: Arc<Notify>) -> Self {
        let (sender, state) = watch::channel(None);
        let reader = spawn!("memory_admission_settings", async move {
            let mut ticks = tokio::time::interval(MEMORY_ADMISSION_SETTINGS_REREAD_INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                let file = path.clone();
                let result = spawn_blocking!("read_memory_admission_settings", move || {
                    Settings::read(&file).map(Arc::new)
                })
                .await
                .unwrap_or(Err(SettingsError::Reader));
                if sender.send_if_modified(|state| {
                    if state.as_ref() == Some(&result) {
                        return false;
                    }
                    match &result {
                        Ok(settings) => info!(%path, ?settings, "Memory admission settings"),
                        Err(error) => warn!(%path, %error, "Memory admission is off"),
                    }
                    *state = Some(result);
                    true
                }) {
                    matcher.notify_one();
                }
            }
        });
        Self {
            state,
            _reader: reader,
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        matches!(&*self.state.borrow(), Some(Ok(settings)) if settings.enabled)
    }

    /// Wait for the first read before dispatching any work.
    pub(crate) async fn for_pass(&self) -> Option<Arc<Settings>> {
        let mut state = self.state.clone();
        let snapshot = state.wait_for(Option::is_some).await.ok()?;
        snapshot
            .as_ref()?
            .as_ref()
            .ok()
            .filter(|settings| settings.enabled)
            .cloned()
    }
}

/// The Memory-Admission as the scheduler runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryAdmission {
    /// The `minimum` property carrying reservations and capacities.
    pub property: String,
    /// How long the head of the waiting queue waits before it starts
    /// regardless; never under `MIN_MEMORY_ADMISSION_MAX_WAIT_S`.
    max_wait: Duration,
    /// The same bound for a head with execution priority 100 or higher
    /// (a landing head); `max_wait` unless `landing_head_max_wait_s` is set.
    landing_head_max_wait: Duration,
}

impl MemoryAdmission {
    /// The admission a configuration asks for. A wait bound under the least
    /// allowed is raised to it, and the raise is logged.
    #[must_use]
    pub fn from_spec(spec: &MemoryAdmissionSpec) -> Self {
        fn bound(setting: &str, seconds: u64) -> Duration {
            if seconds < MIN_MEMORY_ADMISSION_MAX_WAIT_S {
                warn!(
                    configured_max_wait_s = seconds,
                    used_max_wait_s = MIN_MEMORY_ADMISSION_MAX_WAIT_S,
                    "memory_admission.{setting} is under the least allowed; using the least allowed"
                );
            }
            Duration::from_secs(seconds.max(MIN_MEMORY_ADMISSION_MAX_WAIT_S))
        }
        let max_wait = bound("max_wait_s", spec.max_wait_s);
        Self {
            property: spec.property.clone(),
            max_wait,
            landing_head_max_wait: spec.landing_head_max_wait_s.map_or(max_wait, |seconds| {
                bound("landing_head_max_wait_s", seconds)
            }),
        }
    }

    /// Use the same bound for the matcher's wake-up and the forced start.
    pub(crate) const fn max_wait_for(&self, priority: i32) -> Duration {
        if priority >= LANDING_PRIORITY_THRESHOLD {
            self.landing_head_max_wait
        } else {
            self.max_wait
        }
    }

    /// What the worker is told on connecting, so it reports its capacity.
    #[must_use]
    pub fn for_worker(&self) -> MemoryAdmissionProto {
        MemoryAdmissionProto {
            property: self.property.clone(),
        }
    }

    /// The action's Memory-Reservation in KiB, if it carries one.
    #[must_use]
    pub fn reservation_kb(&self, platform_properties: &PlatformProperties) -> Option<u64> {
        match platform_properties.properties.get(&self.property) {
            Some(PlatformPropertyValue::Minimum(kb)) => Some(*kb),
            _ => None,
        }
    }

    /// Supply the default reservation only in the typed copy sent to the worker.
    /// The client’s digest and cache key stay unchanged.
    #[must_use]
    pub(crate) fn with_default_reservation(
        &self,
        kind: ActionKind,
        program: Option<&ProgramName>,
        target: Option<&TargetKey>,
        settings: &Settings,
        mut platform_properties: PlatformProperties,
    ) -> PlatformProperties {
        platform_properties
            .properties
            .entry(self.property.clone())
            .or_insert_with(|| {
                PlatformPropertyValue::Minimum(settings.reservation_kb(kind, program, target))
            });
        platform_properties
    }

    /// The action's properties without its Memory-Reservation: what a start
    /// at the bound must still fit, since only memory is waived.
    #[must_use]
    pub fn without_reservation(
        &self,
        platform_properties: &PlatformProperties,
    ) -> PlatformProperties {
        let mut properties = platform_properties.clone();
        properties.properties.remove(&self.property);
        properties
    }
}

/// What a worker reported of its memory for the Memory-Admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportedMemory {
    /// The reported capacity (without the ZFS cache) and, for the logs, the ARC above c_min from this same sample.
    Capacity {
        capacity_kb: u64,
        arc_reclaimable_kb: u64,
    },
    /// The worker could not read its memory; admission falls back to the
    /// capacity it registered with.
    Unreadable,
}

/// Where the action started at the bound stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForcedStage {
    /// Placed by this pass; its dispatch may still be in flight.
    Dispatching,
    /// Seen running on its worker at the start of a later pass.
    Running,
}

/// The one action started at the bound that the next such start waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ForcedStart {
    operation_id: OperationId,
    worker_id: WorkerId,
    reservation_kb: u64,
    stage: ForcedStage,
}

/// The release of the head of the waiting queue at the bound.
#[derive(Debug, Default)]
pub struct MemoryRelease {
    /// The first action this pass found waiting for room: the head of the
    /// waiting queue, the only one that may start at the bound.
    pass_head: Option<OperationId>,
    /// The Memory-Reservation of the head the last pass found, kept past
    /// the pass: a capacity report that brings a worker's room up to it
    /// wakes the matcher however small the rise (`wakes_matcher`).
    head_reservation_kb: Option<u64>,
    /// The last action started at the bound, until it holds its whole
    /// reservation or has ended.
    forced: Option<ForcedStart>,
}

impl MemoryRelease {
    /// A matching pass begins. The pass before it has finished its
    /// dispatches, so an action it started at the bound is either running
    /// on its worker or its dispatch failed and nothing waits for it.
    pub fn begin_pass<'a>(&mut self, find_worker: impl Fn(&WorkerId) -> Option<&'a Worker>) {
        self.pass_head = None;
        if let Some(forced) = &mut self.forced
            && forced.stage == ForcedStage::Dispatching
        {
            if find_worker(&forced.worker_id)
                .and_then(|worker| worker.running_action_infos.get(&forced.operation_id))
                .is_some()
            {
                forced.stage = ForcedStage::Running;
            } else {
                self.forced = None;
            }
        }
    }

    /// Only the first waiting operation in a pass, at any priority, can start at the bound.
    /// Uncacheable executions can share a qualifier but have distinct operation IDs.
    pub fn is_pass_head(&mut self, operation_id: &OperationId, reservation_kb: u64) -> bool {
        if self.pass_head.is_none() {
            self.pass_head = Some(operation_id.clone());
            self.head_reservation_kb = Some(reservation_kb);
        }
        self.pass_head.as_ref() == Some(operation_id)
    }

    /// Whether a worker's room moving from `before_kb` to `after_kb` on a
    /// capacity report should wake the matcher (`wakes_matcher`).
    #[must_use]
    pub fn report_wakes_matcher(&self, before_kb: u64, after_kb: u64) -> bool {
        wakes_matcher(before_kb, after_kb, self.head_reservation_kb)
    }

    /// Whether the last action started at the bound still holds back the
    /// next: it is running and its reported memory is under its reservation,
    /// or its dispatch is still in flight. Forgets it once it does not.
    pub fn outstanding<'a>(
        &mut self,
        find_worker: impl Fn(&WorkerId) -> Option<&'a Worker>,
    ) -> bool {
        let Some(forced) = &self.forced else {
            return false;
        };
        let held_back = match find_worker(&forced.worker_id)
            .and_then(|worker| worker.running_action_infos.get(&forced.operation_id))
        {
            Some(pending) => pending.reported_peak_memory_kb < forced.reservation_kb,
            None => forced.stage == ForcedStage::Dispatching,
        };
        if !held_back {
            self.forced = None;
        }
        held_back
    }

    /// Whether `worker`'s report may have freed the next start at the
    /// bound: the action it waits for runs there and has reached its
    /// reservation.
    #[must_use]
    pub fn reached_by(&self, worker: &Worker) -> bool {
        self.forced.as_ref().is_some_and(|forced| {
            forced.worker_id == worker.id
                && worker
                    .running_action_infos
                    .get(&forced.operation_id)
                    .is_some_and(|pending| pending.reported_peak_memory_kb >= forced.reservation_kb)
        })
    }

    /// Records the action just started at the bound.
    pub fn started(&mut self, operation_id: OperationId, worker_id: WorkerId, reservation_kb: u64) {
        self.forced = Some(ForcedStart {
            operation_id,
            worker_id,
            reservation_kb,
            stage: ForcedStage::Dispatching,
        });
    }
}

/// The bound counts from first queueing. A backpressure requeue does not restart it.
#[must_use]
pub fn waited_the_bound(max_wait: Duration, insert_timestamp: SystemTime, now: SystemTime) -> bool {
    now.duration_since(insert_timestamp)
        .is_ok_and(|waited| waited >= max_wait)
}

/// A capacity rise of at least 256 MiB wakes the matcher independently of action reservations.
/// A smaller rise also wakes it if the waiting head now fits and did not fit before.
/// Other reports leave the matcher asleep to avoid a pass every second.
#[must_use]
pub fn wakes_matcher(before_kb: u64, after_kb: u64, head_reservation_kb: Option<u64>) -> bool {
    if after_kb <= before_kb {
        return false;
    }
    after_kb - before_kb >= MEMORY_ADMISSION_WAKE_RISE_KB
        || head_reservation_kb.is_some_and(|head_kb| before_kb < head_kb && head_kb <= after_kb)
}
