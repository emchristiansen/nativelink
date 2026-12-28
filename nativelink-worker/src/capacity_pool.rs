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

//! PROTOTYPE, not for merge or deployment (nix-config #1945, O 20): the
//! worker's physical pool at the lifetime of the process, and the durable
//! final each admitted attempt publishes.
//!
//! Without a [`CapacityPool`] the worker builds its slots and its in-flight
//! count on every connection, so a reconnect presents the same process as a
//! second, empty pool. With one, the slots, the count and the set of
//! running operations are built once, and one registration is written for
//! them before the first connection.
//!
//! An attempt's occupancy is retired exactly once, on every path, and only
//! then is its final published: complete, durable, never replaced, with the
//! result and any pause in the one record. The message to the scheduler
//! follows and is a notification; nothing here waits for its reply.

use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use nativelink_config::cas_server::{LocalWorkerConfig, WorkerProperty};
use nativelink_error::{Code, Error, make_err};
use nativelink_util::capacity_channel::{
    DispatchKey, FinalCategory, LaunchConfig, Pause, PoolRegistration, ProcessLifetime, SCHEMA,
    WorkerFacts, WorkerFinal, read_view,
};
use parking_lot::Mutex;
use tracing::{error, warn};

use crate::action_slots::{self, ActionSlots};

/// The pool of one worker process.
#[derive(Debug)]
pub struct CapacityPool {
    facts: WorkerFacts,
    door_record: PathBuf,
    registration: PoolRegistration,
    slots: ActionSlots,
    in_flight: Arc<AtomicU64>,
    running_operations: Arc<Mutex<HashSet<String>>>,
    /// Fault point for tests: the process "ends" after an attempt's
    /// occupancy is retired and before its final is published.
    die_after_retirement: AtomicBool,
    /// Operations the scheduler asked this worker to kill.
    kill_requested: Mutex<HashSet<String>>,
}

impl CapacityPool {
    /// Builds the pool once and writes its registration once. `facts_dir`
    /// is the worker's fact directory; `door_record` is where the door
    /// publishes its committed view.
    pub fn new(
        config: &LocalWorkerConfig,
        facts_dir: impl Into<PathBuf>,
        door_record: impl Into<PathBuf>,
    ) -> Result<Arc<Self>, Error> {
        let facts = WorkerFacts::new(facts_dir);
        let process = ProcessLifetime::of_this_process()
            .map_err(|err| make_err!(Code::Internal, "Reading this process's lifetime: {err}"))?;
        let pool_instance = std::fs::read_to_string("/proc/sys/kernel/random/uuid")
            .map(|uuid| uuid.trim().to_string())
            .map_err(|err| make_err!(Code::Internal, "Choosing a pool instance: {err}"))?;
        let mut platform_minimums = BTreeMap::new();
        for (name, property) in &config.platform_properties {
            // Only values the configuration states outright are registered;
            // a queried value is resolved at connection and is not here.
            if let WorkerProperty::Values(values) = property
                && let [value] = values.as_slice()
                && let Ok(value) = value.parse::<u64>()
            {
                platform_minimums.insert(name.clone(), value);
            }
        }
        let registration = PoolRegistration {
            schema: SCHEMA,
            pool_instance,
            process,
            worker_name: config.name.clone(),
            launch_config: launch_config(config),
            stated_capacity: action_slots::capacity(config),
            platform_minimums,
        };
        facts
            .write_registration(&registration)
            .map_err(|err| make_err!(Code::Internal, "Writing the pool registration: {err}"))?;
        Ok(Arc::new(Self {
            facts,
            door_record: door_record.into(),
            registration,
            slots: ActionSlots::new(config),
            in_flight: Arc::new(AtomicU64::new(0)),
            running_operations: Arc::new(Mutex::new(HashSet::new())),
            die_after_retirement: AtomicBool::new(false),
            kill_requested: Mutex::new(HashSet::new()),
        }))
    }

    /// The identity this pool registered under.
    #[must_use]
    pub fn pool_instance(&self) -> &str {
        &self.registration.pool_instance
    }

    #[must_use]
    pub const fn registration(&self) -> &PoolRegistration {
        &self.registration
    }

    /// Attempts in flight in this pool: dispatched and not yet retired.
    #[must_use]
    pub fn in_flight(&self) -> u64 {
        self.in_flight.load(Ordering::Acquire)
    }

    /// Arms the fault point: the next attempt to end retires its occupancy
    /// and publishes nothing, as a process that died at that instant.
    pub fn die_after_next_retirement(&self) {
        self.die_after_retirement.store(true, Ordering::Release);
    }

    pub(crate) fn slots(&self) -> ActionSlots {
        self.slots.clone()
    }

    pub(crate) fn in_flight_counter(&self) -> Arc<AtomicU64> {
        self.in_flight.clone()
    }

    pub(crate) fn running_operations(&self) -> Arc<Mutex<HashSet<String>>> {
        self.running_operations.clone()
    }

    /// Notes that the scheduler asked for `operation_id` to be killed, so
    /// its final says so.
    pub(crate) fn note_kill_requested(&self, operation_id: &str) {
        if self.running_operations.lock().contains(operation_id) {
            self.kill_requested.lock().insert(operation_id.to_string());
        }
    }

    /// The open grant the door's committed view holds for `operation_id`
    /// on this pool's current generation. Without one the worker starts
    /// nothing.
    pub(crate) fn grant_for(&self, operation_id: &str) -> Option<DispatchKey> {
        let view = match read_view(&self.door_record) {
            Ok(view) => view?,
            Err(err) => {
                warn!(?err, "Could not read the door's committed view");
                return None;
            }
        };
        let generation = view.current_generation(self.pool_instance())?.generation;
        // An attempt that already published its final is over here, though
        // the door may not have read it yet: its grant is not this
        // dispatch's.
        view.open_grants(generation)
            .filter(|grant| !self.facts.has_final(&grant.key))
            .find(|grant| grant.key.request.operation == operation_id)
            .map(|grant| grant.key.clone())
    }

    /// Takes one place in the pool for an admitted attempt.
    pub(crate) fn begin(self: &Arc<Self>, operation_id: String, key: DispatchKey) -> AttemptFinal {
        self.in_flight.fetch_add(1, Ordering::Release);
        self.running_operations.lock().insert(operation_id.clone());
        AttemptFinal {
            pool: self.clone(),
            operation_id,
            key,
            execution_began: Arc::new(AtomicBool::new(false)),
            finished: AtomicBool::new(false),
        }
    }
}

/// The capacity fields of `config`.
#[must_use]
pub const fn launch_config(config: &LocalWorkerConfig) -> LaunchConfig {
    LaunchConfig {
        single_use: config.single_use,
        max_inflight_tasks: config.max_inflight_tasks,
        max_fetching_tasks: config.max_fetching_tasks,
    }
}

/// One admitted attempt's place in the pool and its final. Finishing it, or
/// dropping it unfinished, retires the place once and then publishes the
/// final once.
#[derive(Debug)]
pub(crate) struct AttemptFinal {
    pool: Arc<CapacityPool>,
    operation_id: String,
    key: DispatchKey,
    execution_began: Arc<AtomicBool>,
    finished: AtomicBool,
}

impl AttemptFinal {
    /// Set when the command starts.
    pub(crate) fn execution_began(&self) -> Arc<AtomicBool> {
        self.execution_began.clone()
    }

    pub(crate) fn was_kill_requested(&self) -> bool {
        self.pool.kill_requested.lock().contains(&self.operation_id)
    }

    /// Retires the attempt's occupancy, then publishes its final.
    pub(crate) fn finish(
        &self,
        category: FinalCategory,
        pause: Option<Pause>,
        result: Option<&[u8]>,
    ) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        // Occupancy first: when the final is visible, the place is free.
        self.pool
            .running_operations
            .lock()
            .remove(&self.operation_id);
        self.pool.kill_requested.lock().remove(&self.operation_id);
        self.pool.in_flight.fetch_sub(1, Ordering::Release);
        if self.pool.die_after_retirement.swap(false, Ordering::AcqRel) {
            return;
        }
        let worker_final = WorkerFinal {
            schema: SCHEMA,
            pool_instance: self.pool.pool_instance().to_string(),
            key: self.key.clone(),
            category,
            execution_began: self.execution_began.load(Ordering::Acquire),
            pause,
            result: None,
        };
        match self.pool.facts.publish_final(worker_final, result) {
            Ok(true) => {}
            Ok(false) => warn!(
                grant = self.key.grant,
                "This grant already has a final; the first one stands"
            ),
            // The grant stays charged: an unpublished final is reconciled
            // as a worker loss, never assumed.
            Err(err) => error!(?err, grant = self.key.grant, "Could not publish the final"),
        }
    }
}

impl Drop for AttemptFinal {
    fn drop(&mut self) {
        let category = if self.was_kill_requested() {
            FinalCategory::Killed
        } else {
            FinalCategory::EndedWithoutResult
        };
        self.finish(category, None, None);
    }
}
