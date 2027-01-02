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

//! PROTOTYPE, test-only (nix-config #1945, O 20): a stand-in for the door
//! and for the host facts it reads.
//!
//! `StubDoor` is NOT the door. It has what the capacity channel needs of
//! one: a single order of transitions, a durable record that is the only
//! charge of worker capacity, and recovery from that record and the host.
//! It decides nothing about memory, rank or order; a test says which
//! request is the head. Lean decides nothing here.
//!
//! `FakeHost` stands for every kernel fact: which process lifetimes exist,
//! what the trusted launch configuration of a worker is, whether a grant's
//! group was entered and whether it is populated.
//!
//! The immutable dispatch reference of landing-speed-astra's property 8
//! analysis is STUBBED: a request is an opaque identity, and nothing here
//! binds a launcher from a dispatch reference without an issuer call. The
//! hung-issuer liveness question stays open against property 8.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nativelink_util::capacity_channel::{
    Claim, DispatchKey, DoorView, FinalCategory, GenerationView, GrantState, GrantView,
    LaunchConfig, Pause, PoolRegistration, ProcessLifetime, RequestId, ResultRef, WorkerFacts,
    publish_view,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// `nativelink_worker::constants::DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK`.
/// `nativelink-worker`'s tests hold `LaunchConfig::capacity` with this
/// value equal to the fork's `action_slots::capacity`.
pub(crate) const DEFAULT_FETCH_PER_INFLIGHT: u64 = 2;

/// Whether a grant's group ever held its process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Witness {
    NotEntered,
    Entered,
    /// The evidence does not agree with itself.
    Contradictory,
}

#[derive(Default)]
struct HostState {
    alive: HashSet<ProcessLifetime>,
    trusted: HashMap<String, (LaunchConfig, BTreeMap<String, u64>)>,
    witness: HashMap<u64, Witness>,
    populated: HashSet<u64>,
    next_pid: u32,
}

/// The host facts the door reads for itself.
#[derive(Default)]
pub(crate) struct FakeHost {
    state: Mutex<HostState>,
}

impl FakeHost {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// A new live process.
    pub(crate) fn spawn_process(&self) -> ProcessLifetime {
        let mut state = self.state.lock();
        state.next_pid += 1;
        let lifetime = ProcessLifetime {
            boot_id: "boot".to_string(),
            pid: state.next_pid,
            start_time: u64::from(state.next_pid) * 100,
        };
        state.alive.insert(lifetime.clone());
        lifetime
    }

    pub(crate) fn end_process(&self, lifetime: &ProcessLifetime) {
        self.state.lock().alive.remove(lifetime);
    }

    pub(crate) fn process_alive(&self, lifetime: &ProcessLifetime) -> bool {
        self.state.lock().alive.contains(lifetime)
    }

    /// The launch configuration the door trusts for `worker_name`.
    pub(crate) fn trust_launch_config(
        &self,
        worker_name: &str,
        config: LaunchConfig,
        minimums: BTreeMap<String, u64>,
    ) {
        self.state
            .lock()
            .trusted
            .insert(worker_name.to_string(), (config, minimums));
    }

    fn trusted(&self, worker_name: &str) -> Option<(LaunchConfig, BTreeMap<String, u64>)> {
        self.state.lock().trusted.get(worker_name).cloned()
    }

    /// The move of a bound process into the group of `grant`.
    fn enter(&self, grant: u64) {
        let mut state = self.state.lock();
        state.witness.insert(grant, Witness::Entered);
        state.populated.insert(grant);
    }

    pub(crate) fn entry_witness(&self, grant: u64) -> Witness {
        self.state
            .lock()
            .witness
            .get(&grant)
            .copied()
            .unwrap_or(Witness::NotEntered)
    }

    pub(crate) fn set_witness(&self, grant: u64, witness: Witness) {
        self.state.lock().witness.insert(grant, witness);
    }

    pub(crate) fn group_populated(&self, grant: u64) -> bool {
        self.state.lock().populated.contains(&grant)
    }

    /// The last process left the group of `grant`.
    pub(crate) fn empty_group(&self, grant: u64) {
        self.state.lock().populated.remove(&grant);
    }
}

/// One transition of the door's record. The record is these, in order.
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Event {
    GenerationAssigned {
        generation: u64,
        registration: PoolRegistration,
        capacity: u64,
    },
    GenerationRetired {
        generation: u64,
    },
    Unpaused {
        generation: u64,
    },
    Announced {
        request: RequestId,
    },
    Bound {
        request: RequestId,
        binding_generation: u64,
        waiter: ProcessLifetime,
        worker_generation: u64,
    },
    BindingInvalidated {
        request: RequestId,
    },
    /// The one charge: the grant and its claim, together.
    GrantCommitted {
        key: DispatchKey,
        claim: Claim,
        waiter: ProcessLifetime,
    },
    Entered {
        grant: u64,
    },
    /// The release and any pause, in one transition.
    Settled {
        grant: u64,
        category: FinalCategory,
        pause: Option<Pause>,
        result: Option<ResultRef>,
    },
    ReleasedUnused {
        grant: u64,
    },
    SettledLost {
        grant: u64,
    },
    MemoryPromiseReleased {
        grant: u64,
    },
    Observation {
        grant: u64,
        what: String,
    },
}

#[derive(Clone, Debug)]
struct Generation {
    registration: PoolRegistration,
    capacity: u64,
    retired: bool,
    paused: Option<Pause>,
    grants_ever: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Binding {
    pub(crate) generation: u64,
    pub(crate) waiter: ProcessLifetime,
    pub(crate) worker_generation: u64,
}

#[derive(Clone, Debug, Default)]
struct Request {
    binding: Option<Binding>,
    bindings_ever: u64,
    granted: bool,
}

#[derive(Clone, Debug)]
struct Grant {
    key: DispatchKey,
    claim: Claim,
    waiter: ProcessLifetime,
    state: GrantState,
    memory_promise_open: bool,
    result: Option<ResultRef>,
}

#[derive(Default)]
struct State {
    generations: BTreeMap<u64, Generation>,
    requests: BTreeMap<RequestId, Request>,
    grants: BTreeMap<u64, Grant>,
    observations: Vec<(u64, String)>,
    events: u64,
}

impl State {
    fn apply(&mut self, event: &Event) {
        self.events += 1;
        match event {
            Event::GenerationAssigned {
                generation,
                registration,
                capacity,
            } => {
                self.generations.insert(
                    *generation,
                    Generation {
                        registration: registration.clone(),
                        capacity: *capacity,
                        retired: false,
                        paused: None,
                        grants_ever: 0,
                    },
                );
            }
            Event::GenerationRetired { generation } => {
                if let Some(generation) = self.generations.get_mut(generation) {
                    generation.retired = true;
                }
            }
            Event::Unpaused { generation } => {
                if let Some(generation) = self.generations.get_mut(generation) {
                    generation.paused = None;
                }
            }
            Event::Announced { request } => {
                self.requests.entry(request.clone()).or_default();
            }
            Event::Bound {
                request,
                binding_generation,
                waiter,
                worker_generation,
            } => {
                let request = self.requests.entry(request.clone()).or_default();
                // The binding before, if any, is retired by this one.
                request.bindings_ever = *binding_generation;
                request.binding = Some(Binding {
                    generation: *binding_generation,
                    waiter: waiter.clone(),
                    worker_generation: *worker_generation,
                });
            }
            Event::BindingInvalidated { request } => {
                // Back to announced, in the same attempt.
                if let Some(request) = self.requests.get_mut(request) {
                    request.binding = None;
                }
            }
            Event::GrantCommitted { key, claim, waiter } => {
                if let Some(generation) = self.generations.get_mut(&key.worker_generation) {
                    generation.grants_ever += 1;
                }
                if let Some(request) = self.requests.get_mut(&key.request) {
                    request.granted = true;
                }
                self.grants.insert(
                    key.grant,
                    Grant {
                        key: key.clone(),
                        claim: claim.clone(),
                        waiter: waiter.clone(),
                        state: GrantState::Committed,
                        memory_promise_open: true,
                        result: None,
                    },
                );
            }
            Event::Entered { grant } => {
                if let Some(grant) = self.grants.get_mut(grant) {
                    grant.state = GrantState::Entered;
                }
            }
            Event::Settled {
                grant,
                category,
                pause,
                result,
            } => {
                let Some(grant) = self.grants.get_mut(grant) else {
                    return;
                };
                grant.state = GrantState::Settled {
                    category: *category,
                };
                grant.result.clone_from(result);
                if let Some(generation) = self.generations.get_mut(&grant.key.worker_generation) {
                    // A pause is set with the release that carries it, and
                    // a release that carries none lifts nothing.
                    if pause.is_some() {
                        generation.paused.clone_from(pause);
                    }
                    if generation.registration.launch_config.single_use {
                        generation.retired = true;
                    }
                }
            }
            Event::ReleasedUnused { grant } => {
                if let Some(grant) = self.grants.get_mut(grant) {
                    grant.state = GrantState::ReleasedUnused;
                    grant.memory_promise_open = false;
                }
            }
            Event::SettledLost { grant } => {
                if let Some(grant) = self.grants.get_mut(grant) {
                    grant.state = GrantState::SettledLost;
                }
            }
            Event::MemoryPromiseReleased { grant } => {
                if let Some(grant) = self.grants.get_mut(grant) {
                    grant.memory_promise_open = false;
                }
            }
            Event::Observation { grant, what } => {
                self.observations.push((*grant, what.clone()));
            }
        }
    }

    fn open_grants(&self, generation: u64) -> impl Iterator<Item = &Grant> {
        self.grants
            .values()
            .filter(move |grant| grant.key.worker_generation == generation && grant.state.is_open())
    }
}

/// A named point at which the door "crashes": the caller drops it and
/// opens it again from its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    AfterCommitBeforeMove,
    AfterMoveBeforeEntryRecorded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum GrantOutcome {
    Granted(u64),
    /// The request stays where it is; nothing was charged.
    Waiting(&'static str),
    Refused(&'static str),
    /// The fault point was reached. The door must be dropped and reopened.
    Crashed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RegistrationOutcome {
    Assigned(u64),
    Known(u64),
    /// No capacity is conferred.
    Unverified(&'static str),
}

const RECORD_NAME: &str = "record.jsonl";

pub(crate) struct StubDoor {
    record_dir: PathBuf,
    facts: WorkerFacts,
    host: Arc<FakeHost>,
    state: State,
    log: File,
    /// An unresolved discrepancy between the record and the host. While it
    /// stands, nothing is granted and no uncertain claim is reused.
    incomplete_reading: bool,
}

impl StubDoor {
    /// Opens the door from its durable record, then reconciles that record
    /// with the host before anything else is done.
    pub(crate) fn open(record_dir: &Path, facts_dir: &Path, host: Arc<FakeHost>) -> Self {
        fs::create_dir_all(record_dir).unwrap();
        let path = record_dir.join(RECORD_NAME);
        let mut state = State::default();
        if let Ok(record) = fs::read_to_string(&path) {
            for line in record.lines() {
                let event: Event = serde_json::from_str(line).unwrap();
                state.apply(&event);
            }
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let mut door = Self {
            record_dir: record_dir.to_path_buf(),
            facts: WorkerFacts::new(facts_dir),
            host,
            state,
            log,
            incomplete_reading: false,
        };
        door.reconcile();
        door.publish();
        door
    }

    /// Makes one transition durable, then applies it. Nothing takes effect
    /// before its write.
    fn commit(&mut self, event: Event) {
        let mut line = serde_json::to_vec(&event).unwrap();
        line.push(b'\n');
        self.log.write_all(&line).unwrap();
        self.log.sync_data().unwrap();
        self.state.apply(&event);
    }

    fn observe(&mut self, grant: u64, what: &str) {
        let known = self
            .state
            .observations
            .iter()
            .any(|(observed, text)| *observed == grant && text == what);
        if !known {
            self.commit(Event::Observation {
                grant,
                what: what.to_string(),
            });
        }
    }

    /// Publishes the committed view. A reader that never sees a notice
    /// reads the same view.
    fn publish(&self) {
        publish_view(&self.record_dir, &self.view()).unwrap();
    }

    pub(crate) fn view(&self) -> DoorView {
        DoorView {
            version: self.state.events,
            generations: self
                .state
                .generations
                .iter()
                .map(|(number, generation)| GenerationView {
                    generation: *number,
                    pool_instance: generation.registration.pool_instance.clone(),
                    capacity: generation.capacity,
                    minimums: generation.registration.platform_minimums.clone(),
                    retired: generation.retired,
                    paused: generation.paused.clone(),
                })
                .collect(),
            grants: self
                .state
                .grants
                .values()
                .map(|grant| GrantView {
                    key: grant.key.clone(),
                    claim: grant.claim.clone(),
                    state: grant.state.clone(),
                    result: grant.result.clone(),
                })
                .collect(),
        }
    }

    /// After a return: every grant whose move is not recorded is settled
    /// against the host before any capacity is used again.
    fn reconcile(&mut self) {
        let uncertain: Vec<(u64, ProcessLifetime)> = self
            .state
            .grants
            .values()
            .filter(|grant| grant.state == GrantState::Committed)
            .map(|grant| (grant.key.grant, grant.waiter.clone()))
            .collect();
        for (grant, waiter) in uncertain {
            match self.host.entry_witness(grant) {
                Witness::Entered => self.commit(Event::Entered { grant }),
                Witness::NotEntered if self.host.process_alive(&waiter) => {
                    // The original grant, to its original live waiter: the
                    // one move it was committed for.
                    self.host.enter(grant);
                    self.commit(Event::Entered { grant });
                }
                Witness::NotEntered => {
                    // Evidence of non-entry and no waiter: released once.
                    self.commit(Event::ReleasedUnused { grant });
                }
                Witness::Contradictory => {
                    self.incomplete_reading = true;
                    self.observe(
                        grant,
                        "contradictory entry evidence; the claim stays charged",
                    );
                }
            }
        }
    }

    pub(crate) const fn incomplete_reading(&self) -> bool {
        self.incomplete_reading
    }

    /// Reads the worker's registrations and verifies each against the
    /// host. A verified pool gets one generation, kept for as long as the
    /// pool lives.
    pub(crate) fn read_registrations(&mut self) -> Vec<(String, RegistrationOutcome)> {
        let registrations = self.facts.read_registrations().unwrap();
        let mut outcomes = Vec::new();
        for registration in registrations {
            let outcome = self.verify(&registration);
            outcomes.push((registration.pool_instance.clone(), outcome));
        }
        self.publish();
        outcomes
    }

    fn verify(&mut self, registration: &PoolRegistration) -> RegistrationOutcome {
        if let Some((generation, _)) = self.state.generations.iter().find(|(_, generation)| {
            generation.registration.pool_instance == registration.pool_instance
        }) {
            return RegistrationOutcome::Known(*generation);
        }
        // The lifetime is the door's own reading, not the worker's word.
        if !self.host.process_alive(&registration.process) {
            return RegistrationOutcome::Unverified("no such process lifetime");
        }
        // One pool per process lifetime: another name or id adds nothing.
        if self.state.generations.values().any(|generation| {
            !generation.retired && generation.registration.process == registration.process
        }) {
            return RegistrationOutcome::Unverified("this process already has a pool");
        }
        let Some((config, minimums)) = self.host.trusted(&registration.worker_name) else {
            return RegistrationOutcome::Unverified("no trusted launch configuration");
        };
        if config != registration.launch_config {
            return RegistrationOutcome::Unverified("launch configuration differs");
        }
        // The capacity is derived here; the stated one must agree.
        let capacity = config.capacity(DEFAULT_FETCH_PER_INFLIGHT);
        if capacity != registration.stated_capacity {
            return RegistrationOutcome::Unverified("stated capacity differs from the derived one");
        }
        if minimums != registration.platform_minimums {
            return RegistrationOutcome::Unverified("platform vector differs");
        }
        let generation = self
            .state
            .generations
            .keys()
            .max()
            .map_or(1, |last| last + 1);
        self.commit(Event::GenerationAssigned {
            generation,
            registration: registration.clone(),
            capacity,
        });
        RegistrationOutcome::Assigned(generation)
    }

    /// The generation a pool has now.
    pub(crate) fn generation_of(&self, pool_instance: &str) -> Option<u64> {
        self.view()
            .current_generation(pool_instance)
            .map(|generation| generation.generation)
    }

    pub(crate) fn announce(&mut self, request: &RequestId) {
        if !self.state.requests.contains_key(request) {
            self.commit(Event::Announced {
                request: request.clone(),
            });
        }
    }

    /// Binds a live waiter to an announced request on a worker generation.
    /// A later binding of the same attempt displaces the earlier one. It
    /// charges nothing.
    pub(crate) fn bind(
        &mut self,
        request: &RequestId,
        waiter: &ProcessLifetime,
        worker_generation: u64,
    ) -> Result<u64, &'static str> {
        let Some(known) = self.state.requests.get(request) else {
            return Err("never announced");
        };
        if known.granted {
            return Err("the attempt already has its grant");
        }
        // A later attempt of an operation follows the recorded outcome of
        // the earlier one: two attempts never hold open grants together.
        if self.state.grants.values().any(|grant| {
            grant.state.is_open()
                && grant.key.request != *request
                && grant.key.request.origin == request.origin
                && grant.key.request.epoch == request.epoch
                && grant.key.request.operation == request.operation
        }) {
            return Err("an earlier attempt of the operation is not closed");
        }
        if !self
            .state
            .generations
            .get(&worker_generation)
            .is_some_and(|generation| !generation.retired)
        {
            return Err("no-worker");
        }
        let binding_generation = known.bindings_ever + 1;
        self.commit(Event::Bound {
            request: request.clone(),
            binding_generation,
            waiter: waiter.clone(),
            worker_generation,
        });
        Ok(binding_generation)
    }

    pub(crate) fn binding(&self, request: &RequestId) -> Option<Binding> {
        self.state.requests.get(request)?.binding.clone()
    }

    pub(crate) fn is_announced(&self, request: &RequestId) -> bool {
        self.state.requests.contains_key(request)
    }

    /// The grant transition. The test stands for the decision that the
    /// request is the head and that there is room; this checks the binding,
    /// the worker generation and the capacity, and commits the grant and
    /// its charge as one durable transition before the move.
    pub(crate) fn grant(
        &mut self,
        request: &RequestId,
        binding_generation: u64,
        claim: &Claim,
        fault: Option<Fault>,
    ) -> GrantOutcome {
        if self.incomplete_reading {
            return GrantOutcome::Waiting("incomplete-reading");
        }
        let Some(known) = self.state.requests.get(request) else {
            return GrantOutcome::Refused("never announced");
        };
        if known.granted {
            return GrantOutcome::Refused("the attempt already has its grant");
        }
        let Some(binding) = known.binding.clone() else {
            return GrantOutcome::Waiting("no-launcher");
        };
        if binding.generation != binding_generation {
            return GrantOutcome::Refused("obsolete binding");
        }
        if !self.host.process_alive(&binding.waiter) {
            return GrantOutcome::Waiting("no-launcher");
        }
        let Some(generation) = self.state.generations.get(&binding.worker_generation) else {
            return GrantOutcome::Waiting("no-worker");
        };
        if generation.retired {
            return GrantOutcome::Waiting("no-worker");
        }
        if generation.paused.is_some() {
            return GrantOutcome::Waiting("worker-paused");
        }
        if generation.registration.launch_config.single_use && generation.grants_ever > 0 {
            return GrantOutcome::Waiting("no-worker");
        }
        let view = self.view();
        // An unbounded generation (capacity 0) has no slot count to run
        // out of, and gets none here.
        if view.free_slots(binding.worker_generation) == Some(0) {
            return GrantOutcome::Waiting("no-slot");
        }
        let free = view.free_minimums(binding.worker_generation);
        for (name, wanted) in &claim.minimums {
            match free.get(name) {
                None => return GrantOutcome::Refused("a claim the worker never registered"),
                Some(left) if left < wanted => return GrantOutcome::Waiting("no-platform-room"),
                Some(_) => {}
            }
        }
        let grant = self.state.grants.keys().max().map_or(1, |last| last + 1);
        let key = DispatchKey {
            worker_generation: binding.worker_generation,
            binding_generation,
            grant,
            request: request.clone(),
        };
        self.commit(Event::GrantCommitted {
            key,
            claim: claim.clone(),
            waiter: binding.waiter,
        });
        if fault == Some(Fault::AfterCommitBeforeMove) {
            return GrantOutcome::Crashed;
        }
        // The binding generation is checked again at the move.
        if self.binding(request).map(|binding| binding.generation) != Some(binding_generation) {
            return GrantOutcome::Refused("obsolete binding at the move");
        }
        self.host.enter(grant);
        if fault == Some(Fault::AfterMoveBeforeEntryRecorded) {
            return GrantOutcome::Crashed;
        }
        self.commit(Event::Entered { grant });
        self.publish();
        GrantOutcome::Granted(grant)
    }

    pub(crate) fn key(&self, grant: u64) -> DispatchKey {
        self.state.grants[&grant].key.clone()
    }

    pub(crate) fn grant_state(&self, grant: u64) -> GrantState {
        self.state.grants[&grant].state.clone()
    }

    pub(crate) fn result(&self, grant: u64) -> Option<ResultRef> {
        self.state.grants[&grant].result.clone()
    }

    pub(crate) fn memory_promise_open(&self, grant: u64) -> bool {
        self.state.grants[&grant].memory_promise_open
    }

    /// Slots left on a generation; `None` when it is unbounded.
    pub(crate) fn free_slots(&self, generation: u64) -> Option<u64> {
        self.view().free_slots(generation)
    }

    pub(crate) fn open_grants(&self, generation: u64) -> Vec<u64> {
        self.state
            .open_grants(generation)
            .map(|grant| grant.key.grant)
            .collect()
    }

    pub(crate) fn paused(&self, generation: u64) -> Option<Pause> {
        self.state.generations[&generation].paused.clone()
    }

    pub(crate) fn retired(&self, generation: u64) -> bool {
        self.state.generations[&generation].retired
    }

    pub(crate) fn observations(&self, grant: u64) -> Vec<String> {
        self.state
            .observations
            .iter()
            .filter(|(observed, _)| *observed == grant)
            .map(|(_, what)| what.clone())
            .collect()
    }

    /// Reads every final in the worker's fact directory. A final that
    /// matches an open grant in every part of the dispatch identity settles
    /// it, once, with its pause. Anything else changes nothing.
    pub(crate) fn read_finals(&mut self) {
        for worker_final in self.facts.read_finals().unwrap() {
            let number = worker_final.key.grant;
            let Some(grant) = self.state.grants.get(&number).cloned() else {
                self.observe(number, "a final for a grant this record never made");
                continue;
            };
            if grant.key != worker_final.key {
                self.observe(number, "a final whose dispatch identity is not the grant's");
                continue;
            }
            let from_its_pool = self
                .state
                .generations
                .get(&grant.key.worker_generation)
                .is_some_and(|generation| {
                    generation.registration.pool_instance == worker_final.pool_instance
                });
            if !from_its_pool {
                self.observe(number, "a final from a pool that is not the grant's");
                continue;
            }
            match grant.state {
                GrantState::Committed | GrantState::Entered => self.commit(Event::Settled {
                    grant: number,
                    category: worker_final.category,
                    pause: worker_final.pause.clone(),
                    result: worker_final.result.clone(),
                }),
                // Read before: nothing to do, and nothing recorded.
                GrantState::Settled { .. } => {}
                GrantState::SettledLost => self.observe(
                    number,
                    "a late final after the loss was settled; its result is kept for reconciliation only",
                ),
                GrantState::ReleasedUnused => {
                    self.observe(number, "a final for a grant released unused");
                }
            }
        }
        self.publish();
    }

    /// Reads the host: which pools are verified dead, which lost grants
    /// have left the host, and which entered groups are empty.
    pub(crate) fn observe_host(&mut self) {
        // A final on the host outranks any inference from its absence.
        self.read_finals();
        let dead: Vec<u64> = self
            .state
            .generations
            .iter()
            .filter(|(_, generation)| {
                !generation.retired && !self.host.process_alive(&generation.registration.process)
            })
            .map(|(number, _)| *number)
            .collect();
        for generation in dead {
            self.commit(Event::GenerationRetired { generation });
            let bound: Vec<RequestId> = self
                .state
                .requests
                .iter()
                .filter(|(_, request)| {
                    !request.granted
                        && request
                            .binding
                            .as_ref()
                            .is_some_and(|binding| binding.worker_generation == generation)
                })
                .map(|(request, _)| request.clone())
                .collect();
            for request in bound {
                self.commit(Event::BindingInvalidated { request });
            }
        }
        let retired: Vec<u64> = self
            .state
            .generations
            .iter()
            .filter(|(_, generation)| {
                generation.retired && !self.host.process_alive(&generation.registration.process)
            })
            .map(|(number, _)| *number)
            .collect();
        for generation in retired {
            let open: Vec<u64> = self
                .state
                .open_grants(generation)
                .map(|grant| grant.key.grant)
                .collect();
            for grant in open {
                // A surviving process keeps its grant charged through its
                // departure.
                if self.host.group_populated(grant) {
                    continue;
                }
                match self.host.entry_witness(grant) {
                    Witness::Entered => {
                        self.commit(Event::SettledLost { grant });
                        self.observe(
                            grant,
                            "lost with its pool and no final; result-store evidence is needed before finished work is retried",
                        );
                    }
                    Witness::NotEntered => self.commit(Event::ReleasedUnused { grant }),
                    Witness::Contradictory => {
                        self.incomplete_reading = true;
                        self.observe(
                            grant,
                            "contradictory entry evidence; the claim stays charged",
                        );
                    }
                }
            }
        }
        // The memory promise follows the group. The dispatch charge does
        // not: an empty group is no upload receipt.
        let emptied: Vec<u64> = self
            .state
            .grants
            .values()
            .filter(|grant| {
                grant.memory_promise_open
                    && self.host.entry_witness(grant.key.grant) == Witness::Entered
                    && !self.host.group_populated(grant.key.grant)
            })
            .map(|grant| grant.key.grant)
            .collect();
        for grant in emptied {
            self.commit(Event::MemoryPromiseReleased { grant });
        }
        self.publish();
    }

    /// A worker-state observation in the door's order: the pause is over.
    pub(crate) fn unpause(&mut self, generation: u64) {
        self.commit(Event::Unpaused { generation });
        self.publish();
    }

    /// How often the durable record ended `grant`'s charge, counted from
    /// the record itself.
    pub(crate) fn recorded_releases(&self, grant: u64) -> usize {
        let record = fs::read_to_string(self.record_dir.join(RECORD_NAME)).unwrap();
        record
            .lines()
            .map(|line| serde_json::from_str::<Event>(line).unwrap())
            .filter(|event| match event {
                Event::Settled { grant: ended, .. }
                | Event::ReleasedUnused { grant: ended }
                | Event::SettledLost { grant: ended } => *ended == grant,
                _ => false,
            })
            .count()
    }

    /// How often the durable record charged capacity for `request`.
    pub(crate) fn recorded_charges(&self, request: &RequestId) -> usize {
        let record = fs::read_to_string(self.record_dir.join(RECORD_NAME)).unwrap();
        record
            .lines()
            .map(|line| serde_json::from_str::<Event>(line).unwrap())
            .filter(
                |event| matches!(event, Event::GrantCommitted { key, .. } if key.request == *request),
            )
            .count()
    }
}
