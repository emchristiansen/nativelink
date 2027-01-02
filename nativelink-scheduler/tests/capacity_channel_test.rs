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
//! scheduler's and the door's halves of the capacity channel.
//!
//! The fork's own `ApiWorkerScheduler` and `Worker` run on the grant path
//! (`Worker::with_grant_accounting`): the door's durable grant is the one
//! charge, the scheduler's count is a projection of the door's committed
//! view, and only a durable worker final (or the door's own recorded
//! release of an unused grant, or a verified loss) ends a charge.
//!
//! The door is `StubDoor` and the host is `FakeHost` (`utils/stub_door.rs`):
//! neither is the controller. The immutable dispatch reference is STUBBED,
//! and the hung-issuer liveness question stays open against property 8;
//! no test here bears on it.

use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use mock_instant::thread_local::MockClock;
use nativelink_config::schedulers::WorkerAllocationStrategy;
use nativelink_error::{Code, Error};
use nativelink_macro::nativelink_test;
use nativelink_metric::MetricsComponent;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ExecuteResult, UpdateForWorker, execute_result,
};
use nativelink_scheduler::api_worker_scheduler::{
    ApiWorkerScheduler, CapacityForTest, ProjectionSync,
};
use nativelink_scheduler::awaited_action_db::AwaitedAction;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::match_outcome::MatchOutcome;
use nativelink_scheduler::platform_property_manager::PlatformPropertyManager;
use nativelink_scheduler::simple_scheduler_state_manager::{OnWorker, SimpleSchedulerStateManager};
use nativelink_scheduler::worker::{ActionInfoWithProps, Worker};
use nativelink_scheduler::worker_registry::WorkerRegistry;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_util::action_messages::{
    ActionResult, ActionStage, ActionState, OperationId, WorkerId,
};
use nativelink_util::capacity_channel::{
    Claim, DispatchKey, FinalCategory, GrantState, LaunchConfig, Pause, PoolRegistration,
    ProcessLifetime, RequestId, SCHEMA, WorkerFacts, WorkerFinal, publish_new, read_view,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::{UpdateOperationType, WorkerStateManager};
use nativelink_util::origin_event::OriginMetadata;
use nativelink_util::platform_properties::{PlatformProperties, PlatformPropertyValue};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use prost::Message;
use tokio::sync::{Notify, mpsc};
use utils::scheduler_utils::make_base_action_info;
use utils::stub_door::{
    DEFAULT_FETCH_PER_INFLIGHT, FakeHost, Fault, GrantOutcome, RegistrationOutcome, StubDoor,
    Witness,
};

mod utils {
    pub(crate) mod scheduler_utils;
    pub(crate) mod stub_door;
}

const NOW: u64 = 10_000;

/// Records what the scheduler writes to its action state, and can refuse
/// results as a store at its ceiling does.
#[derive(Default, MetricsComponent)]
struct RecordingStateManager {
    /// Every write, by operation: `result:<exit code>` for a result, so
    /// that a test can tell whose result was written.
    updates: Mutex<Vec<(String, String)>>,
    refusing: AtomicBool,
}

impl RecordingStateManager {
    fn updates_for(&self, operation: &str) -> Vec<String> {
        self.updates
            .lock()
            .iter()
            .filter(|(updated, _)| updated == operation)
            .map(|(_, kind)| kind.clone())
            .collect()
    }
}

#[async_trait]
impl WorkerStateManager for RecordingStateManager {
    async fn update_operation(
        &self,
        operation_id: &OperationId,
        _worker_id: &WorkerId,
        update: UpdateOperationType,
    ) -> Result<(), Error> {
        let kind = match &update {
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(result)) => {
                format!("result:{}", result.exit_code)
            }
            UpdateOperationType::UpdateWithDisconnect(_) => "disconnect".to_string(),
            UpdateOperationType::UpdateWithDecline(_) => "decline".to_string(),
            UpdateOperationType::UpdateWithError(err) => format!("error:{:?}", err.code),
            _ => "other".to_string(),
        };
        let is_result = kind.starts_with("result:");
        self.updates.lock().push((operation_id.to_string(), kind));
        if is_result && self.refusing.load(Ordering::Acquire) {
            return Err(nativelink_error::make_err!(
                Code::ResourceExhausted,
                "the store refuses the result"
            ));
        }
        Ok(())
    }

    async fn is_executing_on_worker(
        &self,
        _operation_id: &OperationId,
        _worker_id: &WorkerId,
    ) -> Result<bool, Error> {
        Ok(true)
    }
}

fn bounded(execution: u64, fetch: u64) -> LaunchConfig {
    LaunchConfig {
        single_use: false,
        max_inflight_tasks: execution,
        max_fetching_tasks: fetch,
    }
}

fn claim(minimums: &[(&str, u64)]) -> Claim {
    Claim {
        minimums: minimums
            .iter()
            .map(|(name, value)| ((*name).to_string(), *value))
            .collect(),
    }
}

fn request(operation: &str, attempt: u32) -> RequestId {
    RequestId {
        origin: "nativelink".to_string(),
        epoch: 1,
        operation: operation.to_string(),
        attempt,
    }
}

fn properties(minimums: &BTreeMap<String, u64>) -> PlatformProperties {
    PlatformProperties::new(
        minimums
            .iter()
            .map(|(name, value)| (name.clone(), PlatformPropertyValue::Minimum(*value)))
            .collect(),
    )
}

/// The `ExecuteResult` a worker commits with its final: what its message
/// carries.
fn result_bytes(operation: &str, category: FinalCategory, exit_code: i32) -> Vec<u8> {
    let result = match category {
        FinalCategory::Completed | FinalCategory::FailedPrecondition => {
            execute_result::Result::ExecuteResponse(
                ActionStage::Completed(ActionResult {
                    exit_code,
                    ..ActionResult::default()
                })
                .into(),
            )
        }
        FinalCategory::Backpressure => execute_result::Result::InternalError(
            nativelink_error::make_err!(Code::ResourceExhausted, "disk guard").into(),
        ),
        _ => execute_result::Result::InternalError(
            nativelink_error::make_err!(Code::Internal, "the attempt failed").into(),
        ),
    };
    ExecuteResult {
        instance_name: "main".to_string(),
        operation_id: operation.to_string(),
        result: Some(result),
        resource_usage: None,
    }
    .encode_to_vec()
}

fn new_scheduler(state: Arc<RecordingStateManager>) -> Arc<ApiWorkerScheduler> {
    ApiWorkerScheduler::new(
        state,
        Arc::new(PlatformPropertyManager::new(HashMap::new())),
        WorkerAllocationStrategy::default(),
        None,
        None,
        None,
        None,
        None,
        Arc::new(Notify::new()),
        10,
        60,
        0,
        Arc::new(WorkerRegistry::new()),
        None,
        None,
        false,
        Duration::from_secs(15),
        "scheduler".to_string(),
    )
}

/// One physical pool as the worker registered it.
#[derive(Clone)]
struct Pool {
    registration: PoolRegistration,
}

impl Pool {
    fn worker_id(&self) -> WorkerId {
        WorkerId(self.registration.pool_instance.clone())
    }
}

struct Rig {
    directory: tempfile::TempDir,
    host: Arc<FakeHost>,
    facts: WorkerFacts,
    door: StubDoor,
    scheduler: Arc<ApiWorkerScheduler>,
    state: Arc<RecordingStateManager>,
    pools: u32,
    streams: Vec<mpsc::Receiver<UpdateForWorker>>,
}

impl Rig {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let host = FakeHost::new();
        let facts = WorkerFacts::new(directory.path().join("facts"));
        let door = StubDoor::open(
            &directory.path().join("door"),
            &directory.path().join("facts"),
            host.clone(),
        );
        let state = Arc::new(RecordingStateManager::default());
        Self {
            directory,
            host,
            facts,
            door,
            scheduler: new_scheduler(state.clone()),
            state,
            pools: 0,
            streams: Vec::new(),
        }
    }

    /// The door "crashes" and returns: dropped, and opened again from its
    /// durable record and the host.
    fn reopen_door(&mut self) {
        self.door = StubDoor::open(
            &self.directory.path().join("door"),
            &self.directory.path().join("facts"),
            self.host.clone(),
        );
    }

    /// The scheduler restarts with nothing in memory.
    fn restart_scheduler(&mut self) {
        self.scheduler = new_scheduler(self.state.clone());
        self.streams.clear();
    }

    /// What a worker process writes when it builds its pool: nothing is
    /// verified yet.
    fn write_registration(
        &mut self,
        name: &str,
        config: LaunchConfig,
        minimums: &[(&str, u64)],
        process: ProcessLifetime,
    ) -> Pool {
        self.pools += 1;
        let registration = PoolRegistration {
            schema: SCHEMA,
            pool_instance: format!("pool-{}", self.pools),
            process,
            worker_name: name.to_string(),
            launch_config: config,
            stated_capacity: config.capacity(DEFAULT_FETCH_PER_INFLIGHT),
            platform_minimums: claim(minimums).minimums,
        };
        assert!(self.facts.write_registration(&registration).unwrap());
        Pool { registration }
    }

    /// A worker process starts, the host trusts its launch configuration,
    /// it registers its pool, and the door verifies it.
    fn register(&mut self, name: &str, config: LaunchConfig, minimums: &[(&str, u64)]) -> Pool {
        let process = self.host.spawn_process();
        self.host
            .trust_launch_config(name, config, claim(minimums).minimums);
        let pool = self.write_registration(name, config, minimums, process);
        self.door.read_registrations();
        pool
    }

    fn generation(&self, pool: &Pool) -> u64 {
        self.door
            .generation_of(&pool.registration.pool_instance)
            .expect("the pool has a current generation")
    }

    /// The worker connects (again): a new connection under the pool's
    /// identity, charged by the grants of `generation`.
    async fn connect_as(
        &mut self,
        pool: &Pool,
        generation: u64,
        connection: u64,
    ) -> Result<(), Error> {
        let (tx, rx) = mpsc::channel(64);
        let mut worker = Worker::new(
            pool.worker_id(),
            properties(&pool.registration.platform_minimums),
            tx,
            NOW,
            pool.registration.stated_capacity,
        )
        .with_grant_accounting(generation);
        worker.connection = connection;
        self.scheduler.add_worker(worker).await?;
        self.streams.push(rx);
        self.sync().await;
        Ok(())
    }

    async fn connect(&mut self, pool: &Pool, connection: u64) -> Result<(), Error> {
        let generation = self.generation(pool);
        self.connect_as(pool, generation, connection).await
    }

    /// The scheduler rereads the door's committed view from where the door
    /// published it.
    async fn sync(&self) -> ProjectionSync {
        let view = read_view(&self.directory.path().join("door"))
            .unwrap()
            .expect("the door has published a view");
        self.scheduler
            .sync_capacity_projection(&view, &self.facts)
            .await
    }

    /// Announces `operation` and binds a new live waiter to it on `pool`.
    fn bind(
        &mut self,
        operation: &str,
        attempt: u32,
        pool: &Pool,
    ) -> (RequestId, u64, ProcessLifetime) {
        let request = request(operation, attempt);
        self.door.announce(&request);
        let waiter = self.host.spawn_process();
        let generation = self.generation(pool);
        let binding = self
            .door
            .bind(&request, &waiter, generation)
            .expect("a binding");
        (request, binding, waiter)
    }

    /// Announces, binds and grants `operation` on `pool`.
    fn grant(&mut self, operation: &str, pool: &Pool) -> u64 {
        self.grant_with(operation, pool, &Claim::default())
    }

    fn grant_with(&mut self, operation: &str, pool: &Pool, claim: &Claim) -> u64 {
        let (request, binding, _) = self.bind(operation, 1, pool);
        match self.door.grant(&request, binding, claim, None) {
            GrantOutcome::Granted(grant) => grant,
            other => panic!("expected a grant for {operation}, got {other:?}"),
        }
    }

    async fn dispatch(&self, pool: &Pool, operation: &str) -> Result<(), Error> {
        self.dispatch_with(pool, operation, PlatformProperties::default())
            .await
    }

    /// Dispatches with the properties the scheduler reserved for the
    /// action, as a real dispatch carries them.
    async fn dispatch_with(
        &self,
        pool: &Pool,
        operation: &str,
        platform_properties: PlatformProperties,
    ) -> Result<(), Error> {
        self.scheduler
            .worker_notify_run_action(
                pool.worker_id(),
                OperationId::from(operation),
                ActionInfoWithProps {
                    inner: make_base_action_info(
                        SystemTime::UNIX_EPOCH,
                        DigestInfo::new([1u8; 32], 1),
                    ),
                    platform_properties,
                    origin_metadata: OriginMetadata::default(),
                    scheduler_start_execute_event_id: None,
                },
                NOW,
            )
            .await
    }

    /// The worker's message to the scheduler for a finished attempt.
    async fn message(&self, pool: &Pool, operation: &str) -> Result<(), Error> {
        self.message_with_exit(pool, operation, 0).await
    }

    /// The same, with the exit code the message's result carries. The
    /// message names the operation and nothing else of the attempt.
    async fn message_with_exit(
        &self,
        pool: &Pool,
        operation: &str,
        exit_code: i32,
    ) -> Result<(), Error> {
        self.scheduler
            .update_action(
                &pool.worker_id(),
                &OperationId::from(operation),
                UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                    exit_code,
                    ..ActionResult::default()
                })),
            )
            .await
    }

    fn final_of(&self, grant: u64, category: FinalCategory, pause: Option<Pause>) -> WorkerFinal {
        let key = self.door.key(grant);
        let pool_instance = self
            .door
            .view()
            .generation(key.worker_generation)
            .unwrap()
            .pool_instance
            .clone();
        WorkerFinal {
            schema: SCHEMA,
            pool_instance,
            key,
            category,
            execution_began: true,
            pause,
            result: None,
        }
    }

    /// The worker publishes its durable final for `grant`, with the result
    /// its message would carry: exit code 0 for a completed attempt, the
    /// error otherwise.
    fn publish_final(&self, grant: u64, category: FinalCategory, pause: Option<Pause>) -> bool {
        self.publish_final_with_exit(grant, category, pause, 0)
    }

    fn publish_final_with_exit(
        &self,
        grant: u64,
        category: FinalCategory,
        pause: Option<Pause>,
        exit_code: i32,
    ) -> bool {
        let worker_final = self.final_of(grant, category, pause);
        let result = result_bytes(&worker_final.key.request.operation, category, exit_code);
        self.facts
            .publish_final(worker_final, Some(&result))
            .unwrap()
    }

    /// A final that the trusted runtime would never write for this grant,
    /// put on the host under a name of its own.
    fn inject_final(&self, name: &str, worker_final: &WorkerFinal) {
        assert!(
            publish_new(
                self.facts.dir(),
                &format!("final-stale-{name}.json"),
                &serde_json::to_vec(worker_final).unwrap(),
            )
            .unwrap()
        );
    }

    async fn capacity(&self, pool: &Pool) -> CapacityForTest {
        self.scheduler
            .capacity_for_test(&pool.worker_id())
            .await
            .expect("the worker is connected")
    }

    /// Whether the scheduler would place an action on some worker now.
    async fn scheduler_has_room(&self) -> bool {
        matches!(
            self.scheduler
                .find_worker_for_action(
                    &PlatformProperties::default(),
                    false,
                    SystemTime::UNIX_EPOCH,
                    None,
                )
                .await,
            MatchOutcome::Matched(_)
        )
    }

    /// V 1: the scheduler's count for `pool` is the door's open grants of
    /// its generation, each once, and what is free is the registered
    /// capacity less exactly those.
    async fn assert_one_charge(&self, pool: &Pool) {
        let generation = self.generation(pool);
        let capacity = self.capacity(pool).await;
        let mut projected: Vec<u64> = capacity.projection.iter().map(|key| key.grant).collect();
        projected.sort_unstable();
        let mut open = self.door.open_grants(generation);
        open.sort_unstable();
        assert_eq!(projected, open, "the projection is the door's open grants");
        assert_eq!(capacity.inflight_actions, open.len());
        if let Some(free) = self.door.free_slots(generation) {
            assert_eq!(
                free,
                pool.registration.stated_capacity - open.len() as u64,
                "free is registered capacity less open grants"
            );
        }
    }
}

// Registration and generation.

/// Brief, V 8: one pool registers, the door derives its capacity itself
/// and gives it one generation.
#[nativelink_test]
async fn registration_verified_once_per_pool() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(4, 3), &[("cpu", 8)]);
    let generation = rig.generation(&pool);
    assert_eq!(generation, 1);
    // The fork's capacity function: execution plus fetch slots.
    assert_eq!(rig.door.free_slots(generation), Some(7));
    // Read again, any number of times: the same generation.
    for _ in 0..3 {
        assert_eq!(
            rig.door.read_registrations(),
            vec![(
                pool.registration.pool_instance.clone(),
                RegistrationOutcome::Known(1)
            )]
        );
    }
    rig.connect(&pool, 1).await?;
    let capacity = rig.capacity(&pool).await;
    assert!(capacity.can_accept_work);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 8: a registration the door cannot verify confers no capacity,
/// at the door and at the scheduler.
#[nativelink_test]
async fn registration_unverified_confers_no_capacity() -> Result<(), Error> {
    let mut rig = Rig::new();

    // Overstated: two slots configured, nine stated.
    let process = rig.host.spawn_process();
    rig.host
        .trust_launch_config("overstated", bounded(1, 1), BTreeMap::new());
    rig.pools += 1;
    let overstated = PoolRegistration {
        schema: SCHEMA,
        pool_instance: "overstated-pool".to_string(),
        process,
        worker_name: "overstated".to_string(),
        launch_config: bounded(1, 1),
        stated_capacity: 9,
        platform_minimums: BTreeMap::new(),
    };
    rig.facts.write_registration(&overstated).unwrap();

    // A process lifetime the host does not confirm.
    rig.host
        .trust_launch_config("ghost", bounded(1, 1), BTreeMap::new());
    let ghost = rig.write_registration(
        "ghost",
        bounded(1, 1),
        &[],
        ProcessLifetime {
            boot_id: "boot".to_string(),
            pid: 4_000_000,
            start_time: 1,
        },
    );

    // No trusted launch configuration at all.
    let process = rig.host.spawn_process();
    let untrusted = rig.write_registration("untrusted", bounded(1, 1), &[], process);

    let outcomes: HashMap<String, RegistrationOutcome> =
        rig.door.read_registrations().into_iter().collect();
    assert_eq!(
        outcomes["overstated-pool"],
        RegistrationOutcome::Unverified("stated capacity differs from the derived one")
    );
    assert_eq!(
        outcomes[&ghost.registration.pool_instance],
        RegistrationOutcome::Unverified("no such process lifetime")
    );
    assert_eq!(
        outcomes[&untrusted.registration.pool_instance],
        RegistrationOutcome::Unverified("no trusted launch configuration")
    );
    assert!(rig.door.view().generations.is_empty());

    // A worker that connects claiming a generation the door never made is
    // offered nothing, whatever it states.
    rig.connect_as(&untrusted, 1, 1).await?;
    assert!(!rig.capacity(&untrusted).await.can_accept_work);
    assert!(!rig.scheduler_has_room().await);
    let request = request("a", 1);
    rig.door.announce(&request);
    let waiter = rig.host.spawn_process();
    assert_eq!(rig.door.bind(&request, &waiter, 1), Err("no-worker"));
    Ok(())
}

/// Brief, V 8 and V 1: the worker reconnects twice. The pool keeps its
/// generation, the open charge is still counted once, the scheduler still
/// knows what runs there, and no retry is spent.
#[nativelink_test]
async fn reregistration_same_pool_keeps_generation() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    rig.assert_one_charge(&pool).await;

    for connection in 2..=3 {
        rig.connect(&pool, connection).await?;
        assert_eq!(
            rig.door.read_registrations(),
            vec![(
                pool.registration.pool_instance.clone(),
                RegistrationOutcome::Known(1)
            )]
        );
        rig.sync().await;
        let capacity = rig.capacity(&pool).await;
        assert_eq!(capacity.projection, vec![rig.door.key(grant)]);
        assert_eq!(capacity.inflight_actions, 1);
        assert_eq!(capacity.running_operations, vec!["a".to_string()]);
        rig.assert_one_charge(&pool).await;
    }
    assert_eq!(rig.door.free_slots(1), Some(1));
    assert_eq!(rig.door.recorded_charges(&request("a", 1)), 1);
    assert!(
        rig.state.updates_for("a").is_empty(),
        "a reconnect requeues nothing and spends no retry"
    );
    assert!(rig.scheduler.grant_orphans_for_test().await.is_empty());
    Ok(())
}

/// Brief, V 8: the same physical pool under another name or id is not a
/// second pool.
#[nativelink_test]
async fn same_pool_under_another_name_adds_nothing() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);

    // The same pool instance written again under another name: the first
    // registration stands.
    let renamed = PoolRegistration {
        worker_name: "another-name".to_string(),
        ..pool.registration.clone()
    };
    assert!(!rig.facts.write_registration(&renamed).unwrap());

    // The same process under another pool identity and another name.
    rig.host
        .trust_launch_config("another-name", bounded(1, 1), BTreeMap::new());
    let twin = rig.write_registration(
        "another-name",
        bounded(1, 1),
        &[],
        pool.registration.process.clone(),
    );
    let outcomes: HashMap<String, RegistrationOutcome> =
        rig.door.read_registrations().into_iter().collect();
    assert_eq!(
        outcomes[&twin.registration.pool_instance],
        RegistrationOutcome::Unverified("this process already has a pool")
    );
    assert_eq!(rig.door.view().generations.len(), 1);
    assert_eq!(rig.door.free_slots(1), Some(2));

    // Connected under the other identity, it is offered nothing.
    rig.connect(&pool, 1).await?;
    rig.connect_as(&twin, 1, 1).await?;
    assert!(rig.capacity(&pool).await.can_accept_work);
    assert!(!rig.capacity(&twin).await.can_accept_work);
    Ok(())
}

/// Brief, V 5: a new worker process is a new pool and a new generation.
/// Projections and bindings of the old one are invalid, the bound requests
/// are announced again in the same attempt with no retry spent, the old
/// grant stays charged to the old generation, and the new one starts at
/// its own registered totals.
#[nativelink_test]
async fn reregistration_new_pool_generation() -> Result<(), Error> {
    let mut rig = Rig::new();
    let old = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&old, 1).await?;
    let grant = rig.grant("running", &old);
    rig.sync().await;
    rig.dispatch(&old, "running").await?;
    let (first, _, _) = rig.bind("bound-1", 1, &old);
    let (second, _, _) = rig.bind("bound-2", 1, &old);

    // The worker process ends; a new one registers.
    rig.host.end_process(&old.registration.process);
    let new = rig.register("worker", bounded(1, 1), &[]);
    rig.door.observe_host();
    assert_eq!(rig.generation(&new), 2);
    assert!(rig.door.retired(1));

    // Bindings: invalid, announced again, same attempt.
    for bound in [&first, &second] {
        assert_eq!(rig.door.binding(bound), None);
        assert!(rig.door.is_announced(bound));
        assert_eq!(bound.attempt, 1);
        assert_eq!(rig.door.recorded_charges(bound), 0);
    }
    assert!(rig.state.updates_for("bound-1").is_empty());
    assert!(rig.state.updates_for("bound-2").is_empty());

    // The old grant: its process is still on the host, so it stays charged
    // to the old generation.
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    assert_eq!(rig.door.open_grants(1), vec![grant]);
    assert_eq!(rig.door.free_slots(2), Some(2));

    // The scheduler: the old worker's projection is invalid and it is
    // offered nothing; the new one starts empty.
    rig.connect(&new, 1).await?;
    let sync = rig.sync().await;
    assert!(sync.settled.is_empty());
    let old_capacity = rig.capacity(&old).await;
    assert!(old_capacity.projection.is_empty());
    assert!(!old_capacity.can_accept_work);
    let new_capacity = rig.capacity(&new).await;
    assert!(new_capacity.projection.is_empty());
    assert_eq!(new_capacity.inflight_actions, 0);
    assert!(new_capacity.can_accept_work);
    assert!(
        rig.state.updates_for("running").is_empty(),
        "nothing is requeued while its process is on the host"
    );

    // Its last process leaves with no final: settled as lost, once, and
    // nothing is credited to the replacement.
    rig.host.empty_group(grant);
    rig.door.observe_host();
    assert_eq!(rig.door.grant_state(grant), GrantState::SettledLost);
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.free_slots(2), Some(2));
    rig.assert_one_charge(&new).await;
    Ok(())
}

/// Brief (`C` 28): a single-use pool has one slot and retires after its
/// one grant.
#[nativelink_test]
async fn single_use_pool_retires_after_its_grant() -> Result<(), Error> {
    let mut rig = Rig::new();
    let config = LaunchConfig {
        single_use: true,
        max_inflight_tasks: 9,
        max_fetching_tasks: 0,
    };
    let pool = rig.register("single", config, &[]);
    assert_eq!(rig.door.free_slots(1), Some(1));
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("only", &pool);

    let (second, binding, _) = rig.bind("second", 1, &pool);
    assert_eq!(
        rig.door.grant(&second, binding, &Claim::default(), None),
        GrantOutcome::Waiting("no-worker")
    );
    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    assert!(
        rig.door.retired(1),
        "a single-use pool retires after its use"
    );
    assert_eq!(
        rig.door.grant(&second, binding, &Claim::default(), None),
        GrantOutcome::Waiting("no-worker")
    );
    rig.sync().await;
    assert!(!rig.capacity(&pool).await.can_accept_work);
    assert_eq!(rig.door.recorded_charges(&second), 0);
    Ok(())
}

/// Brief (`C` 29): zero means unbounded, and the channel adds no limit.
#[nativelink_test]
async fn unbounded_pool_gets_no_limit() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("unbounded", bounded(0, 0), &[]);
    assert_eq!(pool.registration.stated_capacity, 0);
    assert_eq!(rig.door.free_slots(1), None);
    rig.connect(&pool, 1).await?;
    for number in 0..40 {
        rig.grant(&format!("action-{number}"), &pool);
    }
    rig.sync().await;
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.inflight_actions, 40);
    assert!(capacity.can_accept_work);
    assert!(rig.scheduler_has_room().await);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

// The charge.

/// Brief, V 1: the scheduler learns one grant by notice, by reread and by
/// notice again, and counts it once.
#[nativelink_test]
async fn charge_once_notice_then_reread() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);

    let first = rig.sync().await;
    assert_eq!(first.applied, vec![grant]);
    for _ in 0..3 {
        let again = rig.sync().await;
        assert!(
            again.applied.is_empty(),
            "a repeated update charges nothing"
        );
        assert!(again.settled.is_empty());
        rig.assert_one_charge(&pool).await;
    }
    assert_eq!(rig.capacity(&pool).await.inflight_actions, 1);
    assert_eq!(rig.door.free_slots(1), Some(1));
    Ok(())
}

/// Brief, V 1 (`C` 34): the scheduler's running map and the door's record
/// both name the grant, and it is one charge.
#[nativelink_test]
async fn charge_once_running_map_and_door() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    rig.sync().await;

    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.running_operations, vec!["a".to_string()]);
    assert_eq!(capacity.projection.len(), 1);
    assert_eq!(
        capacity.inflight_actions, 1,
        "running and granted is one charge, not two"
    );
    assert!(rig.scheduler_has_room().await, "one of two slots is left");
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief (R 3): a grant-charged worker is sent nothing without the
/// operation's committed grant, and the refusal costs it nothing.
#[nativelink_test]
async fn dispatch_without_grant_is_refused() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let refused = rig.dispatch(&pool, "ungranted").await;
    assert_eq!(refused.unwrap_err().code, Code::FailedPrecondition);
    assert!(
        rig.scheduler
            .contains_worker_for_test(&pool.worker_id())
            .await
    );
    let capacity = rig.capacity(&pool).await;
    assert!(capacity.running_operations.is_empty());
    assert_eq!(capacity.inflight_actions, 0);
    Ok(())
}

/// Brief, V 1 (`C` 40 to 41): a binding charges nothing. A full prefix of
/// bindings on a worker with free capacity, and a full worker with only
/// announcements waiting, are two different states.
#[nativelink_test]
async fn binding_charges_nothing() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;

    // A full prefix of uncharged bindings: every slot is still free.
    let (low_1, low_binding_1, _) = rig.bind("low-1", 1, &pool);
    let (low_2, low_binding_2, _) = rig.bind("low-2", 1, &pool);
    rig.sync().await;
    assert_eq!(rig.door.free_slots(1), Some(2));
    assert_eq!(rig.capacity(&pool).await.inflight_actions, 0);
    assert!(rig.scheduler_has_room().await);
    // A new head is bound and granted while the lower bindings wait: they
    // hold nothing it needs.
    let high = rig.grant("high", &pool);
    rig.sync().await;
    assert_eq!(rig.door.open_grants(1), vec![high]);
    assert_eq!(rig.door.free_slots(1), Some(1));
    rig.assert_one_charge(&pool).await;

    // A full worker: every slot is charged by a grant.
    assert!(matches!(
        rig.door
            .grant(&low_1, low_binding_1, &Claim::default(), None),
        GrantOutcome::Granted(_)
    ));
    rig.sync().await;
    assert_eq!(rig.door.free_slots(1), Some(0));
    assert!(!rig.scheduler_has_room().await);
    // An announcement with no launcher is entitled to nothing, and a
    // binding on the full worker waits for a slot; neither charges.
    let announced = request("announced", 1);
    rig.door.announce(&announced);
    assert_eq!(
        rig.door.grant(&announced, 1, &Claim::default(), None),
        GrantOutcome::Waiting("no-launcher")
    );
    assert_eq!(
        rig.door
            .grant(&low_2, low_binding_2, &Claim::default(), None),
        GrantOutcome::Waiting("no-slot")
    );
    assert_eq!(rig.door.recorded_charges(&announced), 0);
    assert_eq!(rig.door.recorded_charges(&low_2), 0);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief (D 339): an unavailable slot leaves the request waiting, with no
/// charge and no change of state.
#[nativelink_test]
async fn unavailable_slot_leaves_request_waiting() -> Result<(), Error> {
    let mut rig = Rig::new();
    let config = LaunchConfig {
        single_use: false,
        max_inflight_tasks: 1,
        max_fetching_tasks: 1,
    };
    let pool = rig.register("worker", config, &[]);
    rig.connect(&pool, 1).await?;
    rig.grant("a", &pool);
    rig.grant("b", &pool);
    let (waiting, binding, _) = rig.bind("c", 1, &pool);
    let before = rig.door.view();
    for _ in 0..3 {
        assert_eq!(
            rig.door.grant(&waiting, binding, &Claim::default(), None),
            GrantOutcome::Waiting("no-slot")
        );
    }
    assert_eq!(rig.door.view(), before, "the record did not move");
    assert_eq!(
        rig.door.binding(&waiting).map(|binding| binding.generation),
        Some(binding),
        "the request stays bound"
    );
    assert_eq!(rig.door.recorded_charges(&waiting), 0);
    Ok(())
}

/// Brief (`C` 72): the claim carries the action's consumable minimums with
/// its slot, and what is left is computed from the registered totals.
#[nativelink_test]
async fn platform_minimums_charged_with_the_slot() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(2, 2), &[("cpu", 4)]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant_with("a", &pool, &claim(&[("cpu", 3)]));
    rig.sync().await;
    let left = |capacity: &CapacityForTest| capacity.available.properties.get("cpu").cloned();
    assert_eq!(
        left(&rig.capacity(&pool).await),
        Some(PlatformPropertyValue::Minimum(1))
    );
    assert_eq!(rig.door.view().free_minimums(1)["cpu"], 1);

    let (second, binding, _) = rig.bind("b", 1, &pool);
    assert_eq!(
        rig.door
            .grant(&second, binding, &claim(&[("cpu", 2)]), None),
        GrantOutcome::Waiting("no-platform-room")
    );
    // Reading the same grant again subtracts nothing more.
    rig.sync().await;
    assert_eq!(
        left(&rig.capacity(&pool).await),
        Some(PlatformPropertyValue::Minimum(1))
    );

    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    rig.sync().await;
    rig.sync().await;
    assert_eq!(
        left(&rig.capacity(&pool).await),
        Some(PlatformPropertyValue::Minimum(4)),
        "the total, never more"
    );
    assert!(matches!(
        rig.door
            .grant(&second, binding, &claim(&[("cpu", 2)]), None),
        GrantOutcome::Granted(_)
    ));
    Ok(())
}

// Crash edges.

/// Brief, crash edge A: the worker retired its place and its process ended
/// before the final was published. With no final nothing is settled: the
/// grant stays charged to the old generation until the loss is verified,
/// then it is settled as lost, once, and the result is not taken as
/// uploaded.
#[nativelink_test]
async fn crash_after_retirement_before_final() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;

    // The process is gone, its group is empty, and there is no final. The
    // scheduler sees only a lost connection.
    rig.host.end_process(&pool.registration.process);
    rig.host.empty_group(grant);
    rig.scheduler.remove_worker(&pool.worker_id()).await?;
    let sync = rig.sync().await;
    assert!(sync.lost.is_empty(), "a lost connection proves no loss");
    assert_eq!(rig.scheduler.grant_orphans_for_test().await, vec!["a"]);
    assert!(rig.state.updates_for("a").is_empty());
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    assert_eq!(rig.door.free_slots(1), Some(1), "still charged");

    // The door reads the host: the pool is verified dead.
    rig.door.observe_host();
    assert!(rig.door.retired(1));
    assert_eq!(rig.door.grant_state(grant), GrantState::SettledLost);
    assert_eq!(rig.door.result(grant), None, "no result is assumed");
    assert!(
        rig.door
            .observations(grant)
            .iter()
            .any(|what| what.contains("result-store evidence"))
    );
    let sync = rig.sync().await;
    assert_eq!(sync.lost, vec![OperationId::from("a")]);
    assert_eq!(rig.state.updates_for("a"), vec!["disconnect"]);

    // Again and again: one release, one requeue.
    rig.door.observe_host();
    rig.reopen_door();
    rig.door.observe_host();
    assert!(rig.sync().await.lost.is_empty());
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.state.updates_for("a"), vec!["disconnect"]);

    // The replacement pool starts at its own totals.
    let replacement = rig.register("worker", bounded(1, 1), &[]);
    assert_eq!(rig.generation(&replacement), 2);
    assert_eq!(rig.door.free_slots(2), Some(2));
    Ok(())
}

/// Brief, crash edge B: the final is durable, and the scheduler missed
/// every notification and restarted. The door settles on its reread and
/// the rebuilt projection has no entry for the grant.
#[nativelink_test]
async fn crash_after_final_before_projection() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let done = rig.grant("done", &pool);
    let running = rig.grant("running", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "done").await?;
    rig.dispatch(&pool, "running").await?;
    assert_eq!(rig.capacity(&pool).await.inflight_actions, 2);

    assert!(rig.publish_final(done, FinalCategory::Completed, None));
    // No message reaches the scheduler, and it restarts with nothing.
    rig.restart_scheduler();
    rig.door.read_finals();
    rig.connect(&pool, 2).await?;

    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.projection, vec![rig.door.key(running)]);
    assert_eq!(capacity.inflight_actions, 1);
    rig.assert_one_charge(&pool).await;
    assert_eq!(rig.door.recorded_releases(done), 1);
    let again = rig.sync().await;
    assert!(again.applied.is_empty() && again.settled.is_empty());
    assert_eq!(rig.door.free_slots(1), Some(1));
    Ok(())
}

/// Brief, crash edge B at the door: the final is durable and the door is
/// gone before it reads it. One settlement after it returns, however often
/// it returns.
#[nativelink_test]
async fn door_crash_after_final_before_settlement() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    assert!(rig.publish_final(grant, FinalCategory::Completed, None));

    rig.reopen_door();
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    rig.door.read_finals();
    rig.reopen_door();
    rig.door.read_finals();
    rig.door.read_finals();
    assert_eq!(
        rig.door.grant_state(grant),
        GrantState::Settled {
            category: FinalCategory::Completed
        }
    );
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.sync().await.settled, vec![grant]);
    assert!(rig.sync().await.settled.is_empty());
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 4: the door is gone between the grant's commit and the move,
/// and the waiter lives. The original grant is recovered to its original
/// waiter; the claim was charged throughout and no second grant arises.
#[nativelink_test]
async fn door_crash_between_commit_and_move_waiter_alive() -> Result<(), Error> {
    let mut rig = Rig::new();
    let config = LaunchConfig {
        single_use: true,
        max_inflight_tasks: 0,
        max_fetching_tasks: 0,
    };
    // One slot, so a second charge would show.
    let pool = rig.register("worker", config, &[]);
    rig.connect(&pool, 1).await?;
    let (first, binding, _) = rig.bind("a", 1, &pool);
    let (other, other_binding, _) = rig.bind("b", 1, &pool);
    assert_eq!(
        rig.door.grant(
            &first,
            binding,
            &Claim::default(),
            Some(Fault::AfterCommitBeforeMove)
        ),
        GrantOutcome::Crashed
    );
    assert_eq!(rig.host.entry_witness(1), Witness::NotEntered);

    rig.reopen_door();
    assert_eq!(rig.door.grant_state(1), GrantState::Entered);
    assert_eq!(rig.host.entry_witness(1), Witness::Entered);
    assert_eq!(rig.door.recorded_charges(&first), 1);
    assert_eq!(rig.door.recorded_releases(1), 0);
    assert_eq!(rig.door.free_slots(1), Some(0));
    assert_eq!(
        rig.door.grant(&first, binding, &Claim::default(), None),
        GrantOutcome::Refused("the attempt already has its grant")
    );
    assert!(matches!(
        rig.door
            .grant(&other, other_binding, &Claim::default(), None),
        GrantOutcome::Waiting(_)
    ));
    assert_eq!(rig.sync().await.applied, vec![1]);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 4: the same, and the waiter is gone with no entry witnessed.
/// The unused grant is released once, and the slot is free only after that
/// is recorded.
#[nativelink_test]
async fn door_crash_between_commit_and_move_waiter_gone() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (first, binding, waiter) = rig.bind("a", 1, &pool);
    assert_eq!(
        rig.door.grant(
            &first,
            binding,
            &Claim::default(),
            Some(Fault::AfterCommitBeforeMove)
        ),
        GrantOutcome::Crashed
    );
    rig.host.end_process(&waiter);

    rig.reopen_door();
    assert_eq!(rig.door.grant_state(1), GrantState::ReleasedUnused);
    assert_eq!(rig.host.entry_witness(1), Witness::NotEntered);
    assert_eq!(rig.door.free_slots(1), Some(2));
    rig.reopen_door();
    rig.reopen_door();
    assert_eq!(rig.door.recorded_releases(1), 1);
    assert_eq!(rig.door.recorded_charges(&first), 1);
    // The scheduler never projects a grant that was released unused.
    let sync = rig.sync().await;
    assert!(sync.applied.is_empty());
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 1 and V 4: the door is gone after the move and before anyone
/// was told. One charge and one start, read from the committed view.
#[nativelink_test]
async fn door_crash_between_move_and_notice() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (first, binding, _) = rig.bind("a", 1, &pool);
    assert_eq!(
        rig.door.grant(
            &first,
            binding,
            &Claim::default(),
            Some(Fault::AfterMoveBeforeEntryRecorded)
        ),
        GrantOutcome::Crashed
    );
    // No notice was sent: the scheduler still projects nothing.
    assert!(rig.sync().await.applied.is_empty());

    rig.reopen_door();
    assert_eq!(rig.door.grant_state(1), GrantState::Entered);
    assert_eq!(rig.door.recorded_charges(&first), 1);
    assert_eq!(rig.sync().await.applied, vec![1]);
    assert!(rig.sync().await.applied.is_empty());
    rig.dispatch(&pool, "a").await?;
    rig.assert_one_charge(&pool).await;
    assert_eq!(rig.door.free_slots(1), Some(1));
    Ok(())
}

/// Brief, V 4 (D 381, 435 to 436): with contradictory entry evidence the
/// claim stays charged, the reading is incomplete, and no second dispatch
/// is made.
#[nativelink_test]
async fn uncertain_move_creates_no_second_dispatch() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (first, binding, _) = rig.bind("a", 1, &pool);
    let (other, other_binding, _) = rig.bind("b", 1, &pool);
    assert_eq!(
        rig.door.grant(
            &first,
            binding,
            &Claim::default(),
            Some(Fault::AfterCommitBeforeMove)
        ),
        GrantOutcome::Crashed
    );
    rig.host.set_witness(1, Witness::Contradictory);

    rig.reopen_door();
    assert!(rig.door.incomplete_reading());
    assert_eq!(rig.door.grant_state(1), GrantState::Committed);
    assert_eq!(rig.door.free_slots(1), Some(1), "the claim stays charged");
    assert_eq!(rig.door.recorded_releases(1), 0);
    assert_eq!(rig.door.recorded_charges(&first), 1);
    assert_eq!(
        rig.door.grant(&first, binding, &Claim::default(), None),
        GrantOutcome::Waiting("incomplete-reading")
    );
    assert_eq!(
        rig.door
            .grant(&other, other_binding, &Claim::default(), None),
        GrantOutcome::Waiting("incomplete-reading")
    );
    rig.sync().await;
    rig.assert_one_charge(&pool).await;
    Ok(())
}

// Finals.

/// Brief, V 3: one final, read twice and announced three times, releases
/// once.
#[nativelink_test]
async fn duplicate_final_releases_once() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    let other = rig.grant("b", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    rig.dispatch(&pool, "b").await?;
    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    assert!(
        !rig.publish_final(grant, FinalCategory::Completed, None),
        "the worker cannot publish it twice"
    );

    rig.door.read_finals();
    rig.door.read_finals();
    let mut settled = Vec::new();
    for _ in 0..3 {
        // Each notification prompts a reread; the message itself is the
        // same one each time.
        drop(rig.message(&pool, "a").await);
        settled.extend(rig.sync().await.settled);
    }
    assert_eq!(settled, vec![grant], "one release");
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.open_grants(1), vec![other]);
    assert_eq!(rig.door.free_slots(1), Some(1));
    assert_eq!(rig.state.updates_for("a"), vec!["result:0"]);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 3 and V 5: a final of the old generation arrives after the new
/// one registered. It settles its own grant and changes nothing on the
/// replacement.
#[nativelink_test]
async fn late_final_after_generation_change() -> Result<(), Error> {
    let mut rig = Rig::new();
    let old = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&old, 1).await?;
    let old_grant = rig.grant("old", &old);
    rig.sync().await;
    rig.dispatch(&old, "old").await?;

    rig.host.end_process(&old.registration.process);
    let new = rig.register("worker", bounded(1, 1), &[]);
    rig.door.observe_host();
    rig.connect(&new, 1).await?;
    let new_grant = rig.grant("new", &new);
    rig.sync().await;
    rig.dispatch(&new, "new").await?;
    assert_eq!(rig.door.free_slots(2), Some(1));

    // The old pool's final, written before it died and read only now.
    assert!(rig.publish_final(old_grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    assert_eq!(
        rig.door.grant_state(old_grant),
        GrantState::Settled {
            category: FinalCategory::Completed
        }
    );
    assert_eq!(rig.door.recorded_releases(old_grant), 1);
    assert_eq!(rig.door.open_grants(2), vec![new_grant]);
    assert_eq!(
        rig.door.free_slots(2),
        Some(1),
        "nothing released on the replacement"
    );
    let sync = rig.sync().await;
    assert!(sync.settled.is_empty());
    assert_eq!(
        rig.capacity(&new).await.projection,
        vec![rig.door.key(new_grant)]
    );
    rig.assert_one_charge(&new).await;
    Ok(())
}

/// Brief, V 3: the grant was settled as lost, and its final arrives
/// afterwards. No capacity changes and no retry is awarded; the result is
/// recorded for reconciliation only.
#[nativelink_test]
async fn late_final_after_loss_settlement() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    let late = rig.final_of(grant, FinalCategory::Completed, None);

    rig.scheduler.remove_worker(&pool.worker_id()).await?;
    rig.host.end_process(&pool.registration.process);
    rig.host.empty_group(grant);
    rig.door.observe_host();
    assert_eq!(rig.door.grant_state(grant), GrantState::SettledLost);
    assert_eq!(rig.sync().await.lost, vec![OperationId::from("a")]);
    let replacement = rig.register("worker", bounded(1, 1), &[]);
    let before = rig.door.view();

    assert!(rig.facts.publish_final(late, Some(b"result")).unwrap());
    rig.door.read_finals();
    rig.door.read_finals();
    assert_eq!(rig.door.grant_state(grant), GrantState::SettledLost);
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.view().grants, before.grants);
    assert_eq!(rig.door.free_slots(rig.generation(&replacement)), Some(2));
    assert_eq!(
        rig.door.observations(grant).last().map(String::as_str),
        Some("a late final after the loss was settled; its result is kept for reconciliation only")
    );
    let sync = rig.sync().await;
    assert!(sync.lost.is_empty() && sync.settled.is_empty());
    assert_eq!(
        rig.state.updates_for("a"),
        vec!["disconnect"],
        "no second requeue and no retry awarded"
    );
    Ok(())
}

/// Brief, V 3 (D 362): a displaced binding has no grant, cannot take its
/// replacement's, and a final naming it releases nothing.
#[nativelink_test]
async fn final_for_displaced_binding_releases_nothing() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (request, displaced, _) = rig.bind("a", 1, &pool);
    let (_, current, _) = rig.bind("a", 1, &pool);
    assert_eq!((displaced, current), (1, 2));
    assert_eq!(request.attempt, 1, "a displacement spends no attempt");
    assert_eq!(
        rig.door.grant(&request, displaced, &Claim::default(), None),
        GrantOutcome::Refused("obsolete binding")
    );
    let GrantOutcome::Granted(grant) = rig.door.grant(&request, current, &Claim::default(), None)
    else {
        panic!("the current binding is granted");
    };
    rig.sync().await;

    // A final that names the displaced binding.
    let mut stale = rig.final_of(grant, FinalCategory::Completed, None);
    stale.key.binding_generation = displaced;
    rig.inject_final("displaced", &stale);
    rig.door.read_finals();
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    assert_eq!(rig.door.recorded_releases(grant), 0);
    assert_eq!(
        rig.door.observations(grant),
        vec!["a final whose dispatch identity is not the grant's".to_string()]
    );
    assert!(rig.sync().await.settled.is_empty());
    rig.assert_one_charge(&pool).await;

    // The grant's own final settles it.
    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.sync().await.settled, vec![grant]);
    Ok(())
}

/// Brief (`C` 82): a final is matched on worker generation, binding, grant
/// and attempt, never on the operation alone. During the second attempt of
/// an operation, the first attempt's final releases nothing of the second.
#[nativelink_test]
async fn final_matched_on_full_identity_not_operation() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let first = rig.grant("a", &pool);
    rig.sync().await;
    assert!(rig.publish_final(first, FinalCategory::InternalError, None));
    rig.door.read_finals();
    rig.sync().await;

    // The second attempt of the same operation.
    let (second_request, binding, _) = rig.bind("a", 2, &pool);
    let GrantOutcome::Granted(second) =
        rig.door
            .grant(&second_request, binding, &Claim::default(), None)
    else {
        panic!("the second attempt is granted");
    };
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;

    // The first attempt's final is read again, and a copy of it turns up
    // naming the second attempt's grant.
    rig.door.read_finals();
    let mut crossed = rig.final_of(first, FinalCategory::Completed, None);
    crossed.key.grant = second;
    rig.inject_final("crossed", &crossed);
    rig.door.read_finals();
    assert_eq!(rig.door.grant_state(second), GrantState::Entered);
    assert_eq!(rig.door.recorded_releases(second), 0);
    assert_eq!(rig.door.recorded_releases(first), 1);
    assert!(rig.sync().await.settled.is_empty());
    let capacity = rig.capacity(&pool).await;
    assert_eq!(
        capacity.projection,
        vec![DispatchKey {
            worker_generation: 1,
            binding_generation: binding,
            grant: second,
            request: second_request,
        }]
    );
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 2 (D 353): `ExecutionComplete` releases nothing.
#[nativelink_test]
async fn execution_complete_releases_nothing() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    let before = rig.door.view();

    rig.scheduler
        .update_action(
            &pool.worker_id(),
            &OperationId::from("a"),
            UpdateOperationType::ExecutionComplete,
        )
        .await?;
    rig.sync().await;
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.inflight_actions, 1);
    assert_eq!(capacity.running_operations, vec!["a".to_string()]);
    assert_eq!(rig.door.view(), before);
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 2 (`C` 59): the worker's message arrives and no durable final
/// exists. A successful send is no final: nothing is released until the
/// final is on the host.
#[nativelink_test]
async fn sent_message_without_final_releases_nothing() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[("cpu", 4)]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant_with("a", &pool, &claim(&[("cpu", 2)]));
    rig.grant_with("b", &pool, &claim(&[("cpu", 2)]));
    rig.sync().await;
    let reserved = properties(&claim(&[("cpu", 2)]).minimums);
    rig.dispatch_with(&pool, "a", reserved.clone()).await?;
    rig.dispatch_with(&pool, "b", reserved).await?;

    rig.message(&pool, "a").await?;
    // Before any reread: the message gave back neither the slot nor the
    // claimed minimum.
    let at_once = rig.capacity(&pool).await;
    assert_eq!(at_once.inflight_actions, 2);
    assert_eq!(
        at_once.available.properties.get("cpu"),
        Some(&PlatformPropertyValue::Minimum(0))
    );
    rig.door.read_finals();
    rig.sync().await;
    assert!(
        rig.state.updates_for("a").is_empty(),
        "the message wrote no result either: it cannot say whose it is"
    );
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.inflight_actions, 2, "the message returned no slot");
    assert_eq!(
        capacity.running_operations,
        vec!["a".to_string(), "b".to_string()]
    );
    assert!(!capacity.can_accept_work);
    assert!(!rig.scheduler_has_room().await);
    assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
    assert_eq!(rig.door.free_slots(1), Some(0));

    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    let sync = rig.sync().await;
    assert_eq!(sync.settled, vec![grant]);
    assert_eq!(sync.results_applied, vec![rig.door.key(grant)]);
    assert_eq!(rig.state.updates_for("a"), vec!["result:0"]);
    assert_eq!(rig.capacity(&pool).await.inflight_actions, 1);
    assert!(rig.scheduler_has_room().await);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// Brief, V 7: an entered group that is empty, with no final, releases the
/// memory promise and not the dispatch charge. A stalled upload and a
/// finished one with a lost notice look the same in the group; the final,
/// or a verified loss, tells them apart.
#[nativelink_test]
async fn empty_group_is_not_an_upload_receipt() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let uploaded = rig.grant("uploaded", &pool);
    let stalled = rig.grant("stalled", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "uploaded").await?;
    rig.dispatch(&pool, "stalled").await?;

    // Both commands have exited: both groups are entered and empty.
    rig.host.empty_group(uploaded);
    rig.host.empty_group(stalled);
    rig.door.observe_host();
    for grant in [uploaded, stalled] {
        assert!(
            !rig.door.memory_promise_open(grant),
            "the memory promise is released"
        );
        assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
        assert_eq!(rig.door.recorded_releases(grant), 0);
    }
    assert_eq!(rig.door.free_slots(1), Some(0), "both slots stay charged");
    rig.sync().await;
    assert!(!rig.scheduler_has_room().await);
    rig.assert_one_charge(&pool).await;

    // (i) One upload finishes: its final settles it.
    assert!(rig.publish_final(uploaded, FinalCategory::Completed, None));
    rig.door.observe_host();
    assert_eq!(rig.door.recorded_releases(uploaded), 1);
    assert_eq!(rig.door.grant_state(stalled), GrantState::Entered);
    assert_eq!(rig.door.free_slots(1), Some(1));

    // (ii) The other never finishes; only the verified loss of its pool
    // ends its charge.
    rig.door.observe_host();
    assert_eq!(rig.door.grant_state(stalled), GrantState::Entered);
    rig.host.end_process(&pool.registration.process);
    rig.door.observe_host();
    assert_eq!(rig.door.grant_state(stalled), GrantState::SettledLost);
    assert_eq!(rig.door.recorded_releases(stalled), 1);
    Ok(())
}

/// Brief, V 10: the result and its pause travel together. There is no
/// reading of the door's record in which the slot is back and the pause of
/// the same final is not in force.
#[nativelink_test]
async fn pause_carried_with_result() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("disk-full", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "disk-full").await?;
    let (waiting, binding, _) = rig.bind("next", 1, &pool);
    let before = rig.door.view();
    assert_eq!(before.generation(1).unwrap().paused, None);

    let pause = Pause { needs_kb: Some(64) };
    assert!(rig.publish_final(grant, FinalCategory::Backpressure, Some(pause.clone())));
    rig.door.read_finals();
    let after = rig.door.view();
    assert_eq!(
        after.version,
        before.version + 1,
        "release and pause are one transition: no reading lies between them"
    );
    assert_eq!(after.free_slots(1), Some(2));
    assert_eq!(after.generation(1).unwrap().paused, Some(pause.clone()));

    // The door grants nothing on the paused generation though a slot is
    // free, and the scheduler takes both from the same reading.
    assert_eq!(
        rig.door.grant(&waiting, binding, &Claim::default(), None),
        GrantOutcome::Waiting("worker-paused")
    );
    assert_eq!(rig.sync().await.settled, vec![grant]);
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.inflight_actions, 0);
    assert!(capacity.is_paused);
    assert!(!capacity.can_accept_work);
    assert!(!rig.scheduler_has_room().await);

    rig.door.unpause(1);
    rig.sync().await;
    assert!(rig.capacity(&pool).await.can_accept_work);
    assert!(matches!(
        rig.door.grant(&waiting, binding, &Claim::default(), None),
        GrantOutcome::Granted(_)
    ));
    Ok(())
}

/// Brief, V 3 and V 10: after the pausing final, an older final that
/// carries no pause is read again, and its message is delivered again. The
/// pause stands. On the path every release has had, `complete_action`
/// clears the pause on any completion (worker.rs 647 to 648 at 65e6b969).
#[nativelink_test]
async fn duplicate_final_does_not_reset_pause() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(2, 2), &[]);
    rig.connect(&pool, 1).await?;
    let plain = rig.grant("plain", &pool);
    let pausing = rig.grant("pausing", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "plain").await?;
    rig.dispatch(&pool, "pausing").await?;

    assert!(rig.publish_final(plain, FinalCategory::Completed, None));
    rig.door.read_finals();
    rig.message(&pool, "plain").await?;
    rig.sync().await;
    assert!(!rig.capacity(&pool).await.is_paused);

    let pause = Pause { needs_kb: None };
    assert!(rig.publish_final(pausing, FinalCategory::Backpressure, Some(pause.clone())));
    rig.door.read_finals();
    rig.sync().await;
    assert!(rig.capacity(&pool).await.is_paused);

    // The older final is read again and its message is delivered again.
    rig.door.read_finals();
    rig.reopen_door();
    rig.door.read_finals();
    let duplicate = rig.message(&pool, "plain").await;
    assert!(duplicate.is_err(), "the duplicate message is refused");
    rig.sync().await;
    assert_eq!(rig.door.paused(1), Some(pause));
    assert!(rig.capacity(&pool).await.is_paused);
    assert_eq!(rig.door.recorded_releases(plain), 1);
    assert_eq!(rig.door.recorded_releases(pausing), 1);
    Ok(())
}

/// Brief (D 384): the scheduler's state write is refused when the final's
/// result is written. The slot is returned once, and the result stays
/// recoverable, from the final and from the scheduler's held results.
#[nativelink_test]
async fn result_retained_through_failed_store_write() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    assert!(rig.publish_final_with_exit(grant, FinalCategory::Completed, None, 9));
    rig.door.read_finals();

    rig.state.refusing.store(true, Ordering::Release);
    let sync = rig.sync().await;
    assert_eq!(sync.settled, vec![grant]);
    assert_eq!(sync.results_refused, vec![rig.door.key(grant)]);
    assert!(sync.results_applied.is_empty());
    assert!(matches!(
        rig.scheduler
            .running_on_worker(&pool.worker_id(), &OperationId::from("a"))
            .await,
        Some(OnWorker::ResultHeld(_))
    ));

    // A message, a second reread and a returning door give back nothing
    // more and write nothing more.
    drop(rig.message(&pool, "a").await);
    rig.door.read_finals();
    rig.reopen_door();
    rig.door.read_finals();
    let again = rig.sync().await;
    assert!(again.settled.is_empty() && again.results_refused.is_empty());
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.free_slots(1), Some(2));
    assert_eq!(
        rig.state.updates_for("a"),
        vec!["result:9"],
        "one write, refused"
    );
    rig.assert_one_charge(&pool).await;

    let result = rig
        .door
        .result(grant)
        .expect("the final carries its result");
    assert_eq!(
        rig.facts.read_result(&result).unwrap(),
        result_bytes("a", FinalCategory::Completed, 9)
    );
    assert!(matches!(
        rig.scheduler
            .running_on_worker(&pool.worker_id(), &OperationId::from("a"))
            .await,
        Some(OnWorker::ResultHeld(_))
    ));
    Ok(())
}

// Result identity (asked by landing-speed-astra after the first read).

/// Runs attempt A of one operation to a retryable end and begins attempt B
/// of the same operation on the same worker. Returns the two grants.
async fn attempt_b_begun_after_a(rig: &mut Rig, pool: &Pool) -> Result<(u64, u64), Error> {
    let a = rig.grant("op", pool);
    rig.sync().await;
    rig.dispatch(pool, "op").await?;
    // While A's grant is open, B cannot be bound: a later attempt follows
    // the recorded outcome of the earlier one.
    let b_request = request("op", 2);
    rig.door.announce(&b_request);
    let waiter = rig.host.spawn_process();
    assert_eq!(
        rig.door.bind(&b_request, &waiter, 1),
        Err("an earlier attempt of the operation is not closed")
    );
    assert!(rig.publish_final(a, FinalCategory::InternalError, None));
    rig.door.read_finals();
    let sync = rig.sync().await;
    assert_eq!(sync.results_applied, vec![rig.door.key(a)]);
    assert_eq!(rig.state.updates_for("op"), vec!["error:Internal"]);

    let binding = rig.door.bind(&b_request, &waiter, 1).expect("B is bound");
    let GrantOutcome::Granted(b) = rig.door.grant(&b_request, binding, &Claim::default(), None)
    else {
        panic!("B is granted");
    };
    rig.sync().await;
    rig.dispatch(pool, "op").await?;
    Ok((a, b))
}

/// (1) A late result for attempt A arrives after attempt B of the same
/// operation has begun. The message names only the operation. A's result is
/// never taken as B's, and B's capacity is untouched; B's own result, from
/// B's final, is the one written for B.
#[nativelink_test]
async fn late_result_for_attempt_a_after_b_began_is_never_taken_as_bs() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (a, b) = attempt_b_begun_after_a(&mut rig, &pool).await?;
    let b_key = rig.door.key(b);
    assert_eq!(b_key.request.attempt, 2);
    assert_ne!(rig.door.key(a), b_key);
    let before = rig.door.view();

    // A's late result: its message, twice, with an exit code that is A's.
    rig.message_with_exit(&pool, "op", 77).await?;
    rig.message_with_exit(&pool, "op", 77).await?;
    // And A's final is read again, with a copy of it on the host that names
    // B's grant.
    let mut crossed = rig.final_of(a, FinalCategory::Completed, None);
    crossed.key.grant = b;
    rig.inject_final("crossed", &crossed);
    rig.door.read_finals();
    let sync = rig.sync().await;

    // Result identity: nothing of A's was written for B.
    assert!(sync.results_applied.is_empty());
    assert_eq!(
        rig.state.updates_for("op"),
        vec!["error:Internal"],
        "only A's own outcome, written once, for A"
    );
    // Capacity: B is charged exactly as before.
    assert_eq!(rig.door.view().grants, before.grants);
    assert_eq!(rig.door.grant_state(b), GrantState::Entered);
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.projection, vec![b_key.clone()]);
    assert_eq!(capacity.running_operations, vec!["op".to_string()]);
    assert_eq!(rig.door.recorded_releases(b), 0);
    rig.assert_one_charge(&pool).await;

    // B ends: its own final carries its own result, and that is B's.
    assert!(rig.publish_final_with_exit(b, FinalCategory::Completed, None, 3));
    rig.door.read_finals();
    let sync = rig.sync().await;
    assert_eq!(sync.settled, vec![b]);
    assert_eq!(sync.results_applied, vec![b_key]);
    assert_eq!(
        rig.state.updates_for("op"),
        vec!["error:Internal", "result:3"],
        "A's outcome for A, B's result for B, and never exit code 77"
    );
    assert_eq!(rig.door.recorded_releases(a), 1);
    assert_eq!(rig.door.recorded_releases(b), 1);
    Ok(())
}

/// The same history on the path every release has had, where a result is
/// matched on the operation alone (api_worker_scheduler.rs 2972 to 2991 at
/// 65e6b969): A's late message is written as the running attempt's result
/// and returns its slot. This is the correctness blocker for the production
/// path that the scenario above removes on the grant path.
#[nativelink_test]
async fn today_a_late_result_for_attempt_a_is_taken_as_bs() -> Result<(), Error> {
    let state = Arc::new(RecordingStateManager::default());
    let scheduler = new_scheduler(state.clone());
    let worker_id = WorkerId("worker".to_string());
    let (tx, _rx) = mpsc::channel(64);
    scheduler
        .add_worker(Worker::new(
            worker_id.clone(),
            PlatformProperties::default(),
            tx,
            NOW,
            2,
        ))
        .await?;
    let dispatch = || {
        scheduler.worker_notify_run_action(
            worker_id.clone(),
            OperationId::from("op"),
            ActionInfoWithProps {
                inner: make_base_action_info(SystemTime::UNIX_EPOCH, DigestInfo::new([1u8; 32], 1)),
                platform_properties: PlatformProperties::default(),
                origin_metadata: OriginMetadata::default(),
                scheduler_start_execute_event_id: None,
            },
            NOW,
        )
    };
    let operation_id = OperationId::from("op");
    let message = |exit_code: i32| {
        scheduler.update_action(
            &worker_id,
            &operation_id,
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(ActionResult {
                exit_code,
                ..ActionResult::default()
            })),
        )
    };
    // Attempt A is dispatched and ends in an error; attempt B is dispatched.
    dispatch().await?;
    scheduler
        .update_action(
            &worker_id,
            &OperationId::from("op"),
            UpdateOperationType::UpdateWithError(nativelink_error::make_err!(
                Code::Internal,
                "the attempt failed"
            )),
        )
        .await?;
    dispatch().await?;
    // A's late result arrives while B runs.
    message(77).await?;
    assert_eq!(
        state.updates_for("op"),
        vec!["error:Internal", "result:77"],
        "today A's result is written as the running attempt's"
    );
    let capacity = scheduler.capacity_for_test(&worker_id).await.unwrap();
    assert_eq!(
        capacity.inflight_actions, 0,
        "and B's slot is returned by it"
    );
    Ok(())
}

/// (2) A lost final notification: the worker's message never arrives. The
/// scheduler recovers the result from the durable final, bound to the full
/// identity (worker generation, binding, grant, attempt), exactly once.
#[nativelink_test]
async fn lost_final_notification_recovers_the_result_from_the_final_once() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("op", &pool);
    let other = rig.grant("other", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "op").await?;
    rig.dispatch(&pool, "other").await?;
    let key = rig.door.key(grant);
    assert_eq!(
        (
            key.worker_generation,
            key.binding_generation,
            key.grant,
            key.request.attempt
        ),
        (1, 1, grant, 1)
    );

    // The final is on the host; no message is ever delivered.
    assert!(rig.publish_final_with_exit(grant, FinalCategory::Completed, None, 5));
    assert!(rig.state.updates_for("op").is_empty());
    rig.door.read_finals();
    let sync = rig.sync().await;

    // Result identity: the result written is the final's, for that attempt.
    assert_eq!(sync.results_applied, vec![key.clone()]);
    assert_eq!(rig.state.updates_for("op"), vec!["result:5"]);
    assert!(rig.state.updates_for("other").is_empty());
    let stored = rig.door.result(grant).expect("the final names its result");
    assert_eq!(
        rig.facts.read_result(&stored).unwrap(),
        result_bytes("op", FinalCategory::Completed, 5)
    );
    // Capacity: one credit, and the other attempt is untouched.
    assert_eq!(sync.settled, vec![grant]);
    assert_eq!(rig.door.open_grants(1), vec![other]);
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.running_operations, vec!["other".to_string()]);
    assert_eq!(capacity.projection, vec![rig.door.key(other)]);
    rig.assert_one_charge(&pool).await;

    // Exactly once: rereads, a returning door, and the message arriving
    // after all write nothing more and credit nothing more.
    for _ in 0..3 {
        rig.door.read_finals();
        let again = rig.sync().await;
        assert!(again.results_applied.is_empty() && again.settled.is_empty());
    }
    rig.reopen_door();
    rig.door.read_finals();
    assert!(rig.sync().await.results_applied.is_empty());
    let late_message = rig.message_with_exit(&pool, "op", 5).await;
    assert!(
        late_message.is_err(),
        "nothing runs under that operation now"
    );
    assert_eq!(rig.state.updates_for("op"), vec!["result:5"]);
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.free_slots(1), Some(1));
    Ok(())
}

/// (3) A replay after a reconnect. The result was applied; the worker then
/// reconnects and everything is replayed: the registration, the final, the
/// message, the view, and the same again to a scheduler that has restarted.
/// Results already settled are not applied again, and the identity of what
/// was applied is the grant's.
#[nativelink_test]
async fn replay_after_reconnect_reapplies_no_settled_result() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let done = rig.grant("done", &pool);
    let running = rig.grant("running", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "done").await?;
    rig.dispatch(&pool, "running").await?;
    assert!(rig.publish_final_with_exit(done, FinalCategory::Completed, None, 4));
    rig.door.read_finals();
    rig.message_with_exit(&pool, "done", 4).await?;
    let first = rig.sync().await;
    assert_eq!(first.results_applied, vec![rig.door.key(done)]);
    assert_eq!(rig.state.updates_for("done"), vec!["result:4"]);
    let settled_view = rig.door.view();

    // The connection ends and the same pool connects again; all is replayed.
    rig.scheduler
        .worker_disconnected(&pool.worker_id(), 1)
        .await?;
    rig.connect(&pool, 2).await?;
    assert_eq!(
        rig.door.read_registrations(),
        vec![(
            pool.registration.pool_instance.clone(),
            RegistrationOutcome::Known(1)
        )]
    );
    assert!(!rig.publish_final_with_exit(done, FinalCategory::Completed, None, 4));
    rig.door.read_finals();
    let replayed_message = rig.message_with_exit(&pool, "done", 4).await;
    assert!(replayed_message.is_err(), "the replayed message is refused");
    let replay = rig.sync().await;

    // Result identity: nothing is written again, for either operation.
    assert!(replay.results_applied.is_empty());
    assert_eq!(rig.state.updates_for("done"), vec!["result:4"]);
    assert!(rig.state.updates_for("running").is_empty());
    // Capacity: the settled grant stays settled and the open one stays the
    // one charge, under the same identity as before the reconnect.
    assert_eq!(rig.door.view().grants, settled_view.grants);
    assert_eq!(rig.door.recorded_releases(done), 1);
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.projection, vec![rig.door.key(running)]);
    assert_eq!(capacity.running_operations, vec!["running".to_string()]);
    rig.assert_one_charge(&pool).await;

    // The scheduler restarts with nothing in memory and the same is
    // replayed to it: the settled result is not applied again.
    rig.restart_scheduler();
    rig.connect(&pool, 3).await?;
    rig.door.read_finals();
    drop(rig.message_with_exit(&pool, "done", 4).await);
    let after_restart = rig.sync().await;
    assert!(after_restart.results_applied.is_empty());
    assert_eq!(rig.state.updates_for("done"), vec!["result:4"]);
    assert_eq!(
        rig.capacity(&pool).await.projection,
        vec![rig.door.key(running)]
    );

    // The attempt that was running through all of it ends once, as itself.
    assert!(rig.publish_final_with_exit(running, FinalCategory::Completed, None, 6));
    rig.door.read_finals();
    let last = rig.sync().await;
    assert_eq!(last.settled, vec![running]);
    assert_eq!(rig.door.recorded_releases(running), 1);
    assert_eq!(rig.door.free_slots(1), Some(2));
    Ok(())
}

// Clocks.

const WORKER_TIMEOUT: Duration = Duration::from_mins(2);
const NO_EVENT_TIMEOUT: Duration = Duration::from_mins(5);
const MAX_EXECUTING: Duration = Duration::from_mins(15);

fn clock_time(add: Duration) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(NOW) + add
}

fn queued_action(operation: &str) -> AwaitedAction {
    AwaitedAction::new(
        OperationId::from(operation),
        make_base_action_info(clock_time(Duration::ZERO), DigestInfo::new([1u8; 32], 1)),
        clock_time(Duration::ZERO),
    )
}

/// Brief, V 6 (D 369 to 371): a request that waits bound, however long, is
/// ended by no clock. The states Announced and Bound are stubbed: the
/// action stays `Queued` and the binding is the stub door's.
#[nativelink_test]
async fn waiting_binding_runs_no_clock() -> Result<(), Error> {
    MockClock::set_time(Duration::from_secs(NOW));
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let (bound, binding, _) = rig.bind("waiting", 1, &pool);
    let action = queued_action("waiting");
    let registry = Arc::new(WorkerRegistry::new());
    let notify = Arc::new(Notify::new());
    let state_manager = SimpleSchedulerStateManager::new(
        5,
        WORKER_TIMEOUT,
        NO_EVENT_TIMEOUT,
        MAX_EXECUTING,
        memory_awaited_action_db_factory(0, &notify, MockInstantWrapped::default),
        MockInstantWrapped::default,
        Some(registry),
    );

    for _ in 0..100 {
        MockClock::advance(MAX_EXECUTING);
        assert_eq!(state_manager.timeout_cause(&action).await, None);
        assert!(!state_manager.should_timeout_operation(&action).await);
    }
    // The acknowledgment clock reads the running map; a bound request is
    // not in it, nor in the projection.
    let (tx, _rx) = mpsc::channel(8);
    let worker = Worker::new(pool.worker_id(), PlatformProperties::default(), tx, NOW, 2)
        .with_grant_accounting(1);
    assert!(worker.unacknowledged(u64::MAX).is_empty());
    let capacity = rig.capacity(&pool).await;
    assert!(capacity.projection.is_empty());
    assert!(capacity.running_operations.is_empty());
    assert!(rig.state.updates_for("waiting").is_empty());
    // It is still bound, in the same attempt, and can still be granted.
    assert_eq!(
        rig.door.binding(&bound).map(|binding| binding.generation),
        Some(binding)
    );
    assert!(matches!(
        rig.door.grant(&bound, binding, &Claim::default(), None),
        GrantOutcome::Granted(_)
    ));
    Ok(())
}

/// Brief, V 6, the other half: `max_executing_timeout` is kept for an
/// `Executing` action.
#[nativelink_test]
async fn max_executing_timeout_still_ends_an_executing_action() -> Result<(), Error> {
    MockClock::set_time(Duration::from_secs(NOW));
    let worker_id = WorkerId("alive-but-wedged".to_string());
    let mut action = queued_action("executing");
    let started = clock_time(Duration::ZERO);
    action.worker_set_state(
        Arc::new(ActionState {
            stage: ActionStage::Executing,
            client_operation_id: OperationId::from("executing"),
            action_digest: DigestInfo::new([1u8; 32], 1),
            last_transition_timestamp: started,
        }),
        started,
    );
    action.set_worker_id(Some(worker_id.clone()), started);

    let elapsed = MAX_EXECUTING + Duration::from_mins(1);
    let registry = Arc::new(WorkerRegistry::new());
    registry
        .update_worker_heartbeat(&worker_id, clock_time(elapsed))
        .await;
    let notify = Arc::new(Notify::new());
    let state_manager = SimpleSchedulerStateManager::new(
        5,
        WORKER_TIMEOUT,
        NO_EVENT_TIMEOUT,
        MAX_EXECUTING,
        memory_awaited_action_db_factory(0, &notify, MockInstantWrapped::default),
        MockInstantWrapped::default,
        Some(registry),
    );
    assert!(!state_manager.should_timeout_operation(&action).await);
    MockClock::advance(elapsed);
    assert!(
        state_manager.should_timeout_operation(&action).await,
        "an Executing action past max_executing_timeout is still ended"
    );
    Ok(())
}

// Added by landing-speed-astra.

/// (a), the scheduler's and the door's half: the same process reconnects
/// while its claim runs and its upload is pending. The pool keeps its
/// generation, the claim is charged once throughout, nothing is requeued,
/// and when the one final is published the credit returns once.
#[nativelink_test]
async fn same_process_reconnect_with_a_running_claim_credits_once() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    // The command has exited and the upload is pending: the group is
    // empty, which is no receipt.
    rig.host.empty_group(grant);
    rig.door.observe_host();

    // The connection ends and the same pool connects again.
    rig.scheduler
        .worker_disconnected(&pool.worker_id(), 1)
        .await?;
    assert_eq!(rig.scheduler.grant_orphans_for_test().await, vec!["a"]);
    assert!(rig.sync().await.lost.is_empty());
    assert_eq!(
        rig.door.free_slots(1),
        Some(1),
        "charged while disconnected"
    );
    rig.connect(&pool, 2).await?;
    rig.door.observe_host();
    assert!(!rig.door.retired(1), "a reconnect retires nothing");
    assert_eq!(rig.generation(&pool), 1);
    let capacity = rig.capacity(&pool).await;
    assert_eq!(capacity.projection, vec![rig.door.key(grant)]);
    assert_eq!(capacity.running_operations, vec!["a".to_string()]);
    assert!(rig.scheduler.grant_orphans_for_test().await.is_empty());
    assert!(
        rig.state.updates_for("a").is_empty(),
        "nothing was requeued"
    );
    rig.assert_one_charge(&pool).await;

    // The upload ends: one final, one credit.
    assert!(rig.publish_final(grant, FinalCategory::Completed, None));
    assert!(!rig.publish_final(grant, FinalCategory::Completed, None));
    rig.door.read_finals();
    rig.message(&pool, "a").await?;
    assert_eq!(rig.sync().await.settled, vec![grant]);
    rig.door.read_finals();
    rig.door.observe_host();
    assert!(rig.sync().await.settled.is_empty());
    assert_eq!(rig.door.recorded_releases(grant), 1);
    assert_eq!(rig.door.recorded_charges(&request("a", 1)), 1);
    assert_eq!(rig.door.free_slots(1), Some(2));
    assert_eq!(rig.state.updates_for("a"), vec!["result:0"]);
    rig.assert_one_charge(&pool).await;
    Ok(())
}

/// (b): an old final arrives after a newer pause was applied. It settles
/// its own grant once, and neither clears nor resets that pause.
#[nativelink_test]
async fn old_final_after_a_newer_pause_keeps_the_pause() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(2, 2), &[]);
    rig.connect(&pool, 1).await?;
    let old = rig.grant("old", &pool);
    let newer = rig.grant("newer", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "old").await?;
    rig.dispatch(&pool, "newer").await?;

    // The newer attempt ends first, with a pause.
    let pause = Pause {
        needs_kb: Some(128),
    };
    assert!(rig.publish_final(newer, FinalCategory::Backpressure, Some(pause.clone())));
    rig.door.read_finals();
    rig.sync().await;
    assert!(rig.capacity(&pool).await.is_paused);
    assert_eq!(rig.door.free_slots(1), Some(3));

    // The old final arrives now, carrying no pause, with its message.
    assert!(rig.publish_final(old, FinalCategory::Completed, None));
    rig.door.read_finals();
    rig.message(&pool, "old").await?;
    assert!(
        rig.capacity(&pool).await.is_paused,
        "the old attempt's message lifts no pause, before any reread"
    );
    assert_eq!(rig.sync().await.settled, vec![old]);
    assert_eq!(
        rig.door.paused(1),
        Some(pause.clone()),
        "the pause is not cleared"
    );
    let capacity = rig.capacity(&pool).await;
    assert!(capacity.is_paused, "nor at the scheduler");
    assert!(!capacity.can_accept_work);
    assert_eq!(rig.door.free_slots(1), Some(4), "credited once");

    // Read and delivered again: no second credit, and the pause stands.
    rig.door.read_finals();
    rig.reopen_door();
    rig.door.read_finals();
    drop(rig.message(&pool, "old").await);
    assert!(rig.sync().await.settled.is_empty());
    assert_eq!(rig.door.recorded_releases(old), 1);
    assert_eq!(rig.door.recorded_releases(newer), 1);
    assert_eq!(rig.door.free_slots(1), Some(4));
    assert_eq!(rig.door.paused(1), Some(pause));
    assert!(rig.capacity(&pool).await.is_paused);
    Ok(())
}

/// (b), continued: a keepalive from the worker lifts no pause that the
/// door's record carries. On the path every release has had, a keepalive
/// with room resumes a paused worker (api_worker_scheduler.rs 1190 to 1192
/// at 65e6b969).
#[nativelink_test]
async fn a_keepalive_lifts_no_pause_the_door_carries() -> Result<(), Error> {
    let mut rig = Rig::new();
    let pool = rig.register("worker", bounded(1, 1), &[]);
    rig.connect(&pool, 1).await?;
    let grant = rig.grant("a", &pool);
    rig.sync().await;
    rig.dispatch(&pool, "a").await?;
    let pause = Pause { needs_kb: None };
    assert!(rig.publish_final(grant, FinalCategory::Backpressure, Some(pause.clone())));
    rig.door.read_finals();
    rig.sync().await;
    assert!(rig.capacity(&pool).await.is_paused);

    rig.scheduler
        .worker_keep_alive_received(&pool.worker_id(), NOW + 1, None)
        .await?;
    assert!(
        rig.capacity(&pool).await.is_paused,
        "the keepalive lifted no pause"
    );
    assert_eq!(rig.door.paused(1), Some(pause));

    // The door's own transition lifts it.
    rig.door.unpause(1);
    rig.sync().await;
    assert!(!rig.capacity(&pool).await.is_paused);
    Ok(())
}

/// (c): a verified pool death is distinguished from a reconnect. Both look
/// the same to the scheduler when the connection ends. Only the death the
/// door verifies on the host retires the generation and settles its open
/// grant as lost.
#[nativelink_test]
async fn verified_pool_death_is_distinguished_from_a_reconnect() -> Result<(), Error> {
    let mut rig = Rig::new();
    let reconnecting = rig.register("reconnecting", bounded(1, 1), &[]);
    let dying = rig.register("dying", bounded(1, 1), &[]);
    rig.connect(&reconnecting, 1).await?;
    rig.connect(&dying, 1).await?;
    let kept = rig.grant("kept", &reconnecting);
    let lost = rig.grant("lost", &dying);
    rig.sync().await;
    rig.dispatch(&reconnecting, "kept").await?;
    rig.dispatch(&dying, "lost").await?;

    // Both connections end. Nothing tells them apart yet, and nothing is
    // released or requeued for either.
    rig.scheduler
        .worker_disconnected(&reconnecting.worker_id(), 1)
        .await?;
    rig.scheduler
        .worker_disconnected(&dying.worker_id(), 1)
        .await?;
    rig.door.observe_host();
    assert!(rig.sync().await.lost.is_empty());
    assert_eq!(
        rig.scheduler.grant_orphans_for_test().await,
        vec!["kept", "lost"]
    );
    for (generation, grant) in [(1, kept), (2, lost)] {
        assert!(!rig.door.retired(generation));
        assert_eq!(rig.door.grant_state(grant), GrantState::Entered);
        assert_eq!(rig.door.free_slots(generation), Some(1));
    }
    assert!(rig.state.updates.lock().is_empty());

    // One process is gone from the host and its group is empty; the other
    // connects again.
    rig.host.end_process(&dying.registration.process);
    rig.host.empty_group(lost);
    rig.connect(&reconnecting, 2).await?;
    rig.door.observe_host();
    let sync = rig.sync().await;

    assert!(
        !rig.door.retired(1),
        "the reconnecting pool keeps its generation"
    );
    assert_eq!(rig.door.grant_state(kept), GrantState::Entered);
    assert_eq!(rig.door.recorded_releases(kept), 0);
    assert_eq!(
        rig.capacity(&reconnecting).await.running_operations,
        vec!["kept".to_string()]
    );
    assert!(rig.state.updates_for("kept").is_empty());
    rig.assert_one_charge(&reconnecting).await;

    assert!(rig.door.retired(2), "only the verified death retires");
    assert_eq!(rig.door.grant_state(lost), GrantState::SettledLost);
    assert_eq!(rig.door.recorded_releases(lost), 1);
    assert_eq!(sync.lost, vec![OperationId::from("lost")]);
    assert_eq!(rig.state.updates_for("lost"), vec!["disconnect"]);
    assert!(rig.scheduler.grant_orphans_for_test().await.is_empty());
    Ok(())
}
