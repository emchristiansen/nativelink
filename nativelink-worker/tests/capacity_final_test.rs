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
//! worker's half of the capacity channel.
//!
//! With a [`CapacityPool`] the worker's pool lives as long as its process,
//! an attempt needs an open grant in the door's committed view, and every
//! attempt retires its place exactly once and then publishes one durable
//! final carrying its result and any pause. The door is not here: its
//! committed view is written by the tests.

use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

#[allow(dead_code, reason = "utilities shared with local_worker_test")]
mod utils {
    pub(crate) mod local_worker_test_utils;
    pub(crate) mod mock_running_actions_manager;
}

use bytes::Bytes;
use hyper::body::Frame;
use nativelink_config::cas_server::{EndpointConfig, LocalWorkerConfig};
use nativelink_error::{Code, Error, ErrorContext, make_err, make_input_err};
use nativelink_macro::nativelink_test;
use nativelink_proto::build::bazel::remote::execution::v2::Platform;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::update_for_worker::Update;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    ConnectionResult, ExecuteResult, KillOperationRequest, StartExecute, UpdateForWorker,
    execute_declined, execute_result,
};
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionUniqueKey, ActionUniqueQualifier,
};
use nativelink_util::capacity_channel::{
    Claim, DispatchKey, DoorView, FinalCategory, GenerationView, GrantState, GrantView,
    LaunchConfig, Pause, RequestId, WorkerFacts, WorkerFinal, publish_view,
};
use nativelink_util::common::{DigestInfo, encode_stream_proto};
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_worker::action_slots;
use nativelink_worker::capacity_pool::{CapacityPool, launch_config};
use nativelink_worker::constants::DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK;
use nativelink_worker::running_actions_manager::MISSING_INPUT_ERROR_TIP;
use pretty_assertions::assert_eq;
use prost::Message;
use tokio::sync::mpsc;
use utils::local_worker_test_utils::{
    TestContext, setup_grpc_stream, setup_local_worker_with_config, setup_local_worker_with_pool,
};
use utils::mock_running_actions_manager::MockRunningAction;

const INSTANCE_NAME: &str = "foo";
const WORKER_GENERATION: u64 = 1;

fn config(max_inflight_tasks: u64, max_fetching_tasks: u64) -> LocalWorkerConfig {
    LocalWorkerConfig {
        max_inflight_tasks,
        max_fetching_tasks,
        worker_api_endpoint: EndpointConfig {
            timeout: Some(10000.),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn action_info() -> ActionInfo {
    ActionInfo {
        action_kind: nativelink_util::action_kind::ActionKind::Other,
        target: None,
        program: None,
        command_digest: DigestInfo::new([1u8; 32], 10),
        input_root_digest: DigestInfo::new([2u8; 32], 10),
        timeout: Duration::from_secs(1),
        platform_properties: HashMap::new(),
        priority: 0,
        load_timestamp: SystemTime::UNIX_EPOCH,
        insert_timestamp: SystemTime::UNIX_EPOCH,
        unique_qualifier: ActionUniqueQualifier::Uncacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest: DigestInfo::new([3u8; 32], 10),
        }),
    }
}

fn start(operation_id: &str) -> UpdateForWorker {
    UpdateForWorker {
        update: Some(Update::StartAction(StartExecute {
            request_metadata: None,
            execute_request: Some((&action_info()).into()),
            operation_id: operation_id.to_string(),
            queued_timestamp: None,
            platform: Some(Platform::default()),
            worker_id: String::new(),
        })),
    }
}

fn key(grant: u64, operation: &str) -> DispatchKey {
    DispatchKey {
        worker_generation: WORKER_GENERATION,
        binding_generation: 1,
        grant,
        request: RequestId {
            origin: "nativelink".to_string(),
            epoch: 1,
            operation: operation.to_string(),
            attempt: 1,
        },
    }
}

/// A worker with a pool, connected, and the two directories of the channel.
struct Rig {
    context: TestContext,
    pool: Arc<CapacityPool>,
    facts: WorkerFacts,
    door_record: PathBuf,
    grants: Vec<GrantView>,
    tx_stream: mpsc::Sender<Frame<Bytes>>,
    _directory: tempfile::TempDir,
}

impl Rig {
    async fn new(config: LocalWorkerConfig, dispatch_ack: bool) -> Result<Self, Error> {
        let directory = tempfile::tempdir().map_err(|err| make_input_err!("tempdir: {err}"))?;
        let facts_dir = directory.path().join("facts");
        let door_record = directory.path().join("door");
        let pool = CapacityPool::new(&config, &facts_dir, &door_record)?;
        let mut context = setup_local_worker_with_pool(config, Some(pool.clone())).await;
        let streaming_response = context.maybe_streaming_response.take().unwrap();
        let request = context
            .client
            .expect_connect_worker(Ok(streaming_response))
            .await;
        assert_eq!(
            request.worker_id,
            pool.pool_instance(),
            "the pool's identity is the id the worker connects under"
        );
        let tx_stream = context.maybe_tx_stream.take().unwrap();
        let rig = Self {
            context,
            pool,
            facts: WorkerFacts::new(facts_dir),
            door_record,
            grants: Vec::new(),
            tx_stream,
            _directory: directory,
        };
        rig.send(&connection_result(dispatch_ack)).await?;
        Ok(rig)
    }

    async fn send(&self, update: &UpdateForWorker) -> Result<(), Error> {
        self.tx_stream
            .send(Frame::data(encode_stream_proto(update).unwrap()))
            .await
            .map_err(|e| make_input_err!("Could not send : {:?}", e))
    }

    /// The door's committed view, as the stub door would publish it: one
    /// verified generation for this pool and an entered grant per operation.
    fn grant(&mut self, operations: &[&str]) {
        for operation in operations {
            let grant = self.grants.len() as u64 + 1;
            self.grants.push(GrantView {
                key: key(grant, operation),
                claim: Claim::default(),
                state: GrantState::Entered,
                result: None,
            });
        }
        let registration = self.pool.registration();
        let view = DoorView {
            version: self.grants.len() as u64,
            generations: vec![GenerationView {
                generation: WORKER_GENERATION,
                pool_instance: registration.pool_instance.clone(),
                capacity: registration.stated_capacity,
                minimums: BTreeMap::new(),
                retired: false,
                paused: None,
            }],
            grants: self.grants.clone(),
        };
        publish_view(&self.door_record, &view).unwrap();
    }

    /// Dispatches `operation` and returns its action once the worker has
    /// taken it.
    async fn dispatch(&self, operation: &str) -> Result<Arc<MockRunningAction>, Error> {
        self.send(&start(operation)).await?;
        let running_action = Arc::new(MockRunningAction::with_do_not_cache(true));
        self.context
            .actions_manager
            .expect_create_and_add_action(Ok(running_action.clone()))
            .await;
        Ok(running_action)
    }

    async fn finals(&self, count: usize) -> Vec<WorkerFinal> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let finals = self.facts.read_finals().unwrap();
                if finals.len() >= count {
                    return finals;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("the final was not published")
    }

    fn final_of<'a>(finals: &'a [WorkerFinal], operation: &str) -> &'a WorkerFinal {
        let mut matching = finals
            .iter()
            .filter(|worker_final| worker_final.key.request.operation == operation);
        let found = matching
            .next()
            .unwrap_or_else(|| panic!("no final for {operation}"));
        assert!(matching.next().is_none(), "two finals for {operation}");
        found
    }
}

fn connection_result(dispatch_ack: bool) -> UpdateForWorker {
    UpdateForWorker {
        update: Some(Update::ConnectionResult(ConnectionResult {
            worker_id: "named-by-the-scheduler".to_string(),
            dispatch_ack,
            memory_property: String::new(),
            memory_admission: None,
        })),
    }
}

fn result_with_exit_code(exit_code: i32) -> ActionResult {
    ActionResult {
        exit_code,
        ..ActionResult::default()
    }
}

fn missing_input() -> Error {
    make_err!(Code::NotFound, "Hash 0123456789abcdef not found")
        .append(MISSING_INPUT_ERROR_TIP)
        .with_context(ErrorContext::MissingDigest {
            hash: "0123456789abcdef".to_string(),
            size: 42,
            digest_function: None,
        })
}

/// Brief, V 9: when a final is visible its place in the pool is already
/// free, and nothing waited for the scheduler's reply.
#[nativelink_test]
async fn occupancy_retired_before_final_visible() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    rig.grant(&["a"]);
    let running_action = rig.dispatch("a").await?;
    assert_eq!(rig.pool.in_flight(), 1);
    assert!(rig.facts.read_finals().unwrap().is_empty());

    running_action
        .simple_expect_get_finished_result(Ok(result_with_exit_code(5)))
        .await?;

    // The scheduler has not been answered: `expect_execution_response` has
    // not run, so the worker's message is still waiting for its reply.
    let finals = rig.finals(1).await;
    assert_eq!(
        rig.pool.in_flight(),
        0,
        "the place is retired before the final is visible"
    );
    let worker_final = Rig::final_of(&finals, "a");
    assert_eq!(worker_final.key, key(1, "a"));
    assert_eq!(worker_final.category, FinalCategory::Completed);
    assert!(worker_final.execution_began);
    assert_eq!(worker_final.pause, None);
    assert_eq!(worker_final.pool_instance, rig.pool.pool_instance());

    // The result is committed with the final, under the attempt's full
    // identity, and is the very `ExecuteResult` the message then carries.
    let stored = rig
        .facts
        .read_result(worker_final.result.as_ref().expect("a result reference"))
        .unwrap();
    let stored = ExecuteResult::decode(stored.as_slice()).unwrap();
    assert_eq!(
        stored.result,
        Some(execute_result::Result::ExecuteResponse(
            ActionStage::Completed(result_with_exit_code(5)).into()
        ))
    );
    let notification = rig.context.client.expect_execution_response(Ok(())).await;
    assert_eq!(notification.operation_id, "a");
    assert_eq!(
        notification, stored,
        "the final holds what the message says"
    );
    Ok(())
}

/// Brief, V 9: the place is retired once and one final is published on
/// every way an attempt ends.
#[nativelink_test]
async fn occupancy_retired_once_on_every_path() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    rig.grant(&["success", "missing", "internal", "killed"]);

    // A result whose notification fails: the final stands, and the failure
    // costs neither the place nor the connection.
    let running_action = rig.dispatch("success").await?;
    running_action
        .simple_expect_get_finished_result(Ok(result_with_exit_code(0)))
        .await?;
    rig.context
        .client
        .expect_execution_response(Err(make_err!(Code::Unavailable, "no scheduler")))
        .await;
    let finals = rig.finals(1).await;
    assert_eq!(rig.pool.in_flight(), 0);
    assert_eq!(
        Rig::final_of(&finals, "success").category,
        FinalCategory::Completed
    );

    // A missing input.
    let running_action = rig.dispatch("missing").await?;
    assert_eq!(rig.pool.in_flight(), 1);
    running_action
        .expect_prepare_action(Err(missing_input()))
        .await?;
    running_action.cleanup(Ok(())).await?;
    rig.context.client.expect_execution_response(Ok(())).await;
    let finals = rig.finals(2).await;
    assert_eq!(rig.pool.in_flight(), 0);
    assert_eq!(
        Rig::final_of(&finals, "missing").category,
        FinalCategory::FailedPrecondition
    );

    // An error once the command has started.
    let running_action = rig.dispatch("internal").await?;
    running_action.expect_prepare_action(Ok(())).await?;
    running_action
        .expect_execute(Err(make_err!(Code::Internal, "broken")))
        .await?;
    running_action.cleanup(Ok(())).await?;
    rig.context.client.expect_execution_response(Ok(())).await;
    let finals = rig.finals(3).await;
    assert_eq!(rig.pool.in_flight(), 0);
    let internal = Rig::final_of(&finals, "internal");
    assert_eq!(internal.category, FinalCategory::InternalError);
    assert!(internal.execution_began);

    // A kill the scheduler asked for.
    let running_action = rig.dispatch("killed").await?;
    rig.send(&UpdateForWorker {
        update: Some(Update::KillOperationRequest(KillOperationRequest {
            operation_id: "killed".to_string(),
        })),
    })
    .await?;
    rig.context.actions_manager.expect_kill_operation().await;
    running_action
        .expect_prepare_action(Err(make_err!(Code::Aborted, "killed")))
        .await?;
    running_action.cleanup(Ok(())).await?;
    rig.context.client.expect_execution_response(Ok(())).await;
    let finals = rig.finals(4).await;
    assert_eq!(rig.pool.in_flight(), 0);
    assert_eq!(
        Rig::final_of(&finals, "killed").category,
        FinalCategory::Killed
    );

    // One final per grant, and none can be published again.
    assert_eq!(finals.len(), 4);
    for worker_final in finals {
        let again = WorkerFinal {
            category: FinalCategory::InternalError,
            ..worker_final
        };
        assert!(
            !rig.facts.publish_final(again, None).unwrap(),
            "a grant's final is never replaced"
        );
    }
    assert_eq!(rig.facts.read_finals().unwrap().len(), 4);
    Ok(())
}

/// Brief, V 9: an attempt that is dropped before it runs (its
/// acknowledgement could not be sent) still retires its place and publishes
/// its final, with no execution.
#[nativelink_test]
async fn an_attempt_dropped_before_it_runs_publishes_its_final() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), true).await?;
    rig.grant(&["unsent"]);
    rig.send(&start("unsent")).await?;
    rig.context
        .client
        .expect_execute_accepted(Err(make_err!(Code::Unavailable, "stalled")))
        .await;
    let finals = rig.finals(1).await;
    assert_eq!(rig.pool.in_flight(), 0);
    let worker_final = Rig::final_of(&finals, "unsent");
    assert_eq!(worker_final.category, FinalCategory::EndedWithoutResult);
    assert!(!worker_final.execution_began);
    assert_eq!(worker_final.result, None);
    Ok(())
}

/// Brief: a staging failure has an admission and a final, and no command
/// start; the disk guard's backpressure carries its pause in the same
/// record as its outcome (V 10, the worker's half).
#[nativelink_test]
async fn staging_failure_publishes_final_without_execution() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    rig.grant(&["missing", "disk", "internal"]);
    let failures = [
        ("missing", missing_input()),
        (
            "disk",
            make_err!(Code::ResourceExhausted, "disk guard: no room"),
        ),
        ("internal", make_err!(Code::Internal, "staging broke")),
    ];
    for (count, (operation, failure)) in failures.into_iter().enumerate() {
        let running_action = rig.dispatch(operation).await?;
        running_action.expect_prepare_action(Err(failure)).await?;
        running_action.cleanup(Ok(())).await?;
        rig.context.client.expect_execution_response(Ok(())).await;
        rig.finals(count + 1).await;
    }
    let finals = rig.finals(3).await;
    let expected = [
        ("missing", FinalCategory::FailedPrecondition, None),
        (
            "disk",
            FinalCategory::Backpressure,
            Some(Pause { needs_kb: None }),
        ),
        ("internal", FinalCategory::InternalError, None),
    ];
    for (operation, category, pause) in expected {
        let worker_final = Rig::final_of(&finals, operation);
        assert_eq!(worker_final.category, category);
        assert_eq!(worker_final.pause, pause);
        assert!(
            !worker_final.execution_began,
            "{operation} never started its command"
        );
        // The outcome the message carries is in the final too, so it can
        // be recovered if the message is lost.
        let stored = rig
            .facts
            .read_result(worker_final.result.as_ref().expect("a result reference"))
            .unwrap();
        let stored = ExecuteResult::decode(stored.as_slice()).unwrap();
        assert_eq!(stored.operation_id, operation);
        assert_eq!(
            matches!(
                stored.result,
                Some(execute_result::Result::InternalError(_))
            ),
            operation != "missing",
            "a missing input is a result with FailedPrecondition; the others are errors"
        );
    }
    assert!(
        rig.context
            .client
            .execute_started
            .lock()
            .unwrap()
            .is_empty(),
        "no ExecuteStarted for a failed staging"
    );
    assert_eq!(rig.pool.in_flight(), 0);
    Ok(())
}

/// Brief, R 4: a second, different final for a grant is refused where it
/// is published.
#[nativelink_test]
async fn second_final_for_a_grant_is_refused_at_publication() -> Result<(), Error> {
    let directory = tempfile::tempdir().unwrap();
    let facts = WorkerFacts::new(directory.path());
    let first = WorkerFinal {
        schema: nativelink_util::capacity_channel::SCHEMA,
        pool_instance: "pool".to_string(),
        key: key(1, "a"),
        category: FinalCategory::Completed,
        execution_began: true,
        pause: None,
        result: None,
    };
    let second = WorkerFinal {
        category: FinalCategory::Backpressure,
        pause: Some(Pause { needs_kb: Some(1) }),
        ..first.clone()
    };
    assert!(facts.publish_final(first.clone(), Some(b"result")).unwrap());
    assert!(!facts.publish_final(second, None).unwrap());
    let finals = facts.read_finals().unwrap();
    assert_eq!(finals.len(), 1);
    assert_eq!(finals[0].category, FinalCategory::Completed);
    assert_eq!(finals[0].pause, None);
    Ok(())
}

/// Brief, V 8 (the worker's half): one registration per pool. A reconnect
/// writes nothing new and connects under the same identity.
#[nativelink_test]
async fn reregistration_same_pool_keeps_one_registration() -> Result<(), Error> {
    let mut rig = Rig::new(config(1, 1), false).await?;
    let registration = rig.pool.registration().clone();
    assert_eq!(registration.stated_capacity, 2);
    assert_eq!(rig.facts.read_registrations().unwrap(), vec![registration]);

    for _ in 0..2 {
        let (tx_stream, streaming_response) = setup_grpc_stream();
        // Dropping the old stream disconnects the worker.
        rig.tx_stream = tx_stream;
        let request = rig
            .context
            .client
            .expect_connect_worker(Ok(streaming_response))
            .await;
        assert_eq!(request.worker_id, rig.pool.pool_instance());
        assert_eq!(request.max_inflight_tasks, 2);
        rig.send(&connection_result(false)).await?;
    }
    assert_eq!(rig.facts.read_registrations().unwrap().len(), 1);
    Ok(())
}

/// Added by landing-speed-astra (a): a reconnect of the same process while
/// a claim is running and its upload is pending. The pool and the attempt
/// survive, nothing is killed, the place is counted once throughout, and
/// the final is published once, with its result, when the upload ends.
#[nativelink_test]
async fn same_process_reconnect_with_a_running_claim_and_pending_upload() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    rig.grant(&["a"]);
    let running_action = rig.dispatch("a").await?;
    running_action.expect_prepare_action(Ok(())).await?;
    running_action.expect_execute(Ok(())).await?;
    // The command has ended; the upload is pending.
    assert_eq!(rig.pool.in_flight(), 1);

    let (tx_stream, streaming_response) = setup_grpc_stream();
    rig.tx_stream = tx_stream;
    let request = rig
        .context
        .client
        .expect_connect_worker(Ok(streaming_response))
        .await;
    assert_eq!(
        request.worker_id,
        rig.pool.pool_instance(),
        "the same pool reconnects under the same identity"
    );
    rig.send(&connection_result(false)).await?;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(200),
            rig.context.actions_manager.expect_kill_all()
        )
        .await
        .is_err(),
        "a reconnect ends no attempt of the pool"
    );
    assert_eq!(rig.pool.in_flight(), 1, "the place survives, counted once");
    assert_eq!(rig.facts.read_registrations().unwrap().len(), 1);
    assert!(rig.facts.read_finals().unwrap().is_empty());

    // The scheduler sends the same attempt again on the new connection: the
    // running attempt answers it and nothing new runs.
    rig.send(&start("a")).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!rig.context.actions_manager.has_pending_call());
    assert_eq!(rig.pool.in_flight(), 1);

    running_action.upload_results(Ok(())).await?;
    running_action
        .get_finished_result(Ok(result_with_exit_code(7)))
        .await?;
    running_action.cleanup(Ok(())).await?;
    let finals = rig.finals(1).await;
    assert_eq!(rig.pool.in_flight(), 0);
    let worker_final = Rig::final_of(&finals, "a");
    assert_eq!(worker_final.category, FinalCategory::Completed);
    assert!(worker_final.result.is_some());
    rig.context.client.expect_execution_response(Ok(())).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rig.facts.read_finals().unwrap().len(), 1, "published once");
    Ok(())
}

/// Brief, R 3: without an open grant in the door's committed view the
/// worker starts nothing and takes no place.
#[nativelink_test]
async fn dispatch_without_grant_starts_nothing() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    // No view at all, then a view whose grant is for another operation.
    rig.send(&start("ungranted")).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    rig.grant(&["other"]);
    rig.send(&start("ungranted")).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!rig.context.actions_manager.has_pending_call());
    assert_eq!(rig.pool.in_flight(), 0);
    assert!(rig.facts.read_finals().unwrap().is_empty());
    Ok(())
}

/// Brief, crash edge A (the worker's half): the process ends after the
/// place is retired and before the final is published. Nothing is on the
/// host for that grant, so nothing can settle it but a verified loss.
#[nativelink_test]
async fn crash_after_retirement_before_final() -> Result<(), Error> {
    let mut rig = Rig::new(config(0, 0), false).await?;
    rig.grant(&["a"]);
    let running_action = rig.dispatch("a").await?;
    rig.pool.die_after_next_retirement();
    running_action
        .simple_expect_get_finished_result(Ok(result_with_exit_code(0)))
        .await?;
    rig.context.client.expect_execution_response(Ok(())).await;
    assert_eq!(rig.pool.in_flight(), 0);
    assert!(
        rig.facts.read_finals().unwrap().is_empty(),
        "no final was published"
    );
    Ok(())
}

async fn fill_two_places_and_finish_the_first(
    context: &TestContext,
    tx_stream: &mpsc::Sender<Frame<Bytes>>,
) -> Result<(), Error> {
    let send = |update: UpdateForWorker| async move {
        tx_stream
            .send(Frame::data(encode_stream_proto(&update).unwrap()))
            .await
            .map_err(|e| make_input_err!("Could not send : {:?}", e))
    };
    send(start("first")).await?;
    assert_eq!(
        context
            .client
            .expect_execute_accepted(Ok(()))
            .await
            .operation_id,
        "first"
    );
    let running_action = Arc::new(MockRunningAction::with_do_not_cache(true));
    context
        .actions_manager
        .expect_create_and_add_action(Ok(running_action.clone()))
        .await;
    send(start("second")).await?;
    assert_eq!(
        context
            .client
            .expect_execute_accepted(Ok(()))
            .await
            .operation_id,
        "second"
    );
    // The first attempt ends: uploaded, cleaned up, its message to the
    // scheduler sent and not yet answered.
    running_action
        .simple_expect_get_finished_result(Ok(result_with_exit_code(0)))
        .await?;
    Ok(())
}

/// Brief, section 4.1: with the place retired before the final, a
/// replacement is admitted as soon as the final is visible, while the
/// scheduler's reply to the first attempt's message is still outstanding.
#[nativelink_test]
async fn replacement_admitted_as_soon_as_final_is_visible() -> Result<(), Error> {
    let mut rig = Rig::new(config(1, 1), true).await?;
    rig.grant(&["first", "second", "third"]);
    fill_two_places_and_finish_the_first(&rig.context, &rig.tx_stream).await?;
    rig.finals(1).await;
    assert_eq!(rig.pool.in_flight(), 1);

    rig.send(&start("third")).await?;
    // The worker decided on "third" before this reply to "first".
    tokio::time::sleep(Duration::from_millis(200)).await;
    let notification = rig.context.client.expect_execution_response(Ok(())).await;
    assert_eq!(notification.operation_id, "first");
    let accepted = rig.context.client.expect_execute_accepted(Ok(())).await;
    assert_eq!(accepted.operation_id, "third");
    Ok(())
}

/// The same history on the path every release has had, as the brief's
/// section 4.1 reads it: the worker counts the finished attempt until the
/// scheduler's reply returns, and declines the replacement meanwhile.
#[nativelink_test]
async fn today_a_replacement_is_declined_until_the_reply_returns() -> Result<(), Error> {
    let mut context = setup_local_worker_with_config(config(1, 1)).await;
    let streaming_response = context.maybe_streaming_response.take().unwrap();
    context
        .client
        .expect_connect_worker(Ok(streaming_response))
        .await;
    let tx_stream = context.maybe_tx_stream.take().unwrap();
    tx_stream
        .send(Frame::data(
            encode_stream_proto(&connection_result(true)).unwrap(),
        ))
        .await
        .map_err(|e| make_input_err!("Could not send : {:?}", e))?;
    fill_two_places_and_finish_the_first(&context, &tx_stream).await?;
    // Let the finished attempt reach its message to the scheduler.
    tokio::time::sleep(Duration::from_millis(300)).await;

    tx_stream
        .send(Frame::data(encode_stream_proto(&start("third")).unwrap()))
        .await
        .map_err(|e| make_input_err!("Could not send : {:?}", e))?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let notification = context.client.expect_execution_response(Ok(())).await;
    assert_eq!(notification.operation_id, "first");
    let declined = context.client.expect_execute_declined(Ok(())).await;
    assert_eq!(declined.operation_id, "third");
    assert_eq!(declined.reason, execute_declined::Reason::AtCapacity as i32);
    Ok(())
}

/// Brief, R 1: the door derives a pool's capacity itself. The derivation it
/// uses equals the fork's own capacity function over the three cases:
/// single-use is 1, a bounded worker is execution plus fetch slots with the
/// configured fallback, and 0 is unbounded.
#[nativelink_test]
async fn the_doors_capacity_derivation_equals_the_forks() -> Result<(), Error> {
    for single_use in [false, true] {
        for max_inflight_tasks in [0, 1, 2, 7, u64::MAX] {
            for max_fetching_tasks in [0, 1, 3, u64::MAX] {
                let config = LocalWorkerConfig {
                    single_use,
                    max_inflight_tasks,
                    max_fetching_tasks,
                    ..Default::default()
                };
                let derived: LaunchConfig = launch_config(&config);
                assert_eq!(
                    derived.capacity(DEFAULT_FETCHING_TASKS_PER_INFLIGHT_TASK),
                    action_slots::capacity(&config),
                    "single_use {single_use}, max_inflight_tasks {max_inflight_tasks}, max_fetching_tasks {max_fetching_tasks}"
                );
            }
        }
    }
    Ok(())
}
