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

//! The Memory-Admission (gate-363): a worker's reported memory capacity
//! replaces the capacity its ledger subtracts reservations from, and the
//! head of the waiting queue, at any priority, starts regardless once it has
//! waited its bound, one at a time. Off, the scheduler behaves as without it.

use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use mock_instant::thread_local::MockClock;
use nativelink_config::constants::LANDING_HEAD_MAX_WAIT_S;
use nativelink_config::schedulers::{MemoryAdmissionSpec, PropertyType, SimpleSpec};
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::{
    MemoryAdmission, UpdateForWorker, update_for_worker,
};
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::known_platform_property_provider::KnownPlatformPropertyProvider;
use nativelink_scheduler::memory_admission::{
    MEMORY_ADMISSION_WAKE_RISE_KB, ReportedMemory, wakes_matcher,
};
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_util::action_kind::{ActionKind, ProgramName, TargetKey, classify};
use nativelink_util::action_messages::{ActionResult, ActionStage, OperationId, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ClientStateManager, UpdateOperationType,
};
use nativelink_util::platform_properties::{PlatformProperties, PlatformPropertyValue};
use pretty_assertions::assert_eq;
use tokio::sync::{Notify, mpsc};
use utils::scheduler_utils::{GatedQueueDb, make_base_action_info};

mod utils {
    pub(crate) mod scheduler_utils;
}

const NOW_TIME: u64 = 10000;

/// What every worker registers: more memory than any test reports, the
/// capacity a worker falls back to when it cannot read memory.
const REGISTERED_KB: u64 = 100_000_000;

/// The bound the tests run with: the default.
const MAX_WAIT_S: u64 = 300;

fn spec(memory_admission: Option<MemoryAdmissionSpec>) -> SimpleSpec {
    SimpleSpec {
        supported_platform_properties: Some(HashMap::from([(
            "memory_kb".to_string(),
            PropertyType::Minimum,
        )])),
        memory_admission,
        // Only the tests' own passes and the scheduler's own wake-ups run
        // the matcher.
        fallback_match_interval_s: 0,
        // The actions wait past the bound with no client polling them.
        client_action_timeout_s: 1_000_000,
        ..SimpleSpec::default()
    }
}

const ENABLED: &str = r"
enabled = true
floor_kb = 0
[reservations_kb]
rust_compile = 926545
link = 749362
test = 580392
other = 146768
";

fn configured(path: &std::path::Path) -> SimpleSpec {
    spec(Some(MemoryAdmissionSpec {
        settings_path: path.to_str().unwrap().to_owned(),
        property: "memory_kb".to_string(),
        max_wait_s: MAX_WAIT_S,
        landing_head_max_wait_s: None,
    }))
}

async fn admission_on() -> Result<(Arc<SimpleScheduler>, tempfile::TempPath), Error> {
    admission_with_tables("").await
}

async fn admission_with_tables(
    tables: &str,
) -> Result<(Arc<SimpleScheduler>, tempfile::TempPath), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, format!("{ENABLED}{tables}"))
        .await
        .unwrap();
    let scheduler = make_scheduler(&configured(&path));
    pass_after(&scheduler, 0).await?;
    Ok((scheduler, path))
}

fn make_scheduler(spec: &SimpleSpec) -> Arc<SimpleScheduler> {
    make_scheduler_with_notice(spec, Arc::new(Notify::new()))
}

fn make_scheduler_with_notice(spec: &SimpleSpec, matched: Arc<Notify>) -> Arc<SimpleScheduler> {
    MockClock::set_time(
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap(),
    );
    let task_change_notify = Arc::new(Notify::new());
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        spec,
        memory_awaited_action_db_factory(0, &task_change_notify, std::time::SystemTime::now),
        move || {
            matched.notify_one();
            async {}
        },
        task_change_notify,
        std::time::SystemTime::now,
        None,
    );
    scheduler
}

fn worker_id() -> WorkerId {
    WorkerId("worker".to_string())
}

/// Adds the one worker and returns its channel and its connection result.
async fn add_worker(
    scheduler: &SimpleScheduler,
    registered_kb: u64,
) -> Result<(mpsc::Receiver<UpdateForWorker>, Option<MemoryAdmission>), Error> {
    add_worker_with_slots(scheduler, registered_kb, 8).await
}

async fn add_worker_with_slots(
    scheduler: &SimpleScheduler,
    registered_kb: u64,
    slots: u64,
) -> Result<(mpsc::Receiver<UpdateForWorker>, Option<MemoryAdmission>), Error> {
    let (tx, mut rx) = mpsc::channel(64);
    let worker = Worker::new(
        worker_id(),
        PlatformProperties::new(HashMap::from([(
            "memory_kb".to_string(),
            PlatformPropertyValue::Minimum(registered_kb),
        )])),
        tx,
        MockClock::time().as_secs(),
        slots,
    );
    scheduler
        .add_worker(worker)
        .await
        .err_tip(|| "Failed to add worker")?;
    tokio::task::yield_now().await;
    let first = rx.try_recv().expect("worker got no connection result");
    let Some(update_for_worker::Update::ConnectionResult(result)) = first.update else {
        panic!("expected a ConnectionResult, got {first:?}");
    };
    Ok((rx, result.memory_admission))
}

async fn add_action(scheduler: &SimpleScheduler, digest_byte: u8, kb: u64) -> Result<(), Error> {
    add_at_priority(scheduler, digest_byte, kb, 0).await?;
    Ok(())
}

async fn add_at_priority(
    scheduler: &SimpleScheduler,
    digest_byte: u8,
    kb: u64,
    priority: i32,
) -> Result<Box<dyn ActionStateResult>, Error> {
    let mut action_info = make_base_action_info(
        UNIX_EPOCH + MockClock::time(),
        DigestInfo::new([digest_byte; 32], 512),
    );
    let info = Arc::make_mut(&mut action_info);
    info.platform_properties = HashMap::from([("memory_kb".to_string(), kb.to_string())]);
    info.priority = priority;
    let action = scheduler
        .add_action(OperationId::default(), action_info)
        .await?;
    tokio::task::yield_now().await;
    Ok(action)
}

#[nativelink_test]
async fn uncacheable_executions_with_the_same_digest_have_distinct_waits() -> Result<(), Error> {
    use nativelink_util::action_messages::ActionUniqueQualifier;

    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let enqueue = |priority| {
        let mut action = make_base_action_info(
            UNIX_EPOCH + MockClock::time(),
            DigestInfo::new([1; 32], 512),
        );
        let info = Arc::make_mut(&mut action);
        let ActionUniqueQualifier::Cacheable(key) = &info.unique_qualifier else {
            unreachable!()
        };
        info.unique_qualifier = ActionUniqueQualifier::Uncacheable(key.clone());
        info.platform_properties = HashMap::from([("memory_kb".to_string(), "1000".to_string())]);
        info.priority = priority;
        scheduler.add_action(OperationId::default(), action)
    };
    let ordinary = enqueue(0).await?;
    MockClock::advance(Duration::from_secs(MAX_WAIT_S - 1));
    let high = enqueue(100).await?;

    // At 301 seconds the high-priority head has waited only two seconds.
    pass_after(&scheduler, 2).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(high.as_state().await?.0.stage, ActionStage::Queued);

    pass_after(&scheduler, MAX_WAIT_S - 2).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(high.as_state().await?.0.stage, ActionStage::Executing);
    pass_after(&scheduler, 1).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_blocks_a_fitting_lower_priority_action() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;
    let landing = add_at_priority(&scheduler, 1, 2_000, 100).await?;
    let ordinary = add_at_priority(&scheduler, 2, 1_000, 0).await?;
    pass_after(&scheduler, 0).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_resets_on_the_next_pass() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let landing = add_at_priority(&scheduler, 1, 2_000, 100).await?;
    let ordinary = add_at_priority(&scheduler, 2, 1_000, 0).await?;
    pass_after(&scheduler, 0).await?;
    assert!(started(&mut rx).is_empty());
    report(&scheduler, capacity(3_000)).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 2);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_allows_equal_priority_backfill() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;
    let head = add_at_priority(&scheduler, 1, 2_000, 100).await?;
    MockClock::advance(Duration::from_secs(1));
    let fits = add_at_priority(&scheduler, 2, 1_000, 100).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(head.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(fits.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn backpressure_preserves_the_memory_wait_and_wake_deadline() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    for priority in [100, 0] {
        let mut config = configured(&path);
        let admission = config.memory_admission.as_mut().unwrap();
        if priority == 0 {
            admission.max_wait_s = 60;
        }
        admission.landing_head_max_wait_s = Some(60);
        let scheduler = make_scheduler(&config);
        let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
        report(&scheduler, capacity(0)).await?;
        add_at_priority(&scheduler, 1, 1_000, priority).await?;
        pass_after(&scheduler, 50).await?;
        assert!(started(&mut rx).is_empty());

        report(&scheduler, capacity(1_000)).await?;
        pass_after(&scheduler, 0).await?;
        let first = started(&mut rx);
        assert_eq!(first.len(), 1);
        report(&scheduler, capacity(0)).await?;
        scheduler
            .update_action(
                &worker_id(),
                &OperationId::from(first[0].as_str()),
                UpdateOperationType::UpdateWithError(make_err!(
                    Code::ResourceExhausted,
                    "precondition script failed"
                )),
            )
            .await?;
        scheduler
            .worker_keep_alive_received(&worker_id(), NOW_TIME + 50, None)
            .await?;
        pass_after(&scheduler, 0).await?;
        assert_eq!(
            scheduler.next_wake_for_test(),
            Some(Duration::from_secs(10))
        );
        pass_after(&scheduler, 9).await?;
        assert!(started(&mut rx).is_empty());
        pass_after(&scheduler, 1).await?;
        assert_eq!(started(&mut rx), first);
    }
    Ok(())
}

#[nativelink_test]
async fn memory_bound_and_wake_follow_the_head_priority() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let defaults = serde_json::json!({ "settings_path": &*path });
    let mut landing = defaults.clone();
    landing["landing_head_max_wait_s"] = LANDING_HEAD_MAX_WAIT_S.into();
    let mut custom = defaults.clone();
    custom["max_wait_s"] = "2m".into();
    let mut clamped = defaults.clone();
    clamped["landing_head_max_wait_s"] = 1.into();
    for (config, priority, seconds) in [
        (&landing, 100, 60),
        (&landing, 101, 60),
        (&landing, 99, 300),
        (&landing, 0, 300),
        (&defaults, 100, 300),
        (&defaults, 0, 300),
        (&custom, 100, 120),
        (&clamped, 100, 60),
    ] {
        let admission = serde_json::from_value(config.clone()).unwrap();
        let scheduler = make_scheduler(&spec(Some(admission)));
        pass_after(&scheduler, 0).await?;
        let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
        report(&scheduler, capacity(0)).await?;
        add_at_priority(&scheduler, 1, 1_000, priority).await?;
        pass_after(&scheduler, 0).await?;
        assert_eq!(
            scheduler.next_wake_for_test(),
            Some(Duration::from_secs(seconds))
        );
        pass_after(&scheduler, seconds - 1).await?;
        assert!(started(&mut rx).is_empty());
        pass_after(&scheduler, 1).await?;
        assert_eq!(started(&mut rx).len(), 1);
    }
    Ok(())
}

#[nativelink_test]
async fn landing_subscriber_uses_the_original_enqueue_time_for_its_bound() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let mut config = configured(&path);
    config
        .memory_admission
        .as_mut()
        .unwrap()
        .landing_head_max_wait_s = Some(60);
    let scheduler = make_scheduler(&config);
    pass_after(&scheduler, 0).await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let ordinary = add_at_priority(&scheduler, 1, 1_000, 0).await?;
    pass_after(&scheduler, 30).await?;
    let landing = add_at_priority(&scheduler, 1, 1_000, 100).await?;
    pass_after(&scheduler, 29).await?;
    assert!(started(&mut rx).is_empty());
    pass_after(&scheduler, 1).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

/// Only the head of the waiting queue starts at its bound (gate-363), at any
/// priority: several landing actions overdue in one pass start one at a
/// time, each only once the previous forced start holds its reservation or
/// has ended, and none starts while an ordinary forced start is outstanding.
#[nativelink_test]
async fn overdue_landing_actions_start_one_head_at_a_time() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let admission = serde_json::from_value(serde_json::json!({
        "settings_path": &*path,
        "landing_head_max_wait_s": "60s",
    }))
    .unwrap();
    let scheduler = make_scheduler(&spec(Some(admission)));
    pass_after(&scheduler, 0).await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    // Leave an ordinary forced start outstanding while landing waits.
    add_at_priority(&scheduler, 1, 1_000, 0).await?;
    pass_after(&scheduler, MAX_WAIT_S).await?;
    let ordinary = started(&mut rx);
    assert_eq!(ordinary.len(), 1);

    let mut landing = Vec::new();
    for seed in 2..=4 {
        landing.push(add_at_priority(&scheduler, seed, 1_000, 100).await?);
        MockClock::advance(Duration::from_millis(1));
    }
    pass_after(&scheduler, LANDING_HEAD_MAX_WAIT_S + 10).await?;
    assert!(
        started(&mut rx).is_empty(),
        "the landing head waits for the outstanding ordinary forced start"
    );

    complete(&scheduler, &ordinary[0]).await?;
    pass_after(&scheduler, 0).await?;
    let first = started(&mut rx);
    assert_eq!(
        first.len(),
        1,
        "only the head starts, though all three are overdue"
    );
    assert_eq!(landing[0].as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(landing[1].as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(landing[2].as_state().await?.0.stage, ActionStage::Queued);

    pass_after(&scheduler, 1).await?;
    assert!(
        started(&mut rx).is_empty(),
        "the next head waits until the first holds its reservation"
    );

    scheduler
        .worker_operation_memory_reported(
            &worker_id(),
            vec![(OperationId::from(first[0].clone()), 1_000)],
        )
        .await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    pass_after(&scheduler, 0).await?;
    let second = started(&mut rx);
    assert_eq!(second.len(), 1);
    assert_eq!(landing[1].as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(landing[2].as_state().await?.0.stage, ActionStage::Queued);

    complete(&scheduler, &second[0]).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(
        started(&mut rx).len(),
        1,
        "an ended forced start frees the next head"
    );
    assert_eq!(landing[2].as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

/// A landing head starts at 60 s and an ordinary head at 300 s. A landing
/// action that arrives later takes the head and starts at its own bound;
/// the ordinary action it displaced keeps its elapsed wait and still starts
/// at its 300 s bound once that forced start holds its reservation, so a
/// higher-priority waiter does not keep the head from its bound.
#[nativelink_test]
async fn a_landing_head_starts_at_60_s_and_an_ordinary_head_at_300_s() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let admission = serde_json::from_value(serde_json::json!({
        "settings_path": &*path,
        "landing_head_max_wait_s": "60s",
    }))
    .unwrap();
    let scheduler = make_scheduler(&spec(Some(admission)));
    pass_after(&scheduler, 0).await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let ordinary = add_at_priority(&scheduler, 1, 1_000, 0).await?;
    pass_after(&scheduler, 200).await?;
    assert!(started(&mut rx).is_empty());

    let landing = add_at_priority(&scheduler, 2, 1_000, 100).await?;
    pass_after(&scheduler, LANDING_HEAD_MAX_WAIT_S - 1).await?;
    assert!(started(&mut rx).is_empty(), "the landing head waits 60 s");
    pass_after(&scheduler, 1).await?;
    let forced = started(&mut rx);
    assert_eq!(forced.len(), 1);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);

    scheduler
        .worker_operation_memory_reported(
            &worker_id(),
            vec![(OperationId::from(forced[0].clone()), 1_000)],
        )
        .await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // The ordinary head has waited 260 s.
    pass_after(&scheduler, MAX_WAIT_S - 200 - LANDING_HEAD_MAX_WAIT_S - 1).await?;
    assert!(started(&mut rx).is_empty(), "the ordinary head waits 300 s");
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    pass_after(&scheduler, 1).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_preserves_the_head_start_at_the_bound() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;
    let head = add_at_priority(&scheduler, 1, 2_000, 100).await?;
    let ordinary = add_at_priority(&scheduler, 2, 1_000, 0).await?;
    pass_after(&scheduler, MAX_WAIT_S - 1).await?;
    assert!(started(&mut rx).is_empty());
    pass_after(&scheduler, 1).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(head.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn higher_priority_wins_before_the_bound() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let ordinary = add_at_priority(&scheduler, 1, 1_000, 0).await?;
    MockClock::advance(Duration::from_secs(MAX_WAIT_S - 1));
    let first = add_at_priority(&scheduler, 2, 1_000, 100).await?;
    MockClock::advance(Duration::from_millis(1));
    let second = add_at_priority(&scheduler, 3, 1_000, 100).await?;
    report(&scheduler, capacity(1_000)).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(first.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(second.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn continuous_priority_arrivals_keep_winning_reopened_capacity() -> Result<(), Error> {
    let scheduler = make_scheduler(&spec(None));
    let (mut rx, _) = add_worker(&scheduler, 1_000).await?;
    let _first = add_at_priority(&scheduler, 1, 1_000, 100).await?;
    pass_after(&scheduler, 0).await?;
    let mut running = started(&mut rx);
    assert_eq!(running.len(), 1);
    let ordinary = add_at_priority(&scheduler, 2, 1_000, 0).await?;
    for seed in 3..=7 {
        MockClock::advance(Duration::from_secs(if seed == 7 { 61 } else { 60 }));
        let next = add_at_priority(&scheduler, seed, 1_000, 100).await?;
        complete(&scheduler, &running[0]).await?;
        pass_after(&scheduler, 0).await?;
        running = started(&mut rx);
        assert_eq!(running.len(), 1);
        assert_eq!(next.as_state().await?.0.stage, ActionStage::Executing);
        assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    }
    complete(&scheduler, &running[0]).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn only_the_highest_priority_head_can_force_a_start() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;
    let ordinary = add_at_priority(&scheduler, 1, 2_000, 0).await?;
    for seed in 2..=6 {
        MockClock::advance(Duration::from_secs(59));
        let high = add_at_priority(&scheduler, seed, 1_000, 100).await?;
        pass_after(&scheduler, 0).await?;
        assert_eq!(high.as_state().await?.0.stage, ActionStage::Executing);
        let running = started(&mut rx);
        assert_eq!(running.len(), 1);
        complete(&scheduler, &running[0]).await?;
    }
    MockClock::advance(Duration::from_secs(6));
    let high = add_at_priority(&scheduler, 7, 2_000, 100).await?;
    // The ordinary action is overdue, but the new head must wait its own bound.
    pass_after(&scheduler, MAX_WAIT_S - 1).await?;
    assert!(started(&mut rx).is_empty());
    pass_after(&scheduler, 1).await?;
    let forced = started(&mut rx);
    assert_eq!(forced.len(), 1);
    assert_eq!(high.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);

    // Becoming head does not reset the ordinary action's elapsed wait.
    complete(&scheduler, &forced[0]).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

fn capacity(capacity_kb: u64) -> ReportedMemory {
    ReportedMemory::Capacity {
        capacity_kb,
        arc_reclaimable_kb: 0,
    }
}

async fn report(scheduler: &SimpleScheduler, reported: ReportedMemory) -> Result<(), Error> {
    scheduler
        .worker_memory_capacity_reported(&worker_id(), reported)
        .await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// Lets the clock run and runs a pass, as the matcher would.
async fn pass_after(scheduler: &SimpleScheduler, seconds: u64) -> Result<(), Error> {
    MockClock::advance(Duration::from_secs(seconds));
    scheduler.do_try_match_for_test().await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// The operation ids of the actions the worker was told to start since the
/// last look.
fn started(rx: &mut mpsc::Receiver<UpdateForWorker>) -> Vec<String> {
    let mut started = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        if let Some(update_for_worker::Update::StartAction(start)) = msg.update {
            started.push(start.operation_id);
        }
    }
    started
}

/// The connection result tells the worker the property and the floor, so
/// it reports; off, it tells it nothing and the worker reports nothing.
#[nativelink_test]
async fn the_connection_result_carries_the_admission_only_when_on() -> Result<(), Error> {
    let (on, _settings) = admission_on().await?;
    assert_eq!(on.memory_reservation_property(), Some("memory_kb"));
    let (_rx, admission) = add_worker(&on, REGISTERED_KB).await?;
    assert_eq!(
        admission,
        Some(MemoryAdmission {
            property: "memory_kb".to_string(),
        })
    );

    let off = make_scheduler(&spec(None));
    let (_rx, admission) = add_worker(&off, REGISTERED_KB).await?;
    assert_eq!(admission, None);
    Ok(())
}

/// A reported capacity replaces the registered one: an action that does not
/// fit waits, and a report with room again wakes the matcher on its own. A
/// report that the worker cannot read memory goes back to the registered
/// capacity, so the gate fails open.
#[nativelink_test]
async fn a_capacity_report_changes_matching() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;

    add_action(&scheduler, 1, 2_000).await?;
    assert_eq!(started(&mut rx).len(), 0, "2 MB does not fit 1 MB of room");

    // The reported 5,000 KiB already includes the ARC credit.
    report(
        &scheduler,
        ReportedMemory::Capacity {
            capacity_kb: 5_000,
            arc_reclaimable_kb: 4_000,
        },
    )
    .await?;
    assert_eq!(
        started(&mut rx).len(),
        1,
        "more room in a report wakes the matcher, and the action fits"
    );

    // 5 MB less the 2 MB running leaves 3 MB: a 4 MB action waits.
    add_action(&scheduler, 2, 4_000).await?;
    assert_eq!(started(&mut rx).len(), 0);

    report(&scheduler, ReportedMemory::Unreadable).await?;
    assert_eq!(
        started(&mut rx).len(),
        1,
        "a worker that cannot read memory is admitted by its registered capacity"
    );
    Ok(())
}

/// The head starts once it has waited the bound, and
/// only it: the next start at the bound waits until the first has reached
/// its reservation.
#[nativelink_test]
async fn the_head_starts_at_the_bound_one_at_a_time() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;

    add_action(&scheduler, 1, 2_000).await?;
    MockClock::advance(Duration::from_secs(1));
    add_action(&scheduler, 2, 2_000).await?;
    assert_eq!(started(&mut rx).len(), 0);

    // The first has waited 299 s.
    pass_after(&scheduler, MAX_WAIT_S - 2).await?;
    assert_eq!(started(&mut rx).len(), 0, "nothing starts before the bound");

    // The first has waited 300 s, the second 299 s.
    pass_after(&scheduler, 1).await?;
    let first = started(&mut rx);
    assert_eq!(first.len(), 1, "the head starts at the bound");

    // Long past the bound for the second too, but the first has not yet
    // reached its reservation.
    pass_after(&scheduler, 100).await?;
    assert_eq!(
        started(&mut rx).len(),
        0,
        "the next start at the bound waits for the first to reach its reservation"
    );

    // The first reaches its reservation; that wakes the matcher.
    scheduler
        .worker_operation_memory_reported(
            &worker_id(),
            vec![(OperationId::from(first[0].clone()), 2_000)],
        )
        .await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        started(&mut rx).len(),
        1,
        "once the first holds its reservation the next head starts"
    );
    Ok(())
}

/// Off, a capacity report changes nothing and nothing starts at a bound:
/// the registered capacity and the ledger decide, as before.
#[nativelink_test]
async fn off_nothing_changes() -> Result<(), Error> {
    let scheduler = make_scheduler(&spec(None));
    let (mut rx, _) = add_worker(&scheduler, 3_000).await?;
    report(&scheduler, capacity(1_000)).await?;

    add_action(&scheduler, 1, 2_000).await?;
    assert_eq!(
        started(&mut rx).len(),
        1,
        "the report is ignored: 2 MB fits the registered 3 MB"
    );

    add_action(&scheduler, 2, 2_000).await?;
    assert_eq!(started(&mut rx).len(), 0, "1 MB is left");
    pass_after(&scheduler, MAX_WAIT_S * 10).await?;
    assert_eq!(
        started(&mut rx).len(),
        0,
        "without the Memory-Admission nothing starts at a bound"
    );
    assert_eq!(scheduler.next_wake_for_test(), None);
    Ok(())
}

/// What the worker has left for new actions under `memory_kb`.
async fn left_kb(scheduler: &SimpleScheduler) -> u64 {
    let workers = scheduler.worker_snapshot().await;
    workers[0].available_platform_properties["memory_kb"]
        .parse()
        .expect("memory_kb is a number")
}

async fn complete(scheduler: &SimpleScheduler, operation_id: &str) -> Result<(), Error> {
    scheduler
        .update_action(
            &worker_id(),
            &OperationId::from(operation_id),
            UpdateOperationType::UpdateWithActionStage(ActionStage::Completed(
                ActionResult::default(),
            )),
        )
        .await?;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// A report that lowers the capacity below what the running actions
/// reserve leaves no room, not a wrapped count; when an action then ends,
/// what is given back is clamped the same way, so the worker never shows
/// more room than its capacity less what still runs, nor more than it
/// registered with.
#[nativelink_test]
async fn a_restore_after_a_lowering_report_gives_back_no_more_than_the_capacity()
-> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, 10_000).await?;
    report(&scheduler, capacity(5_000)).await?;
    add_action(&scheduler, 1, 2_000).await?;
    let first = started(&mut rx);
    assert_eq!(first.len(), 1);
    assert_eq!(left_kb(&scheduler).await, 3_000);

    // The capacity falls below the 2 MB the running action reserves.
    report(&scheduler, capacity(1_000)).await?;
    assert_eq!(left_kb(&scheduler).await, 0, "no room, not a wrapped count");

    // The action ends: the room is the capacity, not the capacity plus
    // the whole reservation given back on top of the clamp.
    complete(&scheduler, &first[0]).await?;
    assert_eq!(left_kb(&scheduler).await, 1_000);

    // Unreadable memory goes back to the registered capacity, and no more.
    report(&scheduler, ReportedMemory::Unreadable).await?;
    assert_eq!(left_kb(&scheduler).await, 10_000);
    Ok(())
}

/// Adds an action that carries no `memory_kb` at all.
async fn add_action_without_reservation(
    scheduler: &SimpleScheduler,
    digest_byte: u8,
    kind: ActionKind,
) -> Result<(), Error> {
    let mut action_info = make_base_action_info(
        UNIX_EPOCH + MockClock::time(),
        DigestInfo::new([digest_byte; 32], 512),
    );
    Arc::make_mut(&mut action_info).action_kind = kind;
    assert!(!action_info.platform_properties.contains_key("memory_kb"));
    scheduler
        .add_action(OperationId::default(), action_info)
        .await?;
    tokio::task::yield_now().await;
    Ok(())
}

#[nativelink_test]
async fn a_missing_reservation_uses_the_command_kind() -> Result<(), Error> {
    for (kind, expected_kb) in [
        (ActionKind::RustCompile, 926_545_u64),
        (ActionKind::Link, 749_362),
        (ActionKind::Test, 580_392),
        (ActionKind::Other, 146_768),
        (ActionKind::Unclassified, 926_545),
    ] {
        let (scheduler, _settings) = admission_on().await?;
        let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
        report(&scheduler, capacity(expected_kb + 1_000)).await?;
        add_action_without_reservation(&scheduler, 1, kind).await?;
        let Some(update_for_worker::Update::StartAction(start)) = rx.try_recv().unwrap().update
        else {
            panic!("expected the first {kind:?} action to fit");
        };
        let platform = start.platform.unwrap();
        assert_eq!(platform.properties.len(), 1);
        assert_eq!(platform.properties[0].name, "memory_kb");
        assert_eq!(platform.properties[0].value, expected_kb.to_string());
        assert_eq!(left_kb(&scheduler).await, 1_000);
        add_action_without_reservation(&scheduler, 2, kind).await?;
        assert!(started(&mut rx).is_empty());
    }
    Ok(())
}

#[nativelink_test]
async fn reservations_prefer_action_then_target_then_program_then_kind() -> Result<(), Error> {
    let table = r#"
[reservations_by_program_kb]
"quint-check.nu" = 4500000
"third.nu" = 4200000
"rustc_action.py" = 1200000
"#;
    // Migrate each #71 row to both kinds that previously consulted it.
    let compile_and_link = format!(
        r#"{table}
[reservations_by_target_kb]
RustCompile."pkg:bin" = 7500000
Link."pkg:bin" = 7500000
"#
    );
    let both = format!(
        r#"{compile_and_link}
Test."pkg:bin" = 3100000
Other."pkg:bin"."quint-check.nu" = 5100000
Other."pkg:bin"."other.nu" = 2500000
"#
    );
    let empty = format!("{table}\n[reservations_by_target_kb]");
    let miss = both.replace("pkg:bin", "pkg:other");
    for (interpreter, script, settings, explicit, expected) in [
        (
            "ld.lld",
            "input.o",
            compile_and_link.as_str(),
            None,
            7_500_000,
        ),
        (
            "python3",
            "tools/rustc_action.py",
            compile_and_link.as_str(),
            None,
            7_500_000,
        ),
        (
            "python3",
            "tools/libtest_process_runner_main.py",
            compile_and_link.as_str(),
            None,
            580_392,
        ),
        (
            "nu",
            "tools/quint-check.nu",
            compile_and_link.as_str(),
            None,
            4_500_000,
        ),
        ("ld.lld", "input.o", both.as_str(), None, 7_500_000),
        (
            "python3",
            "tools/libtest_process_runner_main.py",
            both.as_str(),
            None,
            3_100_000,
        ),
        ("nu", "tools/quint-check.nu", both.as_str(), None, 5_100_000),
        ("nu", "tools/other.nu", both.as_str(), None, 2_500_000),
        ("nu", "tools/unknown.nu", both.as_str(), None, 146_768),
        ("nu", "tools/third.nu", both.as_str(), None, 4_200_000),
        ("nu", "tools/quint-check.nu", miss.as_str(), None, 4_500_000),
        (
            "nu",
            "tools/quint-check.nu",
            empty.as_str(),
            None,
            4_500_000,
        ),
        (
            "python3",
            "tools/libtest_process_runner_main.py",
            miss.as_str(),
            None,
            580_392,
        ),
        ("nu", "tools/other.nu", empty.as_str(), None, 146_768),
        (
            "python3",
            "tools/rustc_action.py",
            both.as_str(),
            None,
            7_500_000,
        ),
        (
            "python3",
            "tools/rustc_action.py",
            both.as_str(),
            Some(8000),
            8000,
        ),
        (
            "python3",
            "tools/rustc_action.py",
            "[reservations_by_target_kb]\nRustCompile.\"pkg:other\" = 9000",
            None,
            926_545,
        ),
        ("nu", "tools/quint-check.nu", table, None, 4_500_000),
        ("nu", "tools/other.nu", table, None, 146_768),
        ("nu", "tools/quint-check.nu", table, Some(8000), 8000),
        ("nu", "tools/quint-check.nu", "", None, 146_768),
        (
            "nu",
            "tools/quint-check.nu",
            "[reservations_by_program_kb]",
            None,
            146_768,
        ),
        ("python3", "tools/rustc_action.py", table, None, 1_200_000),
        ("python3", "tools/rustc_action.py", "", None, 926_545),
    ] {
        let (scheduler, _settings) = admission_with_tables(settings).await?;
        let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
        let arguments = [
            format!("/bin/{interpreter}"),
            script.to_owned(),
            "buck-out/whole-build/art/root/pkg/__bin__/out".into(),
        ];
        let identity = classify(&arguments).unwrap();
        assert_eq!(
            identity.target.as_ref().map(|key| key.0.as_ref()),
            Some("pkg:bin")
        );
        let mut action = make_base_action_info(
            UNIX_EPOCH + MockClock::time(),
            DigestInfo::new([1; 32], 512),
        );
        let info = Arc::make_mut(&mut action);
        info.action_kind = identity.kind;
        info.program = Some(ProgramName(identity.program.into()));
        info.target = identity.target;
        if let Some(kb) = explicit {
            info.platform_properties
                .insert("memory_kb".into(), kb.to_string());
        }
        scheduler.add_action(OperationId::default(), action).await?;
        tokio::task::yield_now().await;
        assert_eq!(started(&mut rx).len(), 1);
        assert_eq!(
            left_kb(&scheduler).await,
            REGISTERED_KB - expected,
            "{script}"
        );
    }
    Ok(())
}

#[nativelink_test]
async fn a_test_waiting_for_its_target_reservation_allows_equal_priority_backfill()
-> Result<(), Error> {
    let (scheduler, _settings) =
        admission_with_tables("[reservations_by_target_kb]\nTest.\"pkg:heavy\" = 2000000").await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000_000)).await?;

    // Both tests would fit individually at the kind default.
    let mut heavy = make_base_action_info(
        UNIX_EPOCH + MockClock::time(),
        DigestInfo::new([1; 32], 512),
    );
    let info = Arc::make_mut(&mut heavy);
    info.action_kind = ActionKind::Test;
    info.target = Some(TargetKey("pkg:heavy".into()));
    let head = scheduler.add_action(OperationId::default(), heavy).await?;
    pass_after(&scheduler, 1).await?;
    assert!(started(&mut rx).is_empty());
    add_action_without_reservation(&scheduler, 2, ActionKind::Test).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(head.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(left_kb(&scheduler).await, 1_000_000 - 580_392);
    Ok(())
}

#[nativelink_test]
async fn explicit_reservation_wins_over_the_kind() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, 3_000).await?;
    add_action(&scheduler, 1, 2_000).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(left_kb(&scheduler).await, 1_000);
    Ok(())
}

#[nativelink_test]
async fn off_preserves_the_empty_platform_even_for_a_compile() -> Result<(), Error> {
    let off = make_scheduler(&spec(None));
    let (mut rx, _) = add_worker(&off, 3_000).await?;
    add_action_without_reservation(&off, 3, ActionKind::RustCompile).await?;
    let Some(update_for_worker::Update::StartAction(start)) = rx.try_recv().unwrap().update else {
        panic!("expected a start without a reservation");
    };
    assert!(start.platform.unwrap().properties.is_empty());
    assert_eq!(left_kb(&off).await, 3_000);
    Ok(())
}

/// The wake rule: a rise of at least the threshold, or a rise that reaches
/// the oldest waiter's reservation from below it; never a fall.
#[test]
fn the_wake_rule() {
    let step = MEMORY_ADMISSION_WAKE_RISE_KB;
    assert!(!wakes_matcher(10, 10, None));
    assert!(!wakes_matcher(10 * step, step, Some(5 * step)), "a fall");
    assert!(!wakes_matcher(0, step - 1, None), "a small rise");
    assert!(wakes_matcher(0, step, None), "a rise of the threshold");
    assert!(
        wakes_matcher(5 * step - 1, 5 * step, Some(5 * step)),
        "a small rise that reaches the oldest waiter's reservation"
    );
    assert!(
        !wakes_matcher(5 * step, 5 * step + 1, Some(5 * step)),
        "already at it before the rise"
    );
    assert!(
        !wakes_matcher(step, step + 1, Some(5 * step)),
        "a small rise still short of it"
    );
}

/// A small rise in a report that reaches no waiting action's turn does not
/// run a pass; one that reaches the oldest waiter's reservation does, and
/// starts it.
#[nativelink_test]
async fn a_small_rise_wakes_the_matcher_only_for_the_oldest_waiter() -> Result<(), Error> {
    const HEAD_KB: u64 = 1_000_000;
    const SMALL_KB: u64 = 150_000;
    // Both rises below are under the threshold.
    assert!(100_000 < MEMORY_ADMISSION_WAKE_RISE_KB);
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    add_action(&scheduler, 1, HEAD_KB).await?;
    MockClock::advance(Duration::from_secs(1));
    add_action(&scheduler, 2, SMALL_KB).await?;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(started(&mut rx).len(), 0);

    // 100,000 then 200,000 KiB: the small action fits the second, but
    // neither rise is the threshold nor reaches the head's 1,000,000.
    report(&scheduler, capacity(100_000)).await?;
    report(&scheduler, capacity(200_000)).await?;
    assert_eq!(started(&mut rx).len(), 0, "no pass for a small rise");
    // The next pass, whatever starts it, places it.
    scheduler.do_try_match_for_test().await?;
    assert_eq!(started(&mut rx).len(), 1);

    // 150,000 runs. A capacity of 1,100,000 leaves 950,000: a large rise
    // wakes a pass, but the head does not fit yet.
    report(&scheduler, capacity(1_100_000)).await?;
    assert_eq!(started(&mut rx).len(), 0);
    // 1,150,000 leaves exactly the head's 1,000,000: a rise of 50,000 that
    // reaches it wakes the matcher on its own.
    report(&scheduler, capacity(1_150_000)).await?;
    assert_eq!(
        started(&mut rx).len(),
        1,
        "the head starts without another event"
    );
    Ok(())
}

#[nativelink_test]
async fn missing_unreadable_disabled_and_invalid_settings_leave_admission_off() -> Result<(), Error>
{
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("settings.toml");
    for contents in [
        None,
        Some(ENABLED.replace("true", "false")),
        Some("unknown".into()),
        Some(ENABLED.replace("link = 749362", "")),
        Some(ENABLED.replace("floor_kb = 0", "")),
        Some(format!(
            "{ENABLED}[reservations_by_target_kb]\nTest.\"pkg:bin\" = -1"
        )),
        Some(format!(
            "{ENABLED}[reservations_by_target_kb]\nOther.\"pkg:bin\".\"test.nu\" = -1"
        )),
        Some(format!(
            "{ENABLED}[reservations_by_target_kb]\n\"pkg:bin\" = 9000"
        )),
    ] {
        if let Some(contents) = contents {
            tokio::fs::write(&path, contents).await.unwrap();
        }
        let scheduler = make_scheduler(&configured(&path));
        pass_after(&scheduler, 0).await?;
        assert_eq!(scheduler.memory_reservation_property(), None);
        let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
        report(&scheduler, capacity(0)).await?;
        add_action_without_reservation(&scheduler, 1, ActionKind::RustCompile).await?;
        let Some(update_for_worker::Update::StartAction(start)) = rx.try_recv().unwrap().update
        else {
            panic!("expected a start with admission off");
        };
        assert!(start.platform.unwrap().properties.is_empty());
    }
    // Opening a directory as a settings file fails even for a privileged test runner.
    let scheduler = make_scheduler(&configured(dir.path()));
    pass_after(&scheduler, 0).await?;
    assert_eq!(scheduler.memory_reservation_property(), None);
    assert!(logs_contain("could not read settings"));
    assert!(logs_contain("invalid settings"));
    Ok(())
}

async fn replace_settings(path: &std::path::Path, contents: &str) {
    let pending = path.with_extension("pending");
    tokio::fs::write(&pending, contents).await.unwrap();
    tokio::fs::rename(pending, path).await.unwrap();
}

#[nativelink_test(start_paused = true)]
async fn switching_off_wakes_the_queue_and_keeps_running_charges() -> Result<(), Error> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    replace_settings(&path, ENABLED).await;
    let matched = Arc::new(Notify::new());
    let scheduler = make_scheduler_with_notice(&configured(&path), matched.clone());
    pass_after(&scheduler, 0).await?;
    assert_eq!(scheduler.memory_reservation_property(), Some("memory_kb"));
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(3_000)).await?;
    add_action(&scheduler, 1, 2_000).await?;
    assert_eq!(started(&mut rx).len(), 1);
    add_action(&scheduler, 2, 2_000).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(
        scheduler.next_wake_for_test(),
        Some(Duration::from_secs(MAX_WAIT_S))
    );

    // No fallback pass, client submission or worker report wakes the matcher.
    replace_settings(&path, &ENABLED.replace("true", "false")).await;
    let message = tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("the settings change must wake the matcher")
        .unwrap();
    let Some(update_for_worker::Update::StartAction(start)) = message.update else {
        panic!("expected the held action to start");
    };
    assert!(start.platform.unwrap().properties.is_empty());
    assert_eq!(scheduler.memory_reservation_property(), None);
    assert_eq!(left_kb(&scheduler).await, 1_000);
    assert_eq!(scheduler.next_wake_for_test(), None);

    // The worker continues to report while admission is off.
    report(&scheduler, capacity(4_000)).await?;
    replace_settings(&path, ENABLED).await;
    tokio::time::timeout(Duration::from_secs(60), async {
        while scheduler.memory_reservation_property().is_none() {
            matched.notified().await;
        }
    })
    .await
    .expect("the settings change must re-enable classification");
    assert_eq!(left_kb(&scheduler).await, 2_000);
    add_action_without_reservation(&scheduler, 3, ActionKind::RustCompile).await?;
    pass_after(&scheduler, 0).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(
        scheduler.next_wake_for_test(),
        Some(Duration::from_secs(MAX_WAIT_S))
    );
    report(&scheduler, capacity(REGISTERED_KB)).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(left_kb(&scheduler).await, REGISTERED_KB - 2_000 - 926_545);
    tokio::fs::remove_file(path).await.unwrap();
    Ok(())
}

#[nativelink_test(start_paused = true)]
async fn a_new_floor_and_prices_wake_waiters_without_repricing_running_actions() -> Result<(), Error>
{
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    let initial = ENABLED.replace("floor_kb = 0", "floor_kb = 2000000");
    tokio::fs::write(&path, initial).await.unwrap();
    let scheduler = make_scheduler(&configured(&path));
    pass_after(&scheduler, 0).await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_100_000)).await?;
    assert_eq!(left_kb(&scheduler).await, 0);
    add_action_without_reservation(&scheduler, 1, ActionKind::Unclassified).await?;
    assert!(started(&mut rx).is_empty());

    // Neither change gets a fresh worker report or a new submission to wake it.
    let lower = ENABLED.replace("floor_kb = 0", "floor_kb = 100000");
    replace_settings(&path, &lower).await;
    let first = rx.recv().await.unwrap();
    assert!(matches!(
        first.update,
        Some(update_for_worker::Update::StartAction(_))
    ));
    assert_eq!(left_kb(&scheduler).await, 1_000_000 - 926_545);
    add_action_without_reservation(&scheduler, 2, ActionKind::RustCompile).await?;
    assert!(started(&mut rx).is_empty());

    replace_settings(&path, &lower.replace("926545", "70000")).await;
    let second = rx.recv().await.unwrap();
    assert!(matches!(
        second.update,
        Some(update_for_worker::Update::StartAction(_))
    ));
    assert_eq!(left_kb(&scheduler).await, 1_000_000 - 926_545 - 70_000);
    Ok(())
}

#[nativelink_test]
async fn high_priority_alone_keeps_fifo_order() -> Result<(), Error> {
    let scheduler = make_scheduler(&spec(None));
    let first = add_at_priority(&scheduler, 1, 1_000, 100).await?;
    MockClock::advance(Duration::from_millis(1));
    let second = add_at_priority(&scheduler, 2, 1_000, 100).await?;
    let (mut rx, _) = add_worker(&scheduler, 1_000).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(first.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(second.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

/// Each permit admits one listing or one row of that listing.
async fn gated_admission() -> (
    Arc<SimpleScheduler>,
    tempfile::TempPath,
    Arc<tokio::sync::Semaphore>,
    Arc<tokio::sync::Semaphore>,
    Arc<Notify>,
) {
    MockClock::set_time(
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap(),
    );
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let notify = Arc::new(Notify::new());
    let listing = Arc::new(tokio::sync::Semaphore::new(0));
    let rows = Arc::new(tokio::sync::Semaphore::new(0));
    let done = Arc::new(Notify::new());
    let matched = done.clone();
    let (scheduler, _) = SimpleScheduler::new_with_callback(
        &configured(&path),
        GatedQueueDb {
            inner: memory_awaited_action_db_factory(0, &notify, std::time::SystemTime::now),
            gate: rows.clone(),
            listing_gate: Some(listing.clone()),
        },
        move || {
            matched.notify_one();
            async {}
        },
        notify,
        std::time::SystemTime::now,
        None,
    );
    (scheduler, path, listing, rows, done)
}

#[nativelink_test]
async fn admission_dispatches_before_reading_a_fresh_tail() -> Result<(), Error> {
    let (scheduler, _path, listing, rows, done) = gated_admission().await;
    let (mut rx, _) = add_worker_with_slots(&scheduler, REGISTERED_KB, 1).await?;
    let head = add_at_priority(&scheduler, 1, 1_000, 100).await?;
    let _tail = add_at_priority(&scheduler, 2, 1_000, 0).await?;
    listing.add_permits(1);
    rows.add_permits(1);
    tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("head dispatch waited for the gated tail")
        .expect("worker disconnected");
    assert_eq!(head.as_state().await?.0.stage, ActionStage::Executing);
    rows.add_permits(1);
    done.notified().await;
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_allows_lower_priority_when_nothing_waits() -> Result<(), Error> {
    let (scheduler, _path, listing, rows, done) = gated_admission().await;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(3_000)).await?;
    let landing = add_at_priority(&scheduler, 1, 2_000, 100).await?;
    let ordinary = add_at_priority(&scheduler, 2, 1_000, 0).await?;

    listing.add_permits(1);
    rows.add_permits(2);
    done.notified().await;
    assert_eq!(started(&mut rx).len(), 2);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_blocks_lower_priority_when_room_reopens() -> Result<(), Error> {
    let (scheduler, _path, listing, rows, done) = gated_admission().await;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(1_000)).await?;
    let _busy = add_at_priority(&scheduler, 1, 1_000, 200).await?;
    let landing = add_at_priority(&scheduler, 2, 2_000, 100).await?;
    MockClock::advance(Duration::from_secs(1));
    let peer = add_at_priority(&scheduler, 3, 500, 100).await?;
    let ordinary = add_at_priority(&scheduler, 4, 500, 0).await?;
    let _tail = add_at_priority(&scheduler, 5, 2_000, -1).await?;

    // Read through the ordinary action with all memory reserved.
    listing.add_permits(1);
    rows.add_permits(4);
    let Some(update_for_worker::Update::StartAction(start)) = rx.recv().await.unwrap().update
    else {
        panic!("expected the busy action");
    };
    while rows.available_permits() != 0 {
        tokio::task::yield_now().await;
    }
    complete(&scheduler, &start.operation_id).await?;
    // The tail triggers replay. Both smaller actions fit, but only the
    // landing action's equal-priority peer may take the reopened room.
    rows.add_permits(1);
    done.notified().await;
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(peer.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(left_kb(&scheduler).await, 500);
    Ok(())
}

#[nativelink_test]
async fn priority_barrier_blocks_an_older_parked_action_on_replay() -> Result<(), Error> {
    check_reopened_slot(true).await
}

#[nativelink_test]
async fn priority_barrier_blocks_a_newly_listed_overdue_action_on_replay() -> Result<(), Error> {
    check_reopened_slot(false).await
}

// Strict priority puts the landing action first even when the older action is overdue.
async fn check_reopened_slot(previously_listed: bool) -> Result<(), Error> {
    let (scheduler, _path, listing, rows, done) = gated_admission().await;
    let (mut rx, _) = add_worker_with_slots(&scheduler, REGISTERED_KB, 1).await?;
    let _busy = add_at_priority(&scheduler, 1, 1_000, 100).await?;
    let early = if previously_listed {
        Some(add_at_priority(&scheduler, 2, 1_000, 0).await?)
    } else {
        None
    };
    let _tail = add_at_priority(&scheduler, 4, 1_000, -1).await?;
    listing.add_permits(1);
    rows.add_permits(1);
    let Some(update_for_worker::Update::StartAction(start)) = rx.recv().await.unwrap().update
    else {
        panic!("expected the busy action");
    };
    let overdue = match early {
        Some(action) => action,
        None => add_at_priority(&scheduler, 2, 1_000, 0).await?,
    };
    // Advance before the next pass takes its time snapshot.
    MockClock::advance(Duration::from_secs(MAX_WAIT_S));
    rows.add_permits(1 + usize::from(previously_listed));
    done.notified().await;

    let priority = add_at_priority(&scheduler, 3, 1_000, 100).await?;
    let _last = add_at_priority(&scheduler, 5, 1_000, 0).await?;
    // Read the priority action and one lower-priority row while the slot is busy.
    listing.add_permits(1);
    rows.add_permits(2);
    while rows.available_permits() != 0 {
        tokio::task::yield_now().await;
    }
    complete(&scheduler, &start.operation_id).await?;
    // Skipping the next lower-priority row must still replay the parked head
    // immediately, even while the last row is unavailable.
    rows.add_permits(1);
    let message = tokio::time::timeout(Duration::from_secs(60), rx.recv())
        .await
        .expect("replay waited for the last row")
        .expect("worker disconnected");
    assert!(matches!(
        message.update,
        Some(update_for_worker::Update::StartAction(_))
    ));
    rows.add_permits(1);
    done.notified().await;
    // The priority action gets the reopened slot before the overdue action.
    assert_eq!(overdue.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(priority.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn priority_wins_normal_fit_while_a_forced_start_is_outstanding() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    add_action(&scheduler, 1, 2_000).await?;
    pass_after(&scheduler, MAX_WAIT_S).await?;
    assert_eq!(started(&mut rx).len(), 1);

    let blocked = add_at_priority(&scheduler, 2, 2_000, 0).await?;
    MockClock::advance(Duration::from_secs(1));
    let fits = add_at_priority(&scheduler, 3, 1_000, 0).await?;
    MockClock::advance(Duration::from_secs(MAX_WAIT_S));
    let landing = add_at_priority(&scheduler, 4, 1_000, 100).await?;
    report(&scheduler, capacity(3_000)).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(fits.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(blocked.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

/// Give exactly one action room after both requests have accumulated credit.
async fn winner_after(older: i32, newer: i32, age: u64, later_age: u64) -> Result<i32, Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let first = add_at_priority(&scheduler, 1, 1_000, older).await?;
    MockClock::advance(Duration::from_secs(age - later_age));
    let second = add_at_priority(&scheduler, 2, 1_000, newer).await?;
    pass_after(&scheduler, later_age).await?;
    assert!(started(&mut rx).is_empty());
    report(&scheduler, capacity(1_000)).await?;
    pass_after(&scheduler, 0).await?;
    assert_eq!(started(&mut rx).len(), 1);
    let a = first.as_state().await?.0;
    let b = second.as_state().await?.0;
    match (&a.stage, &b.stage) {
        (ActionStage::Executing, ActionStage::Queued) => Ok(older),
        (ActionStage::Queued, ActionStage::Executing) => Ok(newer),
        stages => panic!("expected one running action, got {stages:?}"),
    }
}

#[nativelink_test]
async fn a_waiting_build_can_outscore_a_new_landing() -> Result<(), Error> {
    // At equal linear credit the older action wins on the age term.
    assert_eq!(winner_after(50, 100, 60, 6).await?, 50);
    assert_eq!(winner_after(50, 100, 60, 7).await?, 100);
    assert_eq!(winner_after(50, 90, 60, 7).await?, 90);
    assert_eq!(winner_after(90, 100, 60, 7).await?, 90);
    assert_eq!(winner_after(100, 200, 60, 1).await?, 200);
    Ok(())
}

#[nativelink_test]
async fn the_wait_bound_belongs_only_to_the_credit_head() -> Result<(), Error> {
    let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
    tokio::fs::write(&path, ENABLED).await.unwrap();
    let mut config = configured(&path);
    let bounds = config.memory_admission.as_mut().unwrap();
    // Hold the ordinary head short of its own bound while the landing hits its bound.
    bounds.max_wait_s = 700;
    bounds.landing_head_max_wait_s = Some(60);
    let scheduler = make_scheduler(&config);
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let ordinary = add_at_priority(&scheduler, 1, 1_000, 50).await?;
    MockClock::advance(Duration::from_secs(550));
    let landing = add_at_priority(&scheduler, 2, 1_000, 100).await?;
    pass_after(&scheduler, 60).await?;
    assert!(started(&mut rx).is_empty());
    assert_eq!(ordinary.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Queued);
    // Two seconds later the landing wins credit and can claim its own bound.
    pass_after(&scheduler, 2).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    Ok(())
}

#[nativelink_test]
async fn an_unclassified_priority_keeps_its_place_between_bands() -> Result<(), Error> {
    let (scheduler, _settings) = admission_on().await?;
    let (mut rx, _) = add_worker(&scheduler, REGISTERED_KB).await?;
    report(&scheduler, capacity(0)).await?;
    let older = add_at_priority(&scheduler, 1, 1_000, 50).await?;
    MockClock::advance(Duration::from_secs(60));
    let separator = add_at_priority(&scheduler, 2, 1_000, 75).await?;
    let landing = add_at_priority(&scheduler, 3, 1_000, 100).await?;
    report(&scheduler, capacity(1_000)).await?;
    pass_after(&scheduler, 1).await?;
    assert_eq!(started(&mut rx).len(), 1);
    assert_eq!(landing.as_state().await?.0.stage, ActionStage::Executing);
    assert_eq!(older.as_state().await?.0.stage, ActionStage::Queued);
    assert_eq!(separator.as_state().await?.0.stage, ActionStage::Queued);
    Ok(())
}

#[nativelink_test]
async fn external_two_client_trial() -> Result<(), Error> {
    use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
    use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
    use opentelemetry::{
        baggage::BaggageExt,
        context::{Context, FutureExt as _},
    };
    use std::fs;
    let origin = "1985e4cb-5edb-4f87-ae6c-d279fe959243";
    let attempt = "e4c03a79-4a3f-445e-aa7a-8ac46beabbb1";
    let root = std::path::PathBuf::from(std::env::var_os("TRIAL_ROOT").unwrap());
    assert_eq!(
        Some(root.as_os_str()),
        std::env::var_os("XDG_RUNTIME_DIR").as_deref()
    );
    let data = std::path::PathBuf::from(std::env::var_os("TRIAL_CAPTURE").unwrap());
    let state = root.join("state/landing-queue");
    let runtime = root.join("landing-queue");
    let queue = root.join("state/buck2-funnel");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&runtime).unwrap();
    fs::create_dir(&queue).unwrap();
    let mut leases = Vec::new();
    for (name, file) in [("536248", "A.reg"), ("536250", "B.reg")] {
        let lease = fs::File::create_new(queue.join(format!("{name}.command"))).unwrap();
        lease.try_lock().unwrap();
        leases.push(lease);
        fs::copy(data.join(file), queue.join(format!("{name}.invocation"))).unwrap();
    }
    // The middle command is synthetic, registered at a time between the two real calls.
    let middle = fs::File::create_new(queue.join("536249.command")).unwrap();
    middle.try_lock().unwrap();
    fs::write(queue.join("536249.invocation"),br#"funnel-invocation-v1 ("middle",(ticket:536249,requested:(secs:47550,nanos:0),rate:10000,seconds:33))"#).unwrap();
    let demand = |event: &str| {
        let mut file = tempfile::NamedTempFile::new_in(&queue).unwrap();
        use std::io::Write;
        file.write_all(&fs::read(data.join(event)).unwrap())
            .unwrap();
        file.as_file().try_lock().unwrap();
        file.persist(queue.join(format!("demand-v2.{attempt}.demand")))
            .unwrap()
    };
    let original = demand("notice-1");
    let mut writer = std::process::Command::new(std::env::var_os("TRIAL_PUBLISHER").unwrap())
        .args(["serve", "--config", "/proc/self/fd/0"])
        .env("STATE_DIRECTORY", &state)
        .env("RUNTIME_DIRECTORY", &runtime)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut states = Vec::new();
    for i in 0..2 {
        let (scheduler, settings) = admission_on().await?;
        let (rx, _) = add_worker_with_slots(&scheduler, REGISTERED_KB, 1).await?;
        report(&scheduler, capacity(0)).await?;
        let mut actions = vec![];
        for (byte, source, action) in [(1, origin, attempt), (2, "middle", "other")] {
            let request = RequestMetadata {
                tool_invocation_id: source.into(),
                action_id: action.into(),
                ..Default::default()
            };
            let context = Context::new().with_baggage([opentelemetry::KeyValue::new(
                BAZEL_METADATA_KEY,
                request_metadata_to_baggage(&request),
            )]);
            actions.push(
                add_at_priority(&scheduler, byte, 1000, 200)
                    .with_context(context)
                    .await?,
            );
        }
        let version = scheduler.trial_rank(origin, attempt, 0).await;
        eprintln!("scheduler {i} two-client version {version}");
        states.push((scheduler, settings, rx, actions));
    }
    fs::copy(runtime.join("dispatch-v1"), root.join("before")).unwrap();
    let mut next = None;
    for (i, (scheduler, _settings, mut rx, actions)) in states.into_iter().enumerate() {
        if i == 1 {
            next = Some(demand("notice-2"));
            let version = scheduler.trial_rank(origin, attempt, 2).await;
            fs::copy(runtime.join("dispatch-v1"), root.join("after")).unwrap();
            eprintln!("scheduler {i} survivor version {version}");
        }
        report(&scheduler, capacity(1000)).await?;
        pass_after(&scheduler, 1).await?;
        let starts = started(&mut rx);
        assert_eq!(starts.len(), 1);
        let shared = actions[0].as_state().await?.0.stage.clone();
        let synthetic = actions[1].as_state().await?.0.stage.clone();
        eprintln!("worker {i}: {starts:?}, shared={shared:?}, middle={synthetic:?}");
        assert_eq!(actions[i].as_state().await?.0.stage, ActionStage::Executing);
        assert_eq!(
            actions[1 - i].as_state().await?.0.stage,
            ActionStage::Queued
        );
    }
    drop((original, next, leases, middle));
    drop(writer.stdin.take());
    assert!(!writer.wait().unwrap().success());
    Ok(())
}
