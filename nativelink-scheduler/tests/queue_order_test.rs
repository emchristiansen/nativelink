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

//! The queue order the matcher sees must be the same on every backend:
//! highest priority first, then oldest insertion, then largest operation ID.
//! The memory backend reverses its `BTreeSet` and Redis sorts the index.
//! Exercise the same scenario on both.

use core::ops::Bound;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use futures::StreamExt;
use nativelink_config::stores::{EvictionPolicy, RedisSpec};
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_redis_tester::FakeRedisBackend;
use nativelink_scheduler::awaited_action_db::{
    AwaitedActionDb, AwaitedActionSubscriber, SortedAwaitedActionState,
};
use nativelink_scheduler::memory_awaited_action_db::MemoryAwaitedActionDb;
use nativelink_scheduler::store_awaited_action_db::StoreAwaitedActionDb;
use nativelink_store::redis_store::{RedisStore, RedisSubscriptionManager};
use nativelink_util::action_messages::{
    ActionInfo, ActionStage, ActionUniqueKey, ActionUniqueQualifier, OperationId, WorkerId,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::store_trait::SchedulerStore;
use pretty_assertions::assert_eq;
use tokio::sync::Notify;

const INSTANCE_NAME: &str = "queue_order_instance";

/// A distinct action (its own digest, so nothing coalesces) with the given
/// priority and insert time in milliseconds.
fn action(seed: u8, priority: i32, insert_ms: u64) -> Arc<ActionInfo> {
    let insert = SystemTime::UNIX_EPOCH + Duration::from_millis(insert_ms);
    Arc::new(ActionInfo {
        action_kind: nativelink_util::action_kind::ActionKind::Other,
        target: None,
        lean_flags: None,
        program: None,
        command_digest: DigestInfo::new([seed; 32], 1),
        input_root_digest: DigestInfo::new([seed; 32], 2),
        timeout: Duration::from_secs(1),
        platform_properties: HashMap::new(),
        priority,
        load_timestamp: insert,
        insert_timestamp: insert,
        unique_qualifier: ActionUniqueQualifier::Cacheable(ActionUniqueKey {
            execution_scope: None,
            instance_name: INSTANCE_NAME.to_string(),
            digest_function: DigestHasherFunc::Sha256,
            digest: DigestInfo::new([seed; 32], 3),
        }),
    })
}

/// Queue actions out of order and read them back the way the matcher
/// does. Returns `(priority, insert_ms)` per action in dispatch order.
async fn queued_order<Db: AwaitedActionDb>(db: &Db) -> Result<Vec<(i32, u64)>, Error> {
    // Straddle the former 300-second crossover and enqueue peers out of order.
    for (seed, priority, ms) in [
        (1, 0, 100_000),
        (2, 100, 400_001),
        (3, 100, 400_000),
        (4, 100, 399_999),
        (5, 5, 115_001),
        (6, 0, 100_500),
        (7, 0, 100_000),
    ] {
        db.add_action(
            OperationId::from(format!("client-{seed}")),
            action(seed, priority, ms),
            Duration::from_mins(1),
        )
        .await?;
    }

    let stream = db
        .get_range_of_actions(
            SortedAwaitedActionState::Queued,
            Bound::Unbounded,
            Bound::Unbounded,
            true,
        )
        .await?;
    let mut stream = core::pin::pin!(stream);
    let mut order = Vec::new();
    let mut tied_ids = Vec::new();
    while let Some(subscriber) = stream.next().await {
        let awaited = subscriber?.borrow().await?;
        let info = awaited.action_info();
        let ms = u64::try_from(
            info.insert_timestamp
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        if (info.priority, ms) == (0, 100_000) {
            tied_ids.push(awaited.operation_id().clone());
        }
        order.push((info.priority, ms));
    }
    assert_eq!(tied_ids.len(), 2);
    assert!(tied_ids[0] > tied_ids[1]);
    Ok(order)
}

/// Even the last priority-100 arrival precedes all three older ordinary actions.
const EXPECTED: [(i32, u64); 7] = [
    (100, 399_999),
    (100, 400_000),
    (100, 400_001),
    (5, 115_001),
    (0, 100_000),
    (0, 100_000),
    (0, 100_500),
];

#[nativelink_test]
async fn memory_backend_serves_strict_priority_order() -> Result<(), Error> {
    let db = MemoryAwaitedActionDb::new(
        &EvictionPolicy::default(),
        Arc::new(Notify::new()),
        MockInstantWrapped::default,
    );
    assert_eq!(queued_order(&db).await?, EXPECTED);
    Ok(())
}

#[nativelink_test]
async fn memory_backend_promotes_only_queued_actions() -> Result<(), Error> {
    let db = MemoryAwaitedActionDb::new(
        &EvictionPolicy::default(),
        Arc::new(Notify::new()),
        MockInstantWrapped::default,
    );
    verify_subscriber_priority(&db).await
}

#[nativelink_test]
async fn redis_backend_promotes_only_queued_actions() -> Result<(), Error> {
    verify_subscriber_priority(&redis_db().await?).await
}

async fn verify_subscriber_priority(db: &impl AwaitedActionDb) -> Result<(), Error> {
    let timeout = Duration::from_mins(1);
    let older_author = db
        .add_action(
            OperationId::from("older-author"),
            action(1, 0, 50_000),
            timeout,
        )
        .await?;
    let shared_author = db
        .add_action(
            OperationId::from("shared-author"),
            action(2, 0, 100_000),
            timeout,
        )
        .await?;
    let original = shared_author.borrow().await?;
    let landing = db
        .add_action(
            OperationId::from("landing"),
            action(2, 100, 150_000),
            timeout,
        )
        .await?;
    let joined = landing.borrow().await?;
    assert_eq!(joined.operation_id(), original.operation_id());
    assert_eq!(joined.action_info().priority, 100);
    assert_eq!(
        joined.action_info().insert_timestamp,
        original.action_info().insert_timestamp
    );
    let later_author = db
        .add_action(
            OperationId::from("later-author"),
            action(2, 0, 200_000),
            timeout,
        )
        .await?;

    assert_eq!(later_author.borrow().await?.action_info().priority, 100);
    assert_eq!(shared_author.borrow().await?.action_info().priority, 100);

    let queued = db
        .get_range_of_actions(
            SortedAwaitedActionState::Queued,
            Bound::Unbounded,
            Bound::Unbounded,
            true,
        )
        .await?;
    let mut queued = core::pin::pin!(queued);
    let first = queued.next().await.unwrap()?.borrow().await?;
    let second = queued.next().await.unwrap()?.borrow().await?;
    assert_eq!(first.operation_id(), joined.operation_id());
    assert_eq!(
        first.action_info().insert_timestamp,
        original.action_info().insert_timestamp
    );
    assert_eq!(
        second.operation_id(),
        older_author.borrow().await?.operation_id()
    );
    assert!(queued.next().await.is_none());

    // Once the older operation is assigned, even a landing client must leave it alone.
    let mut executing = second;
    let worker_id = WorkerId::from(String::from("worker"));
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(51);
    let mut state = executing.state().clone();
    Arc::make_mut(&mut state).stage = ActionStage::Executing;
    executing.set_worker_id(Some(worker_id), now);
    executing.worker_set_state(state, now);
    db.update_awaited_action(executing).await?;

    let landing = db
        .add_action(
            OperationId::from("landing-executing"),
            action(1, 100, 100_000),
            timeout,
        )
        .await?;
    let shared = landing.borrow().await?;
    assert_eq!(
        shared.operation_id(),
        older_author.borrow().await?.operation_id()
    );
    assert_eq!(shared.action_info().priority, 0);
    assert!(matches!(shared.state().stage, ActionStage::Executing));
    Ok(())
}

#[nativelink_test]
async fn redis_backend_serves_strict_priority_order() -> Result<(), Error> {
    assert_eq!(queued_order(&redis_db().await?).await?, EXPECTED);
    Ok(())
}

async fn redis_db() -> Result<impl AwaitedActionDb, Error> {
    let fake_redis_backend: FakeRedisBackend<RedisSubscriptionManager> = FakeRedisBackend::new();
    let fake_redis_port = fake_redis_backend.clone().run().await;
    let spec = RedisSpec {
        addresses: vec![format!("redis://127.0.0.1:{fake_redis_port}")],
        experimental_pub_sub_channel: Some("queue_order_channel".to_string()),
        ..Default::default()
    };
    let store = RedisStore::new_standard(spec).await?;
    fake_redis_backend.set_subscription_manager(store.subscription_manager().await?);

    StoreAwaitedActionDb::new(
        store,
        Arc::new(Notify::new()),
        MockInstantWrapped::default,
        OperationId::default,
        60,
        60,
        false,
    )
    .await
}

#[nativelink_test]
async fn memory_backend_mints_operation_ids_from_the_given_fn() -> Result<(), Error> {
    use core::sync::atomic::{AtomicU64, Ordering};

    use nativelink_scheduler::memory_awaited_action_db::OperationIdFn;

    let next = Arc::new(AtomicU64::new(1));
    let db = MemoryAwaitedActionDb::new_with_operation_id_fn(
        &EvictionPolicy::default(),
        Arc::new(Notify::new()),
        MockInstantWrapped::default,
        OperationIdFn::new(move || {
            OperationId::from(format!("op-{}", next.fetch_add(1, Ordering::AcqRel)))
        }),
    );
    for (seed, expected) in [(1, "op-1"), (2, "op-2")] {
        let subscriber = db
            .add_action(
                OperationId::from(format!("client-{seed}")),
                action(seed, 0, 1_000),
                Duration::from_mins(1),
            )
            .await?;
        assert_eq!(
            subscriber.borrow().await?.operation_id(),
            &OperationId::from(expected)
        );
    }
    Ok(())
}
