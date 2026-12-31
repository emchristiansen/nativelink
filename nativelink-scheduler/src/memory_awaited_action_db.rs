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

use core::ops::{Bound, RangeBounds};
use core::time::Duration;
use nativelink_util::operation_state_manager::Invocation;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use async_lock::Mutex;
use futures::{FutureExt, Stream, stream};
use nativelink_config::stores::EvictionPolicy;
use nativelink_error::{Code, Error, ResultExt, error_if, make_err};
use nativelink_metric::MetricsComponent;
use nativelink_util::action_messages::{
    ActionInfo, ActionStage, ActionUniqueKey, ActionUniqueQualifier, OperationId,
};
use nativelink_util::evicting_map::{EvictingMap, LenEntry, Residence, UnlinkReport};
use nativelink_util::instant_wrapper::InstantWrapper;
use nativelink_util::metrics::{EXECUTION_METRICS, ExecutionStage, make_execution_attributes};
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_from_baggage};
use nativelink_util::spawn;
use nativelink_util::task::JoinHandleDropGuard;
use opentelemetry::{baggage::BaggageExt, context::Context};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{debug, error, warn};

use crate::awaited_action_db::{
    AwaitedAction, AwaitedActionDb, AwaitedActionSubscriber, CLIENT_KEEPALIVE_DURATION,
    SortedAwaitedAction, SortedAwaitedActionState,
};

/// Number of events to process per cycle.
const MAX_ACTION_EVENTS_RX_PER_CYCLE: usize = 1024;

/// One Execute subscription, including retries that reuse the same client id.
/// Its Arc is also the attempt token, so a delayed drop identifies this exact subscription.
#[derive(Debug)]
pub(crate) struct Subscription {
    priority: i32,
    client_id: OperationId,
    invocation: Option<Invocation>,
}

#[derive(Debug, Default)]
struct ConnectedClients(Vec<Arc<Subscription>>);
impl ConnectedClients {
    fn invocations(&self) -> Arc<[Invocation]> {
        self.0.iter().filter_map(|s| s.invocation.clone()).collect()
    }
}

// Publish the same per-operation count as before, without subscriber identities.
impl MetricsComponent for ConnectedClients {
    fn publish(
        &self,
        kind: nativelink_metric::MetricKind,
        field: nativelink_metric::MetricFieldData,
    ) -> Result<nativelink_metric::MetricPublishKnownKindData, nativelink_metric::Error> {
        self.0.len().publish(kind, field)
    }
}

/// Represents a client that is currently listening to an action.
/// When the client is dropped, it will send the `AwaitedAction` to the
/// `event_tx` if there are other cleanups needed.
#[derive(Debug)]
pub(crate) struct ClientAwaitedAction {
    /// The `OperationId` that the client is listening to.
    operation_id: OperationId,

    subscription: Arc<Subscription>,

    /// The sender to notify of this struct being dropped.
    event_tx: mpsc::UnboundedSender<ActionEvent>,

    /// Its cell in the client map.
    /// It holds nothing outside memory, so
    /// dropping it after it is retired is its unlink.
    residence: Residence,
}

impl ClientAwaitedAction {
    fn new(
        operation_id: OperationId,
        client_id: OperationId,
        invocation: Option<Invocation>,
        priority: i32,
        event_tx: mpsc::UnboundedSender<ActionEvent>,
    ) -> Self {
        Self {
            operation_id,
            subscription: Arc::new(Subscription {
                priority,
                client_id,
                invocation,
            }),
            event_tx,
            // Its length is 0: the map bounds it by time only.
            residence: Residence::new(UnlinkReport::AtDrop, 0),
        }
    }

    fn client_id(&self) -> &OperationId {
        &self.subscription.client_id
    }

    pub(crate) const fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }
}

impl Drop for ClientAwaitedAction {
    fn drop(&mut self) {
        // If we failed to send it means noone is listening.
        drop(self.event_tx.send(ActionEvent::ClientDroppedOperation(
            self.operation_id.clone(),
            self.subscription.clone(),
        )));
    }
}

/// Trait to be able to use the `EvictingMap` with `ClientAwaitedAction`.
/// Note: We only use `EvictingMap` for a time based eviction, which is
/// why the implementation has fixed default values in it.
impl LenEntry for ClientAwaitedAction {
    #[inline]
    fn len(&self) -> u64 {
        0
    }

    fn residence(&self) -> &Residence {
        &self.residence
    }

    #[inline]
    fn is_empty(&self) -> bool {
        true
    }
}

/// Actions the `AwaitedActionsDb` needs to process.
#[derive(Debug)]
pub(crate) enum ActionEvent {
    /// A client has sent a keep alive message.
    /// It carries the client's entry,
    /// which the subscriber holds, so an entry the map evicted while its
    /// client was still listening is put back rather than lost.
    ClientKeepAlive(Arc<ClientAwaitedAction>),
    /// The client entry and all listeners have released this attempt.
    ClientDroppedOperation(OperationId, Arc<Subscription>),
}

/// Information required to track an individual client
/// keep alive config and state.
#[derive(Debug)]
struct ClientInfo<I: InstantWrapper, NowFn: Fn() -> I> {
    /// The client's entry in `client_operation_to_awaited_action`. Held
    /// here so the map's time-based eviction cannot drop it, and with it
    /// the operation, while this client is listening.
    client_awaited_action: Arc<ClientAwaitedAction>,
    /// The last time a keep alive was sent.
    last_keep_alive: I,
    /// The function to get the current time.
    now_fn: NowFn,
    /// The sender to notify of this struct had an event.
    event_tx: mpsc::UnboundedSender<ActionEvent>,
}

/// Subscriber that clients can be used to monitor when `AwaitedActions` change.
#[derive(Debug)]
pub struct MemoryAwaitedActionSubscriber<I: InstantWrapper, NowFn: Fn() -> I> {
    /// The receiver to listen for changes.
    awaited_action_rx: watch::Receiver<AwaitedAction>,
    /// If a client id is known this is the info needed to keep the client
    /// action alive.
    client_info: Option<ClientInfo<I, NowFn>>,
}

impl<I: InstantWrapper, NowFn: Fn() -> I> MemoryAwaitedActionSubscriber<I, NowFn> {
    fn new(mut awaited_action_rx: watch::Receiver<AwaitedAction>) -> Self {
        awaited_action_rx.mark_changed();
        Self {
            awaited_action_rx,
            client_info: None,
        }
    }

    fn new_with_client(
        mut awaited_action_rx: watch::Receiver<AwaitedAction>,
        client_awaited_action: Arc<ClientAwaitedAction>,
        event_tx: mpsc::UnboundedSender<ActionEvent>,
        now_fn: NowFn,
    ) -> Self
    where
        NowFn: Fn() -> I,
    {
        awaited_action_rx.mark_changed();
        Self {
            awaited_action_rx,
            client_info: Some(ClientInfo {
                client_awaited_action,
                last_keep_alive: I::from_secs(0),
                now_fn,
                event_tx,
            }),
        }
    }
}

impl<I, NowFn> AwaitedActionSubscriber for MemoryAwaitedActionSubscriber<I, NowFn>
where
    I: InstantWrapper,
    NowFn: Fn() -> I + Send + Sync + 'static,
{
    async fn changed(&mut self) -> Result<AwaitedAction, Error> {
        let client_operation_id = {
            let changed_fut = self.awaited_action_rx.changed().map(|r| {
                r.map_err(|e| {
                    Error::from_std_err(Code::Internal, &e)
                        .append("Failed to wait for awaited action to change")
                })
            });
            let Some(client_info) = self.client_info.as_mut() else {
                changed_fut.await?;
                return Ok(self.awaited_action_rx.borrow().clone());
            };
            tokio::pin!(changed_fut);
            loop {
                if client_info.last_keep_alive.elapsed() > CLIENT_KEEPALIVE_DURATION {
                    client_info.last_keep_alive = (client_info.now_fn)();
                    // Failing to send just means our receiver dropped.
                    drop(client_info.event_tx.send(ActionEvent::ClientKeepAlive(
                        client_info.client_awaited_action.clone(),
                    )));
                }
                let sleep_fut = (client_info.now_fn)().sleep(CLIENT_KEEPALIVE_DURATION);
                tokio::select! {
                    result = &mut changed_fut => {
                        result?;
                        break;
                    }
                    () = sleep_fut => {
                        // If we haven't received any updates for a while, we should
                        // let the database know that we are still listening to prevent
                        // the action from being dropped.
                    }
                }
            }
            client_info.client_awaited_action.client_id().clone()
        };
        // At this stage we know that this event is a client request, so we need
        // to populate the client_operation_id.
        let mut awaited_action = self.awaited_action_rx.borrow().clone();
        awaited_action.set_client_operation_id(client_operation_id);
        Ok(awaited_action)
    }

    fn borrow(&self) -> impl Future<Output = Result<AwaitedAction, Error>> + Send {
        let mut awaited_action = self.awaited_action_rx.borrow().clone();
        if let Some(client_info) = self.client_info.as_ref() {
            awaited_action
                .set_client_operation_id(client_info.client_awaited_action.client_id().clone());
        }
        std::future::ready(Ok(awaited_action))
    }
}

/// A struct that is used to keep the developer from trying to
/// return early from a function.
struct NoEarlyReturn {
    reordered: bool,
}

#[derive(Debug, Default, MetricsComponent)]
struct SortedAwaitedActions {
    #[metric(group = "unknown")]
    unknown: BTreeSet<SortedAwaitedAction>,
    #[metric(group = "cache_check")]
    cache_check: BTreeSet<SortedAwaitedAction>,
    #[metric(group = "queued")]
    queued: BTreeSet<SortedAwaitedAction>,
    #[metric(group = "executing")]
    executing: BTreeSet<SortedAwaitedAction>,
    #[metric(group = "completed")]
    completed: BTreeSet<SortedAwaitedAction>,
}

impl SortedAwaitedActions {
    const fn btree_for_state(&mut self, state: &ActionStage) -> &mut BTreeSet<SortedAwaitedAction> {
        match state {
            ActionStage::Unknown => &mut self.unknown,
            ActionStage::CacheCheck => &mut self.cache_check,
            ActionStage::Queued => &mut self.queued,
            ActionStage::Executing => &mut self.executing,
            ActionStage::Completed(_) | ActionStage::CompletedFromCache(_) => &mut self.completed,
        }
    }

    fn insert_sort_map_for_stage(
        &mut self,
        stage: &ActionStage,
        sorted_awaited_action: &SortedAwaitedAction,
    ) -> Result<(), Error> {
        let newly_inserted = match stage {
            ActionStage::Unknown => self.unknown.insert(sorted_awaited_action.clone()),
            ActionStage::CacheCheck => self.cache_check.insert(sorted_awaited_action.clone()),
            ActionStage::Queued => self.queued.insert(sorted_awaited_action.clone()),
            ActionStage::Executing => self.executing.insert(sorted_awaited_action.clone()),
            ActionStage::Completed(_) => self.completed.insert(sorted_awaited_action.clone()),
            ActionStage::CompletedFromCache(_) => {
                self.completed.insert(sorted_awaited_action.clone())
            }
        };
        if !newly_inserted {
            return Err(make_err!(
                Code::Internal,
                "Tried to insert an action that was already in the sorted map. This should never happen. {:?} - {:?}",
                stage,
                sorted_awaited_action
            ));
        }
        Ok(())
    }

    fn process_state_changes(
        &mut self,
        old_awaited_action: &AwaitedAction,
        new_awaited_action: &AwaitedAction,
    ) -> Result<(), Error> {
        let btree = self.btree_for_state(&old_awaited_action.state().stage);
        let maybe_sorted_awaited_action = btree.take(&SortedAwaitedAction {
            sort_key: old_awaited_action.sort_key(),
            operation_id: new_awaited_action.operation_id().clone(),
        });

        let Some(mut sorted_awaited_action) = maybe_sorted_awaited_action else {
            return Err(make_err!(
                Code::Internal,
                "sorted_action_info_hash_keys and action_info_hash_key_to_awaited_action are out of sync - {} - {:?}",
                new_awaited_action.operation_id(),
                new_awaited_action,
            ));
        };

        sorted_awaited_action.sort_key = new_awaited_action.sort_key();
        self.insert_sort_map_for_stage(&new_awaited_action.state().stage, &sorted_awaited_action)
            .err_tip(|| "In AwaitedActionDb::update_awaited_action")?;
        Ok(())
    }
}

/// The database for storing the state of all actions.
#[derive(Debug, MetricsComponent)]
pub struct AwaitedActionDbImpl<I: InstantWrapper, NowFn: Fn() -> I> {
    /// A lookup table to lookup the state of an action by its client operation id.
    #[metric(group = "client_operation_ids")]
    client_operation_to_awaited_action:
        EvictingMap<OperationId, OperationId, Arc<ClientAwaitedAction>, I>,

    /// A lookup table to lookup the state of an action by its worker operation id.
    #[metric(group = "operation_ids")]
    operation_id_to_awaited_action: BTreeMap<OperationId, watch::Sender<AwaitedAction>>,

    /// A lookup table to lookup the state of an action by its unique qualifier.
    #[metric(group = "action_info_hash_key_to_awaited_action")]
    action_info_hash_key_to_awaited_action: HashMap<ActionUniqueKey, OperationId>,

    /// A sorted set of [`AwaitedAction`]s. A wrapper is used to perform sorting
    /// based on the [`AwaitedActionSortKey`] of the [`AwaitedAction`].
    ///
    /// See [`AwaitedActionSortKey`] for more information on the ordering.
    #[metric(group = "sorted_action_infos")]
    sorted_action_info_hash_keys: SortedAwaitedActions,

    /// Live attempts by operation, separate from the evictable client entries.
    #[metric(group = "connected_clients_for_operation_id")]
    connected_clients_for_operation_id: HashMap<OperationId, ConnectedClients>,

    /// Where to send notifications about important events related to actions.
    action_event_tx: mpsc::UnboundedSender<ActionEvent>,

    /// The function to get the current time.
    now_fn: NowFn,

    /// Mints the id of each new operation.
    operation_id_fn: OperationIdFn,
}

/// Mints operation ids; a random UUID unless a test needs them repeatable.
#[derive(Clone)]
pub struct OperationIdFn(Arc<dyn Fn() -> OperationId + Send + Sync>);

impl OperationIdFn {
    pub fn new(f: impl Fn() -> OperationId + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }
}

impl Default for OperationIdFn {
    fn default() -> Self {
        Self::new(OperationId::default)
    }
}

impl core::fmt::Debug for OperationIdFn {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("OperationIdFn").finish_non_exhaustive()
    }
}

impl<I: InstantWrapper, NowFn: Fn() -> I + Clone + Send + Sync> AwaitedActionDbImpl<I, NowFn> {
    async fn get_awaited_action_by_id(
        &self,
        client_operation_id: &OperationId,
    ) -> Result<Option<MemoryAwaitedActionSubscriber<I, NowFn>>, Error> {
        let maybe_client_awaited_action = self
            .client_operation_to_awaited_action
            .get(client_operation_id)
            .await;
        let Some(client_awaited_action) = maybe_client_awaited_action else {
            return Ok(None);
        };

        self.operation_id_to_awaited_action
            .get(client_awaited_action.operation_id())
            .map(|tx| {
                Some(MemoryAwaitedActionSubscriber::new_with_client(
                    tx.subscribe(),
                    client_awaited_action.clone(),
                    self.action_event_tx.clone(),
                    self.now_fn.clone(),
                ))
            })
            .ok_or_else(|| {
                make_err!(
                    Code::Internal,
                    "Failed to get client operation id {client_operation_id:?}"
                )
            })
    }

    /// Processes action events that need to be handled by the database.
    async fn handle_action_events(
        &mut self,
        action_events: impl IntoIterator<Item = ActionEvent>,
    ) -> NoEarlyReturn {
        let mut reordered = false;
        for action in action_events {
            debug!(?action, "Handling action");
            match action {
                ActionEvent::ClientDroppedOperation(operation_id, subscription) => {
                    let Some(clients) = self
                        .connected_clients_for_operation_id
                        .get_mut(&operation_id)
                    else {
                        continue;
                    };
                    let Some(index) = clients.0.iter().position(|s| Arc::ptr_eq(s, &subscription))
                    else {
                        continue;
                    };
                    clients.0.swap_remove(index);
                    if let Some(priority) = clients.0.iter().map(|s| s.priority).max() {
                        let Some(tx) = self.operation_id_to_awaited_action.get(&operation_id)
                        else {
                            error!(%operation_id,"Missing action for active subscribers");
                            continue;
                        };
                        let mut action = tx.borrow().clone();
                        if action.state().stage == ActionStage::Queued {
                            action.invocations = clients.invocations();
                            action.set_queued_priority(priority);
                            match self.update_awaited_action(action) {
                                Ok(()) => reordered = true,
                                Err(error) => {
                                    error!(%operation_id, %error, "Failed to reindex subscription change")
                                }
                            }
                        }
                        continue;
                    }
                    self.connected_clients_for_operation_id
                        .remove(&operation_id);
                    let Some(tx) = self.operation_id_to_awaited_action.remove(&operation_id) else {
                        error!(%operation_id, "Missing action for last subscriber");
                        continue;
                    };
                    debug!(%operation_id, "Clearing operation from state manager");
                    let awaited_action = tx.borrow().clone();
                    // A removed operation has no later stage transition to
                    // decrement its active count. This also covers clients
                    // that disappear while an action is still executing.
                    let stage_attrs = vec![opentelemetry::KeyValue::new(
                        nativelink_util::metrics::EXECUTION_STAGE,
                        ExecutionStage::from(&awaited_action.state().stage),
                    )];
                    EXECUTION_METRICS
                        .execution_active_count
                        .add(-1, &stage_attrs);
                    // Cleanup action_info_hash_key_to_awaited_action if it was marked cached.
                    match &awaited_action.action_info().unique_qualifier {
                        ActionUniqueQualifier::Cacheable(action_key) => {
                            // Once this operation finished, a newer operation for the
                            // same action key may have claimed the entry; removing it
                            // unconditionally here would orphan that operation's
                            // deduplication entry.
                            let owned_by_this_operation = self
                                .action_info_hash_key_to_awaited_action
                                .get(action_key)
                                .is_some_and(|id| id == &operation_id);
                            if owned_by_this_operation {
                                self.action_info_hash_key_to_awaited_action
                                    .remove(action_key);
                            } else if !awaited_action.state().stage.is_finished() {
                                error!(
                                    %operation_id,
                                    ?awaited_action,
                                    ?action_key,
                                    "action_info_hash_key_to_awaited_action and operation_id_to_awaited_action are out of sync",
                                );
                            }
                        }
                        ActionUniqueQualifier::Uncacheable(_action_key) => {
                            // This Operation should not be in the hash_key map.
                        }
                    }

                    // Cleanup sorted_awaited_action.
                    let sort_key = awaited_action.sort_key();
                    let sort_btree_for_state = self
                        .sorted_action_info_hash_keys
                        .btree_for_state(&awaited_action.state().stage);

                    let maybe_sorted_awaited_action =
                        sort_btree_for_state.take(&SortedAwaitedAction {
                            sort_key,
                            operation_id: operation_id.clone(),
                        });
                    if maybe_sorted_awaited_action.is_none() {
                        error!(
                            %operation_id,
                            ?sort_key,
                            "Expected maybe_sorted_awaited_action to have {sort_key:?}",
                        );
                    }
                }
                ActionEvent::ClientKeepAlive(client_awaited_action) => {
                    let client_id = client_awaited_action.client_id();
                    // The map evicts by age, so an entry can be gone while its
                    // client still listens (after a clock step, or past the
                    // retain window). The subscriber holds the entry, which
                    // kept the operation alive; put it back.
                    if self
                        .client_operation_to_awaited_action
                        .get(client_id)
                        .await
                        .is_none()
                    {
                        warn!(
                            ?client_id,
                            "A listening client's entry had been evicted; restoring it"
                        );
                        self.client_operation_to_awaited_action
                            .insert(client_id.clone(), client_awaited_action.clone())
                            .await;
                    }
                    if let Some(awaited_action_sender) = self
                        .operation_id_to_awaited_action
                        .get(&client_awaited_action.operation_id)
                    {
                        awaited_action_sender.send_if_modified(|awaited_action| {
                            awaited_action.update_client_keep_alive((self.now_fn)().now());
                            false
                        });
                    }
                }
            }
        }
        NoEarlyReturn { reordered }
    }

    fn get_awaited_actions_range(
        &self,
        start: Bound<&OperationId>,
        end: Bound<&OperationId>,
    ) -> impl Iterator<Item = (&'_ OperationId, MemoryAwaitedActionSubscriber<I, NowFn>)>
    + use<'_, I, NowFn> {
        self.operation_id_to_awaited_action
            .range((start, end))
            .map(|(operation_id, tx)| {
                (
                    operation_id,
                    MemoryAwaitedActionSubscriber::<I, NowFn>::new(tx.subscribe()),
                )
            })
    }

    fn get_by_operation_id(
        &self,
        operation_id: &OperationId,
    ) -> Option<MemoryAwaitedActionSubscriber<I, NowFn>> {
        self.operation_id_to_awaited_action
            .get(operation_id)
            .map(|tx| MemoryAwaitedActionSubscriber::<I, NowFn>::new(tx.subscribe()))
    }

    fn get_range_of_actions(
        &self,
        state: SortedAwaitedActionState,
        range: impl RangeBounds<SortedAwaitedAction>,
    ) -> impl DoubleEndedIterator<
        Item = Result<
            (
                &SortedAwaitedAction,
                MemoryAwaitedActionSubscriber<I, NowFn>,
            ),
            Error,
        >,
    > {
        let btree = match state {
            SortedAwaitedActionState::CacheCheck => &self.sorted_action_info_hash_keys.cache_check,
            SortedAwaitedActionState::Queued => &self.sorted_action_info_hash_keys.queued,
            SortedAwaitedActionState::Executing => &self.sorted_action_info_hash_keys.executing,
            SortedAwaitedActionState::Completed => &self.sorted_action_info_hash_keys.completed,
        };
        btree.range(range).map(|sorted_awaited_action| {
            let operation_id = &sorted_awaited_action.operation_id;
            self.get_by_operation_id(operation_id)
                .ok_or_else(|| {
                    make_err!(
                        Code::Internal,
                        "Failed to get operation id {}",
                        operation_id
                    )
                })
                .map(|subscriber| (sorted_awaited_action, subscriber))
        })
    }

    fn process_state_changes_for_hash_key_map(
        action_info_hash_key_to_awaited_action: &mut HashMap<ActionUniqueKey, OperationId>,
        new_awaited_action: &AwaitedAction,
    ) {
        // Only process changes if the stage is not finished.
        if !new_awaited_action.state().stage.is_finished() {
            return;
        }
        match &new_awaited_action.action_info().unique_qualifier {
            ActionUniqueQualifier::Cacheable(action_key) => {
                match action_info_hash_key_to_awaited_action.get(action_key) {
                    Some(owning_operation_id)
                        if owning_operation_id == new_awaited_action.operation_id() => {}
                    Some(owning_operation_id) => {
                        // The entry belongs to a newer operation for the same
                        // action key; leave it in place.
                        error!(
                            ?owning_operation_id,
                            ?new_awaited_action,
                            ?action_key,
                            "action_info_hash_key_to_awaited_action and operation_id_to_awaited_action are out of sync",
                        );
                        return;
                    }
                    None => {
                        error!(
                            ?new_awaited_action,
                            ?action_key,
                            "action_info_hash_key_to_awaited_action out of sync, it should have had the unique_key",
                        );
                        return;
                    }
                }
                action_info_hash_key_to_awaited_action.remove(action_key);
            }
            ActionUniqueQualifier::Uncacheable(_action_key) => {
                // If we are not cacheable, the action should not be in the
                // hash_key map, so we don't need to process anything in
                // action_info_hash_key_to_awaited_action.
            }
        }
    }

    fn update_awaited_action(
        &mut self,
        mut new_awaited_action: AwaitedAction,
    ) -> Result<(), Error> {
        // A client's subscriber hands the action out under that client's
        // operation id (`borrow`, `changed`), so an update built from one
        // carries it. The stored record keeps the operation's own id, as the
        // store-backed database's write does too: matching reads it to
        // assign the operation, and assigning under a client's id finds
        // nothing, so the worker's result is dropped and the action is
        // dispatched again.
        let operation_id = new_awaited_action.operation_id().clone();
        if new_awaited_action.state().client_operation_id != operation_id {
            new_awaited_action.set_client_operation_id(operation_id);
        }
        let tx = self
            .operation_id_to_awaited_action
            .get(new_awaited_action.operation_id())
            .ok_or_else(|| {
                make_err!(
                    Code::Aborted,
                    "OperationId does not exist in map in AwaitedActionDb::update_awaited_action"
                )
            })?;
        {
            // Note: It's important to drop old_awaited_action before we call
            // send_replace or we will have a deadlock.
            let old_awaited_action = tx.borrow();

            // Do not process changes if the action version is not in sync with
            // what the sender based the update on.
            if old_awaited_action.version() != new_awaited_action.version() {
                return Err(make_err!(
                    // From: https://grpc.github.io/grpc/core/md_doc_statuscodes.html
                    // Use ABORTED if the client should retry at a higher level
                    // (e.g., when a client-specified test-and-set fails,
                    // indicating the client should restart a read-modify-write
                    // sequence)
                    Code::Aborted,
                    "{} Expected {} but got {} for operation_id {:?} - {:?}",
                    "Tried to update an awaited action with an incorrect version.",
                    old_awaited_action.version(),
                    new_awaited_action.version(),
                    old_awaited_action,
                    new_awaited_action,
                ));
            }
            new_awaited_action.increment_version();

            error_if!(
                old_awaited_action.action_info().unique_qualifier
                    != new_awaited_action.action_info().unique_qualifier,
                "Unique key changed for operation_id {:?} - {:?} - {:?}",
                new_awaited_action.operation_id(),
                old_awaited_action.action_info(),
                new_awaited_action.action_info(),
            );
            let is_same_stage = old_awaited_action
                .state()
                .stage
                .is_same_stage(&new_awaited_action.state().stage);

            if !is_same_stage || old_awaited_action.sort_key() != new_awaited_action.sort_key() {
                self.sorted_action_info_hash_keys
                    .process_state_changes(&old_awaited_action, &new_awaited_action)?;
            }
            if !is_same_stage {
                // Record metrics for stage transitions
                let metrics = &*EXECUTION_METRICS;
                let old_stage = &old_awaited_action.state().stage;
                let new_stage = &new_awaited_action.state().stage;

                // Track stage transitions
                let base_attrs = make_execution_attributes(
                    "unknown",
                    None,
                    Some(old_awaited_action.action_info().priority),
                );
                metrics.execution_stage_transitions.add(1, &base_attrs);

                // Update active count for old stage
                let old_stage_attrs = vec![opentelemetry::KeyValue::new(
                    nativelink_util::metrics::EXECUTION_STAGE,
                    ExecutionStage::from(old_stage),
                )];
                metrics.execution_active_count.add(-1, &old_stage_attrs);

                // Update active count for new stage
                let new_stage_attrs = vec![opentelemetry::KeyValue::new(
                    nativelink_util::metrics::EXECUTION_STAGE,
                    ExecutionStage::from(new_stage),
                )];
                metrics.execution_active_count.add(1, &new_stage_attrs);

                // Completions are counted once, by the state manager, which
                // stores every completion on either awaited action db and
                // counts it with the worker that ran it.

                Self::process_state_changes_for_hash_key_map(
                    &mut self.action_info_hash_key_to_awaited_action,
                    &new_awaited_action,
                );
            }
        }

        // Notify all listeners of the new state and ignore if no one is listening.
        // Note: Do not use `.send()` as it will not update the state if all listeners
        // are dropped.
        drop(tx.send_replace(new_awaited_action));

        Ok(())
    }

    /// Creates a new [`ClientAwaitedAction`] and a [`watch::Receiver`] to
    /// listen for changes. We don't do this in-line because it is important
    /// to ALWAYS construct a [`ClientAwaitedAction`] before inserting it into
    /// the map. Failing to do so may result in memory leaks. This is because
    /// [`ClientAwaitedAction`] implements a drop function that will trigger
    /// cleanup of the other maps on drop.
    fn make_client_awaited_action(
        &mut self,
        operation_id: &OperationId,
        client_id: OperationId,
        awaited_action: AwaitedAction,
    ) -> (Arc<ClientAwaitedAction>, watch::Receiver<AwaitedAction>) {
        let invocation = awaited_action
            .maybe_origin_metadata()
            .and_then(|origin| origin.bazel_metadata.as_ref())
            .map(|metadata| Invocation {
                source: metadata.tool_invocation_id.clone(),
                attempt: metadata.action_id.clone(),
            });
        let priority = awaited_action.action_info().priority;
        let mut awaited_action = awaited_action;
        awaited_action.invocations = invocation.iter().cloned().collect();
        let (tx, rx) = watch::channel(awaited_action);
        let client_awaited_action = Arc::new(ClientAwaitedAction::new(
            operation_id.clone(),
            client_id,
            invocation,
            priority,
            self.action_event_tx.clone(),
        ));
        self.operation_id_to_awaited_action
            .insert(operation_id.clone(), tx);
        self.connected_clients_for_operation_id.insert(
            operation_id.clone(),
            ConnectedClients(vec![client_awaited_action.subscription.clone()]),
        );
        (client_awaited_action, rx)
    }

    async fn add_action(
        &mut self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Result<MemoryAwaitedActionSubscriber<I, NowFn>, Error> {
        // Check to see if the action is already known and subscribe if it is.
        let subscription_result = self
            .try_subscribe(&client_operation_id, &action_info)
            .await
            .err_tip(|| "In AwaitedActionDb::subscribe_or_add_action");
        match subscription_result {
            Err(err) => return Err(err),
            Ok(Some(subscription)) => return Ok(subscription),
            Ok(None) => { /* Add item to queue. */ }
        }

        let maybe_unique_key = match &action_info.unique_qualifier {
            ActionUniqueQualifier::Cacheable(unique_key) => Some(unique_key.clone()),
            ActionUniqueQualifier::Uncacheable(_unique_key) => None,
        };
        let operation_id = (self.operation_id_fn.0)();
        let awaited_action = AwaitedAction::new(
            operation_id.clone(),
            action_info.clone(),
            (self.now_fn)().now(),
        );
        debug_assert!(
            ActionStage::Queued == awaited_action.state().stage,
            "Expected action to be queued"
        );
        let sort_key = awaited_action.sort_key();

        let (client_awaited_action, rx) = self.make_client_awaited_action(
            &operation_id,
            client_operation_id.clone(),
            awaited_action,
        );

        debug!(
            %client_operation_id,
            %operation_id,
            ?client_awaited_action,
            "Adding action"
        );

        self.client_operation_to_awaited_action
            .insert(client_operation_id.clone(), client_awaited_action.clone())
            .await;

        // Note: We only put items in the map that are cacheable.
        if let Some(unique_key) = maybe_unique_key {
            let old_value = self
                .action_info_hash_key_to_awaited_action
                .insert(unique_key, operation_id.clone());
            if let Some(old_value) = old_value {
                error!(
                    %operation_id,
                    ?old_value,
                    "action_info_hash_key_to_awaited_action already has unique_key"
                );
            }
        }

        // Record metric for new action entering the queue
        let metrics = &*EXECUTION_METRICS;
        let _base_attrs = make_execution_attributes("unknown", None, Some(action_info.priority));
        let queued_attrs = vec![opentelemetry::KeyValue::new(
            nativelink_util::metrics::EXECUTION_STAGE,
            ExecutionStage::Queued,
        )];
        metrics.execution_active_count.add(1, &queued_attrs);

        self.sorted_action_info_hash_keys
            .insert_sort_map_for_stage(
                &ActionStage::Queued,
                &SortedAwaitedAction {
                    sort_key,
                    operation_id,
                },
            )
            .err_tip(|| "In AwaitedActionDb::subscribe_or_add_action")?;

        Ok(MemoryAwaitedActionSubscriber::new_with_client(
            rx,
            client_awaited_action,
            self.action_event_tx.clone(),
            self.now_fn.clone(),
        ))
    }

    async fn try_subscribe(
        &mut self,
        client_operation_id: &OperationId,
        action_info: &ActionInfo,
    ) -> Result<Option<MemoryAwaitedActionSubscriber<I, NowFn>>, Error> {
        let unique_key = match &action_info.unique_qualifier {
            ActionUniqueQualifier::Cacheable(unique_key) => unique_key,
            ActionUniqueQualifier::Uncacheable(_unique_key) => return Ok(None),
        };

        let Some(operation_id) = self
            .action_info_hash_key_to_awaited_action
            .get(unique_key)
            .cloned()
        else {
            return Ok(None); // Not currently running.
        };

        let Some(tx) = self
            .operation_id_to_awaited_action
            .get(&operation_id)
            .cloned()
        else {
            return Err(make_err!(
                Code::Internal,
                "operation_id_to_awaited_action and action_info_hash_key_to_awaited_action are out of sync for {unique_key:?} - {operation_id}"
            ));
        };

        error_if!(
            tx.borrow().state().stage.is_finished(),
            "Tried to subscribe to a completed action but it already finished. This should never happen. {:?}",
            tx.borrow()
        );

        // Drop the watch borrow before the update replaces the value and reindexes it.
        let mut action = tx.borrow().clone();
        if let Some(old_priority) = action.raise_queued_priority(action_info.priority) {
            self.update_awaited_action(action)?;
            tracing::info!(
                %operation_id,
                old_priority,
                new_priority = action_info.priority,
                "Subscriber raised queued action priority"
            );
        }

        let maybe_connected_clients = self
            .connected_clients_for_operation_id
            .get_mut(&operation_id);
        let Some(connected_clients) = maybe_connected_clients else {
            return Err(make_err!(
                Code::Internal,
                "connected_clients_for_operation_id and operation_id_to_awaited_action are out of sync for {unique_key:?} - {operation_id}"
            ));
        };

        // Immediately mark the keep alive, we don't need to wake anyone
        // so we always fake that it was not actually changed.
        // Failing update the client could lead to the client connecting
        // then not updating the keep alive in time, resulting in the
        // operation timing out due to async behavior.
        tx.send_if_modified(|awaited_action| {
            awaited_action.update_client_keep_alive((self.now_fn)().now());
            false
        });
        let subscription = tx.subscribe();
        let invocation = Context::current()
            .baggage()
            .get(BAZEL_METADATA_KEY)
            .and_then(|value| request_metadata_from_baggage(value.as_str()).ok())
            .map(|metadata| Invocation {
                source: metadata.tool_invocation_id,
                attempt: metadata.action_id,
            });
        let client_awaited_action = Arc::new(ClientAwaitedAction::new(
            operation_id,
            client_operation_id.clone(),
            invocation,
            action_info.priority,
            self.action_event_tx.clone(),
        ));
        connected_clients
            .0
            .push(client_awaited_action.subscription.clone());
        tx.send_if_modified(|current| {
            if current.state().stage == ActionStage::Queued {
                current.invocations = connected_clients.invocations();
                current.increment_version();
            }
            false
        });

        self.client_operation_to_awaited_action
            .insert(client_operation_id.clone(), client_awaited_action.clone())
            .await;

        Ok(Some(MemoryAwaitedActionSubscriber::new_with_client(
            subscription,
            client_awaited_action,
            self.action_event_tx.clone(),
            self.now_fn.clone(),
        )))
    }
}

#[derive(Debug, MetricsComponent)]
pub struct MemoryAwaitedActionDb<I: InstantWrapper, NowFn: Fn() -> I> {
    #[metric]
    inner: Arc<Mutex<AwaitedActionDbImpl<I, NowFn>>>,
    tasks_change_notify: Arc<Notify>,
    _handle_awaited_action_events: JoinHandleDropGuard<()>,
}

impl<I: InstantWrapper, NowFn: Fn() -> I + Clone + Send + Sync + 'static>
    MemoryAwaitedActionDb<I, NowFn>
{
    pub fn new(
        eviction_config: &EvictionPolicy,
        tasks_change_notify: Arc<Notify>,
        now_fn: NowFn,
    ) -> Self {
        Self::new_with_operation_id_fn(
            eviction_config,
            tasks_change_notify,
            now_fn,
            OperationIdFn::default(),
        )
    }

    /// Same as `new()`, with the source of new operation ids.
    pub fn new_with_operation_id_fn(
        eviction_config: &EvictionPolicy,
        tasks_change_notify: Arc<Notify>,
        now_fn: NowFn,
        operation_id_fn: OperationIdFn,
    ) -> Self {
        let (action_event_tx, mut action_event_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(Mutex::new(AwaitedActionDbImpl {
            client_operation_to_awaited_action: EvictingMap::new(eviction_config, (now_fn)()),
            operation_id_to_awaited_action: BTreeMap::new(),
            action_info_hash_key_to_awaited_action: HashMap::new(),
            sorted_action_info_hash_keys: SortedAwaitedActions::default(),
            connected_clients_for_operation_id: HashMap::new(),
            action_event_tx,
            now_fn,
            operation_id_fn,
        }));
        let weak_inner = Arc::downgrade(&inner);
        let changed = tasks_change_notify.clone();
        Self {
            inner,
            tasks_change_notify,
            _handle_awaited_action_events: spawn!("handle_awaited_action_events", async move {
                let mut dropped_operation_ids = Vec::with_capacity(MAX_ACTION_EVENTS_RX_PER_CYCLE);
                loop {
                    dropped_operation_ids.clear();
                    action_event_rx
                        .recv_many(&mut dropped_operation_ids, MAX_ACTION_EVENTS_RX_PER_CYCLE)
                        .await;
                    let Some(inner) = weak_inner.upgrade() else {
                        return; // Nothing to cleanup, our struct is dropped.
                    };
                    let mut inner = inner.lock().await;
                    let update = inner
                        .handle_action_events(dropped_operation_ids.drain(..))
                        .await;
                    if update.reordered {
                        changed.notify_one();
                    }
                }
            }),
        }
    }
}

impl<I: InstantWrapper, NowFn: Fn() -> I + Clone + Send + Sync + 'static> AwaitedActionDb
    for MemoryAwaitedActionDb<I, NowFn>
{
    type Subscriber = MemoryAwaitedActionSubscriber<I, NowFn>;

    fn has_local_queue_snapshot(&self) -> bool {
        true
    }

    async fn get_awaited_action_by_id(
        &self,
        client_operation_id: &OperationId,
    ) -> Result<Option<Self::Subscriber>, Error> {
        self.inner
            .lock()
            .await
            .get_awaited_action_by_id(client_operation_id)
            .await
    }

    /// The listing is read whole, under one hold of the lock taken here,
    /// before the stream exists, and the stream then only hands out what
    /// was read. The lock must not be taken inside the stream: a reader
    /// that prefetches rows (the filter pass reads 64 at a time) would be
    /// left with a lock wait parked inside the stream while it hands rows
    /// on, and if the reader then writes, on the same task, it waits for
    /// the same lock; the release goes to the parked wait, which nothing
    /// polls, and the scheduler stops for good.
    async fn get_all_awaited_actions(
        &self,
    ) -> Result<impl Stream<Item = Result<Self::Subscriber, Error>> + Send, Error> {
        let listed: Vec<Result<Self::Subscriber, Error>> = {
            let inner = self.inner.lock().await;
            inner
                .get_awaited_actions_range(Bound::Unbounded, Bound::Unbounded)
                .map(|(_, item)| Ok(item))
                .collect()
        };
        Ok(stream::iter(listed))
    }

    async fn get_by_operation_id(
        &self,
        operation_id: &OperationId,
    ) -> Result<Option<Self::Subscriber>, Error> {
        Ok(self.inner.lock().await.get_by_operation_id(operation_id))
    }

    /// Read whole under one hold of the lock, like `get_all_awaited_actions`,
    /// and for the same reason.
    async fn get_range_of_actions(
        &self,
        state: SortedAwaitedActionState,
        start: Bound<SortedAwaitedAction>,
        end: Bound<SortedAwaitedAction>,
        desc: bool,
    ) -> Result<impl Stream<Item = Result<Self::Subscriber, Error>> + Send, Error> {
        let listed: Vec<Result<Self::Subscriber, Error>> = {
            let inner = self.inner.lock().await;
            let iterator = inner
                .get_range_of_actions(state, (start.as_ref(), end.as_ref()))
                .map(|res| {
                    res.map(|(_, item)| item)
                        .err_tip(|| "In AwaitedActionDb::get_range_of_actions")
                });
            // TODO(palfrey) This should probably use the `.left()/right()` pattern,
            // but that doesn't exist in the std or any libraries we use.
            if desc {
                iterator.rev().collect()
            } else {
                iterator.collect()
            }
        };
        Ok(stream::iter(listed))
    }

    async fn update_awaited_action(
        &self,
        mut new_awaited_action: AwaitedAction,
    ) -> Result<(), Error> {
        let mut inner = self.inner.lock().await;
        // A join or departure during execution takes effect if this action requeues.
        if new_awaited_action.state().stage == ActionStage::Queued
            && let Some(members) = inner
                .connected_clients_for_operation_id
                .get(new_awaited_action.operation_id())
        {
            new_awaited_action.invocations = members.invocations();
            if let Some(priority) = members.0.iter().map(|s| s.priority).max() {
                new_awaited_action.set_queued_priority(priority);
            }
        }
        inner.update_awaited_action(new_awaited_action)?;
        drop(inner);
        self.tasks_change_notify.notify_one();
        Ok(())
    }

    async fn add_action(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
        _no_event_action_timeout: Duration,
    ) -> Result<Self::Subscriber, Error> {
        let subscriber = self
            .inner
            .lock()
            .await
            .add_action(client_operation_id, action_info)
            .await?;
        self.tasks_change_notify.notify_one();
        Ok(subscriber)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
    use nativelink_util::common::DigestInfo;
    use nativelink_util::digest_hasher::DigestHasherFunc;
    use nativelink_util::instant_wrapper::MockInstantWrapped;
    use nativelink_util::origin_event::request_metadata_to_baggage;
    use opentelemetry::context::FutureExt as _;
    use std::time::UNIX_EPOCH;

    fn context(invocation: &str) -> Context {
        let request = RequestMetadata {
            tool_invocation_id: invocation.to_owned(),
            action_id: format!("attempt-{invocation}"),
            ..Default::default()
        };
        Context::new().with_baggage([opentelemetry::KeyValue::new(
            BAZEL_METADATA_KEY,
            request_metadata_to_baggage(&request),
        )])
    }

    #[nativelink_macro::nativelink_test]
    async fn shared_action_releases_only_the_departing_attempt() -> Result<(), Error> {
        let db = MemoryAwaitedActionDb::new(
            &EvictionPolicy::default(),
            Arc::new(Notify::new()),
            MockInstantWrapped::default,
        );
        let mut inner = db.inner.lock().await;
        // Deliver actual drops in a deterministic order under the database lock.
        let (tx, mut drops) = mpsc::unbounded_channel();
        let _original = std::mem::replace(&mut inner.action_event_tx, tx);
        let client = OperationId::default();
        let other = OperationId::default();
        let digest = DigestInfo::new([1; 32], 1);
        let action = Arc::new(ActionInfo {
            action_kind: nativelink_util::action_kind::ActionKind::Other,
            target: None,
            program: None,
            command_digest: digest,
            input_root_digest: digest,
            timeout: Duration::from_mins(1),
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
        });
        let first = inner
            .add_action(client.clone(), action.clone())
            .with_context(context("build"))
            .await?;
        let id = first.borrow().await?.operation_id().clone();
        let mut landing = action.clone();
        Arc::make_mut(&mut landing).priority = 100;
        let joined = inner
            .add_action(other.clone(), landing)
            .with_context(context("test"))
            .await?;
        assert_eq!(joined.borrow().await?.operation_id(), &id);
        assert_eq!(joined.borrow().await?.action_info().priority, 100);
        assert_eq!(
            joined
                .borrow()
                .await?
                .invocations
                .iter()
                .map(|i| i.source.clone())
                .collect::<Vec<_>>(),
            ["build", "test"]
        );
        let members = &inner.connected_clients_for_operation_id[&id].0;
        assert_eq!(members.len(), 2);
        assert_eq!(
            members[0].invocation.as_ref().map(|i| i.source.as_str()),
            Some("build")
        );
        assert_eq!(
            members[1].invocation.as_ref().map(|i| i.source.as_str()),
            Some("test")
        );

        // Eviction cannot end the attempt while a listener still owns it.
        assert!(
            inner
                .client_operation_to_awaited_action
                .remove(&client)
                .await
        );
        assert!(drops.try_recv().is_err());
        let stale_keep_alive = ActionEvent::ClientKeepAlive(
            first
                .client_info
                .as_ref()
                .unwrap()
                .client_awaited_action
                .clone(),
        );
        drop(first);
        let retry = inner
            .add_action(client.clone(), action)
            .with_context(context("build"))
            .await?;
        let retry_token = &retry
            .client_info
            .as_ref()
            .unwrap()
            .client_awaited_action
            .subscription;
        assert_eq!(inner.connected_clients_for_operation_id[&id].0.len(), 3);
        inner.handle_action_events([stale_keep_alive]).await;
        let current = inner
            .client_operation_to_awaited_action
            .get(&client)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&current.subscription, retry_token));
        drop(current);
        // Processing the old keep-alive released its last owner, queuing the old drop.
        inner
            .handle_action_events([drops.try_recv().unwrap()])
            .await;
        let members = &inner.connected_clients_for_operation_id[&id].0;
        assert_eq!(members.len(), 2);
        assert!(members.iter().any(|m| Arc::ptr_eq(m, retry_token)));

        drop(joined);
        assert!(
            inner
                .client_operation_to_awaited_action
                .remove(&other)
                .await
        );
        inner
            .handle_action_events([drops.try_recv().unwrap()])
            .await;
        let members = &inner.connected_clients_for_operation_id[&id].0;
        assert_eq!(members.len(), 1);
        assert!(Arc::ptr_eq(&members[0], retry_token));
        assert_eq!(retry.borrow().await?.operation_id(), &id);
        assert_eq!(retry.borrow().await?.action_info().priority, 50);
        assert_eq!(
            retry
                .borrow()
                .await?
                .invocations
                .iter()
                .map(|i| i.source.clone())
                .collect::<Vec<_>>(),
            ["build"]
        );

        drop(retry);
        assert!(
            inner
                .client_operation_to_awaited_action
                .remove(&client)
                .await
        );
        inner
            .handle_action_events([drops.try_recv().unwrap()])
            .await;
        assert!(!inner.connected_clients_for_operation_id.contains_key(&id));
        assert!(!inner.operation_id_to_awaited_action.contains_key(&id));
        assert!(inner.action_info_hash_key_to_awaited_action.is_empty());
        Ok(())
    }
}
