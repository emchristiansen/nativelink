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

use core::borrow::Borrow;
use core::cmp::Eq;
use core::fmt::{Debug, Display};
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::ops::RangeBounds;
use core::pin::Pin;
use core::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, OnceLock, Weak};

use lru::LruCache;
use nativelink_config::stores::{EvictionPolicy, FilesystemEvictionPolicy};
use nativelink_metric::MetricsComponent;
use opentelemetry::KeyValue;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::instant_wrapper::InstantWrapper;
use crate::metrics::{
    CacheEviction, CacheEvictionCause, CacheMetricAttrs, record_cache_entries_delta,
    record_cache_evictions, saturating_i64,
};
use crate::metrics_utils::{Counter, CounterWithTime};

/// Why an entry leaves the map.
#[derive(Debug, Clone, Copy)]
enum Removal {
    /// A new value for the same key replaced it.
    Replaced,
    /// A caller removed it with `remove` or `remove_if`.
    Deleted,
    /// The map removed it for space or age, `now_seconds` after its anchor.
    Evicted {
        cause: CacheEvictionCause,
        now_seconds: i32,
    },
}

/// The attributes a map reports its `OpenTelemetry` cache metrics under, set
/// by [`EvictingMap::enable_cache_size_metrics`].
#[derive(Debug)]
struct CacheReportAttrs {
    /// `cache.size` and `cache.entries`.
    size: Vec<KeyValue>,
    /// `cache.operations`, `cache.io` and `cache.evict.age` for evictions.
    operations: CacheMetricAttrs,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct SerializedLRU<K> {
    pub data: Vec<(K, i32)>,
    pub anchor_time: u64,
}

#[derive(Debug)]
struct EvictionItem<T: LenEntry + Debug> {
    seconds_since_anchor: i32,
    data: T,
}

/// Where an entry stands in its map's counts. Written only under the map's
/// lock; read without it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ResidenceState {
    /// Not yet offered to a map, or offered and not yet decided: counted in
    /// none of the map's sums.
    InFlight = 0,
    /// In the map, counted in its resident sum.
    Resident = 1,
    /// Out of the map, or refused entry, and not yet unlinked: counted in the
    /// map's retiring sums.
    Retiring = 2,
    /// Its unlink has been reported: counted nowhere, and never again.
    Unlinked = 3,
}

impl ResidenceState {
    const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::InFlight,
            1 => Self::Resident,
            2 => Self::Retiring,
            _ => Self::Unlinked,
        }
    }
}

/// Who reports that an entry's retiring bytes are gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnlinkReport {
    /// The entry holds a file. Its store reports the file's unlink with
    /// [`Residence::report_unlinked`] where the unlink returns; dropping the
    /// entry reports nothing, since its file may still be on disk.
    ByStore,
    /// The entry holds nothing outside its own memory: the drop of the last
    /// holder of its cell is its unlink, and reports it.
    ///
    /// The report takes the map's lock, which is not reentrant, so the
    /// invariant every map path keeps is: the last copy of an `AtDrop` value
    /// never drops while its map's lock is held. A path that takes such a
    /// value out of the map under the lock hands a copy out of the lock for
    /// its cleanup (see `State::remove`) or lets the value drop after the
    /// lock is released.
    AtDrop,
}

/// The counts an entry's unlink report changes: its map's retiring sums,
/// under the map's lock. Each map hands a weak handle of itself to the cells
/// of the entries it inserts or refuses.
trait RetiringLedger: Send + Sync {
    /// Moves `residence` from retiring to unlinked and lowers the retiring
    /// sums by its stored size, in one step under the map's lock; changes
    /// nothing if `residence` is not retiring.
    fn report_unlinked(&self, residence: &Residence);
}

/// An entry's state and counted size in its map (the design's `Residence`
/// cell, `cas-disk-bound/design.md`, R1 and R3).
///
/// The counted size is stored in the cell when the entry is first counted:
/// at construction, or for a file at its first reading, while it is in
/// flight and no map counts it. From then on the state and the stored size
/// are written only under the map's synchronous lock, by the map: a step that
/// takes an entry out of the map (or refuses it entry) marks it retiring in
/// that same step, every change of the size is a delta applied to the stored
/// size and to its state's sum together ([`EvictingMap::correct_size`]), and
/// a sum is lowered only by the stored size, never by a re-read of `len()`.
/// The retiring sums are lowered only once, in the step from retiring to
/// unlinked. A filesystem entry shares its cell with its path, so the path's
/// `Drop` can tell a retired entry from a resident one without the path's own
/// lock.
pub struct Residence {
    state: AtomicU8,
    /// The size the map counts for the entry: added to its resident sum at
    /// insert (or to its retiring sums at a refusal), moved by every
    /// correction, and what its sums are lowered by when it leaves them.
    stored_size: AtomicU64,
    unlink_report: UnlinkReport,
    /// The map whose counts this cell is in, set when the map first inserts
    /// or refuses the entry. Weak: the map holds its entries, not the other
    /// way round.
    ledger: OnceLock<Weak<dyn RetiringLedger>>,
}

impl Debug for Residence {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Residence")
            .field("state", &self.state())
            .field("stored_size", &self.stored_size())
            .field("unlink_report", &self.unlink_report)
            .finish_non_exhaustive()
    }
}

impl Residence {
    /// A cell in flight, holding `counted_size` as its stored size: counted
    /// nowhere until a map inserts or refuses its entry, which then counts
    /// the stored size as it is at that moment.
    pub const fn new(unlink_report: UnlinkReport, counted_size: u64) -> Self {
        Self {
            state: AtomicU8::new(ResidenceState::InFlight as u8),
            stored_size: AtomicU64::new(counted_size),
            unlink_report,
            ledger: OnceLock::new(),
        }
    }

    /// Stores a file's first reading in a cell still in flight, before its
    /// entry is offered to any map: no map counts it yet, so no sum moves.
    /// Later readings are corrections, applied by the map under its lock
    /// ([`EvictingMap::correct_size`]). A cell no longer in flight is left
    /// unchanged: its size belongs to a map's sums.
    pub fn record_first_reading(&self, counted_size: u64) {
        if self.state() != ResidenceState::InFlight {
            debug_assert!(false, "a first reading must precede the entry's insert");
            return;
        }
        self.stored_size.store(counted_size, Ordering::Release);
    }

    pub fn state(&self) -> ResidenceState {
        ResidenceState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Whether the entry has left its map (or was refused entry) and its
    /// unlink has not been reported.
    pub fn is_retiring(&self) -> bool {
        self.state() == ResidenceState::Retiring
    }

    /// The size the map counted for the entry; 0 while in flight.
    pub fn stored_size(&self) -> u64 {
        self.stored_size.load(Ordering::Acquire)
    }

    /// Reports that the entry's file is gone (unlinked, or found already
    /// gone). Only a retiring cell changes: it becomes unlinked and its map's
    /// retiring sums fall by its stored size. A second report, or a report for
    /// a cell that was never an entry of a map (a temporary file of a failed
    /// publication), changes nothing.
    pub fn report_unlinked(&self) {
        if self.state() != ResidenceState::Retiring {
            return;
        }
        if let Some(ledger) = self.ledger.get().and_then(Weak::upgrade) {
            ledger.report_unlinked(self);
        }
    }

    fn set_state(&self, state: ResidenceState) {
        self.state.store(state as u8, Ordering::Release);
    }

    fn attach(&self, ledger: &Weak<dyn RetiringLedger>) {
        // A cell belongs to one map: the first map to count it keeps it.
        drop(self.ledger.set(ledger.clone()));
    }

    /// Whether a map may make this entry resident. An entry without a file
    /// may come back after it left (the scheduler re-inserts a client entry
    /// on a keep-alive). An entry with a file never does once it is retiring
    /// or unlinked: its file may already be renamed, queued for deletion or
    /// gone, and its unlink report would no longer reach the retiring sums.
    fn may_enter(&self) -> bool {
        match (self.unlink_report, self.state()) {
            (
                UnlinkReport::ByStore,
                ResidenceState::Retiring | ResidenceState::Unlinked,
            ) => false,
            (UnlinkReport::ByStore | UnlinkReport::AtDrop, _) => true,
        }
    }

    /// Under the map's lock: the entry enters the map, counted at its stored
    /// size. Returns the stored size it was retiring at, if it was retiring
    /// (an entry without a file inserted again), for the caller to take out
    /// of the retiring sums. A cell that may not enter ([`Self::may_enter`])
    /// is left unchanged: the map refuses such an entry before inserting it,
    /// so reaching here with one is a defect.
    fn enter(&self, ledger: &Weak<dyn RetiringLedger>) -> Option<u64> {
        if !self.may_enter() {
            debug_assert!(false, "a retired file entry must never become resident again");
            return None;
        }
        self.attach(ledger);
        let was_retiring = (self.state() == ResidenceState::Retiring).then(|| self.stored_size());
        self.set_state(ResidenceState::Resident);
        was_retiring
    }

    /// Under the map's lock: replaces the stored size by `size`, returning
    /// the size it replaces, for the caller to move its state's sum by the
    /// difference in the same step.
    fn replace_stored_size(&self, size: u64) -> u64 {
        self.stored_size.swap(size, Ordering::AcqRel)
    }

    /// Under the map's lock: the entry leaves the map. Returns its stored
    /// size, for the caller to add to the retiring sums, if it was resident.
    fn leave(&self) -> Option<u64> {
        if self.state() != ResidenceState::Resident {
            return None;
        }
        self.set_state(ResidenceState::Retiring);
        Some(self.stored_size())
    }

    /// Under the map's lock: the entry is refused entry, counted at its
    /// stored size. Returns its stored size, for the caller to add to the
    /// retiring sums, if it was in flight.
    fn refuse(&self, ledger: &Weak<dyn RetiringLedger>) -> Option<u64> {
        if self.state() != ResidenceState::InFlight {
            return None;
        }
        self.attach(ledger);
        self.set_state(ResidenceState::Retiring);
        Some(self.stored_size())
    }

    /// Under the map's lock: the entry's unlink is reported. Returns its
    /// stored size, for the caller to take out of the retiring sums, if it was
    /// retiring.
    fn unlink(&self) -> Option<u64> {
        if self.state() != ResidenceState::Retiring {
            return None;
        }
        self.set_state(ResidenceState::Unlinked);
        Some(self.stored_size())
    }
}

impl Drop for Residence {
    fn drop(&mut self) {
        if self.unlink_report == UnlinkReport::AtDrop {
            self.report_unlinked();
        }
    }
}

/// A map's retiring sums: the files out of the map whose unlink has not been
/// reported (entries, or refused entry, and companions of keys not resident), and their sizes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetiringCount {
    pub files: u64,
    pub bytes: u64,
}

pub trait LenEntry: 'static {
    /// Length of referenced data. The map counts the stored size of
    /// [`Self::residence`], which the entry sets to this length when it is
    /// first counted; a file entry returns its stored size here.
    fn len(&self) -> u64;

    /// The entry's cell in its map's counts. It has no default body: every
    /// entry type states its own cell, so that the map's mark reaches the cell
    /// its store reads (with a default, a wrapped entry would show the map a
    /// cell nobody else reads, and a retired entry would look resident).
    fn residence(&self) -> &Residence;

    /// Length of the content a read of the entry returns. This, not `len()`,
    /// is the size `sizes_for_keys` reports, since callers size reads by it.
    #[inline]
    fn content_len(&self) -> u64 {
        self.len()
    }

    /// Returns `true` if `self` has zero length.
    fn is_empty(&self) -> bool;

    /// This will be called when object is removed from map.
    /// Note: There may still be a reference to it held somewhere else, which
    /// is why it can't be mutable. This is a good place to mark the item
    /// to be deleted and then in the Drop call actually do the deleting.
    /// This will ensure nowhere else in the program still holds a reference
    /// to this object.
    /// You should not rely only on the Drop trait. Doing so might result in the
    /// program safely shutting down and calling the Drop method on each object,
    /// which if you are deleting items you may not want to do.
    /// It is undefined behavior to have `unref()` called more than once.
    /// Runs outside the map lock. Another task may insert a replacement for
    /// the same key before this call finishes; cleanup must only affect the
    /// removed entry's resources.
    #[inline]
    fn unref(&self) -> impl Future<Output = ()> + Send {
        core::future::ready(())
    }
}

impl<T: LenEntry + Send + Sync> LenEntry for Arc<T> {
    #[inline]
    fn len(&self) -> u64 {
        T::len(self.as_ref())
    }

    #[inline]
    fn residence(&self) -> &Residence {
        T::residence(self.as_ref())
    }

    #[inline]
    fn content_len(&self) -> u64 {
        T::content_len(self.as_ref())
    }

    #[inline]
    fn is_empty(&self) -> bool {
        T::is_empty(self.as_ref())
    }

    #[inline]
    async fn unref(&self) {
        self.as_ref().unref().await;
    }
}

// Callback to be called when the EvictingMap removes an item
// either via eviction or direct deletion. This will be called with
// whatever key type the EvictingMap uses.
pub trait RemoveItemCallback<Q>: Debug + Send + Sync {
    fn callback(&self, store_key: &Q) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

#[derive(Debug, MetricsComponent)]
struct State<
    K: Ord + Hash + Eq + Clone + Debug + Send + Borrow<Q>,
    Q: Ord + Hash + Eq + Debug,
    T: LenEntry + Debug + Send,
    C: RemoveItemCallback<Q>,
> {
    lru: LruCache<K, EvictionItem<T>>,
    btree: Option<BTreeSet<K>>,
    /// A mirror of `lru` that contains only currently unleased keys.
    /// Keeping this index in LRU order lets eviction visit candidates without
    /// scanning entries that an active operation has pinned.
    evictable_lru: LruCache<K, ()>,
    /// Reference counts for keys that must not be evicted while an active
    /// operation is using them. A key can be leased before it is inserted,
    /// which closes the admission-to-insert race for cache populations.
    leases: HashMap<K, u32>,
    /// On-disk companions can outlive a resident generation until its deferred removal runs.
    /// Every recorded companion is counted in exactly one sum: the resident
    /// sum while its key is resident, the retiring sums (as one file) while
    /// it is not, until its unlink is recorded. So the two sums together
    /// cover every byte the store holds on disk, companions included.
    companion_sizes: HashMap<K, u64>,
    #[metric(help = "Total size of all items in the store")]
    sum_store_size: u64,
    #[metric(help = "Number of items currently leased and not evictable")]
    leased_items: u64,
    #[metric(help = "Number of bytes currently leased and not evictable")]
    leased_bytes: u64,

    #[metric(help = "Number of bytes evicted from the store")]
    evicted_bytes: Counter,
    #[metric(help = "Number of items evicted from the store")]
    evicted_items: CounterWithTime,
    #[metric(help = "Number of bytes replaced in the store")]
    replaced_bytes: Counter,
    #[metric(help = "Number of items replaced in the store")]
    replaced_items: CounterWithTime,
    #[metric(help = "Number of bytes inserted into the store since it was created")]
    lifetime_inserted_bytes: Counter,
    #[metric(
        help = "Number of files out of the store (entries, or refused entry, and the companions of keys not resident) whose unlink has not been reported"
    )]
    retiring_files: u64,
    #[metric(
        help = "Bytes of the files out of the store (entries, or refused entry, and the companions of keys not resident) whose unlink has not been reported, as the store counted them"
    )]
    retiring_bytes: u64,
    /// This state's own lock, handed to the cells of the entries it counts so
    /// that their unlink reports reach these sums (see [`Residence`]).
    ledger: Weak<dyn RetiringLedger>,

    _key_type: PhantomData<Q>,
    remove_callbacks: Vec<C>,
    /// Size and entry-count changes waiting to be reported as `cache.size` and
    /// `cache.entries`. Recording to `OpenTelemetry` costs far more than the
    /// plain atomic counters beside it, so the mutation paths only do integer
    /// arithmetic here and the totals are flushed once the lock is released.
    /// A flush that is missed only delays the next update, it never loses a
    /// change.
    pending_size_delta: i64,
    pending_entries_delta: i64,
    /// Evictions waiting to be reported, flushed with the deltas above. Only
    /// collected once `eviction_metrics_enabled`, so a map whose metrics are
    /// off never accumulates them.
    pending_evictions: Vec<CacheEviction>,
    eviction_metrics_enabled: bool,
}

/// A remove callback's pending work, as returned inside [`InsertCleanup`].
pub type RemoveFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

// The remove callbacks and `unref()`s of entries that left the map run one at
// a time: `run_removal_callbacks`, then `unref_all`. They are where a store
// retires an entry's resources, and for a filesystem store that is blocking
// file work the kernel serializes anyway: `unref()` renames the entry's file
// into the temp directory, and the kernel performs one rename between two
// directories at a time per filesystem; its executable-variant callback
// unlinks a file, and the kernel performs one unlink at a time per directory.
// An eviction retires thousands of entries at once. Running their cleanup
// concurrently, as before, retired them no faster, but each waiting rename or
// unlink held a blocking-pool thread until the eviction had taken every one,
// stalling every other file operation in the process (reads, writes, fsyncs)
// behind it.
async fn run_removal_callbacks(removal_futures: Vec<RemoveFuture>) {
    for removal_future in removal_futures {
        removal_future.await;
    }
}

async fn unref_all<T: LenEntry + Sync>(items: &[T]) {
    for item in items {
        item.unref().await;
    }
}

/// The cleanup an insertion owes the entries it replaced or evicted: their
/// remove callbacks, then their `unref()`. See
/// [`EvictingMap::insert_if_deferring_cleanup`].
#[must_use = "displaced entries are only unreferenced when the cleanup is run"]
pub struct InsertCleanup<T> {
    items_to_unref: Vec<T>,
    removal_futures: Vec<RemoveFuture>,
}

impl<T> Default for InsertCleanup<T> {
    fn default() -> Self {
        Self {
            items_to_unref: Vec::new(),
            removal_futures: Vec::new(),
        }
    }
}

impl<T> Debug for InsertCleanup<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("InsertCleanup")
            .field("items_to_unref", &self.items_to_unref.len())
            .field("removal_futures", &self.removal_futures.len())
            .finish()
    }
}

impl<T> InsertCleanup<T> {
    /// Whether the insertion or release displaced nothing.
    pub fn is_empty(&self) -> bool {
        self.items_to_unref.is_empty() && self.removal_futures.is_empty()
    }

    /// Splits the cleanup into its remove callbacks and the entries to
    /// unref, for a caller that runs them itself. The contract is unchanged:
    /// run every callback before any of the entries' `unref()`.
    pub fn into_parts(self) -> (Vec<RemoveFuture>, Vec<T>) {
        (self.removal_futures, self.items_to_unref)
    }
}

impl<T: LenEntry + Send + Sync> InsertCleanup<T> {
    /// Runs the remove callbacks, then unrefs the displaced entries outside
    /// the map lock, one at a time. Returns the first displaced entry (the one
    /// the insertion replaced, if any), or `None` if the insertion displaced
    /// nothing.
    pub async fn run(self) -> Option<T> {
        self.run_observed(|_, _| {}).await
    }

    /// Report each sequential cleanup item before entering it. The count is
    /// the number remaining, including the current item. The observer must be
    /// cheap and must not block; it does not change cleanup ordering.
    pub async fn run_observed(self, mut observe: impl FnMut(&'static str, usize)) -> Option<T> {
        let callbacks = self.removal_futures.len();
        for (index, future) in self.removal_futures.into_iter().enumerate() {
            observe("callbacks", callbacks - index);
            future.await;
        }
        let items = self.items_to_unref.len();
        for (index, item) in self.items_to_unref.iter().enumerate() {
            observe("unrefs", items - index);
            item.unref().await;
        }
        self.items_to_unref.into_iter().next()
    }
}

impl<
    K: Ord + Hash + Eq + Clone + Debug + Send + Sync + Borrow<Q>,
    Q: Ord + Hash + Eq + Debug + Sync,
    T: LenEntry + Debug + Sync + Send,
    C: RemoveItemCallback<Q>,
> State<K, Q, T, C>
{
    /// The bytes `data` adds to the resident sum as `key`'s value: its
    /// stored size, plus the size of the key's companion.
    fn resident_size(&self, key: &Q, data: &T) -> u64 {
        data.residence().stored_size() + self.companion_sizes.get(key).copied().unwrap_or(0)
    }

    fn is_leased(&self, key: &Q) -> bool {
        self.leases.contains_key(key)
    }

    /// Keep candidate recency aligned with a normal read from `lru`.
    /// Returns whether the key is leased so callers do not repeat the lookup.
    fn touch_evictable(&mut self, key: &Q) -> bool {
        if self.is_leased(key) {
            return true;
        }
        self.evictable_lru.get(key);
        false
    }

    /// Add a newly written key to the candidate index unless it is reserved
    /// by a lease that was acquired before insertion.
    fn insert_evictable(&mut self, key: K) {
        if !self.is_leased(key.borrow()) {
            self.evictable_lru.put(key, ());
        }
    }

    fn lease(&mut self, key: K) {
        if let Some(lease_count) = self.leases.get_mut(key.borrow()) {
            *lease_count = lease_count.checked_add(1).expect("lease count overflow");
            return;
        }

        self.evictable_lru.pop(key.borrow());
        if let Some(entry) = self.lru.peek(key.borrow()) {
            self.leased_bytes += self.resident_size(key.borrow(), &entry.data);
        }
        self.leased_items += 1;
        self.leases.insert(key, 1);
    }

    /// Release one reference and return the owned key when the lease ends.
    fn release_lease(&mut self, key: &Q) -> Option<K> {
        let lease_count = self.leases.get_mut(key)?;
        if *lease_count > 1 {
            *lease_count -= 1;
            return None;
        }

        let leased_key = self
            .leases
            .remove_entry(key)
            .expect("Lease must exist when its final reference is released")
            .0;
        self.leased_items -= 1;
        if let Some(entry) = self.lru.peek(leased_key.borrow()) {
            self.leased_bytes -= self.resident_size(key, &entry.data);
        }
        Some(leased_key)
    }

    /// Re-enter a resident key as the newest eviction candidate. Its age is
    /// intentionally preserved, so a long lease does not extend the TTL.
    fn reinsert_evictable(&mut self, key: K) {
        if self.lru.peek(key.borrow()).is_some() {
            self.evictable_lru.put(key, ());
        }
    }

    fn peek_evictable(&self) -> Option<&EvictionItem<T>> {
        let (key, ()) = self.evictable_lru.peek_lru()?;
        Some(
            self.lru
                .peek(key.borrow())
                .expect("Evictable LRU key must be resident in the main LRU"),
        )
    }

    fn pop_evictable(&mut self) -> Option<(K, EvictionItem<T>)> {
        let (candidate_key, ()) = self.evictable_lru.pop_lru()?;
        let (key, entry) = self
            .lru
            .pop_entry(candidate_key.borrow())
            .expect("Evictable LRU key must be resident in the main LRU");
        Some((key, entry))
    }

    /// Removes an item from the cache and returns the data for deferred cleanup.
    /// The caller is responsible for calling `unref()` on the returned data outside of the lock.
    ///
    /// The returned copy is also what keeps the invariant of
    /// [`UnlinkReport::AtDrop`]: the last copy of such a value never drops
    /// while this map's lock is held, since its drop reports its unlink under
    /// that lock. `eviction_item`, which the caller drops under the lock, is
    /// never the last copy while the returned one lives.
    #[must_use]
    fn remove(
        &mut self,
        key: &Q,
        eviction_item: &EvictionItem<T>,
        removal: Removal,
    ) -> (T, Vec<RemoveFuture>)
    where
        T: Clone,
    {
        if let Some(btree) = &mut self.btree {
            btree.remove(key);
        }
        // Keep every auxiliary resident index in sync with the main LRU.
        self.evictable_lru.pop(key);
        let bytes = self.resident_size(key, &eviction_item.data);
        if self.is_leased(key) {
            self.leased_bytes -= bytes;
        }
        self.sum_store_size -= bytes;
        // The entry leaves the resident sum and enters the retiring sums in
        // this one step, under this lock: whatever happens to its cleanup
        // afterwards, it is counted until its unlink is reported.
        if let Some(stored) = eviction_item.data.residence().leave() {
            self.add_retiring(stored);
        }
        // The key's companion leaves the resident sum with it and is retiring
        // until its unlink is recorded (`change_companion_size`), or until the
        // key is resident again (`enter`).
        if let Some(companion) = self.companion_sizes.get(key).copied() {
            self.add_retiring(companion);
        }
        self.pending_size_delta -= saturating_i64(bytes);
        self.pending_entries_delta -= 1;
        match removal {
            Removal::Replaced => {
                self.replaced_items.inc();
                self.replaced_bytes.add(bytes);
            }
            // The store's own `evicted_*` counters have always counted
            // explicit removals too; only the `OpenTelemetry` evict operation
            // is limited to removals for space or age.
            Removal::Deleted => {
                self.evicted_items.inc();
                self.evicted_bytes.add(bytes);
            }
            Removal::Evicted { cause, now_seconds } => {
                self.evicted_items.inc();
                self.evicted_bytes.add(bytes);
                if self.eviction_metrics_enabled {
                    self.pending_evictions.push(CacheEviction {
                        cause,
                        bytes,
                        age_seconds: u64::try_from(
                            now_seconds.saturating_sub(eviction_item.seconds_since_anchor),
                        )
                        .unwrap_or(0),
                    });
                }
            }
        }

        let callbacks = self
            .remove_callbacks
            .iter()
            .map(|callback| callback.callback(key))
            .collect();

        // Return the data for deferred unref outside of lock
        (eviction_item.data.clone(), callbacks)
    }

    /// Inserts a new item into the cache. If the key already exists, the old item is returned
    /// for deferred cleanup.
    #[must_use]
    fn put(&mut self, key: &K, eviction_item: EvictionItem<T>) -> Option<(T, Vec<RemoveFuture>)>
    where
        K: Clone,
        T: Clone,
    {
        let is_leased = self.is_leased(key.borrow());
        let new_item_size = self.resident_size(key.borrow(), &eviction_item.data);
        let replaced_item = self
            .lru
            .put(key.clone(), eviction_item)
            .map(|old_item| self.remove(key.borrow(), &old_item, Removal::Replaced));

        if is_leased {
            self.leased_bytes += new_item_size;
        }
        // `remove()` drops the old key from both indexes. Reinsert it after
        // replacement so an unleased write is MRU in both LRU indexes.
        self.insert_evictable(key.clone());
        if let Some(btree) = &mut self.btree {
            btree.insert(key.clone());
        }

        replaced_item
    }

    fn add_remove_callback(&mut self, callback: C) {
        self.remove_callbacks.push(callback);
    }

    fn add_retiring(&mut self, stored: u64) {
        self.retiring_files += 1;
        self.retiring_bytes += stored;
    }

    fn remove_retiring(&mut self, stored: u64) {
        self.retiring_files -= 1;
        self.retiring_bytes -= stored;
    }

    /// Whether `data` may be inserted for `key`. A retired file entry
    /// ([`Residence::may_enter`]) may not; nor may a file entry that is already
    /// the resident value of `key`, since replacing it by itself would retire
    /// it and so forbid it to enter again.
    fn admits(&self, key: &Q, data: &T) -> bool {
        let residence = data.residence();
        if !residence.may_enter() {
            return false;
        }
        residence.unlink_report == UnlinkReport::AtDrop
            || self
                .lru
                .peek(key)
                .is_none_or(|item| !core::ptr::eq(item.data.residence(), residence))
    }

    /// Marks the entry just inserted for `key` resident, counted at its
    /// stored size. An entry inserted again while retiring (the same value
    /// put back) leaves the retiring sums, and so does the key's companion,
    /// which the resident sum counts again from here on.
    fn enter(&mut self, key: &Q) {
        let retiring = self
            .lru
            .peek(key)
            .and_then(|item| item.data.residence().enter(&self.ledger));
        if let Some(retiring) = retiring {
            self.remove_retiring(retiring);
        }
        if let Some(companion) = self.companion_sizes.get(key).copied() {
            self.remove_retiring(companion);
        }
    }

    /// Under this lock: sets `data`'s stored size to `size` and moves the sum
    /// of its state by the difference in the same step (lattice rule 1 of
    /// `cas-disk-bound/design.md`). One case per state:
    /// - in flight: the stored size only, which the insert then counts (or a
    ///   refusal moves to the retiring sums);
    /// - resident, as `key`'s value: the stored size, the resident sum, the
    ///   pending `cache.size` delta and, if `key` is leased, the leased bytes;
    /// - retiring: the stored size and the retiring bytes;
    /// - unlinked: nothing.
    ///
    /// Returns whether the resident sum grew, for the caller to evict.
    fn correct_size(&mut self, key: &Q, data: &T, size: u64) -> bool {
        let residence = data.residence();
        match residence.state() {
            ResidenceState::InFlight => {
                residence.replace_stored_size(size);
                false
            }
            ResidenceState::Resident => {
                let is_keys_value = self
                    .lru
                    .peek(key)
                    .is_some_and(|item| core::ptr::eq(item.data.residence(), residence));
                if !is_keys_value {
                    debug_assert!(false, "a resident entry is corrected under its own key");
                    return false;
                }
                let old = residence.replace_stored_size(size);
                self.sum_store_size = self.sum_store_size - old + size;
                self.pending_size_delta += saturating_i64(size) - saturating_i64(old);
                if self.is_leased(key) {
                    self.leased_bytes = self.leased_bytes - old + size;
                }
                size > old
            }
            ResidenceState::Retiring => {
                let old = residence.replace_stored_size(size);
                self.retiring_bytes = self.retiring_bytes - old + size;
                false
            }
            ResidenceState::Unlinked => false,
        }
    }

    /// Under this lock: records `key`'s companion size (`None`: its companion
    /// is unlinked), moving the resident sum by the difference if the key is
    /// resident, and the retiring sums if it is not. Returns whether the
    /// resident sum grew.
    fn change_companion_size(&mut self, key: K, size: Option<u64>) -> bool {
        let old = match size {
            Some(bytes) => self.companion_sizes.insert(key.clone(), bytes),
            None => self.companion_sizes.remove(key.borrow()),
        };
        if old == size {
            return false;
        }
        if !self.lru.contains(key.borrow()) {
            if let Some(old) = old {
                self.remove_retiring(old);
            }
            if let Some(new) = size {
                self.add_retiring(new);
            }
            return false;
        }
        let old = old.unwrap_or_default();
        let new = size.unwrap_or_default();
        self.sum_store_size = self.sum_store_size - old + new;
        self.pending_size_delta += saturating_i64(new) - saturating_i64(old);
        if self.is_leased(key.borrow()) {
            self.leased_bytes = self.leased_bytes - old + new;
        }
        new > old
    }

    /// Marks an entry the map refused retiring, counted at its stored size.
    fn refuse(&mut self, data: &T) {
        if let Some(stored) = data.residence().refuse(&self.ledger) {
            self.add_retiring(stored);
        }
    }
}

impl<
    K: Ord + Hash + Eq + Clone + Debug + Send + Sync + Borrow<Q>,
    Q: Ord + Hash + Eq + Debug + Sync,
    T: LenEntry + Debug + Sync + Send,
    C: RemoveItemCallback<Q>,
> RetiringLedger for Mutex<State<K, Q, T, C>>
where
    State<K, Q, T, C>: Send,
{
    fn report_unlinked(&self, residence: &Residence) {
        let mut state = self.lock();
        if let Some(stored) = residence.unlink() {
            state.remove_retiring(stored);
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct NoopRemove;

impl<Q> RemoveItemCallback<Q> for NoopRemove {
    fn callback(&self, _store_key: &Q) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async {})
    }
}

/// What an [`EvictingMap`] evicts against. The map compares its resident sum
/// with `bound` in whatever unit its entries' stored sizes are in, which each
/// store states in its own policy type: logical bytes for an
/// [`EvictionPolicy`], bytes on disk for a [`FilesystemEvictionPolicy`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvictionBounds {
    /// The resident sum at which eviction starts. Zero: never by size.
    pub bound: u64,
    /// Once eviction starts at `bound`, it continues until the resident sum
    /// is under `bound - evict_step`, a low watermark.
    pub evict_step: u64,
    /// Seconds an entry may stay unread before it expires. Zero: never.
    pub max_seconds: u32,
    /// Entries before eviction starts. Zero: never by count.
    pub max_count: u64,
}

impl From<&EvictionPolicy> for EvictionBounds {
    fn from(policy: &EvictionPolicy) -> Self {
        Self {
            bound: policy.max_bytes as u64,
            evict_step: policy.evict_bytes as u64,
            max_seconds: policy.max_seconds,
            max_count: policy.max_count,
        }
    }
}

impl From<&FilesystemEvictionPolicy> for EvictionBounds {
    fn from(policy: &FilesystemEvictionPolicy) -> Self {
        Self {
            bound: policy.max_disk_bytes,
            evict_step: policy.evict_disk_bytes,
            max_seconds: 0,
            max_count: 0,
        }
    }
}

#[derive(Debug, MetricsComponent)]
pub struct EvictingMap<
    K: Ord + Hash + Eq + Clone + Debug + Send + Borrow<Q>,
    Q: Ord + Hash + Eq + Debug,
    T: LenEntry + Debug + Send,
    I: InstantWrapper,
    C: RemoveItemCallback<Q> = NoopRemove,
> {
    #[metric]
    state: Arc<Mutex<State<K, Q, T, C>>>,
    anchor_time: I,
    #[metric(help = "Resident sum at which eviction starts, in the unit of the store's policy")]
    bound: u64,
    #[metric(help = "How far below the bound eviction continues once it starts, in the unit of the store's policy")]
    evict_step: u64,
    #[metric(help = "Maximum number of seconds to keep an item in the store")]
    max_seconds: i32,
    #[metric(help = "Maximum number of items to keep in the store")]
    max_count: u64,
    /// Attributes to report `cache.size`, `cache.entries` and evictions under.
    /// Unset until a `cache_metrics` wrapper enables it, which is what keeps
    /// those instruments off by default.
    cache_size_attrs: OnceLock<CacheReportAttrs>,
}

// debugging helper used mostly to get a snapshot of what eviction threshold might be causing issues
#[derive(Debug, Copy, Clone)]
pub struct EvictionSnapshot {
    bound: u64,
    current_bytes: u64,
    max_items: u64,
    current_items: usize,
    max_seconds: i32,
}

impl Display for EvictionSnapshot {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        if self.bound != 0 {
            write!(
                f,
                "Bytes: {} of {} ({:.3}%); ",
                self.current_bytes,
                self.bound,
                (self.current_bytes as f64 * 100.0) / (self.bound as f64)
            )?;
        } else {
            write!(f, "Bytes: {} of unlimited; ", self.current_bytes)?;
        }
        if self.max_items != 0 {
            write!(
                f,
                "Items: {} of {} ({:.3}%); ",
                self.current_items,
                self.max_items,
                (self.current_items as f64 * 100.0) / (self.max_items as f64)
            )?;
        } else {
            write!(f, "Items: {} of unlimited; ", self.current_items)?;
        }
        if self.max_seconds > 0 {
            write!(f, "Timeout: {}s", self.max_seconds)?;
        } else {
            write!(f, "Timeout: unlimited")?;
        }
        Ok(())
    }
}

impl<K, Q, T, I, C> EvictingMap<K, Q, T, I, C>
where
    K: Ord + Hash + Eq + Clone + Debug + Send + Sync + Borrow<Q>,
    Q: Ord + Hash + Eq + Debug + Sync,
    T: LenEntry + Debug + Clone + Send + Sync,
    I: InstantWrapper,
    C: RemoveItemCallback<Q>,
{
    pub fn new(bounds: impl Into<EvictionBounds>, anchor_time: I) -> Self
    where
        K: 'static,
        Q: Send + 'static,
        C: 'static,
    {
        let bounds = bounds.into();
        Self {
            // We use unbounded because if we use the bounded version we can't call the delete
            // function on the LenEntry properly.
            state: Arc::new_cyclic(|ledger: &Weak<Mutex<State<K, Q, T, C>>>| Mutex::new(State {
                lru: LruCache::unbounded(),
                btree: None,
                evictable_lru: LruCache::unbounded(),
                leases: HashMap::new(),
                companion_sizes: HashMap::new(),
                sum_store_size: 0,
                leased_items: 0,
                leased_bytes: 0,
                evicted_bytes: Counter::default(),
                evicted_items: CounterWithTime::default(),
                replaced_bytes: Counter::default(),
                replaced_items: CounterWithTime::default(),
                lifetime_inserted_bytes: Counter::default(),
                retiring_files: 0,
                retiring_bytes: 0,
                ledger: ledger.clone(),
                _key_type: PhantomData,
                remove_callbacks: Vec::new(),
                pending_size_delta: 0,
                pending_entries_delta: 0,
                pending_evictions: Vec::new(),
                eviction_metrics_enabled: false,
            })),
            anchor_time,
            bound: bounds.bound,
            evict_step: bounds.evict_step,
            max_seconds: bounds.max_seconds.try_into().unwrap_or(i32::MAX),
            max_count: bounds.max_count,
            cache_size_attrs: OnceLock::new(),
        }
    }

    /// Reports this map's size and entry count as `cache.size` and
    /// `cache.entries` under `attrs`, starting from what it already holds,
    /// and from then on its evictions for space or age as
    /// `cache.operations` and `cache.io` under the evict operation, with each
    /// evicted entry's idle time as `cache.evict.age`.
    /// Only the first call takes effect, so a map is never counted twice.
    pub fn enable_cache_size_metrics(&self, attrs: Vec<KeyValue>) {
        let operations = CacheMetricAttrs::new(&attrs);
        if self
            .cache_size_attrs
            .set(CacheReportAttrs {
                size: attrs,
                operations,
            })
            .is_err()
        {
            return;
        }
        // Nothing has been reported yet, so the first flush is the map's
        // current totals. Overwrite rather than add: the mutations that filled
        // the map accumulated deltas too, and counting those as well would
        // report everything already resident twice.
        {
            let mut state = self.state.lock();
            state.pending_size_delta = saturating_i64(state.sum_store_size);
            state.pending_entries_delta = i64::try_from(state.lru.len()).unwrap_or(i64::MAX);
            state.eviction_metrics_enabled = true;
        }
        self.flush_cache_size_metrics();
    }

    /// Records the size and entry-count changes accumulated under the lock.
    ///
    /// Call after releasing the state lock: reporting to `OpenTelemetry` is
    /// much costlier than the counters updated inside it, and the state lock is
    /// contended across the whole store.
    fn flush_cache_size_metrics(&self) {
        let Some(attrs) = self.cache_size_attrs.get() else {
            return;
        };
        let (size_delta, entries_delta, evictions) = {
            let mut state = self.state.lock();
            (
                core::mem::take(&mut state.pending_size_delta),
                core::mem::take(&mut state.pending_entries_delta),
                core::mem::take(&mut state.pending_evictions),
            )
        };
        if !evictions.is_empty() {
            record_cache_evictions(&evictions, &attrs.operations);
        }
        if size_delta == 0 && entries_delta == 0 {
            return;
        }
        record_cache_entries_delta(size_delta, entries_delta, &attrs.size);
    }

    // Only used for tests
    pub fn enable_filtering(&self) {
        let mut state = self.state.lock();
        if state.btree.is_none() {
            Self::rebuild_btree_index(&mut state);
        }
    }

    fn rebuild_btree_index(state: &mut State<K, Q, T, C>) {
        state.btree = Some(state.lru.iter().map(|(k, _)| k).cloned().collect());
    }

    /// Run the `handler` function on each key-value pair that matches the `prefix_range`
    /// and return the number of items that were processed.
    /// The `handler` function should return `true` to continue processing the next item
    /// or `false` to stop processing.
    pub fn range<F>(&self, prefix_range: impl RangeBounds<Q> + Send, mut handler: F) -> u64
    where
        F: FnMut(&K, &T) -> bool + Send,
        K: Ord,
    {
        let mut state = self.state.lock();
        let btree = if let Some(ref btree) = state.btree {
            btree
        } else {
            Self::rebuild_btree_index(&mut state);
            state.btree.as_ref().unwrap()
        };
        let mut continue_count = 0;
        for key in btree.range(prefix_range) {
            let value = &state.lru.peek(key.borrow()).unwrap().data;
            let should_continue = handler(key, value);
            if !should_continue {
                break;
            }
            continue_count += 1;
        }
        continue_count
    }

    /// Returns the number of key-value pairs that are currently in the the cache.
    /// Function is not for production code paths.
    pub fn len_for_test(&self) -> usize {
        self.state.lock().lru.len()
    }

    /// Whether `peek_entry` must go, and why. An entry past `max_seconds` is
    /// reported as expired even when the store is also over budget, since its
    /// age alone would remove it.
    fn should_evict(
        &self,
        lru_len: usize,
        peek_entry: &EvictionItem<T>,
        sum_store_size: u64,
        bound: u64,
    ) -> Option<CacheEvictionCause> {
        let is_over_size = bound != 0 && sum_store_size >= bound;

        let elapsed_seconds = self.elapsed_seconds();
        let evict_older_than_seconds = elapsed_seconds.saturating_sub(self.max_seconds);
        let old_item_exists =
            self.max_seconds != 0 && peek_entry.seconds_since_anchor < evict_older_than_seconds;

        let is_over_count =
            self.max_count != 0 && u64::try_from(lru_len).unwrap_or(u64::MAX) > self.max_count;

        if old_item_exists {
            Some(CacheEvictionCause::Expired)
        } else if is_over_size || is_over_count {
            Some(CacheEvictionCause::Space)
        } else {
            None
        }
    }

    fn elapsed_seconds(&self) -> i32 {
        i32::try_from(self.anchor_time.elapsed().as_secs()).unwrap_or(i32::MAX)
    }

    // Gets a debugging snapshot of the state of the map. It's inevitably out of date by the time it gets sent to the user
    // but does provide a momentary glimpse into possible issues e.g. if current_bytes is close to bound
    pub fn get_snapshot(&self) -> EvictionSnapshot {
        let state = self.state.lock();
        EvictionSnapshot {
            bound: self.bound,
            current_bytes: state.sum_store_size,
            max_items: self.max_count,
            current_items: state.lru.len(),
            max_seconds: self.max_seconds,
        }
    }

    /// Evicts least recently used entries while the resident sum is at or
    /// over the bound (`cas-disk-bound/design.md`, R0). Only the resident sum
    /// is compared: evicting an entry moves its bytes to the retiring sums,
    /// so each eviction lowers the sum tested and the loop ends, however far
    /// deletion lags. The retiring bytes are overshoot, exported as
    /// [`Self::retiring`], never evicted against.
    #[must_use]
    fn evict_items(&self, state: &mut State<K, Q, T, C>) -> (Vec<T>, Vec<RemoveFuture>) {
        let Some(first_entry) = state.peek_evictable() else {
            if !state.lru.is_empty() {
                debug!(
                    resident_items = state.lru.len(),
                    evictable_items = state.evictable_lru.len(),
                    lease_keys = state.leases.len(),
                    leased_items = state.leased_items,
                    leased_bytes = state.leased_bytes,
                    resident_bytes = state.sum_store_size,
                    "Eviction requested, but every resident entry is leased",
                );
            }
            return (Vec::new(), Vec::new());
        };

        // Preserve the configured low-watermark behavior: once pressure is
        // detected, keep evicting until `evict_step` is reclaimed.
        let bound = if self.bound != 0
            && self.evict_step != 0
            && self
                .should_evict(
                    state.lru.len(),
                    first_entry,
                    state.sum_store_size,
                    self.bound,
                )
                .is_some()
        {
            self.bound.saturating_sub(self.evict_step)
        } else {
            self.bound
        };

        let mut items_to_unref = Vec::new();
        let mut removal_futures = Vec::new();

        // Pop the candidate index directly instead of collecting and cloning
        // all victim keys. Both indexes are protected by the same lock.
        let now_seconds = self.elapsed_seconds();
        while let Some(entry) = state.peek_evictable() {
            let Some(cause) =
                self.should_evict(state.lru.len(), entry, state.sum_store_size, bound)
            else {
                break;
            };

            let (key, eviction_item) = state
                .pop_evictable()
                .expect("Evictable LRU key disappeared while state was locked");
            debug!(?key, "Evicting");
            let (data, futures) = state.remove(
                key.borrow(),
                &eviction_item,
                Removal::Evicted { cause, now_seconds },
            );
            items_to_unref.push(data);
            removal_futures.extend(futures);
        }

        (items_to_unref, removal_futures)
    }

    /// A companion belongs to the key across replacements, but only resident keys count
    /// toward the eviction budget.
    pub fn has_companion(&self, key: &Q) -> bool {
        self.state.lock().companion_sizes.contains_key(key)
    }

    /// Record a published companion or its completed unlink under its owner's publication lock.
    /// Cleanup is deferred because it may need that same lock.
    pub fn set_companion_size(&self, key: K, size: Option<u64>) -> InsertCleanup<T> {
        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();
            if state.change_companion_size(key, size) {
                self.evict_items(&mut state)
            } else {
                (Vec::new(), Vec::new())
            }
        };
        self.flush_cache_size_metrics();
        InsertCleanup {
            items_to_unref,
            removal_futures,
        }
    }

    /// A correction of `key`'s companion to `size`, through the same delta
    /// as [`Self::set_companion_size`], applied only while a companion is
    /// recorded for `key`: a correction that arrives after the companion's
    /// unlink was recorded changes nothing, so it cannot count a companion
    /// that is gone.
    pub fn correct_companion_size(&self, key: K, size: u64) -> InsertCleanup<T> {
        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();
            if !state.companion_sizes.contains_key(key.borrow()) {
                return InsertCleanup::default();
            }
            if state.change_companion_size(key, Some(size)) {
                self.evict_items(&mut state)
            } else {
                (Vec::new(), Vec::new())
            }
        };
        self.flush_cache_size_metrics();
        InsertCleanup {
            items_to_unref,
            removal_futures,
        }
    }

    /// Corrects `data`'s counted size to `size`, as one operation under the
    /// map's lock: the delta goes to its stored size and to the sum of its
    /// state together (see `cas-disk-bound/design.md`, R1, point 0 to 3). A
    /// correction that grows a resident entry runs eviction, and like
    /// [`Self::set_companion_size`] returns the cleanup that eviction owes,
    /// for the caller to run or queue. `key` is the key `data` is, or will
    /// be, inserted under; it finds a resident entry's lease.
    pub fn correct_size(&self, key: &Q, data: &T, size: u64) -> InsertCleanup<T> {
        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();
            if state.correct_size(key, data, size) {
                self.evict_items(&mut state)
            } else {
                (Vec::new(), Vec::new())
            }
        };
        self.flush_cache_size_metrics();
        InsertCleanup {
            items_to_unref,
            removal_futures,
        }
    }

    /// Return the size of a `key`, if not found `None` is returned.
    pub async fn size_for_key(&self, key: &Q) -> Option<u64> {
        let mut results = [None];
        self.sizes_for_keys([key], &mut results[..], false).await;
        results[0]
    }

    /// Return the sizes of a collection of `keys`. Expects `results` collection
    /// to be provided for storing the resulting key sizes. Each index value in
    /// `keys` maps directly to the size value for the key in `results`.
    /// The size is the entry's `content_len()`, not its eviction `len()`.
    /// If no key is found in the internal map, `None` is filled in its place.
    /// If `peek` is set to `true`, the items are not promoted to the front of the
    /// LRU cache. Note: peek may still evict, but won't promote.
    pub async fn sizes_for_keys<It, R>(&self, keys: It, results: &mut [Option<u64>], peek: bool)
    where
        It: IntoIterator<Item = R> + Send,
        <It as IntoIterator>::IntoIter: Send,
        R: Borrow<Q> + Send,
    {
        self.sizes_for_keys_visiting(keys, results, peek, |_| {})
            .await;
    }

    /// [`Self::sizes_for_keys`], also calling `visit` with the value of each
    /// key it finds, in the same pass and under the map's lock, so `visit`
    /// must be quick and must not call back into the map. A store uses it to
    /// act on the entries a `has` found without a second lookup of each key.
    pub async fn sizes_for_keys_visiting<It, R>(
        &self,
        keys: It,
        results: &mut [Option<u64>],
        peek: bool,
        mut visit: impl FnMut(&T) + Send,
    ) where
        It: IntoIterator<Item = R> + Send,
        // Note: It's not enough to have the inserts themselves be Send. The
        // returned iterator should be Send as well.
        <It as IntoIterator>::IntoIter: Send,
        // This may look strange, but what we are doing is saying:
        // * `K` must be able to borrow `Q`
        // * `R` (the input stream item type) must also be able to borrow `Q`
        // Note: That K and R do not need to be the same type, they just both need
        // to be able to borrow a `Q`.
        R: Borrow<Q> + Send,
    {
        let (removal_futures, data_to_unref) = {
            let mut state = self.state.lock();

            // Working copy of the resident count, decremented as entries are
            // reaped below. Evaluating `should_evict` against a length
            // snapshotted once for the whole batch would keep reporting
            // over-count for every remaining key after the first reap brings
            // the map back to its limit, cascading into evicting every
            // queried entry — reachable from a plain `has()` batch.
            let mut lru_len = state.lru.len();
            let mut data_to_unref = Vec::new();
            let mut removal_futures = Vec::new();
            for (key, result) in keys.into_iter().zip(results.iter_mut()) {
                let is_leased = if peek {
                    state.is_leased(key.borrow())
                } else {
                    state.touch_evictable(key.borrow())
                };
                let maybe_entry = if peek {
                    state.lru.peek_mut(key.borrow())
                } else {
                    state.lru.get_mut(key.borrow())
                };
                match maybe_entry {
                    Some(entry) => {
                        // Note: We need to check eviction because the item might be expired
                        // based on the current time. In such case, we remove the item while
                        // we are here.
                        if !is_leased
                            && let Some(cause) = self.should_evict(lru_len, entry, 0, u64::MAX)
                        {
                            *result = None;
                            if let Some((key, eviction_item)) = state.lru.pop_entry(key.borrow()) {
                                lru_len -= 1;
                                info!(?key, "Item expired, evicting");
                                let removal = Removal::Evicted {
                                    cause,
                                    now_seconds: self.elapsed_seconds(),
                                };
                                let (data, futures) =
                                    state.remove(key.borrow(), &eviction_item, removal);
                                // Store data for later unref - we can't drop state here as we're still iterating
                                data_to_unref.push(data);
                                removal_futures.extend(futures);
                            }
                        } else {
                            if !peek {
                                entry.seconds_since_anchor = self.elapsed_seconds();
                            }
                            visit(&entry.data);
                            *result = Some(entry.data.content_len());
                        }
                    }
                    None => *result = None,
                }
            }
            (removal_futures, data_to_unref)
        };

        // A hit changes only recency.
        // Only eviction needs a second lock acquisition to publish size deltas.
        if !data_to_unref.is_empty() {
            self.flush_cache_size_metrics();
        }
        run_removal_callbacks(removal_futures).await;
        unref_all(&data_to_unref).await;
    }

    /// Fires the registered remove callbacks for `key` without touching the map.
    /// A store uses this to invalidate downstream listeners (e.g. an
    /// `ExistenceCacheStore`) when a write is rejected outright and never
    /// inserted — mirroring the callbacks an insert-then-immediate-evict would
    /// otherwise have fired. It only *notifies*; it does not remove anything from
    /// the map (there is nothing to remove). A no-op when no callbacks are
    /// registered.
    pub async fn fire_remove_callbacks(&self, key: &Q) {
        let callbacks: Vec<_> = {
            let state = self.state.lock();
            state
                .remove_callbacks
                .iter()
                .map(|callback| callback.callback(key))
                .collect()
        };
        run_removal_callbacks(callbacks).await;
    }

    /// Copy metadata and signed access time under a single lock without
    /// refreshing recency or holding a reference across checkpoint I/O.
    pub fn peek_with_age<R>(&self, key: &Q, project: impl FnOnce(&T, i32) -> R) -> Option<R> {
        self.state
            .lock()
            .lru
            .peek(key)
            .map(|item| project(&item.data, item.seconds_since_anchor))
    }

    /// Reports whether `key` has an entry, expired or not, without promoting
    /// it, refreshing its age or reaping it. Unlike [`Self::get`], it never
    /// runs remove callbacks or unrefs anything, so a remove callback may call
    /// it while holding a lock that its own callback would take.
    pub fn is_resident(&self, key: &Q) -> bool {
        self.state.lock().lru.peek(key).is_some()
    }

    /// `project` of the value of each of `keys`, expired or not, as
    /// [`Self::is_resident`] finds it: without promoting, refreshing or
    /// reaping anything, under one hold of the map's lock for the whole batch.
    /// For measurements that must not change the eviction order they observe.
    ///
    /// `project` runs under the lock and returns what the caller needs copied
    /// out of the value. No value is cloned, so a measurement holds no
    /// reference to an entry: an `Arc` value's strong count, which retirement
    /// reads to choose between deleting and renaming, is unchanged.
    pub fn peek_projections<'b, It, R>(
        &self,
        keys: It,
        mut project: impl FnMut(&T) -> R,
    ) -> Vec<Option<R>>
    where
        It: IntoIterator<Item = &'b Q>,
        Q: 'b,
    {
        let state = self.state.lock();
        keys.into_iter()
            .map(|key| state.lru.peek(key).map(|item| project(&item.data)))
            .collect()
    }

    /// The resident sum now: what eviction compares with the bound.
    pub fn resident_bytes(&self) -> u64 {
        self.state.lock().sum_store_size
    }

    /// The number of entries in the map now.
    pub fn entry_count(&self) -> usize {
        self.state.lock().lru.len()
    }

    /// The entries out of the map, or refused entry, whose unlink has not
    /// been reported, and their stored sizes.
    pub fn retiring(&self) -> RetiringCount {
        let state = self.state.lock();
        RetiringCount {
            files: state.retiring_files,
            bytes: state.retiring_bytes,
        }
    }

    /// Refuses `data` entry without offering it to the map: it is marked
    /// retiring and counted in the retiring sums, under the map's lock, as an
    /// insert whose condition refuses it is. For a store that decides on its
    /// own not to insert an entry it has made (a file older than another
    /// generation of its key on disk).
    pub fn refuse(&self, data: &T) {
        self.state.lock().refuse(data);
    }

    /// Returns the value for `key` if present and not expired, refreshing
    /// its LRU/atime position. If the entry is present but TTL- or
    /// count-expired, it is reaped and `None` is returned.
    ///
    /// A read never cascades into other entries — only the queried key is
    /// ever touched. Global eviction (size/count overflow trim) runs on
    /// inserts; it is not driven by reads, since `sum_store_size` cannot
    /// grow without an insert.
    pub async fn get(&self, key: &Q) -> Option<T> {
        // Lazily reap *only* the requested entry if it is itself expired;
        // leave the rest for inserts (which already run the global eviction
        // loop).
        let (data, expired_data, removal_futures) = {
            let mut state = self.state.lock();
            let lru_len = state.lru.len();
            let is_leased = state.touch_evictable(key.borrow());
            let entry = state.lru.get_mut(key.borrow())?;
            // Pass `sum_store_size=0` and `bound=u64::MAX` so we only
            // consult TTL / count predicates — never the global byte budget.
            // Mirrors the per-key reap path in `sizes_for_keys`.
            if !is_leased && let Some(cause) = self.should_evict(lru_len, entry, 0, u64::MAX) {
                let (popped_key, eviction_item) = state
                    .lru
                    .pop_entry(key.borrow())
                    .expect("entry was just observed via get_mut");
                info!(?popped_key, "Item expired, evicting");
                let removal = Removal::Evicted {
                    cause,
                    now_seconds: self.elapsed_seconds(),
                };
                let (data, futures) = state.remove(popped_key.borrow(), &eviction_item, removal);
                (None, Some(data), futures)
            } else {
                entry.seconds_since_anchor = self.elapsed_seconds();
                (Some(entry.data.clone()), None, Vec::new())
            }
        };

        // Only an expired entry changes size or schedules removal callbacks.
        if let Some(d) = expired_data {
            self.flush_cache_size_metrics();
            run_removal_callbacks(removal_futures).await;
            d.unref().await;
        }

        data
    }

    /// Returns the replaced item if any.
    pub async fn insert(&self, key: K, data: T) -> Option<T>
    where
        K: 'static,
    {
        self.insert_with_time(key, data, self.elapsed_seconds())
            .await
    }

    /// Same as `insert()`, but allows for a conditional to be applied to the
    /// entry before insertion in an atomic fashion.
    pub async fn insert_if<F>(&self, key: K, data: T, cond: F) -> (bool, Option<T>)
    where
        F: FnOnce(&T, &T) -> bool + Send,
    {
        self.insert_with_time_if(key, data, cond, self.elapsed_seconds())
            .await
    }

    /// Returns the replaced item if any.
    pub async fn insert_with_time(&self, key: K, data: T, seconds_since_anchor: i32) -> Option<T> {
        self.insert_with_time_if(key, data, |_, _| true, seconds_since_anchor)
            .await
            .1
    }

    /// Conditional insertion with an explicit timestamp. The predicate runs
    /// under the map lock; a rejected value is left for the caller to clean up.
    pub async fn insert_with_time_if<F>(
        &self,
        key: K,
        data: T,
        cond: F,
        seconds_since_anchor: i32,
    ) -> (bool, Option<T>)
    where
        F: FnOnce(&T, &T) -> bool + Send,
    {
        let (inserted, cleanup) =
            self.insert_with_time_if_deferring_cleanup(key, data, cond, seconds_since_anchor);
        (inserted, cleanup.run().await)
    }

    /// [`Self::insert_if`] without waiting for the cleanup of the entries the
    /// insertion replaced or evicted. The returned flag is `true` if `data`
    /// was inserted (the key was absent or `cond` accepted it); the eviction
    /// that follows the insertion may already have removed it again, in which
    /// case it is among the displaced entries. The displaced entries are
    /// unreferenced only when the returned [`InsertCleanup`] is run. This
    /// lets a caller that holds a resource the cleanup could wait on (for
    /// example, permits that `unref()` also needs) release it between the
    /// two steps.
    pub fn insert_if_deferring_cleanup<F>(
        &self,
        key: K,
        data: T,
        cond: F,
    ) -> (bool, InsertCleanup<T>)
    where
        F: FnOnce(&T, &T) -> bool + Send,
    {
        self.insert_with_time_if_deferring_cleanup(key, data, cond, self.elapsed_seconds())
    }

    fn insert_with_time_if_deferring_cleanup<F>(
        &self,
        key: K,
        data: T,
        cond: F,
        seconds_since_anchor: i32,
    ) -> (bool, InsertCleanup<T>)
    where
        F: FnOnce(&T, &T) -> bool + Send,
    {
        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();

            state.touch_evictable(key.borrow());
            if !state.admits(key.borrow(), &data) {
                // Already retiring, or already this key's resident value: the
                // map neither counts it again nor makes it resident.
                return (false, InsertCleanup::default());
            }
            if let Some(old_entry) = state.lru.get(key.borrow())
                && !cond(&old_entry.data, &data)
            {
                // Refused entry: retiring from this step, as an entry that
                // leaves the map is. `data` drops after the lock is released.
                state.refuse(&data);
                return (false, InsertCleanup::default());
            }

            self.inner_insert_many(&mut state, [(key, data)], seconds_since_anchor)
        };

        self.flush_cache_size_metrics();
        (
            true,
            InsertCleanup {
                items_to_unref,
                removal_futures,
            },
        )
    }

    /// Same as `insert()`, but optimized for multiple inserts.
    /// Returns the replaced items if any.
    pub async fn insert_many<It>(&self, inserts: It) -> Vec<T>
    where
        It: IntoIterator<Item = (K, T)> + Send,
        // Note: It's not enough to have the inserts themselves be Send. The
        // returned iterator should be Send as well.
        <It as IntoIterator>::IntoIter: Send,
        K: 'static,
    {
        self.insert_many_if(inserts, || true).await
    }

    /// Same as `insert_many()`, but `cond` is evaluated under the map lock
    /// and nothing is inserted if it returns false. Since `remove()` takes the
    /// same lock, state that is changed before a `remove()` is visible to
    /// `cond` whenever the insert would otherwise land after that removal.
    /// `cond` must be quick and must not call back into this map.
    /// Returns the replaced items if any.
    pub async fn insert_many_if<It, F>(&self, inserts: It, cond: F) -> Vec<T>
    where
        It: IntoIterator<Item = (K, T)> + Send,
        <It as IntoIterator>::IntoIter: Send,
        F: FnOnce() -> bool + Send,
        K: 'static,
    {
        let mut inserts = inserts.into_iter().peekable();
        // Shortcut for cases where there are no inserts, so we don't need to lock.
        if inserts.peek().is_none() {
            return Vec::new();
        }

        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();
            if !cond() {
                return Vec::new();
            }
            self.inner_insert_many(&mut state, inserts, self.elapsed_seconds())
        };

        self.flush_cache_size_metrics();
        run_removal_callbacks(removal_futures).await;

        // Unref items outside of lock
        unref_all(&items_to_unref).await;
        items_to_unref
    }

    /// Lease a key so automatic size, count, and expiry eviction cannot remove it.
    ///
    /// Leasing before the value is inserted is intentional: an action can
    /// reserve a digest before populating the fast tier, so insertion and
    /// eviction cannot race with the start of input materialization. Explicit
    /// `remove` and `remove_if` calls still remove leased entries; those paths
    /// are used for deliberate deletion and filesystem self-healing.
    pub fn lease_key(&self, key: K) {
        self.state.lock().lease(key);
    }

    /// Reserve all occurrences, including misses, without refreshing unread entries.
    pub fn lease_keys(&self, keys: &[K]) {
        for batch in keys.chunks(64) {
            let mut state = self.state.lock();
            for key in batch {
                state.lease(key.clone());
            }
        }
    }

    /// Refresh only the leased entries whose resolution is starting now.
    /// Explicit removal can still turn a reservation into a miss.
    pub fn get_leased(&self, keys: &[K]) -> Vec<Option<T>> {
        let mut hits = Vec::with_capacity(keys.len());
        for batch in keys.chunks(64) {
            let mut state = self.state.lock();
            let now = self.elapsed_seconds();
            for key in batch {
                let key = key.borrow();
                if !state.is_leased(key) {
                    hits.push(None);
                    continue;
                }
                hits.push(state.lru.get_mut(key).map(|entry| {
                    entry.seconds_since_anchor = now;
                    entry.data.clone()
                }));
            }
        }
        hits
    }

    /// Release one lease and trim any entries that were retained while the
    /// lease was active.
    pub async fn release_key(&self, key: &Q) {
        self.release_keys([key]).await;
    }

    /// Release a batch of leases and trim retained entries once.
    ///
    /// Action input leases commonly contain thousands of digests. Batching
    /// avoids rescanning the LRU and running deferred cleanup once per digest
    /// during action teardown.
    pub async fn release_keys<It, R>(&self, keys: It)
    where
        It: IntoIterator<Item = R> + Send,
        <It as IntoIterator>::IntoIter: Send,
        R: Borrow<Q> + Send,
    {
        let cleanup = self.release_keys_deferring_cleanup(keys);
        run_removal_callbacks(cleanup.removal_futures).await;
        unref_all(&cleanup.items_to_unref).await;
    }

    /// Like [`Self::release_keys`], but returns the cleanup of the entries the
    /// release evicted instead of running it, so a caller that retires
    /// entries elsewhere (a filesystem store's retirement drain) need not wait
    /// for it. The entries are already out of the map when this returns.
    pub fn release_keys_deferring_cleanup<It, R>(&self, keys: It) -> InsertCleanup<T>
    where
        It: IntoIterator<Item = R>,
        R: Borrow<Q>,
    {
        let (items_to_unref, removal_futures) = {
            let mut state = self.state.lock();
            let mut released_any = false;
            for key in keys {
                if let Some(leased_key) = state.release_lease(key.borrow()) {
                    // A released key re-enters as MRU, giving an actively used
                    // input a fair chance to remain cached after its action.
                    state.reinsert_evictable(leased_key);
                    released_any = true;
                }
            }
            if released_any {
                self.evict_items(&mut state)
            } else {
                (Vec::new(), Vec::new())
            }
        };

        self.flush_cache_size_metrics();
        InsertCleanup {
            items_to_unref,
            removal_futures,
        }
    }

    fn inner_insert_many<It>(
        &self,
        state: &mut State<K, Q, T, C>,
        inserts: It,
        seconds_since_anchor: i32,
    ) -> (Vec<T>, Vec<RemoveFuture>)
    where
        It: IntoIterator<Item = (K, T)> + Send,
        // Note: It's not enough to have the inserts themselves be Send. The
        // returned iterator should be Send as well.
        <It as IntoIterator>::IntoIter: Send,
    {
        let mut replaced_items = Vec::new();
        let mut removal_futures = Vec::new();
        for (key, data) in inserts {
            if !state.admits(key.borrow(), &data) {
                // Refused, and counted as it already is. Only a file entry is
                // refused here, and a file entry's drop takes no map lock, so
                // dropping it under the lock keeps the `AtDrop` invariant.
                debug!(?key, "Refusing a retired or already resident file entry");
                drop(data);
                continue;
            }
            let new_item_size = state.resident_size(key.borrow(), &data);
            let eviction_item = EvictionItem {
                seconds_since_anchor,
                data,
            };

            if let Some((old_item, futures)) = state.put(&key, eviction_item) {
                removal_futures.extend(futures);
                debug!(?key, "Evicting old item");
                replaced_items.push(old_item);
            }
            // Marked after `put`, which retires the value it replaces: if
            // that is this same value, it ends resident.
            state.enter(key.borrow());
            state.sum_store_size += new_item_size;
            state.lifetime_inserted_bytes.add(new_item_size);
            state.pending_size_delta += saturating_i64(new_item_size);
            state.pending_entries_delta += 1;
        }

        // Perform eviction after all insertions
        let (items_to_unref, futures) = self.evict_items(state);
        removal_futures.extend(futures);

        // Note: We cannot drop the state lock here since we're borrowing it,
        // but the caller will handle unreffing these items after releasing the lock
        replaced_items.extend(items_to_unref);

        (replaced_items, removal_futures)
    }

    pub async fn remove(&self, key: &Q) -> bool {
        let (items_to_unref, removed_item, removal_futures) = {
            let mut state = self.state.lock();

            // First perform eviction
            let (evicted_items, mut removal_futures) = self.evict_items(&mut *state);

            // Then try to remove the requested item
            let removed = if let Some(entry) = state.lru.pop(key.borrow()) {
                let (removed_item, more_removal_futures) =
                    state.remove(key, &entry, Removal::Deleted);
                removal_futures.extend(more_removal_futures);
                Some(removed_item)
            } else {
                None
            };

            (evicted_items, removed, removal_futures)
        };

        self.flush_cache_size_metrics();
        run_removal_callbacks(removal_futures).await;

        // Unref evicted items outside of lock
        unref_all(&items_to_unref).await;

        // Unref removed item if any
        if let Some(item) = removed_item {
            debug!(?key, "Evicting (direct remove)");
            item.unref().await;
            return true;
        }

        false
    }

    /// Same as `remove()`, but allows for a conditional to be applied to the
    /// entry before removal in an atomic fashion.
    pub async fn remove_if<F>(&self, key: &Q, cond: F) -> bool
    where
        F: FnOnce(&T) -> bool + Send,
    {
        let (evicted_items, removal_futures, removed_item) = {
            let mut state = self.state.lock();
            state.touch_evictable(key.borrow());
            let Some(entry) = state.lru.get(key.borrow()) else {
                return false;
            };
            if !cond(&entry.data) {
                return false;
            }

            // First perform eviction
            let (evicted_items, mut removal_futures) = self.evict_items(&mut state);

            // Then try to remove the requested item
            let removed_item = if let Some(entry) = state.lru.pop(key.borrow()) {
                let (item, more_removal_futures) = state.remove(key, &entry, Removal::Deleted);
                removal_futures.extend(more_removal_futures);
                Some(item)
            } else {
                None
            };

            (evicted_items, removal_futures, removed_item)
        };

        // Perform the async callbacks outside of the lock
        self.flush_cache_size_metrics();
        run_removal_callbacks(removal_futures).await;

        // Unref evicted items
        unref_all(&evicted_items).await;

        // Unref removed item if any
        if let Some(item) = removed_item {
            debug!(?key, "Evicting (conditional remove)");
            item.unref().await;
            true
        } else {
            false
        }
    }

    pub fn add_remove_callback(&self, callback: C) {
        self.state.lock().add_remove_callback(callback);
    }
}

#[cfg(test)]
mod tests {
    use nativelink_config::stores::EvictionPolicy;
    use nativelink_macro::nativelink_test;
    use pretty_assertions::assert_eq;

    use std::sync::Arc;

    use super::{EvictingMap, EvictionItem, LenEntry, Residence, UnlinkReport};
    use crate::instant_wrapper::MockInstantWrapped;

    #[derive(Clone, Debug)]
    struct TestEntry(u64, Arc<Residence>);

    impl TestEntry {
        fn new(size: u64) -> Self {
            Self(size, Arc::new(Residence::new(UnlinkReport::AtDrop, size)))
        }
    }

    impl PartialEq for TestEntry {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }

    impl Eq for TestEntry {}

    impl LenEntry for TestEntry {
        fn len(&self) -> u64 {
            self.0
        }
        fn residence(&self) -> &Residence {
            &self.1
        }
        fn is_empty(&self) -> bool {
            self.0 == 0
        }
    }

    #[nativelink_test("crate")]
    async fn observed_cleanup_reports_callback_before_wait_and_unref_after_release() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let (stage_tx, mut stage_rx) = tokio::sync::mpsc::unbounded_channel();
        let cleanup = super::InsertCleanup {
            items_to_unref: vec![TestEntry::new(3), TestEntry::new(4)],
            removal_futures: vec![Box::pin(async move {
                release_rx.await.unwrap();
            })],
        };
        let task = tokio::spawn(async move {
            cleanup
                .run_observed(|stage, count| stage_tx.send((stage, count)).unwrap())
                .await
        });
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), stage_rx.recv())
                .await
                .unwrap(),
            Some(("callbacks", 1))
        );
        assert!(
            stage_rx.try_recv().is_err(),
            "unrefs cannot start before callback release"
        );
        release_tx.send(()).unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), stage_rx.recv())
                .await
                .unwrap(),
            Some(("unrefs", 2))
        );
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), stage_rx.recv())
                .await
                .unwrap(),
            Some(("unrefs", 1))
        );
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap(),
            Some(TestEntry::new(3))
        );
    }

    /// A batch existence check (`has()` → `sizes_for_keys`) over resident
    /// keys, run while the map is pinned one entry over `max_count` by a
    /// leased entry, must evict at most the genuine overage — never every
    /// queried key.
    ///
    /// The bug: `sizes_for_keys` snapshotted `lru.len()` once for the whole
    /// batch and re-used that stale value in `should_evict` for every key.
    /// After the first queried entry was reaped (bringing the map back to
    /// `max_count`), every remaining queried key still saw the stale
    /// over-count and was popped too. A plain `has()` batch would then
    /// destroy all N resident blobs and report them all missing.
    ///
    /// White-box: the pinning entry is planted with a raw leased `State::put`
    /// (no eviction pass), modeling the window in which an action-input lease
    /// holds the map over its count limit while unleased blobs stay resident.
    #[nativelink_test("crate")]
    async fn size_check_batch_evicts_at_most_the_overage() {
        let map = EvictingMap::<String, String, TestEntry, MockInstantWrapped>::new(
            &EvictionPolicy {
                max_bytes: 0,
                evict_bytes: 0,
                max_seconds: 0,
                max_count: 3,
            },
            MockInstantWrapped::default(),
        );

        map.insert("k1".to_string(), TestEntry::new(10)).await;
        map.insert("k2".to_string(), TestEntry::new(20)).await;
        map.insert("k3".to_string(), TestEntry::new(30)).await;

        // Pin the map one over `max_count` with a leased entry, bypassing the
        // insert-time eviction pass exactly as an already-held lease does.
        {
            let mut state = map.state.lock();
            state.lease("pinned".to_string());
            let replaced = state.put(
                &"pinned".to_string(),
                EvictionItem {
                    seconds_since_anchor: 0,
                    data: TestEntry::new(1),
                },
            );
            assert!(replaced.is_none());
            state.sum_store_size += 1;
        }
        assert_eq!(map.len_for_test(), 4);

        let keys = ["k1".to_string(), "k2".to_string(), "k3".to_string()];
        let mut results = [None, None, None];
        map.sizes_for_keys(keys.iter(), &mut results[..], false)
            .await;

        // The overage is a single entry, so at most the first queried key may
        // be reaped. The rest of the batch must stay resident and report size.
        assert_eq!(
            results[1],
            Some(20),
            "k2 must survive a batch size check: {results:?}"
        );
        assert_eq!(
            results[2],
            Some(30),
            "k3 must survive a batch size check: {results:?}"
        );
        assert_eq!(
            map.len_for_test(),
            3,
            "only the genuine overage may be evicted by a size query"
        );
        assert_eq!(map.size_for_key(&"k2".to_string()).await, Some(20));
        assert_eq!(map.size_for_key(&"k3".to_string()).await, Some(30));
    }
}
