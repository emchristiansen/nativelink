// Copyright 2024-2025 Trace Machina, Inc. All rights reserved.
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

use core::borrow::BorrowMut;
use core::cmp::{max, min};
use core::ops::Range;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::{FutureExt, join, try_join};
use nativelink_config::stores::{FastSlowSpec, StoreDirection};
use nativelink_error::{Code, Error, ErrorContext, ResultExt, make_err};
use nativelink_metric::MetricsComponent;
use nativelink_proto::build::bazel::remote::execution::v2::Directory;
use nativelink_util::buf_channel::{
    DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::digest_hasher::{DigestHasherFunc, digest_hasher_func_from_context};
use nativelink_util::health_utils::{HealthStatusIndicator, default_health_status_indicator};
use nativelink_util::metrics::{record_store_tier_io, record_store_tier_read};
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, StoreOptimizations, UploadSizeInfo,
    slow_update_store_with_file,
};
use nativelink_util::{background_spawn, fs};
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use tracing::{debug, info, trace, warn};

use crate::constants::{SLOW_TOUCH_INTERVAL, SLOW_TOUCH_MAX_KEYS_PER_BATCH};
use crate::filesystem_store::{FileEntry, FilesystemStore};

// TODO(palfrey) This store needs to be evaluated for more efficient memory usage,
// there are many copies happening internally.

type Loader = Arc<OnceCell<()>>;
type MaybeSize = Option<u64>;

// Direct mapping bounds the number of decoded messages without a shared LRU lock.
// A collision replaces a slot, never the full digest comparison.
#[derive(Debug, Default)]
struct DirectorySlot {
    decoded: Option<(DigestInfo, Arc<Directory>)>,
    reading: Weak<DirectoryRead>,
}

#[derive(Debug)]
struct DirectoryRead {
    digest: DigestInfo,
    function: DigestHasherFunc,
    result: OnceCell<Result<Arc<Directory>, Error>>,
}

impl DirectorySlot {
    // Join only an unfinished read.
    // A slow waiter can keep a completed result alive after the CAS file is gone.
    fn read(&mut self, digest: DigestInfo, function: DigestHasherFunc) -> Arc<DirectoryRead> {
        if let Some(read) = self.reading.upgrade()
            && read.digest == digest
            && read.function == function
            && !read.result.initialized()
        {
            return read;
        }
        let read = Arc::new(DirectoryRead {
            digest,
            function,
            result: OnceCell::new(),
        });
        self.reading = Arc::downgrade(&read);
        read
    }
}
/// Which way [`FastSlowStore::input_directory_traced`] produced a Directory.
/// Measurement only: the worker sums the time of each way per action, and
/// nothing decides anything by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputDirectoryPath {
    /// A decoded Directory held in its slot, whose fast-tier file still checked out.
    CacheHit,
    /// Read and decoded by this call, the fast tier answering its first read.
    DecodeFast,
    /// Read and decoded by this call, the fast tier missing it on the first
    /// read, so the bytes came from the slow tier (a fill of the fast tier,
    /// whether led by this call or another reader of the same blob).
    FillSlow,
    /// Waited on another caller's in-flight read of the same Directory
    /// through the shared slot, and took its result.
    Joined,
}

impl InputDirectoryPath {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CacheHit => "cache_hit",
            Self::DecodeFast => "decode_fast",
            Self::FillSlow => "fill_slow",
            Self::Joined => "joined",
        }
    }
}

/// Whether the first fast-tier read made while it is in scope was served by
/// the fast tier. Scoped by [`FastSlowStore::input_directory_traced`] around
/// one decode; the first answer wins, so a nested fast-slow store's reads
/// (it runs on the same task) and post-fill rereads do not overwrite it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstFastTierRead {
    Hit,
    Miss,
}

tokio::task_local! {
    static FIRST_FAST_TIER_READ: core::cell::Cell<Option<FirstFastTierRead>>;
}

fn note_fast_tier_read(read: FirstFastTierRead) {
    let _ = FIRST_FAST_TIER_READ.try_with(|first| {
        if first.get().is_none() {
            first.set(Some(read));
        }
    });
}

const DIRECTORY_SLOTS: usize = 16384;
const MAX_CACHED_DIRECTORY_BYTES: u64 = 4096;

struct DirectoryCheck {
    path: OsString,
    size: u64,
    reply: tokio::sync::oneshot::Sender<bool>,
}

// Only the scheduled blocking task owns the batch, so dropping that task
// also closes the replies and sends the readers through normal CAS recovery.
struct DirectoryBatch(Mutex<Option<Vec<DirectoryCheck>>>);

#[derive(Debug, Default)]
struct DirectoryChecks {
    pending: Mutex<Weak<DirectoryBatch>>,
}

impl DirectoryChecks {
    // Submit the first check immediately.
    // Checks arriving before its blocking thread starts can use the same dispatch.
    fn enqueue(&self, check: DirectoryCheck) -> Option<Arc<DirectoryBatch>> {
        let mut pending = self.pending.lock();
        if let Some(batch) = pending.upgrade()
            && let Some(checks) = batch.0.lock().as_mut()
        {
            checks.push(check);
            return None;
        }
        let batch = Arc::new(DirectoryBatch(Mutex::new(Some(vec![check]))));
        *pending = Arc::downgrade(&batch);
        Some(batch)
    }

    fn run(batch: Arc<DirectoryBatch>) {
        let checks = batch.0.lock().take().expect("one dispatch per batch");
        for check in checks {
            if !check.reply.is_closed() {
                let valid = std::fs::metadata(check.path)
                    .is_ok_and(|meta| meta.is_file() && meta.len() == check.size);
                let _ = check.reply.send(valid);
            }
        }
    }

    async fn validate(&self, path: OsString, size: u64) -> Result<bool, Error> {
        let permit = fs::get_permit().await?;
        let (reply, result) = tokio::sync::oneshot::channel();
        if let Some(batch) = self.enqueue(DirectoryCheck { path, size, reply }) {
            nativelink_util::background_spawn_blocking!("check_input_directories", move || {
                let _permit = permit;
                Self::run(batch);
            });
        } else {
            drop(permit);
        }
        Ok(result.await.unwrap_or(false))
    }
}

// TODO(palfrey) We should consider copying the data in the background to allow the
// client to hang up while the data is buffered. An alternative is to possibly make a
// "BufferedStore" that could be placed on the "slow" store that would hang up early
// if data is in the buffer.
#[derive(Debug, MetricsComponent)]
pub struct FastSlowStore {
    #[metric(group = "fast_store")]
    fast_store: Store,
    fast_direction: StoreDirection,
    #[metric(group = "slow_store")]
    slow_store: Store,
    slow_direction: StoreDirection,
    /// See [`FastSlowSpec::bypass_dedup_threshold_bytes`].
    bypass_dedup_threshold_bytes: u64,
    weak_self: Weak<Self>,
    #[metric]
    metrics: FastSlowStoreMetrics,
    // De-duplicate requests for the fast store, only the first streams, others
    // are blocked.  This may feel like it's causing a slow down of tasks, but
    // actually it's faster because we're not downloading the file multiple
    // times are doing loads of duplicate IO.
    populating_digests: Mutex<HashMap<StoreKey<'static>, Loader>>,
    // Tracks keys whose slow-store write is currently in flight, along with
    // the best-known size. Consulted by `has_with_results` so that a
    // concurrent writer that has not yet finished pushing to the slow store
    // is still visible to a concurrent existence check, preventing redundant
    // duplicate uploads of the same blob. One slot per key: a second writer
    // of the same key replaces the entry, and the earlier write, though
    // still running, is no longer visible here — at worst a duplicate
    // upload, never a wrong answer.
    in_flight_slow_writes: Mutex<HashMap<StoreKey<'static>, Arc<InFlightSlowWrite>>>,
    /// See [`FastSlowSpec::has_slow_write_wait_timeout_s`]. `None` (the `0`
    /// default) waits indefinitely: the deadline is opt-in.
    has_slow_write_wait_timeout: Option<Duration>,
    /// See [`FastSlowSpec::leader_inactivity_timeout_s`]. `None` never
    /// times a fill out.
    leader_inactivity_timeout: Option<Duration>,
    /// Keys whose slow-tier entry a fast-tier hit marked as used recently;
    /// see [`Self::touch_slow_store`].
    slow_touches: Mutex<SlowTouchWindows>,
    directories: OnceLock<Box<[Mutex<DirectorySlot>]>>,
    directory_checks: DirectoryChecks,
    /// When a cache tier's error was last logged, in ms since `start`.
    last_cache_warning_ms: AtomicU64,
    /// Until when the cache tier is skipped after an error, in ms since
    /// `start`; 0 when it is not.
    cache_skipped_until_ms: AtomicU64,
    /// Waits over [`CACHE_WAIT`] since the cache last answered a call, and
    /// when the first of them was, in ms since `start`.
    cache_slow_streak: AtomicU64,
    cache_slow_streak_since_ms: AtomicU64,
    start: tokio::time::Instant,
}

/// A cache tier's errors are logged at most once in this long.
const CACHE_WARNING_INTERVAL: Duration = Duration::from_secs(10);

/// After a cache tier fails, it is skipped for this long: a hung or
/// refusing cache would otherwise slow every read and write behind it, and
/// a full `noeviction` server would take a write it refuses every time.
const CACHE_COOL_OFF: Duration = Duration::from_secs(10);

/// How long a read or write waits on a cache tier at a time: its `has`, each
/// chunk of its read, each chunk sent to it, and its commit once the slow
/// tier is done. A cache that hangs rather than fails would otherwise hold
/// everything behind it for its own timeouts and retries.
const CACHE_WAIT: Duration = Duration::from_secs(2);

/// A busy cache (a Redis whose client permits are all held by transfers
/// paced by slow clients) still answers some calls; a hung one (behind a
/// silent partition) answers none. This many waits over [`CACHE_WAIT`] with no
/// call answered between them, within [`CACHE_SLOW_WINDOW`], start the
/// cool-off. Five is past what one stalled transfer or a short burst of busy
/// calls causes, and a hung cache reaches it within one wait under load, or
/// within five waits (10 s) for a single caller, which the window allows.
const CACHE_SLOW_STREAK: u64 = 5;

/// How long a streak of slow waits may take to count, the same as the
/// cool-off it starts: older waits are history, not a hung cache.
const CACHE_SLOW_WINDOW: Duration = CACHE_COOL_OFF;

/// What a wait over [`CACHE_WAIT`] fails with.
const CACHE_SLOW: &str = "The cache tier did not answer in time";

/// `call` to a cache tier, failed when it takes longer than [`CACHE_WAIT`].
async fn bounded<T>(cache: bool, call: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    if !cache {
        return call.await;
    }
    tokio::time::timeout(CACHE_WAIT, call)
        .await
        .unwrap_or_else(|_| Err(cache_slow()))
}

fn cache_slow() -> Error {
    make_err!(Code::DeadlineExceeded, "{CACHE_SLOW}")
}

/// Whether `err` is a cache tier taking longer than [`CACHE_WAIT`], not
/// failing.
fn cache_was_slow(err: &Error) -> bool {
    err.messages.iter().any(|message| message == CACHE_SLOW)
}

/// Runs `rest` and the fast tier's side of a fill or write together. Over a
/// cache tier, once `rest` is done the cache gets [`CACHE_WAIT`] more, so a
/// hung cache cannot hold up what the slow tier has finished.
async fn join_fast<R, F>(
    cache: bool,
    rest: impl Future<Output = R>,
    fast: impl Future<Output = Result<F, Error>>,
) -> (R, Result<F, Error>) {
    // Boxed, as is the cache read: stores nest deeply, and an unoptimized
    // build keeps copies of each inner future in the frames that await it.
    if !cache {
        return Box::pin(async { join!(rest, fast) }).await;
    }
    Box::pin(join_cache(rest, fast)).await
}

async fn join_cache<R, F>(
    rest: impl Future<Output = R>,
    fast: impl Future<Output = Result<F, Error>>,
) -> (R, Result<F, Error>) {
    tokio::pin!(rest, fast);
    let mut fast_res = None;
    let rest_res = loop {
        tokio::select! {
            res = &mut fast, if fast_res.is_none() => fast_res = Some(res),
            res = &mut rest => break res,
        }
    };
    let fast_res = match fast_res {
        Some(res) => res,
        None => bounded(true, fast).await,
    };
    (rest_res, fast_res)
}

/// One slow-store write in flight. `has()` waiters wait on `size` for as
/// long as the WRITE has been in flight (not per call), so a wedged writer
/// delays existence checks of its key at most once; afterwards they report
/// the key missing immediately.
#[derive(Debug)]
struct InFlightSlowWrite {
    registered_at: tokio::time::Instant,
    /// Set by whichever waiter first gives up on this write, so a wedged
    /// writer is logged and counted once rather than per existence check.
    gave_up_reported: AtomicBool,
    size: Arc<tokio::sync::Mutex<MaybeSize>>,
}

impl InFlightSlowWrite {
    /// Records that a waiter gave up on this write, once per write.
    fn report_gave_up(
        &self,
        metrics: &FastSlowStoreMetrics,
        key: &StoreKey<'_>,
        wait_timeout: Duration,
    ) {
        if !self.gave_up_reported.swap(true, Ordering::Relaxed) {
            metrics
                .has_in_flight_wait_timeouts
                .fetch_add(1, Ordering::Relaxed);
            warn!(
                %key,
                timeout_secs = wait_timeout.as_secs(),
                "has() gave up waiting on an in-flight slow write; reporting the key missing until the write resolves"
            );
        }
    }
}

/// Activity signal shared between a fill's transfer loop and the inactivity
/// watchdog in `populate_and_maybe_stream`. Allocated only when
/// `leader_inactivity_timeout` is set, so the default path pays nothing.
#[derive(Debug, Default)]
struct FillActivity {
    /// Bumped whenever the fill observably moves: a chunk pulled off the
    /// slow stream, or a chunk delivered to the fast tier and the reader.
    ticks: AtomicU64,
    /// Set once the slow stream has delivered EOF and every in-range byte
    /// has been handed on. What remains after that (the fast tier's commit,
    /// the reader's EOF) is local work, so the watchdog stands down instead
    /// of killing a completed transfer during a slow commit. It also covers
    /// a zero-byte blob, whose fill never ticks at all.
    transfer_complete: AtomicBool,
}

// This guard ensures that the populating_digests is cleared even if the future
// is dropped, it is cancel safe.
struct LoaderGuard<'a> {
    weak_store: Weak<FastSlowStore>,
    key: StoreKey<'a>,
    loader: Option<Loader>,
    is_leader: bool,
}

impl LoaderGuard<'_> {
    async fn get_or_try_init<E, F, Fut>(&self, f: F) -> Result<(), E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(), E>>,
    {
        if let Some(loader) = &self.loader {
            loader.get_or_try_init(f).await.map(|&()| ())
        } else {
            // This is impossible, but we do it anyway.
            f().await
        }
    }
}

/// Removes `key`'s entry from `map` only when it still holds `own` (by Arc
/// identity) and `should_remove` agrees, all under one lock. The dedup
/// guards share it so that no drop ever removes a successor's live entry: a
/// later writer or loader of the same key replaces the map slot, and the
/// earlier guard's drop must leave that replacement alone.
///
/// `own` is consumed and dropped INSIDE the locked section, before
/// `should_remove` runs, so a predicate reading `Arc::strong_count` sees a
/// count serialized with every other guard's drop: two guards dropping
/// concurrently cannot both observe each other's still-undropped clone and
/// both leave the entry behind.
fn remove_map_entry_if_own<K: Eq + core::hash::Hash, V>(
    map: &Mutex<HashMap<K, Arc<V>>>,
    key: K,
    own: Arc<V>,
    should_remove: impl FnOnce(&Arc<V>) -> bool,
) {
    let mut guard = map.lock();
    if let std::collections::hash_map::Entry::Occupied(occupied_entry) = guard.entry(key) {
        let is_own = Arc::ptr_eq(occupied_entry.get(), &own);
        drop(own);
        if is_own && should_remove(occupied_entry.get()) {
            occupied_entry.remove();
        }
    }
}

/// Cancel-safe RAII guard that removes an entry from
/// `FastSlowStore::in_flight_slow_writes` when dropped. This ensures the
/// map does not leak entries if the surrounding `update()` future is
/// cancelled before the slow-store write completes.
struct InFlightSlowWriteGuard {
    weak_store: Weak<FastSlowStore>,
    key: Option<StoreKey<'static>>,
    entry: Arc<InFlightSlowWrite>,
    write_complete_guard: tokio::sync::OwnedMutexGuard<MaybeSize>,
}

impl InFlightSlowWriteGuard {
    fn complete(mut self, size: MaybeSize) {
        *self.write_complete_guard = size;
    }
}

impl Drop for InFlightSlowWriteGuard {
    fn drop(&mut self) {
        let Some(store) = self.weak_store.upgrade() else {
            return;
        };
        let Some(key) = self.key.take() else {
            return;
        };
        // A re-upload after `has` reported the key missing at the wait
        // timeout replaces this writer's entry; unconditional removal once
        // the entry is confirmed ours, since waiters hold their own clones
        // (which is also why the count-blind predicate ignores the extra
        // clone this guard still holds in its field).
        remove_map_entry_if_own(
            &store.in_flight_slow_writes,
            key,
            self.entry.clone(),
            |_| true,
        );
    }
}

impl Drop for LoaderGuard<'_> {
    fn drop(&mut self) {
        let Some(store) = self.weak_store.upgrade() else {
            // The store has already gone away, nothing to remove from.
            return;
        };
        let Some(loader) = self.loader.take() else {
            // This should never happen, but we do it to be safe.
            return;
        };

        remove_map_entry_if_own(
            &store.populating_digests,
            self.key.borrow().into_owned(),
            loader,
            // Our own clone was dropped under the map lock just before this
            // runs, so a count of 1 means the map is the only holder left:
            // no follower still waits on the loader, and it can go.
            |entry| Arc::strong_count(entry) == 1,
        );
    }
}

/// Rate limiter for [`FastSlowStore::touch_slow_store`]: the keys touched in
/// the current interval and in the one before it. A key in either is not
/// touched again, so a busy key is touched once every one to two intervals.
/// Rotating whole sets keeps the memory bounded by the distinct keys hit in
/// two intervals, with no per-key timestamps to sweep.
#[derive(Debug)]
struct SlowTouchWindows {
    started: tokio::time::Instant,
    current: HashSet<StoreKey<'static>>,
    previous: HashSet<StoreKey<'static>>,
}

impl SlowTouchWindows {
    fn new() -> Self {
        Self {
            started: tokio::time::Instant::now(),
            current: HashSet::new(),
            previous: HashSet::new(),
        }
    }

    /// Returns the keys that are due a touch, owned so a background task can
    /// send them, and records them as touched.
    fn take_due<'a>(
        &mut self,
        keys: impl IntoIterator<Item = StoreKey<'a>>,
    ) -> Vec<StoreKey<'static>> {
        let elapsed = self.started.elapsed();
        if elapsed >= SLOW_TOUCH_INTERVAL * 2 {
            self.current.clear();
            self.previous.clear();
            self.started = tokio::time::Instant::now();
        } else if elapsed >= SLOW_TOUCH_INTERVAL {
            self.previous = core::mem::take(&mut self.current);
            self.started = tokio::time::Instant::now();
        }
        keys.into_iter()
            .map(StoreKey::into_owned)
            .filter(|owned| !self.previous.contains(owned) && self.current.insert(owned.clone()))
            .collect()
    }
}

impl FastSlowStore {
    pub fn new(spec: &FastSlowSpec, fast_store: Store, slow_store: Store) -> Arc<Self> {
        Arc::new_cyclic(|weak_self| Self {
            fast_store,
            fast_direction: spec.fast_direction,
            slow_store,
            slow_direction: spec.slow_direction,
            // 0 (default) disables the bypass entirely (always dedup).
            bypass_dedup_threshold_bytes: spec.bypass_dedup_threshold_bytes,
            weak_self: weak_self.clone(),
            metrics: FastSlowStoreMetrics::default(),
            populating_digests: Mutex::new(HashMap::new()),
            in_flight_slow_writes: Mutex::new(HashMap::new()),
            has_slow_write_wait_timeout: (spec.has_slow_write_wait_timeout_s > 0)
                .then(|| Duration::from_secs(spec.has_slow_write_wait_timeout_s as u64)),
            leader_inactivity_timeout: (spec.leader_inactivity_timeout_s > 0)
                .then(|| Duration::from_secs(spec.leader_inactivity_timeout_s as u64)),
            slow_touches: Mutex::new(SlowTouchWindows::new()),
            directories: OnceLock::new(),
            directory_checks: DirectoryChecks::default(),
            last_cache_warning_ms: AtomicU64::new(0),
            cache_skipped_until_ms: AtomicU64::new(0),
            cache_slow_streak: AtomicU64::new(0),
            cache_slow_streak_since_ms: AtomicU64::new(0),
            start: tokio::time::Instant::now(),
        })
    }

    /// Reuse only immutable CAS metadata, never destinations or mount decisions.
    /// A fast-tier presence check refreshes the LRU and disk atime on every hit.
    /// Expiry, eviction or a failed check sends the reader through normal CAS recovery.
    pub async fn input_directory(&self, digest: DigestInfo) -> Result<Arc<Directory>, Error> {
        self.input_directory_traced(digest)
            .await
            .map(|(directory, _)| directory)
    }

    /// [`Self::input_directory`], also saying which way the Directory was
    /// produced. The work done is the same; only the report is added.
    pub async fn input_directory_traced(
        &self,
        digest: DigestInfo,
    ) -> Result<(Arc<Directory>, InputDirectoryPath), Error> {
        let Some(store) = self
            .fast_store
            .downcast_ref::<FilesystemStore>(Some(digest.into()))
        else {
            return self.decode_directory_traced(digest, None).await;
        };
        let slots = self
            .directories
            .get_or_init(|| (0..DIRECTORY_SLOTS).map(|_| Mutex::default()).collect());
        let hash = digest.packed_hash();
        let slot = &slots[usize::from(u16::from_le_bytes([hash[0], hash[1]])) % DIRECTORY_SLOTS];
        let retain = (digest.size_bytes() <= MAX_CACHED_DIRECTORY_BYTES).then_some(slot);
        if let Some(slot) = retain {
            let cached = slot
                .lock()
                .decoded
                .as_ref()
                .and_then(|(key, dir)| (*key == digest).then(|| Arc::clone(dir)));
            if let Some(dir) = cached
                && matches!(self.fast_store.has(digest).await, Ok(Some(size)) if size == digest.size_bytes())
                // The index can outlive the file.
                // Fall through to the normal read on failure so ENOENT retires only the stale generation.
                && let Ok(entry) = store.get_file_entry_for_digest(&digest).await
                && matches!(entry.get_file_path_locked(|path| self.directory_checks.validate(path, digest.size_bytes())).await, Ok(true))
            {
                self.touch_slow_store([digest.into()]);
                return Ok((dir, InputDirectoryPath::CacheHit));
            }
        }
        // A filesystem fill already shares the slow download, but each follower
        // would then reopen and decode the same directory from the fast tier.
        // Leave nonlocal reads in their original request context.
        if self
            .slow_store
            .downcast_ref::<FilesystemStore>(Some(digest.into()))
            .is_none()
        {
            return self.decode_directory_traced(digest, retain).await;
        }
        let read = slot.lock().read(digest, digest_hasher_func_from_context());
        // Set only when this call's own initializer ran; a reader that took
        // another's result leaves it empty. A `OnceLock` rather than a `Cell`
        // so the future stays `Send`.
        let led: OnceLock<InputDirectoryPath> = OnceLock::new();
        // Cancellation hands initialization to a waiting reader.
        // The slot itself owns no result or task once the readers leave.
        let directory = read
            .result
            .get_or_init(|| async {
                let decoded = self.decode_directory_traced(digest, retain).await;
                decoded.map(|(directory, path)| {
                    let _ = led.set(path);
                    directory
                })
            })
            .await
            .clone()?;
        Ok((
            directory,
            led.get().copied().unwrap_or(InputDirectoryPath::Joined),
        ))
    }

    /// [`Self::decode_directory`], saying whether the fast tier answered its
    /// first read. Every fast-slow read tries the fast tier first, so a
    /// successful read always leaves an answer; none is read as a slow fill.
    async fn decode_directory_traced(
        &self,
        digest: DigestInfo,
        slot: Option<&Mutex<DirectorySlot>>,
    ) -> Result<(Arc<Directory>, InputDirectoryPath), Error> {
        FIRST_FAST_TIER_READ
            .scope(core::cell::Cell::new(None), async {
                let directory = self.decode_directory(digest, slot).await?;
                let path = match FIRST_FAST_TIER_READ.with(core::cell::Cell::get) {
                    Some(FirstFastTierRead::Hit) => InputDirectoryPath::DecodeFast,
                    Some(FirstFastTierRead::Miss) | None => InputDirectoryPath::FillSlow,
                };
                Ok((directory, path))
            })
            .await
    }

    async fn decode_directory(
        &self,
        digest: DigestInfo,
        slot: Option<&Mutex<DirectorySlot>>,
    ) -> Result<Arc<Directory>, Error> {
        let (dir, size) =
            crate::ac_utils::get_size_and_decode_digest::<Directory>(self, digest).await?;
        let dir = Arc::new(dir);
        if let Some(slot) = slot
            && size == digest.size_bytes()
            && dir.files.len() + dir.directories.len() + dir.symlinks.len() <= 64
        {
            slot.lock().decoded = Some((digest, Arc::clone(&dir)));
        }
        Ok(dir)
    }

    fn register_in_flight_slow_write(&self, key: StoreKey<'_>) -> InFlightSlowWriteGuard {
        let owned = key.into_owned();
        let size = Arc::new(tokio::sync::Mutex::new(None));
        let write_complete_guard = size
            .clone()
            .try_lock_owned()
            .expect("Newly created mutex is locked");
        let entry = Arc::new(InFlightSlowWrite {
            registered_at: tokio::time::Instant::now(),
            gave_up_reported: AtomicBool::new(false),
            size,
        });
        self.in_flight_slow_writes
            .lock()
            .insert(owned.borrow().into_owned(), entry.clone());
        InFlightSlowWriteGuard {
            weak_store: self.weak_self.clone(),
            key: Some(owned),
            entry,
            write_complete_guard,
        }
    }

    /// Digest size in bytes, or `None` for non-digest keys.
    const fn digest_size_bytes(key: &StoreKey<'_>) -> Option<u64> {
        match key {
            StoreKey::Digest(d) => Some(d.size_bytes()),
            StoreKey::Str(_) => None,
        }
    }

    /// Whether a read should skip dedup and hit the slow store directly. A
    /// threshold of 0 disables the bypass so every read goes through dedup.
    fn should_bypass_dedup(&self, key: &StoreKey<'_>) -> bool {
        self.bypass_dedup_threshold_bytes != 0
            && Self::digest_size_bytes(key)
                .is_some_and(|size| size >= self.bypass_dedup_threshold_bytes)
    }

    pub const fn fast_store(&self) -> &Store {
        &self.fast_store
    }

    pub const fn slow_store(&self) -> &Store {
        &self.slow_store
    }

    /// Marks keys the fast tier just served as used in the slow tier too.
    ///
    /// A read answered by the fast tier never reaches the slow store, so a
    /// slow store that evicts (a filesystem CAS at its ceiling) sees a busy
    /// input as idle and evicts it first, and a later fast-tier miss or a
    /// client that reads the CAS directly then finds it gone. This sends the
    /// slow store a `has` for the keys, which a store with an evicting map
    /// answers from the map alone, promoting the entries without reading or
    /// moving any data. No new store method is needed for that.
    ///
    /// A touch is at most one `has` per key per [`SLOW_TOUCH_INTERVAL`]: the
    /// recency it buys is only needed at eviction granularity, and a remote
    /// slow store must not get a round trip for every fast-tier hit. Callers
    /// with many keys (an input tree) pass them in one call, which sends them
    /// in batches of at most [`SLOW_TOUCH_MAX_KEYS_PER_BATCH`], so no request
    /// passes a gRPC slow store's decode limit. The touch runs in the
    /// background: the read that caused it never waits on the slow store, and
    /// a failed touch is logged at warn and never fails the read.
    pub fn touch_slow_store<'a>(&self, keys: impl IntoIterator<Item = StoreKey<'a>>) {
        if self
            .slow_store
            .inner_store::<StoreKey<'_>>(None)
            .optimized_for(StoreOptimizations::NoopDownloads)
        {
            return;
        }
        let due = self.slow_touches.lock().take_due(keys);
        if due.is_empty() {
            return;
        }
        let Some(this) = self.weak_self.upgrade() else {
            return;
        };
        background_spawn!("fast_slow_store_touch_slow_store", async move {
            this.send_slow_touches(&due).await;
        });
    }

    /// Sends the slow store a `has` for `keys`, in batches of at most
    /// [`SLOW_TOUCH_MAX_KEYS_PER_BATCH`]. A failed batch is logged and the
    /// rest are still sent.
    async fn send_slow_touches(&self, keys: &[StoreKey<'static>]) {
        for batch in keys.chunks(SLOW_TOUCH_MAX_KEYS_PER_BATCH) {
            let mut results = vec![None; batch.len()];
            match self.slow_store.has_with_results(batch, &mut results).await {
                Ok(()) => {
                    self.metrics
                        .slow_store_touches
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                }
                Err(err) => warn!(
                    ?err,
                    keys = batch.len(),
                    "Touching the slow store after a fast-tier hit failed"
                ),
            }
        }
    }

    /// Returns the filesystem-backed tiers that can evict a digest.
    ///
    /// The worker's fast store is normally a `FilesystemStore`, while the slow
    /// store may be one behind a `RefStore`. `Store::downcast_ref` follows
    /// wrappers that delegate `inner_store`; transforming wrappers intentionally
    /// keep themselves visible because their digest-to-bytes mapping may differ,
    /// so they are not recursively inspected here.
    pub fn get_filesystem_stores(&self) -> Vec<Arc<FilesystemStore>> {
        let mut stores = Vec::with_capacity(2);
        for store in [&self.fast_store, &self.slow_store] {
            let Some(filesystem_store) = store
                .downcast_ref::<FilesystemStore>(None)
                .and_then(FilesystemStore::get_arc)
            else {
                continue;
            };
            if !stores
                .iter()
                .any(|existing| Arc::ptr_eq(existing, &filesystem_store))
            {
                stores.push(filesystem_store);
            }
        }
        stores
    }

    pub fn get_arc(&self) -> Option<Arc<Self>> {
        self.weak_self.upgrade()
    }

    fn get_loader<'a>(&self, key: StoreKey<'a>) -> LoaderGuard<'a> {
        // Get a single loader instance that's used to populate the fast store
        // for this digest.  If another request comes in then it's de-duplicated.
        let mut is_leader = false;
        let loader = match self
            .populating_digests
            .lock()
            .entry(key.borrow().into_owned())
        {
            std::collections::hash_map::Entry::Occupied(mut occupied_entry) => {
                if occupied_entry.get().initialized() {
                    // A finished fill's cell stays in the map while any of its
                    // earlier holders still has a clone. Handing it out would
                    // make this caller a follower of a fill that has already
                    // ended, whose key the fast store may no longer hold, and
                    // its wait would complete at once. Start a fresh fill
                    // instead: the earlier holders' guards remove only their
                    // own cell (`remove_map_entry_if_own` compares by
                    // identity), so they leave this one alone.
                    is_leader = true;
                    let fresh = Arc::new(OnceCell::new());
                    occupied_entry.insert(fresh.clone());
                    fresh
                } else {
                    occupied_entry.get().clone()
                }
            }
            std::collections::hash_map::Entry::Vacant(vacant_entry) => {
                is_leader = true;
                vacant_entry.insert(Arc::new(OnceCell::new())).clone()
            }
        };
        LoaderGuard {
            weak_store: self.weak_self.clone(),
            key,
            loader: Some(loader),
            is_leader,
        }
    }

    /// Records one inactivity-watchdog trip (metric plus WARN) and builds
    /// the error the fill fails with. `phase` names which fill phase made
    /// no progress, so the log tells a wedged existence check from a
    /// wedged transfer or commit.
    fn fill_inactivity_error(
        &self,
        key: &StoreKey<'_>,
        inactivity: Duration,
        phase: &str,
    ) -> Error {
        self.metrics
            .leader_inactivity_timeouts
            .fetch_add(1, Ordering::Relaxed);
        warn!(
            %key,
            timeout_secs = inactivity.as_secs(),
            phase,
            "Cache fill made no progress within the inactivity timeout; failing it so a new leader can take over"
        );
        make_err!(
            Code::DeadlineExceeded,
            "The cache fill for {} made no progress for {}s during {phase}",
            key.as_str(),
            inactivity.as_secs()
        )
    }

    /// Whether the fast tier holding `key` is a cache tier: its failures
    /// are misses, and the slow tier holds the data.
    fn fast_is_cache(&self, key: &StoreKey<'_>) -> bool {
        self.fast_store
            .inner_store(Some(key.borrow()))
            .optimized_for(StoreOptimizations::CacheTier)
    }

    /// A cache tier failed: counted, logged at most once per
    /// [`CACHE_WARNING_INTERVAL`], and not passed on. One that was only slow
    /// is busy, not failing (a Redis whose client permits are all held by
    /// transfers paced by slow clients): the call misses it, and the
    /// cool-off is left for errors the cache returns itself.
    fn cache_failed(&self, op: &'static str, err: &Error) {
        let now = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let cool_off_starts = if cache_was_slow(err) {
            self.slow_streak_reached(now)
        } else {
            record_store_tier_read("fast", "error");
            true
        };
        if cool_off_starts {
            let cool_off = u64::try_from(CACHE_COOL_OFF.as_millis()).unwrap_or(u64::MAX);
            self.cache_skipped_until_ms
                .store(now.saturating_add(cool_off), Ordering::Relaxed);
        }
        let last = self.last_cache_warning_ms.load(Ordering::Relaxed);
        let interval = u64::try_from(CACHE_WARNING_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        if (last == 0 || now.saturating_sub(last) >= interval)
            && self
                .last_cache_warning_ms
                .compare_exchange(last, now.max(1), Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            warn!(
                op,
                ?err,
                "The cache tier failed; serving from the slow store"
            );
        }
    }

    /// Counts a wait over [`CACHE_WAIT`]; whether it ends a streak of
    /// [`CACHE_SLOW_STREAK`] within [`CACHE_SLOW_WINDOW`].
    fn slow_streak_reached(&self, now: u64) -> bool {
        let window = u64::try_from(CACHE_SLOW_WINDOW.as_millis()).unwrap_or(u64::MAX);
        let since = self.cache_slow_streak_since_ms.load(Ordering::Relaxed);
        let streak = if self.cache_slow_streak.load(Ordering::Relaxed) == 0
            || now.saturating_sub(since) > window
        {
            self.cache_slow_streak_since_ms
                .store(now, Ordering::Relaxed);
            self.cache_slow_streak.store(1, Ordering::Relaxed);
            1
        } else {
            self.cache_slow_streak.fetch_add(1, Ordering::Relaxed) + 1
        };
        if streak < CACHE_SLOW_STREAK {
            return false;
        }
        self.cache_slow_streak.store(0, Ordering::Relaxed);
        true
    }

    /// The cache tier answered a call: it is not hung, whatever it was slow
    /// at before.
    fn cache_answered(&self) {
        self.cache_slow_streak.store(0, Ordering::Relaxed);
    }

    /// Whether the cache tier is being skipped after an error.
    fn cache_skipped(&self) -> bool {
        let now = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        now < self.cache_skipped_until_ms.load(Ordering::Relaxed)
    }

    /// Reads from the cache tier through a channel of its own, so each wait
    /// on the cache is bounded by [`CACHE_WAIT`] and a wait on the reader is
    /// not. `Err` when the cache failed or hung, `Ok(Err)` when the reader
    /// did.
    async fn read_cache(
        &self,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<Result<(), Error>, Error> {
        let (tx, mut rx) = make_buf_channel_pair();
        // `tx` goes with the read, so a read that fails ends the channel at
        // once.
        let read = async move {
            let mut tx = tx;
            self.fast_store.get_part(key, &mut tx, offset, length).await
        };
        let forward = async {
            loop {
                let chunk = bounded(true, rx.recv()).await?;
                if chunk.is_empty() {
                    return Ok(writer.send_eof());
                }
                if let Err(err) = writer.send(chunk).await {
                    return Ok(Err(err));
                }
            }
        };
        // What the cache sent before it failed still reaches the reader, as
        // when it wrote to the reader itself; a hung cache is dropped.
        tokio::pin!(read, forward);
        let mut read_res = None;
        let forward_res = loop {
            tokio::select! {
                res = &mut read, if read_res.is_none() => read_res = Some(res),
                res = &mut forward => break res,
            }
        };
        match read_res {
            Some(Err(err)) => Err(err),
            _ => forward_res,
        }
    }

    // Callers box this future: it is large, and an unoptimized build keeps
    // copies of it in each frame that awaits it.
    async fn populate_and_maybe_stream(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        maybe_writer: Option<&mut DropCloserWriteHalf>,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        // A `NotFound` for a digest key carries the digest as typed
        // context, so the worker can report it as the missing input and the
        // client re-uploads exactly that blob; see `ErrorContext`.
        fn name_missing_digest(err: Error, key: &StoreKey<'_>) -> Error {
            if let StoreKey::Digest(d) = key {
                // The digest function of the active request, so a BLAKE3
                // digest is not reported as if it were SHA256.
                err.with_context(ErrorContext::MissingDigest {
                    hash: d.packed_hash().to_string(),
                    size: d.size_bytes().try_into().unwrap_or(i64::MAX),
                    digest_function: digest_hasher_func_from_context()
                        .resource_name_segment()
                        .map(str::to_string),
                })
            } else {
                err
            }
        }
        let slow_inner_store = self.slow_store.inner_store(Some(key.borrow()));
        let reader_stream_size = if slow_inner_store
            .optimized_for(StoreOptimizations::LazyExistenceOnSync)
        {
            trace!(
                %key,
                store_name = %slow_inner_store.get_name(),
                "Skipping .has() check due to LazyExistenceOnSync optimization"
            );
            // The length is unknown without the skipped `.has()`, but the
            // slow store could not have held anything larger than its limit.
            // A digest's size is no substitute: an AC value's length differs
            // from its key's.
            UploadSizeInfo::MaxSize(slow_inner_store.max_upload_size())
        } else {
            // The sizing `has()` is the fill's first remote call, issued
            // before the transfer (and its watchdog) exists, so a backend
            // that wedges the existence check instead of the read would
            // otherwise pin the fill forever. There is no progress to
            // measure on a point query: one full inactivity window is the
            // bound.
            let has_fut = self.slow_store.has(key.borrow());
            let maybe_len = match self.leader_inactivity_timeout {
                None => has_fut.await,
                Some(inactivity) => match tokio::time::timeout(inactivity, has_fut).await {
                    Ok(result) => result,
                    Err(_elapsed) => {
                        return Err(self.fill_inactivity_error(
                            &key,
                            inactivity,
                            "the slow store's sizing has()",
                        ));
                    }
                },
            };
            UploadSizeInfo::ExactSize(maybe_len
                    .err_tip(|| "Failed to run has() on slow store")?
                    .ok_or_else(|| {
                        name_missing_digest(
                            make_err!(
                                Code::NotFound,
                                "Object {} not found in either fast or slow store, \
                                    or the slow store considers it expired (consider_expired_after_s). \
                                    If using multiple workers, ensure all workers share the same CAS storage path.",
                                key.as_str()
                            ),
                            &key,
                        )
                    })?
            )
        };

        let send_range = offset..length.map_or(u64::MAX, |length| length + offset);
        let mut bytes_received: u64 = 0;
        let mut counted_hit = false;

        // Read by the inactivity watchdog below to tell a slow transfer from
        // a wedged one. Allocated only when the watchdog is armed.
        let fill_activity = self
            .leader_inactivity_timeout
            .map(|_| Arc::new(FillActivity::default()));
        let data_stream_activity = fill_activity.clone();
        let (mut fast_tx, fast_rx) = make_buf_channel_pair();
        let (slow_tx, mut slow_rx) = make_buf_channel_pair();
        let cache = self.fast_is_cache(&key);
        // The fill gave up on a slow cache: what its side then fails with is
        // that, not the cache failing.
        let fast_slow = AtomicBool::new(false);
        let fast_slow_ref = &fast_slow;
        let data_stream_fut = async move {
            let mut maybe_writer_pin = maybe_writer.map(Pin::new);
            // A cache tier that failed takes no more of the fill.
            let mut fast_gone = false;
            loop {
                let output_buf = slow_rx
                    .recv()
                    .await
                    .err_tip(|| "Failed to read data data buffer from slow store")?;
                if output_buf.is_empty() {
                    reader_stream_size
                        .validate_size(bytes_received)
                        .map_err(|mut err| {
                            err.code = Code::DataLoss;
                            err.append("Slow store ended before the cache fill was complete")
                        })?;
                    if let Some(activity) = &data_stream_activity {
                        activity.transfer_complete.store(true, Ordering::Release);
                    }
                    // Write out our EOF.
                    // We are dropped as soon as we send_eof to writer_pin, so
                    // we wait until we've finished all of our joins to do that.
                    let fast_res = if fast_gone {
                        Ok(())
                    } else {
                        fast_tx.send_eof()
                    };
                    return Ok::<_, Error>((fast_res, maybe_writer_pin));
                }

                if !counted_hit {
                    self.metrics
                        .slow_store_hit_count
                        .fetch_add(1, Ordering::Acquire);
                    record_store_tier_read("slow", "hit");
                    counted_hit = true;
                }

                let output_buf_len = u64::try_from(output_buf.len())
                    .err_tip(|| "Could not output_buf.len() to u64")?;
                self.metrics
                    .slow_store_downloaded_bytes
                    .fetch_add(output_buf_len, Ordering::Acquire);
                record_store_tier_io("slow", "read", output_buf_len);

                let writer_fut = Self::calculate_range(
                    &(bytes_received..bytes_received + output_buf_len),
                    &send_range,
                )?
                .zip(maybe_writer_pin.as_mut())
                .map_or_else(
                    || futures::future::ready(Ok(())).left_future(),
                    |(range, writer_pin)| writer_pin.send(output_buf.slice(range)).right_future(),
                );

                bytes_received += output_buf_len;
                if let Some(activity) = &data_stream_activity {
                    activity.ticks.fetch_add(1, Ordering::Release);
                }

                let fast_fut = if fast_gone {
                    futures::future::ready(Ok(())).left_future()
                } else {
                    bounded(cache, fast_tx.send(output_buf)).right_future()
                };
                let (fast_tx_res, writer_res) = join!(fast_fut, writer_fut);
                if let Err(err) = fast_tx_res {
                    if !cache {
                        return Err(err.append("Failed to write to fast store in fast_slow store"));
                    }
                    self.cache_failed("fill", &err);
                    fast_slow_ref.store(cache_was_slow(&err), Ordering::Relaxed);
                    fast_gone = true;
                }
                writer_res.err_tip(|| "Failed to write result to writer in fast_slow store")?;
                if let Some(activity) = &data_stream_activity {
                    // Delivery completing is progress too: without this tick
                    // the final chunk's consumption by the fast tier and the
                    // reader would run on a dead clock.
                    activity.ticks.fetch_add(1, Ordering::Release);
                }
            }
        };

        let slow_store_fut = self.slow_store.get(key.borrow(), slow_tx);
        let fast_store_fut = self
            .fast_store
            .update(key.borrow(), fast_rx, reader_stream_size);

        // The fill fails once no byte has moved for the inactivity timeout:
        // dropping the joined future tears down all three sides at once, so
        // a wedged slow read cannot pin the fill (and every follower waiting
        // on it) forever. Progress resets the clock, so a slow but moving
        // multi-gigabyte transfer is never cut; a whole-transfer deadline
        // would be wrong here for exactly that reason. Once the transfer
        // itself completes, only the fast tier's commit remains: it gets one
        // further full window — grace for a slow local sync that must not
        // cost a completed transfer, still a bound when the fast tier is a
        // remote store whose commit can wedge.
        let joined_fut = async {
            let ((data_stream_res, slow_res), fast_res) = join_fast(
                cache,
                async { join!(data_stream_fut, slow_store_fut) },
                fast_store_fut,
            )
            .await;
            (data_stream_res, slow_res, fast_res)
        };
        let (data_stream_res, slow_res, fast_res) =
            match self.leader_inactivity_timeout.zip(fill_activity) {
                None => joined_fut.await,
                Some((inactivity, activity)) => {
                    tokio::pin!(joined_fut);
                    loop {
                        let seen = activity.ticks.load(Ordering::Acquire);
                        match tokio::time::timeout(inactivity, &mut joined_fut).await {
                            Ok(results) => break results,
                            Err(_elapsed) => {
                                if activity.transfer_complete.load(Ordering::Acquire) {
                                    break match tokio::time::timeout(inactivity, &mut joined_fut)
                                        .await
                                    {
                                        Ok(results) => results,
                                        Err(_elapsed) => {
                                            return Err(self.fill_inactivity_error(
                                                &key,
                                                inactivity,
                                                "the fast tier's commit",
                                            ));
                                        }
                                    };
                                }
                                if activity.ticks.load(Ordering::Acquire) != seen {
                                    continue;
                                }
                                return Err(self.fill_inactivity_error(
                                    &key,
                                    inactivity,
                                    "the transfer",
                                ));
                            }
                        }
                    }
                }
            };
        // A cache tier's failed fill costs nothing but the fill. When the
        // read itself failed (the slow tier has no such key, the reader went)
        // the cache only lost its input, which is not the cache failing.
        let fast_res = if cache {
            match (&data_stream_res, &fast_res) {
                (Ok(_), Err(_)) if fast_slow.load(Ordering::Relaxed) => {
                    self.cache_failed("fill", &cache_slow());
                }
                (Ok(_), Err(err)) => self.cache_failed("fill", err),
                (_, Ok(_)) => self.cache_answered(),
                _ => {}
            }
            Ok(())
        } else {
            fast_res.map(|_| ())
        };
        match data_stream_res {
            Ok((fast_eof_res, maybe_writer_pin)) =>
            // Sending the EOF will drop us almost immediately in bytestream_server
            // so we perform it as the very last action in this method.
            {
                fast_eof_res.merge(fast_res).merge(slow_res).merge(
                    if let Some(mut writer_pin) = maybe_writer_pin {
                        writer_pin.send_eof()
                    } else {
                        Ok(())
                    },
                )
            }
            Err(err) if err.code == Code::DataLoss => Err(err),
            Err(err) => match slow_res {
                // The slow store lost the blob under the read (an evicting
                // tier behind a gRPC store, say): the same missing input as
                // a blob that was never there.
                Err(slow_err) if matches!(slow_err.code, Code::NotFound | Code::DataLoss) => {
                    Err(name_missing_digest(slow_err, &key))
                }
                _ => fast_res.merge(slow_res).merge(Err(err)),
            },
        }
    }

    /// Ensure our fast store is populated. This should be kept as a low
    /// cost function. Since the data itself is shared and not copied it should be fairly
    /// low cost to just discard the data, but does cost a few mutex locks while
    /// streaming.
    pub async fn populate_fast_store(&self, key: StoreKey<'_>) -> Result<(), Error> {
        let maybe_size_info = self
            .fast_store
            .has(key.borrow())
            .await
            .err_tip(|| "While querying in populate_fast_store")?;
        // A copy of another length than its digest names is fetched again.
        if maybe_size_info
            .is_some_and(|size| Self::digest_size_bytes(&key).is_none_or(|n| n == size))
        {
            self.touch_slow_store([key]);
            return Ok(());
        }

        // If the fast store is noop or read only or update only then this is an error.
        if self
            .fast_store
            .inner_store(Some(key.borrow()))
            .optimized_for(StoreOptimizations::NoopUpdates)
            || self.fast_direction == StoreDirection::ReadOnly
            || self.fast_direction == StoreDirection::Update
        {
            return Err(make_err!(
                Code::Internal,
                "Attempt to populate fast store that is read only or noop"
            ));
        }

        self.get_loader(key.borrow())
            .get_or_try_init(|| {
                Box::pin(Pin::new(self).populate_and_maybe_stream(key.borrow(), None, 0, None))
            })
            .await
            .err_tip(|| "Failed to populate()")
    }

    /// Returns the range of bytes that should be sent given a slice bounds
    /// offset so the output range maps the `received_range.start` to 0.
    // TODO(palfrey) This should be put into utils, as this logic is used
    // elsewhere in the code.
    pub fn calculate_range(
        received_range: &Range<u64>,
        send_range: &Range<u64>,
    ) -> Result<Option<Range<usize>>, Error> {
        // Protect against subtraction overflow.
        if received_range.start >= received_range.end {
            return Ok(None);
        }

        let start = max(received_range.start, send_range.start);
        let end = min(received_range.end, send_range.end);
        if received_range.contains(&start) && received_range.contains(&(end - 1)) {
            // Offset both to the start of the received_range.
            let calculated_range_start = usize::try_from(start - received_range.start)
                .err_tip(|| "Could not convert (start - received_range.start) to usize")?;
            let calculated_range_end = usize::try_from(end - received_range.start)
                .err_tip(|| "Could not convert (end - received_range.start) to usize")?;
            Ok(Some(calculated_range_start..calculated_range_end))
        } else {
            Ok(None)
        }
    }

    /// Attempt to serve `(offset, length)` from the fast tier. Updates
    /// `offset` and `length` when a digest read ends short so the caller can
    /// resume from the next byte, and counts a confirmed post-fill miss at
    /// most once per affected `get_part` call. When `fallback_on_error` is
    /// true (the post-loop final probe), non-reader fast-tier errors that
    /// occur before any bytes are written fall back to the slow store without
    /// counting an unconfirmed miss.
    ///
    /// Notes the first answer for [`FIRST_FAST_TIER_READ`] when a traced
    /// Directory decode is in scope; the read itself is unchanged.
    #[allow(clippy::too_many_arguments)]
    async fn try_read_fast_tier(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: &mut u64,
        length: &mut Option<u64>,
        after_fill: bool,
        counted_missing_after_fill: &mut bool,
        fallback_on_error: bool,
    ) -> Result<FastTierAttempt, Error> {
        let attempt = self
            .try_read_fast_tier_untraced(
                key,
                writer,
                offset,
                length,
                after_fill,
                counted_missing_after_fill,
                fallback_on_error,
            )
            .await;
        match &attempt {
            Ok(FastTierAttempt::Done) => note_fast_tier_read(FirstFastTierRead::Hit),
            Ok(FastTierAttempt::Miss { .. }) => note_fast_tier_read(FirstFastTierRead::Miss),
            Err(_) => {}
        }
        attempt
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_read_fast_tier_untraced(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: &mut u64,
        length: &mut Option<u64>,
        after_fill: bool,
        counted_missing_after_fill: &mut bool,
        fallback_on_error: bool,
    ) -> Result<FastTierAttempt, Error> {
        // `has()` can report a stale map entry whose file is gone, so
        // get_part may still return NotFound; fall through to the slow
        // store. With bytes already streamed to the caller that is a resume:
        // a digest names an immutable blob, so what the fast tier sent is a
        // correct prefix and the slow store serves the rest from there (a
        // Redis tier evicting the key under a read is the live case). Any
        // other key could hold different content in each tier, so a short
        // read there stays an error.
        // One existence check, reused: this is the hot read path and `has()`
        // on a filesystem fast store is a syscall.
        let cache = self.fast_is_cache(&key);
        let mut skip_cache = cache && self.cache_skipped();
        let in_fast_store = if skip_cache {
            false
        } else {
            match bounded(cache, self.fast_store.has(key.borrow())).await {
                Ok(size) => {
                    self.cache_answered();
                    size.is_some()
                }
                Err(err) if cache => {
                    self.cache_failed("has", &err);
                    skip_cache = true;
                    false
                }
                Err(err) if fallback_on_error => {
                    warn!(
                        %key,
                        ?err,
                        "Fast-store probe failed after eviction retries; falling back to slow store"
                    );
                    skip_cache = true;
                    false
                }
                Err(err) => return Err(err),
            }
        };
        if !in_fast_store {
            record_store_tier_read("fast", "miss");
            if !skip_cache && after_fill && !*counted_missing_after_fill {
                self.metrics
                    .fast_store_missing_after_fill
                    .fetch_add(1, Ordering::Acquire);
                *counted_missing_after_fill = true;
                debug!(%key, "Fast store lacks the key after a completed fill");
            }
            return Ok(FastTierAttempt::Miss { skip_cache });
        }

        let bytes_before = writer.get_bytes_written();
        let fast_read = if cache {
            let read =
                Box::pin(self.read_cache(key.borrow(), &mut *writer, *offset, *length)).await;
            // A reader that went away ends the read; the cache did not fail.
            if let Ok(Err(reader_gone)) = read {
                return Err(reader_gone);
            }
            read.map(|_| ())
        } else {
            self.fast_store
                .get_part(key.borrow(), writer.borrow_mut(), *offset, *length)
                .await
        };
        match fast_read {
            Ok(()) => {
                let fast_bytes = writer.get_bytes_written() - bytes_before;
                self.metrics
                    .fast_store_hit_count
                    .fetch_add(1, Ordering::Acquire);
                self.metrics
                    .fast_store_downloaded_bytes
                    .fetch_add(fast_bytes, Ordering::Acquire);
                record_store_tier_read("fast", "hit");
                record_store_tier_io("fast", "read", fast_bytes);
                self.touch_slow_store([key.borrow()]);
                Ok(FastTierAttempt::Done)
            }
            Err(e)
                if (e.code == Code::NotFound || cache)
                    && writer.get_bytes_written() == bytes_before =>
            {
                if e.code != Code::NotFound {
                    self.cache_failed("read", &e);
                    skip_cache = true;
                } else if after_fill && !*counted_missing_after_fill {
                    self.metrics
                        .fast_store_missing_after_fill
                        .fetch_add(1, Ordering::Acquire);
                    *counted_missing_after_fill = true;
                    debug!(%key, "Fast store lacks the key after a completed fill");
                }
                self.metrics
                    .fast_store_stale_map_falls_through
                    .fetch_add(1, Ordering::Acquire);
                record_store_tier_read("fast", "stale");
                warn!(%key, ?e, "Stale fast-store map entry; falling through to slow store");
                Ok(FastTierAttempt::Miss { skip_cache })
            }
            Err(e)
                if (e.code == Code::NotFound || cache) && matches!(key, StoreKey::Digest(_)) =>
            {
                if cache && e.code != Code::NotFound {
                    self.cache_failed("read", &e);
                }
                let sent = writer.get_bytes_written() - bytes_before;
                if let Some(wanted) = *length {
                    let rest = wanted.saturating_sub(sent);
                    if rest == 0 {
                        return Ok(FastTierAttempt::Done);
                    }
                    *length = Some(rest);
                }
                *offset += sent;
                if e.code == Code::NotFound && after_fill && !*counted_missing_after_fill {
                    self.metrics
                        .fast_store_missing_after_fill
                        .fetch_add(1, Ordering::Acquire);
                    *counted_missing_after_fill = true;
                    debug!(%key, "Fast store lacks the key after a completed fill");
                }
                self.metrics
                    .fast_store_short_reads_resumed
                    .fetch_add(1, Ordering::Acquire);
                record_store_tier_read("fast", "short");
                warn!(
                    %key,
                    sent,
                    ?e,
                    "Fast store ended short; resuming from the slow store"
                );
                Ok(FastTierAttempt::Miss { skip_cache })
            }
            Err(e)
                if fallback_on_error
                    && !writer.is_pipe_broken()
                    && writer.get_bytes_written() == bytes_before =>
            {
                warn!(
                    %key,
                    ?e,
                    "Fast-store read failed before writing bytes after eviction retries; falling back to slow store"
                );
                Ok(FastTierAttempt::Miss { skip_cache: true })
            }
            Err(e) => Err(e),
        }
    }

    /// One pass of [`Self::get_part`]. Returns [`GetPartPass::RetryAfterFill`]
    /// when the fast tier was populated for someone else and this caller still
    /// has to read it, which is the case a recursive `get_part` used to handle.
    async fn get_part_once(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: &mut u64,
        length: &mut Option<u64>,
        after_fill: bool,
        counted_missing_after_fill: &mut bool,
    ) -> Result<GetPartPass, Error> {
        let cache = self.fast_is_cache(&key);
        let skip_cache = match self
            .try_read_fast_tier(
                key.borrow(),
                writer,
                offset,
                length,
                after_fill,
                counted_missing_after_fill,
                false,
            )
            .await?
        {
            FastTierAttempt::Done => return Ok(GetPartPass::Done),
            FastTierAttempt::Miss { skip_cache } => skip_cache,
        };

        // If the fast store is noop or read only or update only, or a cache
        // tier being skipped after an error, or one this read found failing
        // or slow, then bypass it.
        if skip_cache
            || (cache && self.cache_skipped())
            || self
                .fast_store
                .inner_store(Some(key.borrow()))
                .optimized_for(StoreOptimizations::NoopUpdates)
            || self.fast_direction == StoreDirection::ReadOnly
            || self.fast_direction == StoreDirection::Update
        {
            self.metrics
                .slow_store_hit_count
                .fetch_add(1, Ordering::Acquire);
            let bytes_before = writer.get_bytes_written();
            self.slow_store
                .get_part(key, writer.borrow_mut(), *offset, *length)
                .await?;
            let slow_bytes = writer.get_bytes_written() - bytes_before;
            self.metrics
                .slow_store_downloaded_bytes
                .fetch_add(slow_bytes, Ordering::Acquire);
            record_store_tier_read("slow", "hit");
            record_store_tier_io("slow", "read", slow_bytes);
            return Ok(GetPartPass::Done);
        }

        // Huge blobs: dedup is a net loss (followers time out anyway and
        // the fast tier is evicted), so read straight from the slow store.
        if self.should_bypass_dedup(&key) {
            self.metrics
                .huge_blob_dedup_bypasses
                .fetch_add(1, Ordering::Acquire);
            self.metrics
                .slow_store_hit_count
                .fetch_add(1, Ordering::Acquire);
            debug!(%key, threshold_bytes = self.bypass_dedup_threshold_bytes, "Bypassing dedup for huge blob");
            let bytes_before = writer.get_bytes_written();
            self.slow_store
                .get_part(key, writer.borrow_mut(), *offset, *length)
                .await
                .err_tip(|| "In FastSlowStore::get_part huge-blob bypass")?;
            let slow_bytes = writer.get_bytes_written() - bytes_before;
            self.metrics
                .slow_store_downloaded_bytes
                .fetch_add(slow_bytes, Ordering::Acquire);
            record_store_tier_read("slow", "hit");
            record_store_tier_io("slow", "read", slow_bytes);
            return Ok(GetPartPass::Done);
        }

        let mut writer = Some(writer);

        // Drive the dedup loader. Two distinct paths:
        //
        //   * Leader (created the OnceCell entry): runs `populate` with
        //     OUR `writer`, streaming directly to the caller while
        //     filling the fast cache. No whole-transfer deadline: a
        //     multi-GB blob legitimately takes minutes to stream, and
        //     cancelling our own populate propagates the failure to every
        //     other reader of this digest. When
        //     `leader_inactivity_timeout_s` is set, the populate IS
        //     cancelled (with `DEADLINE_EXCEEDED`) once it makes no
        //     progress for a full window — see the watchdog in
        //     `populate_and_maybe_stream`.
        //
        //   * Follower: bound the wait so a wedged leader does not pin
        //     us until the upstream `gRPC` deadline fires. The follower
        //     closure passes `None` for `writer`. This is critical: if
        //     the OnceCell ever promotes our follower closure to leader
        //     (because the original leader's future was dropped), and
        //     our `tokio::time::timeout` then cancels it, *no* caller
        //     `writer` was ever moved into the populate stream, so no
        //     `gRPC` sender is dropped without EOF. The follower then
        //     re-enters `get_part` below and reads from the now-warm
        //     fast cache, OR falls back to the slow store on timeout.
        let needs_slow_store_fallback: bool = {
            let loader_guard = self.get_loader(key.borrow());
            let is_leader = loader_guard.is_leader;
            if is_leader {
                loader_guard
                    .get_or_try_init(|| {
                        Box::pin(self.populate_and_maybe_stream(
                            key.borrow(),
                            writer.take(),
                            *offset,
                            *length,
                        ))
                    })
                    .await?;
                false
            } else {
                let load_fut = loader_guard.get_or_try_init(|| {
                    Box::pin(self.populate_and_maybe_stream(key.borrow(), None, *offset, *length))
                });
                match tokio::time::timeout(LEADER_WAIT_TIMEOUT, load_fut).await {
                    Ok(result) => {
                        result?;
                        false
                    }
                    Err(_elapsed) => {
                        self.metrics
                            .leader_wait_timeouts
                            .fetch_add(1, Ordering::Acquire);
                        warn!(
                            %key,
                            timeout_secs = LEADER_WAIT_TIMEOUT.as_secs(),
                            "FastSlowStore::get_part: leader-wait exceeded timeout, bypassing dedup and reading slow store directly",
                        );
                        true
                    }
                }
            }
        };

        if needs_slow_store_fallback && let Some(writer) = writer.take() {
            self.slow_store
                .get_part(key, writer, *offset, *length)
                .await
                .err_tip(
                    || "In FastSlowStore::get_part slow_store fallback after leader-wait timeout",
                )?;
            return Ok(GetPartPass::Done);
        }

        // The fast tier was filled for another reader. Read it on the next
        // pass.
        if writer.is_some() {
            return Ok(GetPartPass::RetryAfterFill);
        }
        // This pass streamed the bytes itself.
        Ok(GetPartPass::Done)
    }

    async fn get_part_with_eviction_retries(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        mut offset: u64,
        mut length: Option<u64>,
        max_retries: u32,
    ) -> Result<(), Error> {
        // A follower that finds the fast tier empty again used to call
        // `get_part` recursively. Local stores are often ready immediately, so
        // that call ran to the next retry without returning to the executor,
        // and a streak of evictions — the directory-cache clone race — pushed
        // a frame per attempt until the macOS test thread overflowed. Retry
        // in a loop. Past the cap, check whether the last fill stuck before
        // reading the slow store: it still holds the blob, and failing the
        // read would drop callers that used to succeed on a later attempt.
        let mut after_fill = false;
        let mut counted_missing_after_fill = false;
        for _ in 0..max_retries {
            match self
                .get_part_once(
                    key.borrow(),
                    writer,
                    &mut offset,
                    &mut length,
                    after_fill,
                    &mut counted_missing_after_fill,
                )
                .await?
            {
                GetPartPass::Done => return Ok(()),
                GetPartPass::RetryAfterFill => {
                    after_fill = true;
                    tokio::task::yield_now().await;
                }
            }
        }
        if matches!(
            self.try_read_fast_tier(
                key.borrow(),
                writer,
                &mut offset,
                &mut length,
                after_fill,
                &mut counted_missing_after_fill,
                true,
            )
            .await?,
            FastTierAttempt::Done
        ) {
            return Ok(());
        }
        self.metrics
            .slow_store_hit_count
            .fetch_add(1, Ordering::Acquire);
        let bytes_before = writer.get_bytes_written();
        self.slow_store
            .get_part(key, writer.borrow_mut(), offset, length)
            .await
            .err_tip(|| {
                "In FastSlowStore::get_part slow_store fallback after fast-store eviction retries"
            })?;
        let slow_bytes = writer.get_bytes_written() - bytes_before;
        self.metrics
            .slow_store_downloaded_bytes
            .fetch_add(slow_bytes, Ordering::Acquire);
        record_store_tier_read("slow", "hit");
        record_store_tier_io("slow", "read", slow_bytes);
        Ok(())
    }
}

#[async_trait]
impl StoreDriver for FastSlowStore {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        try_join!(
            self.fast_store.clone().into_inner().post_init(),
            self.slow_store.clone().into_inner().post_init()
        )?;
        Ok(())
    }

    async fn shutdown(self: Pin<&Self>) -> Result<(), Error> {
        try_join!(
            self.fast_store.as_store_driver_pin().shutdown(),
            self.slow_store.as_store_driver_pin().shutdown(),
        )?;
        Ok(())
    }

    /// Both tiers drop their copy: the fast one is the cache this store
    /// keeps, the slow one may be a cache of its own.
    async fn remove(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        let fast = self
            .fast_store
            .as_store_driver_pin()
            .remove(key.borrow())
            .await?;
        let slow = self.slow_store.as_store_driver_pin().remove(key).await?;
        Ok(fast || slow)
    }

    /// Only the fast tier is a cache; the slow tier keeps its own copy.
    async fn remove_cached(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        let fast = self
            .fast_store
            .as_store_driver_pin()
            .remove(key.borrow())
            .await?;
        let slow = self
            .slow_store
            .as_store_driver_pin()
            .remove_cached(key)
            .await?;
        Ok(fast || slow)
    }

    async fn has_with_results(
        self: Pin<&Self>,
        key: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        // If our slow store is a noop store, it'll always return a 404,
        // so only check the fast store in such case.
        let slow_store = self.slow_store.inner_store::<StoreKey<'_>>(None);
        if slow_store.optimized_for(StoreOptimizations::NoopDownloads) {
            return self.fast_store.has_with_results(key, results).await;
        }

        // A read-only slow store receives no uploads: the fast store is
        // where writes land and the only place a new blob can be, so it
        // counts toward presence, and the slow store answers for whatever
        // predates it. Without this a reader that misses the fast tier is
        // told the blob does not exist, and a blob is re-uploaded on every
        // check even though the upload can only land where it already is.
        // Across instances this holds when the fast store is shared (a
        // compression tier over one backend); a per-instance fast tier
        // such as memory or a local filesystem only answers for what that
        // instance stored.
        //
        // The two lookups stay sequential on purpose: the slow store is
        // asked only about the fast store's misses, so the second round
        // trip is paid on a shrinking share of keys instead of every key.
        if matches!(
            self.slow_direction,
            StoreDirection::ReadOnly | StoreDirection::Get
        ) {
            let all_cache = key.iter().all(|key| self.fast_is_cache(key));
            let fast_result = if all_cache && self.cache_skipped() {
                results.fill(None);
                Ok(())
            } else {
                bounded(all_cache, self.fast_store.has_with_results(key, results)).await
            };
            if fast_result.is_ok() {
                self.cache_answered();
            }
            if let Err(err) = fast_result {
                if !all_cache {
                    return Err(err);
                }
                self.cache_failed("has", &err);
                results.fill(None);
            }
            let missing: Vec<usize> = results
                .iter()
                .enumerate()
                .filter_map(|(i, r)| r.is_none().then_some(i))
                .collect();
            if missing.is_empty() {
                return Ok(());
            }
            let keys: Vec<StoreKey<'_>> = missing.iter().map(|&i| key[i].borrow()).collect();
            let mut slow_results = vec![None; keys.len()];
            self.slow_store
                .has_with_results(&keys, &mut slow_results)
                .await?;
            for (i, r) in missing.into_iter().zip(slow_results) {
                results[i] = r;
            }
            return Ok(());
        }

        // Check with the slow store first.
        self.slow_store.has_with_results(key, results).await?;

        // Check for any in-flight requests to the slow store next. A writer
        // holds its entry's lock for as long as its slow write runs, so a
        // wedged writer holds it indefinitely, and every `has` of that key
        // (FindMissingBlobs, a worker's upload check, a just-uploaded blob's
        // first read) would inherit the hang. Each wait is therefore bounded
        // by how long the WRITE has been in flight, not per call: a wedged
        // write delays existence checks at most once, and once it is older
        // than the deadline every later check reports the key missing
        // immediately. The worst case is a client re-uploading a blob that
        // was landing anyway.
        let wait_timeout = self.has_slow_write_wait_timeout;
        let mut in_flight_futs = FuturesUnordered::new();
        {
            let in_flight = self.in_flight_slow_writes.lock();
            if !in_flight.is_empty() {
                for (i, (k, result)) in key.iter().zip(results.iter_mut()).enumerate() {
                    if result.is_none() {
                        let owned = k.borrow().into_owned();
                        if let Some(entry) = in_flight.get(&owned) {
                            let entry = entry.clone();
                            let metrics = &self.metrics;
                            in_flight_futs.push(async move {
                                let Some(wait_timeout) = wait_timeout else {
                                    return (i, *entry.size.lock().await);
                                };
                                let remaining =
                                    wait_timeout.saturating_sub(entry.registered_at.elapsed());
                                // A write already past the deadline is
                                // answered without arming a timer.
                                if remaining.is_zero() {
                                    entry.report_gave_up(metrics, &owned, wait_timeout);
                                    return (i, None);
                                }
                                match tokio::time::timeout(remaining, entry.size.lock()).await {
                                    Ok(size_guard) => (i, *size_guard),
                                    Err(_elapsed) => {
                                        entry.report_gave_up(metrics, &owned, wait_timeout);
                                        (i, None)
                                    }
                                }
                            });
                        }
                    }
                }
            }
        }
        while let Some((i, size)) = in_flight_futs.next().await {
            results[i] = size;
        }

        // NOTE: With a writable slow store we intentionally *NEVER* check
        // the fast store, this is to ensure that we re-upload data to the
        // slow store if it only exists in the fast store. Workers depend on
        // this: `upload_file` asks `has` before uploading an output and
        // skips the upload when the digest is present, so consulting a
        // worker's local fast tier here would stop outputs reaching the CAS.

        Ok(())
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        // If either one of our stores is a noop store, bypass the multiplexing
        // and just use the store that is not a noop store.
        let ignore_slow = self
            .slow_store
            .inner_store(Some(key.borrow()))
            .optimized_for(StoreOptimizations::NoopUpdates)
            || self.slow_direction == StoreDirection::ReadOnly
            || self.slow_direction == StoreDirection::Get;
        // Only a blob, the same bytes under its digest whoever writes it, may
        // miss the cache tier. A value that can be replaced (an action
        // result) must reach it or fail, or the cache serves the old one.
        let cache = self.fast_is_cache(&key)
            && matches!(size_info, UploadSizeInfo::ExactSize(size)
                if Self::digest_size_bytes(&key) == Some(size));
        let ignore_fast = self
            .fast_store
            .inner_store(Some(key.borrow()))
            .optimized_for(StoreOptimizations::NoopUpdates)
            || self.fast_direction == StoreDirection::ReadOnly
            || self.fast_direction == StoreDirection::Get
            // With no slow tier to keep the write, the cache is its only home.
            || (cache && !ignore_slow && self.cache_skipped());
        if ignore_slow && ignore_fast {
            // We need to drain the reader to avoid the writer complaining that we dropped
            // the connection prematurely.
            return reader.drain().await.err_tip(|| "In FastFlowStore::update");
        }
        if ignore_slow {
            return self.fast_store.update(key, reader, size_info).await;
        }
        let slow_in_flight_guard = self.register_in_flight_slow_write(key.borrow());
        if ignore_fast {
            let result = self
                .slow_store
                .update(key.borrow(), reader, size_info)
                .await;
            if let Ok(size) = &result {
                slow_in_flight_guard.complete(Some(*size));
            }
            return result;
        }

        let (mut fast_tx, fast_rx) = make_buf_channel_pair();
        let (mut slow_tx, slow_rx) = make_buf_channel_pair();

        let key_debug = format!("{key:?}");
        trace!(
            key = %key_debug,
            "FastSlowStore::update: starting dual-store upload",
        );
        let update_start = std::time::Instant::now();

        // The tee gave up on a slow cache: what its side then fails with is
        // that, not the cache failing.
        let fast_slow = AtomicBool::new(false);
        let fast_slow_ref = &fast_slow;
        let data_stream_fut = async move {
            let mut bytes_sent: u64 = 0;
            // A cache tier whose side of the tee failed takes no more of it,
            // and no EOF. Sending one only closes a channel and cannot fail,
            // so the slow side always gets its own.
            let mut fast_gone = false;
            loop {
                let buffer = reader
                    .recv()
                    .await
                    .err_tip(|| "Failed to read buffer in fastslow store")?;
                if buffer.is_empty() {
                    // EOF received.
                    if !fast_gone {
                        fast_tx.send_eof().err_tip(
                            || "Failed to write eof to fast store in fast_slow store update",
                        )?;
                    }
                    slow_tx
                        .send_eof()
                        .err_tip(|| "Failed to write eof to writer in fast_slow store update")?;
                    debug!(
                        total_bytes = bytes_sent,
                        "FastSlowStore::update: data_stream sent EOF to both stores",
                    );
                    return Result::<u64, Error>::Ok(bytes_sent);
                }

                let chunk_len = buffer.len();
                let send_start = std::time::Instant::now();
                let fast_fut = if fast_gone {
                    futures::future::ready(Ok(())).left_future()
                } else {
                    bounded(cache, fast_tx.send(buffer.clone())).right_future()
                };
                let (fast_result, slow_result) = join!(fast_fut, slow_tx.send(buffer));
                let fast_result = match fast_result {
                    Err(err) if cache => {
                        fast_slow_ref.store(cache_was_slow(&err), Ordering::Relaxed);
                        fast_gone = true;
                        Ok(())
                    }
                    other => other,
                };
                let send_elapsed = send_start.elapsed();
                if send_elapsed.as_secs() >= 5 {
                    warn!(
                        chunk_len,
                        send_elapsed_ms = send_elapsed.as_millis(),
                        total_bytes = bytes_sent,
                        "FastSlowStore::update: channel send stalled (>5s). A downstream store may be hanging",
                    );
                }
                bytes_sent += u64::try_from(chunk_len).unwrap_or(u64::MAX);
                fast_result
                    .map_err(|e| {
                        make_err!(
                            Code::Internal,
                            "Failed to send message to fast_store in fast_slow_store {:?}",
                            e
                        )
                    })
                    .merge(slow_result.map_err(|e| {
                        make_err!(
                            Code::Internal,
                            "Failed to send message to slow_store in fast_slow store {:?}",
                            e
                        )
                    }))?;
            }
        };

        let fast_store_fut = self.fast_store.update(key.borrow(), fast_rx, size_info);
        let slow_store_fut = self.slow_store.update(key.borrow(), slow_rx, size_info);

        let ((data_stream_res, slow_res), fast_res) = join_fast(
            cache,
            async { join!(data_stream_fut, slow_store_fut) },
            fast_store_fut,
        )
        .await;

        if let Ok(size) = slow_res {
            slow_in_flight_guard.complete(Some(size));
        } else {
            drop(slow_in_flight_guard);
        }

        let total_elapsed = update_start.elapsed();
        if data_stream_res.is_err() || fast_res.is_err() || slow_res.is_err() {
            let all_not_found = [&data_stream_res, &fast_res, &slow_res]
                .iter()
                .all(|r| match r {
                    Ok(_size) => true,
                    Err(e) => e.code == Code::NotFound,
                });
            if all_not_found {
                info!(
                    key = %key_debug,
                    elapsed_ms = total_elapsed.as_millis(),
                    data_stream_ok = data_stream_res.is_ok(),
                    fast_store_ok = fast_res.is_ok(),
                    slow_store_ok = slow_res.is_ok(),
                    "FastSlowStore::update: completed with NotFound error(s)",
                );
            } else {
                warn!(
                    key = %key_debug,
                    elapsed_ms = total_elapsed.as_millis(),
                    data_stream_ok = data_stream_res.is_ok(),
                    fast_store_ok = fast_res.is_ok(),
                    slow_store_ok = slow_res.is_ok(),
                    "FastSlowStore::update: completed with error(s)",
                );
            }
        } else {
            trace!(
                key = %key_debug,
                elapsed_ms = total_elapsed.as_millis(),
                "FastSlowStore::update: completed successfully",
            );
        }
        if cache && fast_res.is_ok() {
            self.cache_answered();
        }
        if cache {
            // The slow tier is the record. A cache that missed this write
            // may still hold a short copy under the key, so it is asked to
            // drop it, best effort. A write its client broke ends the cache's
            // side too, which is not the cache failing.
            if let (Ok(_), Err(err)) = (&data_stream_res, &fast_res) {
                if fast_slow.load(Ordering::Relaxed) {
                    self.cache_failed("write", &cache_slow());
                } else {
                    self.cache_failed("write", err);
                }
                if slow_res.is_ok() {
                    let fast_store = self.fast_store.clone();
                    let key = key.into_owned();
                    background_spawn!("fast_slow_drop_missed_cache_write", async move {
                        drop(fast_store.as_store_driver_pin().remove(key).await);
                    });
                }
            }
            return data_stream_res.merge(slow_res);
        }
        data_stream_res.merge(fast_res).merge(slow_res)
    }

    /// `FastSlowStore` has optimizations for dealing with files.
    fn optimized_for(&self, optimization: StoreOptimizations) -> bool {
        match optimization {
            StoreOptimizations::FileUpdates => true,
            // `get_part` reports a missing key as `NotFound` on its own, so a
            // store above can skip its sizing `has()` whenever our slow store
            // lets us skip ours. Asked without a key, a key-routed slow store
            // (shard, size_partitioning) answers for itself and reports
            // `false`, so this never claims laziness for one route's backend.
            StoreOptimizations::LazyExistenceOnSync => self
                .slow_store
                .inner_store::<StoreKey<'_>>(None)
                .optimized_for(StoreOptimizations::LazyExistenceOnSync),
            _ => false,
        }
    }

    /// A store above sizes a lazy fill by this limit, so report the slow
    /// store's: a fill reads it from there.
    fn max_upload_size(&self) -> u64 {
        self.slow_store
            .inner_store::<StoreKey<'_>>(None)
            .max_upload_size()
    }

    /// Optimized variation to consume the file if one of the stores is a
    /// filesystem store. This makes the operation a move instead of a copy
    /// dramatically increasing performance for large files.
    async fn update_with_whole_file(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        path: OsString,
        mut file: fs::FileSlot,
        upload_size: UploadSizeInfo,
    ) -> Result<(u64, Option<fs::FileSlot>), Error> {
        trace!(
            key = ?key,
            ?upload_size,
            "FastSlowStore::update_with_whole_file: starting",
        );
        if self
            .fast_store
            .optimized_for(StoreOptimizations::FileUpdates)
        {
            if !self
                .slow_store
                .inner_store(Some(key.borrow()))
                .optimized_for(StoreOptimizations::NoopUpdates)
                && self.slow_direction != StoreDirection::ReadOnly
                && self.slow_direction != StoreDirection::Get
            {
                trace!("FastSlowStore::update_with_whole_file: uploading to slow_store");
                let slow_start = std::time::Instant::now();
                let slow_in_flight_guard = self.register_in_flight_slow_write(key.borrow());
                let (size, returned_file) = slow_update_store_with_file(
                    self.slow_store.as_store_driver_pin(),
                    key.borrow(),
                    file,
                    upload_size,
                )
                .await
                .err_tip(|| "In FastSlowStore::update_with_whole_file slow_store")?;
                file = returned_file;
                slow_in_flight_guard.complete(Some(size));
                trace!(
                    elapsed_ms = slow_start.elapsed().as_millis(),
                    "FastSlowStore::update_with_whole_file: slow_store upload completed",
                );
            }
            if self.fast_direction == StoreDirection::ReadOnly
                || self.fast_direction == StoreDirection::Get
            {
                let file_size = match upload_size {
                    UploadSizeInfo::ExactSize(size) => size,
                    UploadSizeInfo::MaxSize(_) => file
                        .as_ref()
                        .metadata()
                        .await
                        .err_tip(|| format!("While reading metadata for {}", path.display()))?
                        .len(),
                };
                return Ok((file_size, Some(file)));
            }
            return self
                .fast_store
                .update_with_whole_file(key, path, file, upload_size)
                .await;
        }

        if self
            .slow_store
            .optimized_for(StoreOptimizations::FileUpdates)
        {
            let ignore_fast = self
                .fast_store
                .inner_store(Some(key.borrow()))
                .optimized_for(StoreOptimizations::NoopUpdates)
                || self.fast_direction == StoreDirection::ReadOnly
                || self.fast_direction == StoreDirection::Get;
            let maybe_size = if ignore_fast {
                None
            } else {
                let (size, returned_file) = slow_update_store_with_file(
                    self.fast_store.as_store_driver_pin(),
                    key.borrow(),
                    file,
                    upload_size,
                )
                .await
                .err_tip(|| "In FastSlowStore::update_with_whole_file fast_store")?;
                file = returned_file;
                Some(size)
            };
            let ignore_slow = self.slow_direction == StoreDirection::ReadOnly
                || self.slow_direction == StoreDirection::Get;
            if ignore_slow {
                let size = match maybe_size {
                    Some(size) => size,
                    None => match upload_size {
                        UploadSizeInfo::ExactSize(size) => size,
                        UploadSizeInfo::MaxSize(_) => file
                            .as_ref()
                            .metadata()
                            .await
                            .err_tip(|| format!("While reading metadata for {}", path.display()))?
                            .len(),
                    },
                };
                return Ok((size, Some(file)));
            }
            let slow_in_flight_guard: InFlightSlowWriteGuard =
                self.register_in_flight_slow_write(key.borrow());
            let (size, maybe_file_slot) = self
                .slow_store
                .update_with_whole_file(key.borrow(), path, file, upload_size)
                .await?;
            slow_in_flight_guard.complete(Some(size));
            return Ok((size, maybe_file_slot));
        }

        let (size, file) = slow_update_store_with_file(self, key, file, upload_size)
            .await
            .err_tip(|| "In FastSlowStore::update_with_whole_file")?;
        Ok((size, Some(file)))
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        self.get_part_with_eviction_retries(key, writer, offset, length, FAST_STORE_EVICTION_RETRIES)
            .await
    }

    fn inner_store(&self, _key: Option<StoreKey>) -> &dyn StoreDriver {
        self
    }

    fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_remove_callback(self: Arc<Self>, callback: RemoveCallback) -> Result<(), Error> {
        self.fast_store.register_remove_callback(callback.clone())?;
        self.slow_store.register_remove_callback(callback)?;
        Ok(())
    }
}

#[derive(Debug, Default, MetricsComponent)]
struct FastSlowStoreMetrics {
    #[metric(help = "Hit count for the fast store")]
    fast_store_hit_count: AtomicU64,
    #[metric(help = "Downloaded bytes from the fast store")]
    fast_store_downloaded_bytes: AtomicU64,
    #[metric(help = "Hit count for the slow store")]
    slow_store_hit_count: AtomicU64,
    #[metric(help = "Downloaded bytes from the slow store")]
    slow_store_downloaded_bytes: AtomicU64,
    #[metric(
        help = "Number of times a follower bypassed the populating-digests dedup because the leader exceeded LEADER_WAIT_TIMEOUT"
    )]
    leader_wait_timeouts: AtomicU64,
    #[metric(help = "get_part calls that bypassed dedup for huge blobs")]
    huge_blob_dedup_bypasses: AtomicU64,
    #[metric(
        help = "In-flight slow writes that has() gave up waiting on at the configured deadline, counted once per write; their keys are reported missing until the write resolves"
    )]
    has_in_flight_wait_timeouts: AtomicU64,
    #[metric(
        help = "Cache fills failed because they made no progress for leader_inactivity_timeout_s (the sizing has(), the transfer, and the post-transfer commit alike; the WARN names the phase); the next reader of the key leads a fresh fill"
    )]
    leader_inactivity_timeouts: AtomicU64,
    #[metric(help = "Stale fast-store map entries that fell through to the slow store")]
    fast_store_stale_map_falls_through: AtomicU64,
    #[metric(
        help = "Reads of a digest the fast store ended short, resumed from the slow store at the byte it stopped"
    )]
    fast_store_short_reads_resumed: AtomicU64,
    #[metric(
        help = "Follower reads whose fill completed but whose key the fast store did not hold afterwards (evicted at once or never kept), counted once per affected read"
    )]
    fast_store_missing_after_fill: AtomicU64,
    #[metric(
        help = "Keys a fast-tier hit marked as used in the slow store, at most once per key per SLOW_TOUCH_INTERVAL"
    )]
    slow_store_touches: AtomicU64,
}

/// Maximum time a follower will wait on the leader-populator before
/// bypassing the dedup map and reading directly from the slow store.
///
/// Without this bound a single wedged populator would block every
/// concurrent reader of the same digest until each one's own `gRPC`
/// deadline fired (e.g. Bazel's `--remote_timeout`), turning a
/// single slow read into a fan-out of `DEADLINE_EXCEEDED` errors.
const LEADER_WAIT_TIMEOUT: Duration = Duration::from_mins(1);

/// Fast-store fills a follower may repeat when the blob is evicted before
/// that follower reads it. Each used to be a recursive `get_part`. Eight is
/// enough for a clone to lose the race a few times; after that the slow
/// store serves the read.
const FAST_STORE_EVICTION_RETRIES: u32 = 8;

enum FastTierAttempt {
    Done,
    Miss { skip_cache: bool },
}

enum GetPartPass {
    Done,
    RetryAfterFill,
}

default_health_status_indicator!(FastSlowStore);

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicU64, Ordering};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bytes::Bytes;
    use nativelink_config::stores::{EvictionPolicy, FastSlowSpec, MemorySpec, StoreDirection, StoreSpec};
    use nativelink_error::{Code, Error, make_err};
    use nativelink_metric::MetricsComponent;
    use nativelink_util::buf_channel::{DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair};
    use nativelink_util::common::DigestInfo;
    use nativelink_util::store_trait::{Store, StoreDriver, StoreKey, StoreLike, StoreOptimizations, UploadSizeInfo};
    use tokio::sync::oneshot;

    use super::*;
    use crate::memory_store::MemoryStore;

    const VALID_HASH: &str = "0123456789abcdef000000000000000000010000000000000123456789abcdef";

    #[tokio::test]
    async fn concurrent_directory_misses_share_one_decode_and_never_reuse_its_result() {
        let mut slot = DirectorySlot::default();
        let digest = DigestInfo::new([3; 32], MAX_CACHED_DIRECTORY_BYTES + 1);
        let function = DigestHasherFunc::Sha256;
        let first = slot.read(digest, function);
        let second = slot.read(digest, function);
        let (release, wait) = oneshot::channel();
        let mut load = Box::pin(first.result.get_or_init(|| async {
            wait.await.unwrap();
            Ok(Arc::new(Directory::default()))
        }));
        assert!(futures::poll!(&mut load).is_pending());
        let mut follower = Box::pin(second.result.get_or_init(|| async {
            panic!("duplicate directory read");
        }));
        assert!(futures::poll!(&mut follower).is_pending());
        release.send(()).unwrap();
        assert!(Arc::ptr_eq(
            load.await.as_ref().unwrap(),
            follower.await.as_ref().unwrap()
        ));

        // Keep both old readers alive while a later caller observes a missing blob.
        let next = slot.read(digest, function);
        let missing = next
            .result
            .get_or_init(|| async { Err(make_err!(Code::NotFound, "evicted")) })
            .await;
        assert_eq!(missing.as_ref().unwrap_err().code, Code::NotFound);
        assert!(!slot.read(digest, function).result.initialized());
    }

    #[tokio::test]
    async fn cancelled_directory_reader_releases_its_waiters_and_collisions_are_independent() {
        let mut slot = DirectorySlot::default();
        let digest = DigestInfo::new([1; 32], 42);
        let function = DigestHasherFunc::Sha256;
        let first = slot.read(digest, function);
        let mut load = Box::pin(first.result.get_or_init(futures::future::pending));
        assert!(futures::poll!(&mut load).is_pending());
        let second = slot.read(digest, function);
        assert!(Arc::ptr_eq(&first, &second));
        let mut follower = Box::pin(
            second
                .result
                .get_or_init(|| async { Ok(Arc::new(Directory::default())) }),
        );
        assert!(futures::poll!(&mut follower).is_pending());
        let other = slot.read(digest, DigestHasherFunc::Blake3);
        assert!(!Arc::ptr_eq(&first, &other));
        let collision = slot.read(DigestInfo::new([1; 32], 43), DigestHasherFunc::Blake3);
        assert!(!Arc::ptr_eq(&other, &collision));
        drop(load);
        assert!(follower.await.is_ok());
        assert!(!collision.result.initialized());
        drop(collision);
        assert!(slot.reading.upgrade().is_none());
    }

    #[tokio::test]
    async fn directory_checks_share_dispatch_but_validate_each_locked_path() -> Result<(), Error> {
        let temp = tempfile::tempdir()?;
        let file = temp.path().join("file");
        std::fs::write(&file, b"data")?;
        let checks = DirectoryChecks::default();
        let submit = |path: &std::path::Path, size| {
            let (reply, answer) = oneshot::channel();
            let batch = checks.enqueue(DirectoryCheck {
                path: path.as_os_str().to_owned(),
                size,
                reply,
            });
            (batch, answer)
        };
        let (first, cancelled) = submit(&file, 4);
        drop(cancelled);
        let mut answers = Vec::new();
        for (path, size, expected) in [
            (file.as_path(), 4, true),
            (file.as_path(), 3, false),
            (temp.path(), std::fs::metadata(temp.path())?.len(), false),
            (temp.path().join("missing").as_path(), 4, false),
        ] {
            let (batch, answer) = submit(path, size);
            assert!(batch.is_none());
            answers.push((answer, expected));
        }
        let batch = first.unwrap();
        DirectoryChecks::run(Arc::clone(&batch));
        for (answer, expected) in answers {
            assert_eq!(answer.await.unwrap(), expected);
        }
        // A check arriving after the drain needs its own dispatch even
        // while the old batch still has an owner.
        let (next, closed) = submit(&file, 4);
        assert!(next.is_some());
        drop(next);
        assert!(closed.await.is_err());
        assert!(checks.validate(file.clone().into(), 4).await?);
        std::fs::remove_file(&file)?;
        assert!(!checks.validate(file.into(), 4).await?);
        Ok(())
    }

    fn make_spec() -> FastSlowSpec {
        FastSlowSpec {
            fast: StoreSpec::Memory(MemorySpec::default()),
            slow: StoreSpec::Memory(MemorySpec::default()),
            fast_direction: StoreDirection::default(),
            slow_direction: StoreDirection::default(),
            bypass_dedup_threshold_bytes: 0,
            has_slow_write_wait_timeout_s: 0,
            leader_inactivity_timeout_s: 0,
        }
    }

    async fn read_with_retries(
        store: &Arc<FastSlowStore>,
        key: StoreKey<'_>,
        offset: u64,
        length: Option<u64>,
        max_retries: u32,
    ) -> Result<Bytes, Error> {
        let (mut tx, mut rx) = make_buf_channel_pair();
        let read_fut = Pin::new(store.as_ref()).get_part_with_eviction_retries(
            key,
            &mut tx,
            offset,
            length,
            max_retries,
        );
        let collect_fut = rx.consume(None);
        let (read_res, collect_res) = tokio::join!(read_fut, collect_fut);
        read_res?;
        collect_res
    }

    /// A cache-tier fast store that serves a fixed prefix of bytes and then
    /// fails with `Unavailable`, triggering the cache-bypass slow path.
    #[derive(Debug, MetricsComponent)]
    struct PartialFailingCacheStore {
        payload: Bytes,
        prefix_bytes: usize,
    }

    #[async_trait]
    impl StoreDriver for PartialFailingCacheStore {
        async fn post_init(self: Arc<Self>) -> Result<(), Error> {
            Ok(())
        }

        async fn has_with_results(
            self: Pin<&Self>,
            _keys: &[StoreKey<'_>],
            results: &mut [Option<u64>],
        ) -> Result<(), Error> {
            for r in results {
                *r = Some(self.payload.len() as u64);
            }
            Ok(())
        }

        async fn update(
            self: Pin<&Self>,
            _key: StoreKey<'_>,
            mut reader: DropCloserReadHalf,
            _size_info: UploadSizeInfo,
        ) -> Result<u64, Error> {
            reader.drain().await
        }

        async fn get_part(
            self: Pin<&Self>,
            _key: StoreKey<'_>,
            writer: &mut DropCloserWriteHalf,
            offset: u64,
            _length: Option<u64>,
        ) -> Result<(), Error> {
            let start = usize::try_from(offset).unwrap_or(self.payload.len());
            let end = (start + self.prefix_bytes).min(self.payload.len());
            writer.send(self.payload.slice(start..end)).await?;
            Err(make_err!(Code::Unavailable, "simulated cache failure after prefix"))
        }

        fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
            self
        }

        fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
            self
        }

        fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
            self
        }

        fn optimized_for(&self, optimization: StoreOptimizations) -> bool {
            optimization == StoreOptimizations::CacheTier
        }

        fn register_remove_callback(
            self: Arc<Self>,
            _callback: RemoveCallback,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    default_health_status_indicator!(PartialFailingCacheStore);

    /// A slow store whose queued `get_part` calls block on oneshot gates so a
    /// follower can deterministically attach to a leader's `OnceCell`.
    #[derive(Debug, MetricsComponent)]
    struct GatedSlowStore {
        payload: Bytes,
        get_part_count: AtomicU64,
        gates: Mutex<VecDeque<oneshot::Receiver<()>>>,
    }

    #[async_trait]
    impl StoreDriver for GatedSlowStore {
        async fn post_init(self: Arc<Self>) -> Result<(), Error> {
            Ok(())
        }

        async fn has_with_results(
            self: Pin<&Self>,
            _keys: &[StoreKey<'_>],
            results: &mut [Option<u64>],
        ) -> Result<(), Error> {
            for r in results {
                *r = Some(self.payload.len() as u64);
            }
            Ok(())
        }

        async fn update(
            self: Pin<&Self>,
            _key: StoreKey<'_>,
            mut reader: DropCloserReadHalf,
            _size_info: UploadSizeInfo,
        ) -> Result<u64, Error> {
            reader.drain().await
        }

        async fn get_part(
            self: Pin<&Self>,
            _key: StoreKey<'_>,
            writer: &mut DropCloserWriteHalf,
            offset: u64,
            length: Option<u64>,
        ) -> Result<(), Error> {
            self.get_part_count.fetch_add(1, Ordering::AcqRel);
            let rx = self.gates.lock().unwrap().pop_front();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            let start = usize::try_from(offset).unwrap_or(self.payload.len());
            let end = length
                .and_then(|l| usize::try_from(l).ok())
                .map_or(self.payload.len(), |l| (start + l).min(self.payload.len()));
            writer.send(self.payload.slice(start..end)).await?;
            writer.send_eof()
        }

        fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
            self
        }

        fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
            self
        }

        fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
            self
        }

        fn register_remove_callback(
            self: Arc<Self>,
            _callback: RemoveCallback,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    default_health_status_indicator!(GatedSlowStore);

    enum HasAction {
        Delegate,
        GateAndDelegate {
            entered: oneshot::Sender<()>,
            release: oneshot::Receiver<()>,
        },
        Fail(Error),
    }

    /// A non-`CacheTier` fast-store wrapper that scripts `has_with_results`
    /// calls so tests can deterministically pause or fail specific probes.
    #[derive(MetricsComponent)]
    struct ScriptedHasFastStore {
        inner: Store,
        has_actions: Mutex<VecDeque<HasAction>>,
    }

    impl core::fmt::Debug for ScriptedHasFastStore {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_struct("ScriptedHasFastStore").finish_non_exhaustive()
        }
    }

    #[async_trait]
    impl StoreDriver for ScriptedHasFastStore {
        async fn post_init(self: Arc<Self>) -> Result<(), Error> {
            Ok(())
        }

        async fn has_with_results(
            self: Pin<&Self>,
            keys: &[StoreKey<'_>],
            results: &mut [Option<u64>],
        ) -> Result<(), Error> {
            let action = self.has_actions.lock().unwrap().pop_front();
            match action {
                Some(HasAction::Fail(err)) => return Err(err),
                Some(HasAction::GateAndDelegate { entered, release }) => {
                    let _ = entered.send(());
                    let _ = release.await;
                }
                Some(HasAction::Delegate) | None => {}
            }
            self.inner.has_with_results(keys, results).await
        }

        async fn update(
            self: Pin<&Self>,
            key: StoreKey<'_>,
            reader: DropCloserReadHalf,
            size_info: UploadSizeInfo,
        ) -> Result<u64, Error> {
            self.inner.update(key, reader, size_info).await
        }

        async fn get_part(
            self: Pin<&Self>,
            key: StoreKey<'_>,
            writer: &mut DropCloserWriteHalf,
            offset: u64,
            length: Option<u64>,
        ) -> Result<(), Error> {
            self.inner.get_part(key, writer, offset, length).await
        }

        fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
            self
        }

        fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
            self
        }

        fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
            self
        }

        fn optimized_for(&self, optimization: StoreOptimizations) -> bool {
            self.inner
                .inner_store::<StoreKey<'_>>(None)
                .optimized_for(optimization)
        }

        fn register_remove_callback(
            self: Arc<Self>,
            callback: RemoveCallback,
        ) -> Result<(), Error> {
            self.inner
                .clone()
                .into_inner()
                .register_remove_callback(callback)
        }
    }

    default_health_status_indicator!(ScriptedHasFastStore);

    /// Waits until `store` has an uninitialized in-flight loader for `key`
    /// with at least `expected_holders` active `LoaderGuard`s (leader plus
    /// attached followers).
    async fn wait_for_loader_holders(
        store: &FastSlowStore,
        key: &StoreKey<'static>,
        expected_holders: usize,
    ) {
        // The `populating_digests` map holds 1 Arc; each `LoaderGuard` holds 1.
        let target_strong_count = expected_holders + 1;
        loop {
            let ready = {
                let map = store.populating_digests.lock();
                map.get(key).is_some_and(|cell| {
                    !cell.initialized() && Arc::strong_count(cell) >= target_strong_count
                })
            };
            if ready {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    /// A partial cache failure after a fast prefix must charge only the slow
    /// suffix to `slow_store_downloaded_bytes`, not the whole writer.
    #[tokio::test]
    async fn partial_cache_failure_charges_only_slow_suffix() -> Result<(), Error> {
        let total_len: usize = 10 * 1024;
        let prefix_len: usize = 4 * 1024;
        let suffix_len: u64 = (total_len - prefix_len) as u64;
        let payload = Bytes::from((0..total_len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let digest = DigestInfo::try_new(VALID_HASH, payload.len())?;

        let fast = Store::new(Arc::new(PartialFailingCacheStore {
            payload: payload.clone(),
            prefix_bytes: prefix_len,
        }));
        let slow = Store::new(MemoryStore::new(&MemorySpec::default()));
        slow.update_oneshot(digest, payload.clone()).await?;

        let fast_slow = FastSlowStore::new(&make_spec(), fast, slow);
        let served = read_with_retries(&fast_slow, digest.into(), 0, None, FAST_STORE_EVICTION_RETRIES).await?;
        assert_eq!(served, payload);
        assert_eq!(
            fast_slow.metrics.fast_store_short_reads_resumed.load(Ordering::Acquire),
            1,
            "partial cache read must resume once from slow"
        );
        assert_eq!(
            fast_slow.metrics.slow_store_downloaded_bytes.load(Ordering::Acquire),
            suffix_len,
            "slow_store_downloaded_bytes must grow by only the slow suffix ({suffix_len}), not the fast prefix"
        );
        Ok(())
    }

    /// Immediate eviction after a follower's fill completes must increment
    /// `fast_store_missing_after_fill` once per affected read, even when the
    /// follower becomes a new fill leader on the next pass.
    /// When immediate fast-tier eviction causes a follower to see two confirmed
    /// post-fill misses on the same `get_part` call, `fast_store_missing_after_fill`
    /// must still be incremented only once for that read.
    #[tokio::test]
    async fn immediate_eviction_after_fill_counts_missing_after_fill_once() -> Result<(), Error> {
        let payload = Bytes::from(vec![0x5Au8; 64]);
        let digest = DigestInfo::try_new(VALID_HASH, payload.len())?;
        let key: StoreKey<'static> = digest.into();

        let (gate1_tx, gate1_rx) = oneshot::channel();
        let (gate2_tx, gate2_rx) = oneshot::channel();
        let slow = Arc::new(GatedSlowStore {
            payload: payload.clone(),
            get_part_count: AtomicU64::new(0),
            gates: Mutex::new(VecDeque::from([gate1_rx, gate2_rx])),
        });

        let (has_entered_tx, has_entered_rx) = oneshot::channel();
        let (has_release_tx, has_release_rx) = oneshot::channel();
        // max_bytes below payload.len() so every fill succeeds but is evicted at once.
        let inner_fast = Store::new(MemoryStore::new(&MemorySpec {
            eviction_policy: Some(EvictionPolicy {
                max_bytes: 16,
                ..Default::default()
            }),
        }));
        let fast = Store::new(Arc::new(ScriptedHasFastStore {
            inner: inner_fast,
            has_actions: Mutex::new(VecDeque::from([
                HasAction::Delegate, // leader 1 pass 1
                HasAction::Delegate, // follower pass 1
                HasAction::GateAndDelegate {
                    entered: has_entered_tx,
                    release: has_release_rx,
                }, // follower pass 2 (confirmed miss #1)
            ])),
        }));
        let fast_slow = FastSlowStore::new(&make_spec(), fast, Store::new(slow.clone()));

        let leader1_store = fast_slow.clone();
        let leader1 = tokio::spawn(async move {
            read_with_retries(
                &leader1_store,
                digest.into(),
                0,
                None,
                FAST_STORE_EVICTION_RETRIES,
            )
            .await
        });
        while slow.get_part_count.load(Ordering::Acquire) < 1 {
            tokio::task::yield_now().await;
        }

        // max_retries = 2 lets the follower attach to two consecutive fills
        // and observe two confirmed misses (pass 2 and the post-loop probe).
        let follower_store = fast_slow.clone();
        let follower = tokio::spawn(async move {
            read_with_retries(&follower_store, digest.into(), 0, None, 2).await
        });
        wait_for_loader_holders(&fast_slow, &key, 2).await;

        gate1_tx
            .send(())
            .map_err(|()| make_err!(Code::Internal, "failed to release slow gate 1"))?;
        assert_eq!(
            leader1.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );

        // Wait until the follower enters its pass-2 fast-tier probe, then
        // start leader 2 so the follower attaches to leader 2 after miss #1.
        has_entered_rx
            .await
            .map_err(|e| make_err!(Code::Internal, "follower did not reach pass 2 has(): {e}"))?;

        let leader2_store = fast_slow.clone();
        let leader2 = tokio::spawn(async move {
            read_with_retries(
                &leader2_store,
                digest.into(),
                0,
                None,
                FAST_STORE_EVICTION_RETRIES,
            )
            .await
        });
        while slow.get_part_count.load(Ordering::Acquire) < 2 {
            tokio::task::yield_now().await;
        }

        has_release_tx
            .send(())
            .map_err(|()| make_err!(Code::Internal, "failed to release pass 2 has() gate"))?;
        wait_for_loader_holders(&fast_slow, &key, 2).await;

        gate2_tx
            .send(())
            .map_err(|()| make_err!(Code::Internal, "failed to release slow gate 2"))?;
        assert_eq!(
            leader2.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            follower.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            slow.get_part_count.load(Ordering::Acquire),
            3,
            "leader 1, leader 2, and follower post-loop slow fallback must each read slow"
        );
        assert_eq!(
            fast_slow
                .metrics
                .fast_store_missing_after_fill
                .load(Ordering::Acquire),
            1,
            "two confirmed post-fill misses on the same read must still increment once"
        );
        Ok(())
    }

    /// When the final allowed fill succeeds and sticks in the fast tier, the
    /// post-loop fast-tier check must serve it from fast and must not count
    /// `fast_store_missing_after_fill`.
    #[tokio::test]
    async fn successful_last_fill_does_not_count_missing_after_fill() -> Result<(), Error> {
        let payload = Bytes::from(vec![0xA5u8; 64]);
        let digest = DigestInfo::try_new(VALID_HASH, payload.len())?;
        let key: StoreKey<'static> = digest.into();

        let (gate_tx, gate_rx) = oneshot::channel();
        let slow = Arc::new(GatedSlowStore {
            payload: payload.clone(),
            get_part_count: AtomicU64::new(0),
            gates: Mutex::new(VecDeque::from([gate_rx])),
        });
        let fast = Store::new(MemoryStore::new(&MemorySpec::default()));
        let fast_slow = FastSlowStore::new(&make_spec(), fast, Store::new(slow.clone()));

        let leader_store = fast_slow.clone();
        let leader = tokio::spawn(async move {
            read_with_retries(
                &leader_store,
                digest.into(),
                0,
                None,
                FAST_STORE_EVICTION_RETRIES,
            )
            .await
        });
        while slow.get_part_count.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }

        // max_retries = 1 makes this first fill the follower's last fill.
        let follower_store = fast_slow.clone();
        let follower = tokio::spawn(async move {
            read_with_retries(&follower_store, digest.into(), 0, None, 1).await
        });
        wait_for_loader_holders(&fast_slow, &key, 2).await;

        gate_tx
            .send(())
            .map_err(|()| make_err!(Code::Internal, "failed to release slow gate"))?;

        assert_eq!(
            leader.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            follower.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            fast_slow
                .metrics
                .fast_store_missing_after_fill
                .load(Ordering::Acquire),
            0,
            "a successful last fill that sticks in the fast store must not count as missing_after_fill"
        );
        assert_eq!(
            fast_slow
                .metrics
                .fast_store_hit_count
                .load(Ordering::Acquire),
            1,
            "the follower must be served by the post-loop fast-tier hit"
        );
        assert_eq!(
            slow.get_part_count.load(Ordering::Acquire),
            1,
            "the follower must not fall back to the slow store after a successful last fill"
        );
        Ok(())
    }

    /// When a one-pass follower (`max_retries = 1`) hits a non-`CacheTier`
    /// `has()` error on the final post-fill probe, it must fall back to the
    /// slow store without counting an unconfirmed miss.
    #[tokio::test]
    async fn post_fill_has_error_falls_back_to_slow_without_counting_miss() -> Result<(), Error> {
        let payload = Bytes::from(vec![0x3Cu8; 64]);
        let digest = DigestInfo::try_new(VALID_HASH, payload.len())?;
        let key: StoreKey<'static> = digest.into();

        let (gate_tx, gate_rx) = oneshot::channel();
        let slow = Arc::new(GatedSlowStore {
            payload: payload.clone(),
            get_part_count: AtomicU64::new(0),
            gates: Mutex::new(VecDeque::from([gate_rx])),
        });
        let inner_fast = Store::new(MemoryStore::new(&MemorySpec::default()));
        let fast = Store::new(Arc::new(ScriptedHasFastStore {
            inner: inner_fast,
            has_actions: Mutex::new(VecDeque::from([
                HasAction::Delegate, // leader pass 1
                HasAction::Delegate, // follower pass 1
                HasAction::Fail(make_err!(
                    Code::Unavailable,
                    "simulated transient post-fill has failure"
                )),
            ])),
        }));
        let fast_slow = FastSlowStore::new(&make_spec(), fast, Store::new(slow.clone()));

        let leader_store = fast_slow.clone();
        let leader = tokio::spawn(async move {
            read_with_retries(
                &leader_store,
                digest.into(),
                0,
                None,
                FAST_STORE_EVICTION_RETRIES,
            )
            .await
        });
        while slow.get_part_count.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }

        let follower_store = fast_slow.clone();
        let follower = tokio::spawn(async move {
            read_with_retries(&follower_store, digest.into(), 0, None, 1).await
        });
        wait_for_loader_holders(&fast_slow, &key, 2).await;

        gate_tx
            .send(())
            .map_err(|()| make_err!(Code::Internal, "failed to release slow gate"))?;

        assert_eq!(
            leader.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            follower.await.map_err(|e| make_err!(Code::Internal, "{e:?}"))??,
            payload
        );
        assert_eq!(
            fast_slow
                .metrics
                .fast_store_missing_after_fill
                .load(Ordering::Acquire),
            0,
            "a failed post-fill probe must not count an unconfirmed miss"
        );
        assert_eq!(
            fast_slow
                .metrics
                .fast_store_hit_count
                .load(Ordering::Acquire),
            0,
            "fast store did not serve the follower"
        );
        assert_eq!(
            slow.get_part_count.load(Ordering::Acquire),
            2,
            "follower must fall back to the slow store after a failed final probe"
        );
        assert_eq!(
            fast_slow
                .metrics
                .slow_store_hit_count
                .load(Ordering::Acquire),
            2,
            "leader fill plus follower slow fallback must both count as slow hits"
        );
        Ok(())
    }
}
