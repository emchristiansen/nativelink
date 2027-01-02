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

#[cfg(unix)]
mod snapshot;
#[cfg(unix)]
use snapshot::{Publisher, Snapshot};

use core::cmp;
use core::fmt::{Debug, Display, Formatter};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::io::SeekFrom;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Instant, SystemTime};

use async_lock::RwLock;
#[cfg(unix)]
use async_lock::{Mutex, MutexGuardArc};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt, TryStreamExt};
use futures::{Future, FutureExt, TryFutureExt};
use jiff::Timestamp;
use opentelemetry::KeyValue;
use nativelink_config::stores::FilesystemSpec;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_metric::MetricsComponent;
use nativelink_util::buf_channel::{
    DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair,
};
use nativelink_util::common::{DigestInfo, fs};
use nativelink_util::evicting_map::{
    EvictingMap, EvictionBounds, EvictionSnapshot, InsertCleanup, LenEntry, RemoveFuture, Residence,
    ResidenceState, RetiringCount, UnlinkReport,
};
use nativelink_util::fs::FileSlot;
use nativelink_util::health_utils::{HealthRegistryBuilder, HealthStatus, HealthStatusIndicator};
use nativelink_util::metrics::{CACHE_METRICS, CACHE_RETIREMENT_LANE};
#[cfg(unix)]
use nativelink_util::store_trait::RemoveItemCallback;
use nativelink_util::store_trait::{
    RemoveCallback, StoreDriver, StoreKey, StoreKeyBorrow, StoreOptimizations, UploadSizeInfo,
};
use nativelink_util::{background_spawn, spawn_blocking};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, Take};
use tokio::sync::Semaphore;
use tokio::time::timeout;
use tokio_stream::wrappers::ReadDirStream;
use tracing::{debug, error, info, trace, warn};

use crate::callback_utils::RemoveCallbackHolder;
use crate::cas_utils::is_zero_digest;
use crate::constants::{
    ATIME_TOUCH_QUEUE_CAPACITY, FILESYSTEM_ATIME_TOUCH_INTERVAL, FILESYSTEM_CONTENT_CENSUS_EVERY,
    FILESYSTEM_CONTENT_CENSUS_LOOKUP_BATCH, FILESYSTEM_CONTENT_CENSUS_SAMPLE,
    FILESYSTEM_RETIREMENT_BACKLOG_SAMPLE_EVERY, FILESYSTEM_RETIREMENT_PARALLELISM, METADATA_BURST,
    METADATA_INTERVAL, MIN_FILE_DISK_BYTES, READY_RETIREMENT_JOBS, RETIREMENT_BACKGROUND_UNITS,
    RETIREMENT_DRAIN_BATCH, SETTLE_MAX_READS, SETTLE_PASS_PERIOD, SETTLE_REREAD_INTERVAL,
    SETTLE_TIME, SHARD_SCAN_PARALLELISM, SIMULTANEOUS_METADATA_READS, ZFS_SUPER_MAGIC,
};
use crate::durability::DurabilityBarrier;

/// Once all input is available the store may finish its write without the client.
/// Ordinary caller cancellation keeps its existing behavior until shutdown starts.
struct AcceptedWrite<'a, T: Send + 'static> {
    stopping: &'a tokio_util::sync::CancellationToken,
    operation: Option<futures::future::BoxFuture<'static, Result<T, Error>>>,
}

impl<T: Send + 'static> Drop for AcceptedWrite<'_, T> {
    fn drop(&mut self) {
        if self.stopping.is_cancelled()
            && let Some(write) = self.operation.take()
        {
            background_spawn!("filesystem_shutdown_write", async move {
                if let Err(error) = write.await {
                    warn!(?error, "Accepted write failed during filesystem shutdown");
                }
            });
        }
    }
}

async fn finish_accepted_write<T: Send + 'static>(
    stopping: &tokio_util::sync::CancellationToken,
    write: impl Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Error> {
    let mut pending = AcceptedWrite {
        stopping,
        operation: Some(write.boxed()),
    };
    let result = pending.operation.as_mut().unwrap().await;
    pending.operation.take();
    result
}

// Default size to allocate memory of the buffer when reading files.
const DEFAULT_BUFF_SIZE: usize = 32 * 1024;

pub const STR_FOLDER_V1: &str = "s";
pub const DIGEST_FOLDER_V1: &str = "d";

pub const STR_FOLDER_V2: &str = "s2";
pub const DIGEST_FOLDER_V2: &str = "d2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Filesystem naming layout of a content entry.
pub enum Version {
    Flat,
    V1,
    /// `{folder}/d2/<hash>-<size>-<generation>`: every digest file in one
    /// directory. The temp directory always uses it; content files written
    /// before the content directory was sharded stay here until evicted.
    V2,
    /// `{folder}/d2/<first two hex chars of the hash>/<hash>-<size>-<generation>`:
    /// the content layout for new digest files. Linux serializes creates and
    /// renames in one directory on that directory's inode lock, so a single
    /// directory taking every published blob made every insert queue behind
    /// one lock; 256 directories split that queue 256 ways. Only digest keys
    /// are sharded: a string key has no hash, and string keys are rare in a
    /// CAS, so it keeps the [`Version::V2`] path.
    V2Sharded,
}

/// The number of hex characters of a digest's hash that name its shard
/// directory under `d2`: two characters, 256 directories.
const DIGEST_SHARD_HEX_CHARS: usize = 2;

/// The shard directory name of a digest under the [`Version::V2Sharded`]
/// layout: the first byte of its hash, in lowercase hex, as the hash is
/// written in the file name.
pub fn digest_shard(digest_info: &DigestInfo) -> String {
    format!("{:02x}", digest_info.packed_hash()[0])
}

/// Every shard directory name, `00` to `ff`.
fn all_digest_shards() -> impl Iterator<Item = String> {
    (0..=u8::MAX).map(|byte| format!("{byte:02x}"))
}

/// Whether a directory entry named `name` is a shard directory.
fn is_digest_shard_name(name: &str) -> bool {
    name.len() == DIGEST_SHARD_HEX_CHARS
        && name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The name prefix of a temporary file in a shard: a file being written, or
/// a retired file waiting to be unlinked.
///
/// A rename between two directories takes the filesystem-wide
/// `s_vfs_rename_mutex` in `lock_rename()` and holds it for the whole rename,
/// including the filesystem's own work (on ZFS, waiting in `dmu_tx_assign`).
/// So a temp directory beside the content directory made every publish and
/// every retirement queue on one mutex for the whole filesystem. A rename
/// inside one directory takes only that directory's lock: a sharded file is
/// written as `<shard>/.tmp-<temp digest>-<generation>` and renamed to its
/// content name in the same shard, and retired the same way back.
///
/// The leading dot keeps the name from parsing as a digest, and the startup
/// scan deletes any such file a crash left behind, so none is ever loaded as
/// a blob.
pub const SHARD_TEMP_PREFIX: &str = ".tmp-";

/// The path of a temporary file of the sharded layout: in the shard of
/// `key`, under the content directory. Temporary keys are always digests
/// ([`make_temp_key`]), whose shard is the shard of the key they stand for
/// (only the last eight bytes of the hash change).
fn to_shard_temp_path(content_path: &str, key: &StoreKey<'_>, generation: Generation) -> OsString {
    match key {
        StoreKey::Digest(digest_info) => {
            let shard = digest_shard(digest_info);
            format!(
                "{content_path}/{DIGEST_FOLDER_V2}/{shard}/{SHARD_TEMP_PREFIX}{digest_info}-{generation}"
            )
        }
        StoreKey::Str(str) => {
            format!("{content_path}/{STR_FOLDER_V2}/{SHARD_TEMP_PREFIX}{str}-{generation}")
        }
    }
    .into()
}

/// The shard directories are made at startup. If the shard directory of
/// `file_path` has gone since, makes it again and returns true. Only the
/// shard itself is made: a missing `d2` or content directory is not
/// recreated, and the caller's error stands.
async fn recreate_missing_shard(file_path: &OsStr) -> bool {
    let Some(shard_dir) = Path::new(file_path).parent() else {
        return false;
    };
    let is_shard = shard_dir
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(is_digest_shard_name);
    if !is_shard || fs::metadata(shard_dir).await.is_ok() {
        return false;
    }
    match fs::create_dir(shard_dir).await {
        Ok(()) => {
            warn!(?shard_dir, "Recreated a missing shard directory");
            true
        }
        // Another writer made it first.
        Err(err) if err.code == Code::AlreadyExists => true,
        Err(err) => {
            warn!(
                ?shard_dir,
                ?err,
                "Failed to recreate a missing shard directory"
            );
            false
        }
    }
}

/// The layout a newly published content file of `key` is written in.
const fn content_version_for(key: &StoreKey<'_>) -> Version {
    match key {
        StoreKey::Digest(_) => Version::V2Sharded,
        StoreKey::Str(_) => Version::V2,
    }
}

/// Suffix for the sibling directory that holds per-digest read-only
/// **executable** (0o555) variants of CAS blobs (see
/// [`FilesystemStore::get_executable_source`]). It is a sibling of
/// `content_path` rather than a child so the normal content/temp scan and prune
/// logic never touches it. Cleared on writable startup; entries are
/// regenerable. If the wipe is blocked by a read-only filesystem, executable
/// variants are disabled so surviving files are never trusted.
#[cfg(unix)]
const EXECUTABLE_DIR_SUFFIX: &str = ".exec";

/// The folder of the executable directory that holds the variants of Mach-O
/// main executables, beside [`DIGEST_FOLDER_V2`] for every other variant. The
/// folder a variant is in says how callers materialize it (see
/// [`ExecutableSource`]), so that knowledge is created, wiped and evicted with
/// the file itself. Only used on macOS.
#[cfg(unix)]
const MAIN_EXECUTABLE_FOLDER: &str = "main";

/// The folders of the executable directory a variant may be in, in the order
/// they are searched: the shared folder for every digest, then, on macOS, the
/// main-executable folder. A digest's variant is in one of them at most.
#[cfg(unix)]
fn executable_variant_folders() -> &'static [&'static str] {
    if cfg!(target_os = "macos") {
        &[DIGEST_FOLDER_V2, MAIN_EXECUTABLE_FOLDER]
    } else {
        &[DIGEST_FOLDER_V2]
    }
}

/// Path of `digest`'s executable variant in `folder` of the executable
/// directory.
#[cfg(unix)]
fn executable_variant_path(content_path: &str, folder: &str, digest: &DigestInfo) -> OsString {
    format!("{content_path}{EXECUTABLE_DIR_SUFFIX}/{folder}/{digest}").into()
}

/// The executable variant to materialize an input from, and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutableSource {
    /// Hardlink it into the input tree; every action shares its inode.
    Shared(OsString),
    /// Clone it into the input tree, giving the action a private inode,
    /// because it is a Mach-O main executable. dyld resolves `@executable_path`
    /// from the name the kernel last associated with the executable's vnode,
    /// not from the path that was exec'd, so through a shared inode a tool can
    /// look for its libraries next to the variant, or in another action's tree,
    /// which that action may already have deleted. Libraries are unaffected,
    /// since dyld resolves `@loader_path` from the path it opened; and every
    /// other input has to keep sharing its inode, because clang tells two paths
    /// to one header apart by inode. Only macOS produces this.
    Private(OsString),
}

impl ExecutableSource {
    pub fn path(&self) -> &OsStr {
        match self {
            Self::Shared(path) | Self::Private(path) => path,
        }
    }

    pub fn into_path(self) -> OsString {
        match self {
            Self::Shared(path) | Self::Private(path) => path,
        }
    }
}

const MAX_CONCURRENT_VARIANT_LOOKUPS: usize = 32;

#[derive(Clone, Copy, Debug)]
pub enum FileType {
    Digest,
    String,
}

#[derive(Clone, Copy, Debug)]
enum RetirementKind {
    Delete,
    Rename,
    Variant,
}

#[derive(Debug, MetricsComponent)]
pub struct SharedContext {
    // Shutdown waits for every deletion already submitted to a retirement lane.
    #[metric(help = "Number of active drop spawns")]
    pub active_drop_spawns: AtomicU64,
    deletions_changed: tokio::sync::Notify,
    deletion_failed: AtomicBool,
    /// Unlinks of retired files that failed, other than a file already gone.
    /// Their entries stay retiring, so their bytes stay in the map's retiring
    /// sums until a later unlink (their last reference's drop) or a restart.
    #[metric(help = "Number of failed unlinks of retired files")]
    unlink_failures: AtomicU64,
    #[metric(help = "Path to the configured temp path")]
    temp_path: String,
    #[metric(help = "Path to the configured content path")]
    content_path: String,
    /// Each content shard has its own retirement lane.
    /// Every retirement operation ([`SharedContext::retire_blocking`]) and
    /// every deletion of a retired file ([`SharedContext::retire_file`]) acts
    /// in one directory, and runs in that directory's lane
    /// ([`SharedContext::lane_of`]). A lane runs one retirement operation at
    /// a time, including deletions.
    /// Different lanes run in parallel.
    lanes: RetirementLanes,
    directory_lanes: HashMap<PathBuf, usize>,
    retirement_capacity: Arc<Semaphore>,
    /// Operations waiting for `retirement_capacity`. A deletion batch reads it
    /// after each file and yields its permit when it is not zero (see
    /// [`RetiredFileDrain::delete_batch`]).
    capacity_waiting: AtomicUsize,
    interrupted_deletions: AtomicBool,
    /// Retirements waiting for their lane's admission, and when the waiting
    /// warning is due. Diagnostic only: see [`RetirementWaiters`].
    retirement_waiters: Arc<RetirementWaiters>,
    /// Test hook run on the blocking pool right after a retirement rename or
    /// deletion has succeeded and before it is recorded. See
    /// [`FilesystemStore::set_after_retire_file_hook_for_test`].
    after_retire_file: RetireRenameHook,
    /// Test hook run on the blocking pool by every admitted retirement
    /// operation, before it runs. See
    /// [`FilesystemStore::set_before_retirement_operation_hook_for_test`].
    before_retirement_operation: RetireRenameHook,
    /// Retirement operations from their submission to the blocking pool to
    /// the end of their closure. See [`SharedContext::retire_blocking`].
    retirement_operations: Arc<BlockingOccupancy>,
    /// Admitted retired-file deletion batches from submission to the end of their blocking closure.
    /// See [`SharedContext::retire_blocking`].
    file_deletions: Arc<BlockingOccupancy>,
    /// Test hook run on the blocking pool by a retired-file drain before
    /// each deletion. See
    /// [`FilesystemStore::set_before_file_deletion_hook_for_test`].
    before_file_deletion: RetireRenameHook,
}

/// A lane's current retirement-admission holder, shared by its
/// [`SharedContext`] (which sets it) and its [`RetirementQueue`] (which
/// reports it). Ported from the holder diagnostic of nix-config 530c24d7,
/// without its timer: a retirement waiting for the admission arms no timer,
/// so a retirement future carried to another runtime (a requeued unit) holds
/// no timer of a runtime that may have shut down.
type RetirementHolderSlot = Arc<parking_lot::Mutex<Option<RetirementHolder>>>;

/// One retirement lane of a store. See [`SharedContext::lane_of`].
#[derive(Debug)]
struct RetirementLane {
    /// Admits one retirement operation of this lane at a time. See
    /// [`SharedContext::retire_blocking`].
    admission: Arc<Semaphore>,
    /// The operation holding `admission`, if any. Diagnostic only: the
    /// retirement drain names the longest-held lane's holder in its backlog
    /// report while a unit is pending (see [`RetirementQueue::report_backlog`]).
    holder: RetirementHolderSlot,
    /// Files of this lane's retired entries waiting to be deleted. See
    /// [`SharedContext::retire_file`].
    retired_files: parking_lot::Mutex<RetiredFiles>,
    /// Operations waiting for `admission`. A deletion batch reads it after
    /// each file and yields the lane when it is not zero (see
    /// [`RetiredFileDrain::delete_batch`]).
    waiting: AtomicUsize,
}

impl Default for RetirementLane {
    fn default() -> Self {
        Self {
            admission: Arc::new(Semaphore::new(1)),
            holder: Arc::default(),
            retired_files: parking_lot::Mutex::default(),
            waiting: AtomicUsize::new(0),
        }
    }
}

/// Counts one operation in a waiting count ([`RetirementLane::waiting`] or
/// `SharedContext::capacity_waiting`) until it has the permit or its wait is
/// cancelled.
struct WaitingForPermit<'a>(&'a AtomicUsize);

impl<'a> WaitingForPermit<'a> {
    fn enter(waiting: &'a AtomicUsize) -> Self {
        waiting.fetch_add(1, Ordering::AcqRel);
        Self(waiting)
    }
}

impl Drop for WaitingForPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A store's retirement lanes, shared by its [`SharedContext`] and its
/// [`RetirementQueue`].
type RetirementLanes = Arc<[RetirementLane]>;

/// The holder of `lanes` that has held its admission longest, if any.
fn longest_retirement_holder(lanes: &[RetirementLane]) -> Option<RetirementHolder> {
    lanes
        .iter()
        .filter_map(|lane| lane.holder.lock().clone())
        .min_by_key(|holder| holder.acquired)
}

/// Numbers retirement admissions for [`RetirementHolder::operation_id`].
static NEXT_RETIREMENT_ID: AtomicU64 = AtomicU64::new(0);

/// A snapshot of the operation that took the retirement admission, not proof
/// that it is inside a system call now.
#[derive(Clone, Debug)]
struct RetirementHolder {
    operation_id: u64,
    /// The lane whose admission it holds.
    lane: usize,
    write_id: Option<u64>,
    write_key: Option<String>,
    kind: RetirementKind,
    acquired: Instant,
    /// A waiting retirement's warning named this holder (see
    /// [`RetirementWaiters`]), so its release is reported too.
    reported: bool,
}

/// The retirement admission and its holder record. It lives with the
/// admission in the blocking closure, including after the caller is
/// cancelled, and clears the record before releasing the admission.
struct RetirementAdmission {
    holder: RetirementHolderSlot,
    permit: Option<RetirementPermits>,
}

struct RetirementPermits {
    _directory: tokio::sync::OwnedSemaphorePermit,
    _capacity: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for RetirementAdmission {
    fn drop(&mut self) {
        let reported = self
            .holder
            .lock()
            .take()
            .filter(|holder| holder.reported)
            .map(|holder| (holder.operation_id, holder.acquired.elapsed().as_millis()));
        // The record is cleared before the admission is released, and the
        // warning is logged after both, holding neither.
        drop(self.permit.take());
        if let Some((holder_operation_id, held_ms)) = reported {
            warn!(
                holder_operation_id,
                held_ms, "Reported filesystem retirement admission holder released"
            );
        }
    }
}

/// How long a retirement waits for the admission before it is reported, and
/// how often waits are checked. See [`RetirementWaiters`].
const RETIREMENT_WAIT_WARNING: Duration = Duration::from_secs(5);
const RETIREMENT_WAIT_CHECK: Duration = Duration::from_secs(1);

/// One retirement waiting for the admission.
#[derive(Clone, Debug)]
struct RetirementWaiter {
    /// The lane whose admission it waits for.
    lane: usize,
    write_id: Option<u64>,
    kind: RetirementKind,
    since: Instant,
}

/// The retirements of a store waiting for its admission, ported from the
/// per-waiter warning of the holder diagnostic in nix-config 530c24d7.
///
/// There, each waiting retirement armed a 5 s timer inside its own future and
/// logged a warning naming the holder, at most once per holder, then waited on
/// in place. A retirement future can be requeued by a cancelled drain and
/// polled again on another runtime, where a timer of the first runtime
/// panics. Here a waiting retirement only registers itself (it arms no
/// timer); the store's own watch task ([`watch_retirement_waiters`]) checks
/// the waiters every [`RETIREMENT_WAIT_CHECK`] and, once one has waited
/// [`RETIREMENT_WAIT_WARNING`], logs that warning with the same fields and
/// limit. The release of a reported holder is logged by
/// [`RetirementAdmission`]. Diagnostic only: nothing here admits, orders or
/// cancels a retirement.
///
/// The watch task runs on the runtime that started it and ends with that
/// runtime, which can shut down while the store is still in use (a store
/// shared across runtimes). Each waiting retirement therefore starts the
/// watch task on its own runtime if none is running (see
/// [`SharedContext::watch_retirement_waiters`]), both when it starts waiting
/// and whenever a watch task ends while it waits ([`RetirementWatch`] wakes
/// it through `watch_ended`, which arms no timer); a restart is logged.
#[derive(Debug)]
struct RetirementWaiters {
    waiting: parking_lot::Mutex<HashMap<u64, RetirementWaiter>>,
    warning_ms: AtomicU64,
    check_ms: AtomicU64,
    /// Whether a watch task is running: set when one is started, cleared when
    /// its future is dropped (it returns or panics, or its runtime shuts
    /// down).
    watching: AtomicBool,
    /// Watch tasks started for this store, including the first.
    watch_starts: AtomicU64,
    /// Notified when a watch task ends, so that waiting retirements start
    /// another (see [`SharedContext::acquire_retirement_admission`]).
    watch_ended: tokio::sync::Notify,
    /// Test hook run by [`RetirementWaiters::warn_once_per_holder`] right
    /// after it selects a waiter. See
    /// [`FilesystemStore::set_retirement_wait_selected_hook_for_test`].
    selected: RetireRenameHook,
}

impl Default for RetirementWaiters {
    fn default() -> Self {
        Self {
            waiting: parking_lot::Mutex::default(),
            warning_ms: AtomicU64::new(
                u64::try_from(RETIREMENT_WAIT_WARNING.as_millis()).unwrap_or(u64::MAX),
            ),
            check_ms: AtomicU64::new(
                u64::try_from(RETIREMENT_WAIT_CHECK.as_millis()).unwrap_or(u64::MAX),
            ),
            watching: AtomicBool::new(false),
            watch_starts: AtomicU64::new(0),
            watch_ended: tokio::sync::Notify::new(),
            selected: RetireRenameHook::default(),
        }
    }
}

/// Registers a waiting retirement until dropped: when it is admitted, or when
/// its future is dropped while it waits.
struct WaitingRetirement<'a> {
    waiters: &'a RetirementWaiters,
    operation_id: u64,
}

impl Drop for WaitingRetirement<'_> {
    fn drop(&mut self) {
        self.waiters.waiting.lock().remove(&self.operation_id);
    }
}

impl RetirementWaiters {
    fn wait(&self, operation_id: u64, waiter: RetirementWaiter) -> WaitingRetirement<'_> {
        self.waiting.lock().insert(operation_id, waiter);
        WaitingRetirement {
            waiters: self,
            operation_id,
        }
    }

    fn check_every(&self) -> Duration {
        Duration::from_millis(self.check_ms.load(Ordering::Relaxed))
    }

    /// Logs each retirement waiting past the warning threshold, longest
    /// first, naming the holder of its lane, unless that holder has already
    /// been reported: at most one warning per holder.
    ///
    /// The waiters are selected, and each holder read and marked reported,
    /// under the waiters' lock, taken before a holder's (the only place both
    /// are held; nothing takes them in the other order). A selected waiter is
    /// therefore still waiting while its holder is read: it cannot have been
    /// cancelled, nor admitted (a retirement leaves the waiters before it
    /// publishes itself as its lane's holder, see
    /// [`SharedContext::retire_blocking`]), so it is never reported as
    /// waiting on itself, and a waiter that is gone never uses up the next
    /// holder's one warning. The warnings are logged after every lock is
    /// released.
    fn warn_once_per_holder(&self, lanes: &[RetirementLane]) {
        let warning = Duration::from_millis(self.warning_ms.load(Ordering::Relaxed));
        let reports = {
            let waiting = self.waiting.lock();
            let mut overdue: Vec<(u64, RetirementWaiter)> = waiting
                .iter()
                .filter(|(_, waiter)| waiter.since.elapsed() >= warning)
                .map(|(operation_id, waiter)| (*operation_id, waiter.clone()))
                .collect();
            if overdue.is_empty() {
                return;
            }
            overdue.sort_by_key(|(_, waiter)| waiter.since);
            let selected = self.selected.0.lock().clone();
            if let Some(selected) = selected {
                selected();
            }
            overdue
                .into_iter()
                .filter_map(|(operation_id, waiter)| {
                    let mut holder = lanes[waiter.lane].holder.lock();
                    holder.as_mut().and_then(|holder| {
                        if holder.reported {
                            None
                        } else {
                            holder.reported = true;
                            Some((operation_id, waiter, holder.clone()))
                        }
                    })
                })
                .collect::<Vec<_>>()
        };
        for (operation_id, waiter, holder) in reports {
            warn!(
                operation_id,
                write_id = ?waiter.write_id,
                kind = ?waiter.kind,
                lane = waiter.lane,
                waited_ms = waiter.since.elapsed().as_millis(),
                holder = ?(
                    holder.operation_id,
                    holder.write_id,
                    holder.write_key.as_deref(),
                    holder.kind,
                    holder.acquired.elapsed().as_millis()
                ),
                "Filesystem retirement admission is still waiting; holder is a point-in-time snapshot"
            );
        }
    }
}

/// The store's running watch task, owned by its future: marks it as no
/// longer running once that future is dropped, whether it returned or
/// panicked, its runtime shut down, or it was dropped before its first poll,
/// and wakes the waiting retirements so that one of them starts another.
struct RetirementWatch(Weak<SharedContext>);

impl Drop for RetirementWatch {
    fn drop(&mut self) {
        if let Some(context) = self.0.upgrade() {
            let waiters = &context.retirement_waiters;
            waiters.watching.store(false, Ordering::Release);
            waiters.watch_ended.notify_waiters();
        }
    }
}

/// The store's watch task for [`RetirementWaiters`]. It holds the store's
/// context weakly and ends once the store is gone (or with its runtime).
/// Started by [`SharedContext::watch_retirement_waiters`].
async fn watch_retirement_waiters(watch: RetirementWatch) {
    let context = watch.0.clone();
    loop {
        let Some(every) = context
            .upgrade()
            .map(|c| c.retirement_waiters.check_every())
        else {
            return;
        };
        tokio::time::sleep(every).await;
        let Some(context) = context.upgrade() else {
            return;
        };
        context
            .retirement_waiters
            .warn_once_per_holder(&context.lanes);
    }
}

/// Counts the blocking-pool closures of one kind that have been submitted and
/// have not ended, and the most there have been at once. Each such closure
/// holds, or is queued for, a blocking-pool thread.
#[derive(Debug, Default)]
struct BlockingOccupancy {
    running: AtomicU64,
    peak: AtomicU64,
}

impl BlockingOccupancy {
    fn enter(self: &Arc<Self>) -> OccupancyGuard {
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(running, Ordering::SeqCst);
        OccupancyGuard(self.clone())
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::SeqCst)
    }
}

/// One closure counted by a [`BlockingOccupancy`] until dropped.
struct OccupancyGuard(Arc<BlockingOccupancy>);

impl Drop for OccupancyGuard {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Peak counts of a store's retirement closures on the blocking pool. See
/// [`SharedContext::peak_blocking_retirement_for_test`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockingRetirementPeak {
    /// Most retirement operations (renames, variant unlinks) submitted and
    /// unfinished at once.
    pub operations: u64,
    /// Most retired-file drains submitted and unfinished at once.
    pub file_deletions: u64,
}

type RetireRenameHookFn = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct RetireRenameHook(parking_lot::Mutex<Option<RetireRenameHookFn>>);

impl Debug for RetireRenameHook {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("RetireRenameHook")
            .field(&self.0.lock().is_some())
            .finish()
    }
}

/// The files of retired entries that are waiting to be deleted, and whether a
/// drain task is deleting them.
#[derive(Debug, Default)]
struct RetiredFiles {
    paths: VecDeque<RetiredFile>,
    /// The sum of the bytes in `paths`.
    bytes: u64,
    draining: bool,
}

/// A file waiting in a lane's deletion queue.
#[derive(Debug)]
struct RetiredFile {
    path: OsString,
    /// The bytes its entry counted in the map when it was queued: its
    /// cell's stored size, 0 for a temporary upload file, which was never
    /// counted.
    bytes: u64,
    /// The cell of its entry, which its unlink is reported to.
    residence: Arc<Residence>,
}

impl SharedContext {
    /// A single-lane test store deliberately routes every directory to lane zero.
    fn new(temp_path: String, content_path: String, parallelism: usize) -> Self {
        let mut directory_lanes = HashMap::new();
        if parallelism > 1 {
            let shard_root = Path::new(&content_path).join(DIGEST_FOLDER_V2);
            for shard in all_digest_shards() {
                let index = directory_lanes.len() + 1;
                directory_lanes.insert(shard_root.join(shard), index);
            }
            #[cfg(unix)]
            {
                let variants = format!("{content_path}{EXECUTABLE_DIR_SUFFIX}");
                let index = directory_lanes.len() + 1;
                directory_lanes.insert(Path::new(&variants).join(DIGEST_FOLDER_V2), index);
            }
        }
        let lane_count = directory_lanes.len() + 1;
        Self {
            active_drop_spawns: AtomicU64::new(0),
            deletions_changed: Default::default(),
            deletion_failed: AtomicBool::new(false),
            unlink_failures: AtomicU64::new(0),
            temp_path,
            content_path,
            lanes: (0..lane_count).map(|_| RetirementLane::default()).collect(),
            directory_lanes,
            retirement_capacity: Arc::new(Semaphore::new(parallelism.max(1))),
            capacity_waiting: AtomicUsize::new(0),
            interrupted_deletions: AtomicBool::new(false),
            retirement_waiters: Arc::default(),
            after_retire_file: RetireRenameHook::default(),
            before_retirement_operation: RetireRenameHook::default(),
            retirement_operations: Arc::default(),
            file_deletions: Arc::default(),
            before_file_deletion: RetireRenameHook::default(),
        }
    }

    /// The most retirement closures of this store that have been on the
    /// blocking pool at once: submitted, and not yet at their end.
    pub fn peak_blocking_retirement_for_test(&self) -> BlockingRetirementPeak {
        BlockingRetirementPeak {
            operations: self.retirement_operations.peak(),
            file_deletions: self.file_deletions.peak(),
        }
    }

    fn after_retire_file(&self) {
        let hook = self.after_retire_file.0.lock().clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Content shards and the executable variant directory have distinct lanes.
    /// Other layouts use the shared legacy lane.
    ///
    /// The kernel serializes the operations of one directory on that
    /// directory's inode lock (a create, a rename inside it, an unlink), and
    /// a rename between two directories also takes the filesystem-wide
    /// `s_vfs_rename_mutex`. Operations in different directories that stay
    /// inside their directory do not contend. A sharded file is retired by a
    /// rename inside its own shard ([`SHARD_TEMP_PREFIX`]) and deleted there,
    /// so retirements of different shards run in parallel, while the files
    /// of the other layouts, retired into the temp directory (`d2`, or `s2`
    /// for a string key), share that directory's lane and so still run one
    /// at a time.
    fn lane_of(&self, directory: &OsStr) -> usize {
        self.directory_lanes
            .get(Path::new(directory))
            .copied()
            .unwrap_or(0)
    }

    /// The retirement lane of the directory holding `file_path`.
    fn lane_of_file(&self, file_path: &OsStr) -> usize {
        self.lane_of(
            Path::new(file_path)
                .parent()
                .map_or(file_path, Path::as_os_str),
        )
    }

    /// Starts the watch task for this store's waiting retirements
    /// ([`RetirementWaiters`]) on the current runtime, unless one is running.
    /// A start after the first means an earlier watch task ended while the
    /// store stayed in use (its runtime shut down, or it panicked); it is
    /// logged. Outside a Tokio runtime this starts nothing and leaves the
    /// flag alone, so it never keeps a caller on a runtime from starting one.
    fn watch_retirement_waiters(self: &Arc<Self>) {
        let waiters = &self.retirement_waiters;
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if waiters.watching.swap(true, Ordering::AcqRel) {
            return;
        }
        let starts = waiters.watch_starts.fetch_add(1, Ordering::Relaxed) + 1;
        if starts > 1 {
            warn!(
                temp_path = %self.temp_path,
                watch_starts = starts,
                "Filesystem retirement wait watch task had ended while the store stayed in use; restarted on the current runtime"
            );
        }
        background_spawn!(
            "filesystem_store_retirement_watch",
            watch_retirement_waiters(RetirementWatch(Arc::downgrade(self)))
        );
    }

    /// Waits for the admission of retirement lane `lane`, keeping a watch
    /// task running for the waiting retirements meanwhile: one is started on
    /// this runtime now if none is running, and again whenever a running one
    /// ends while this waits (its runtime shut down while this one survives).
    /// The wake-up is registered before the check, so an end between the two
    /// is not missed. The same acquire future is kept throughout, so the
    /// waiter keeps its place in the lane's queue; dropping this future drops
    /// it, as before. `admitted`, permits the caller already holds (the
    /// lane's admission and a capacity permit, taken without waiting), is
    /// returned as it is.
    async fn acquire_retirement_admission(
        self: &Arc<Self>,
        lane: usize,
        admitted: Option<RetirementPermits>,
    ) -> Result<RetirementPermits, Error> {
        if let Some(admitted) = admitted {
            return Ok(admitted);
        }
        let acquire = async {
            // Join the directory queue first so a busy shard cannot reserve capacity needed by unrelated shards.
            let directory = {
                let _waiting = WaitingForPermit::enter(&self.lanes[lane].waiting);
                self.lanes[lane].admission.clone().acquire_owned().await?
            };
            let capacity = {
                let _waiting = WaitingForPermit::enter(&self.capacity_waiting);
                self.retirement_capacity.clone().acquire_owned().await?
            };
            Ok(RetirementPermits {
                _directory: directory,
                _capacity: capacity,
            })
        };
        tokio::pin!(acquire);
        loop {
            let watch_ended = self.retirement_waiters.watch_ended.notified();
            tokio::pin!(watch_ended);
            watch_ended.as_mut().enable();
            self.watch_retirement_waiters();
            tokio::select! {
                biased;
                permit = &mut acquire => {
                    return permit.map_err(|err: tokio::sync::AcquireError| Error::from_std_err(Code::Internal, &err));
                }
                () = &mut watch_ended => {
                    // A closing runtime can drop a new watcher synchronously.
                    // Yield so it can cancel this waiter before we start another watcher.
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    /// Runs `operation`, a retirement operation of this store in a directory
    /// of retirement lane `lane` ([`Self::lane_of`]), on the blocking pool
    /// once no other operation of that lane is running: the rename of an
    /// evicted entry's file to its temporary name ([`FileEntryImpl::unref`])
    /// or the unlink of an evicted digest's executable variant
    /// ([`ExecutableVariantRemover`]). Operations of one lane are admitted in
    /// the order they arrive; the lanes run in parallel, so at most
    /// [`FILESYSTEM_RETIREMENT_PARALLELISM`] operations run at once.
    ///
    /// The kernel performs one operation at a time in a directory (see
    /// [`Self::lane_of`]). Evictions retire thousands of entries at once, and
    /// several cleanups can overlap (each write retires what its insertion
    /// displaced after releasing its write permit); admitted together, each
    /// operation waiting on a directory held a blocking-pool thread, until
    /// none was left for any other file operation in the process, while
    /// retiring nothing faster. Waiting here holds no thread. The admission
    /// moves into the blocking closure, so the lane's next operation starts
    /// only when this one has really finished, even if the caller is dropped
    /// meanwhile; a closure dropped before it starts releases it unrun. It
    /// takes no open-file permit: a rename or an unlink opens no file, and
    /// waiting for one while admitted could hold every retirement of the
    /// lane behind the writers whose files it retires.
    ///
    /// One operation may rename several entries' files in a row (a job of a
    /// batch of up to [`RETIREMENT_DRAIN_BATCH`], see
    /// [`FileEntry::try_unref_batch`]): it
    /// still holds one thread and one admission, so the protections above
    /// are unchanged, and the wait for the admission and for a blocking-pool
    /// thread is paid once per batch instead of once per file.
    async fn retire_blocking<T: Send + 'static>(
        self: &Arc<Self>,
        kind: RetirementKind,
        lane: usize,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Error> {
        self.retire_with_directory(kind, lane, None, operation)
            .await
    }

    async fn retire_with_directory<T: Send + 'static>(
        self: &Arc<Self>,
        kind: RetirementKind,
        lane: usize,
        admitted: Option<RetirementPermits>,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Error> {
        let trace = RETIRE_TRACE.try_with(Arc::clone).ok();
        if let Some(trace) = &trace {
            trace.retirement_detail(match kind {
                RetirementKind::Delete => "delete_admission",
                RetirementKind::Rename => "rename_admission",
                RetirementKind::Variant => "variant_admission",
            });
        }
        let operation_id = NEXT_RETIREMENT_ID.fetch_add(1, Ordering::Relaxed);
        let waiting = self.retirement_waiters.wait(
            operation_id,
            RetirementWaiter {
                lane,
                write_id: trace.as_ref().map(|t| t.id),
                kind,
                since: Instant::now(),
            },
        );
        let permit = self.acquire_retirement_admission(lane, admitted).await?;
        drop(waiting);
        let holder = &self.lanes[lane].holder;
        *holder.lock() = Some(RetirementHolder {
            operation_id,
            lane,
            write_id: trace.as_ref().map(|t| t.id),
            write_key: trace.as_ref().map(|t| t.key.clone()),
            kind,
            acquired: Instant::now(),
            reported: false,
        });
        let admission = RetirementAdmission {
            holder: holder.clone(),
            permit: Some(permit),
        };
        if let Some(trace) = &trace {
            trace.retirement_detail(match kind {
                RetirementKind::Delete => "delete_queue",
                RetirementKind::Rename => "rename_queue",
                RetirementKind::Variant => "variant_queue",
            });
        }
        let (occupied, before_operation) = match kind {
            RetirementKind::Delete => (self.file_deletions.enter(), None),
            RetirementKind::Rename | RetirementKind::Variant => (
                self.retirement_operations.enter(),
                self.before_retirement_operation.0.lock().clone(),
            ),
        };
        spawn_blocking!("filesystem_store_retire", move || {
            // Dropped in reverse: the closure stops counting as occupied
            // before its admission lets the next operation be submitted.
            let _admission = admission;
            let _occupied = occupied;
            if let Some(trace) = &trace {
                trace.retirement_detail(match kind {
                    RetirementKind::Delete => "delete_operation",
                    RetirementKind::Rename => "rename_operation",
                    RetirementKind::Variant => "variant_operation",
                });
            }
            if let Some(before_operation) = &before_operation {
                before_operation();
            }
            let result = operation();
            if let Some(trace) = &trace {
                trace.retirement_detail(match kind {
                    RetirementKind::Delete => "delete_completion_handoff",
                    RetirementKind::Rename => "rename_completion_handoff",
                    RetirementKind::Variant => "variant_completion_handoff",
                });
            }
            result
        })
        .await
        .map_err(Error::from)
    }

    /// Deletes the file of a retired entry, in the background.
    ///
    /// Retired files are deleted in the lane of their directory
    /// ([`Self::lane_of`]): one at a time per lane, in the order they were
    /// retired, by at most one drain task per lane. A drain's batch yields its
    /// lane and its capacity permit after any file while another operation
    /// waits for either, so that operation waits for one unlink, not a batch.
    /// An eviction retires
    /// thousands of files at once, and the kernel performs only one unlink
    /// at a time in a directory: each holds the directory's inode lock. A
    /// task per file, as before the drains, put one blocking-pool thread per
    /// file to sleep on that lock, until no thread was left for any other
    /// file operation in the process (reads, writes and fsyncs of every
    /// store and the worker), while deleting no faster than one thread does.
    /// The lanes delete in parallel, so a store holds at most
    /// [`FILESYSTEM_RETIREMENT_PARALLELISM`] threads deleting.
    /// Its unlink, or finding it already gone, is reported to `residence`,
    /// which lowers the map's retiring sums if the entry was retiring.
    fn retire_file(self: &Arc<Self>, file_path: OsString, residence: Arc<Residence>) {
        let lane = self.lane_of_file(&file_path);
        let bytes = residence.stored_size();
        {
            let mut retired_files = self.lanes[lane].retired_files.lock();
            retired_files.paths.push_back(RetiredFile {
                path: file_path,
                bytes,
                residence,
            });
            retired_files.bytes = retired_files.bytes.saturating_add(bytes);
        }
        if self.interrupted_deletions.swap(false, Ordering::AcqRel) {
            // The old runtime may have dropped a drain for a different shard.
            for lane in 0..self.lanes.len() {
                self.start_deletions(lane);
            }
        } else {
            self.start_deletions(lane);
        }
    }

    fn start_deletions(self: &Arc<Self>, lane: usize) {
        let mut queue = self.lanes[lane].retired_files.lock();
        if queue.draining || queue.paths.is_empty() {
            return;
        }
        queue.draining = true;
        drop(queue);
        let drain = RetiredFileDrain {
            shared_context: self.clone(),
            lane,
            finished: false,
        };
        background_spawn!("filesystem_delete_files", drain.run());
    }
}

/// The one task allowed to delete the retired files of a store's lane, while
/// it exists. Dropping it unfinished (its blocking closure was dropped without
/// running to the end, e.g. at runtime shutdown) lets the lane's next retired
/// file start a new drain, which also deletes the files this one left queued.
struct RetiredFileDrain {
    shared_context: Arc<SharedContext>,
    /// The lane whose retired files it deletes.
    lane: usize,
    finished: bool,
}

impl RetiredFileDrain {
    async fn run(mut self) {
        let context = self.shared_context.clone();
        loop {
            // Keep the drain guard inside the submitted closure: cancellation
            // cannot start a successor before that closure releases admission.
            match context
                .retire_blocking(RetirementKind::Delete, self.lane, move || {
                    self.delete_batch();
                    self
                })
                .await
            {
                Ok(drain) if drain.finished => return,
                Ok(drain) => self = drain,
                Err(error) => {
                    error!(?error, "Retired-file deletion batch interrupted");
                    return;
                }
            }
        }
    }

    fn delete_batch(&mut self) {
        for _ in 0..RETIRED_FILE_DELETION_BATCH {
            let RetiredFile {
                path: file_path,
                residence,
                ..
            } = {
                let mut retired_files = self.shared_context.lanes[self.lane].retired_files.lock();
                let Some(retired_file) = retired_files.paths.pop_front() else {
                    retired_files.draining = false;
                    self.finished = true;
                    return;
                };
                retired_files.bytes = retired_files.bytes.saturating_sub(retired_file.bytes);
                retired_file
            };
            let before_deletion = self.shared_context.before_file_deletion.0.lock().clone();
            if let Some(before_deletion) = before_deletion {
                before_deletion();
            }
            // Deliberately NOT `fs::remove_file`: unlinking opens no file, so
            // it needs no open-file permit, and waiting for one here could
            // hold the drain behind the writers whose files it is deleting.
            match std::fs::remove_file(&file_path) {
                Ok(()) => {
                    debug!(?file_path, "File deleted");
                    residence.report_unlinked();
                }
                // The file already being gone is the desired end state of a
                // delete, not a failure — e.g. an entry marked Temp after an
                // already-gone unref points at a path that was never created.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    debug!(?file_path, "File already gone, nothing to delete");
                    residence.report_unlinked();
                }
                // Nothing is reported: the entry stays retiring, its bytes
                // counted, until a later unlink of the file.
                Err(err) => {
                    self.shared_context
                        .deletion_failed
                        .store(true, Ordering::Release);
                    self.shared_context
                        .unlink_failures
                        .fetch_add(1, Ordering::Relaxed);
                    error!(?file_path, ?err, "Failed to delete file");
                }
            }
            // .fetch_sub returns previous value, so we subtract one to get approximate current value
            let current_active_drop_spawns = self
                .shared_context
                .active_drop_spawns
                .fetch_sub(1, Ordering::AcqRel)
                - 1;
            if current_active_drop_spawns == 0 {
                self.shared_context.deletions_changed.notify_waiters();
            }
            debug!(
                ?current_active_drop_spawns,
                ?file_path,
                "Dropped a filesystem_delete_file"
            );
            // Yield the lane and the capacity permit to an operation waiting
            // for either. The retirement drain waits for every lane of its
            // batch, so a rename queued behind a whole batch of unlinks held
            // all of the store's retirement for that batch: on 2026-12-11
            // deletion batches held one lane for 10 to 55 s each while the
            // retirement queue grew to 895,035 units. This drain queues again
            // behind the waiter.
            let context = &self.shared_context;
            if context.lanes[self.lane].waiting.load(Ordering::Acquire) > 0
                || context.capacity_waiting.load(Ordering::Acquire) > 0
            {
                break;
            }
        }
        let mut retired_files = self.shared_context.lanes[self.lane].retired_files.lock();
        if retired_files.paths.is_empty() {
            retired_files.draining = false;
            self.finished = true;
        }
    }
}

impl Drop for RetiredFileDrain {
    fn drop(&mut self) {
        if !self.finished {
            let mut retired_files = self.shared_context.lanes[self.lane].retired_files.lock();
            self.shared_context
                .interrupted_deletions
                .store(true, Ordering::Release);
            retired_files.draining = false;
            self.shared_context.deletions_changed.notify_waiters();
        }
    }
}

/// One piece of the cleanup owed to entries that left a store's map.
enum RetirementUnit<Fe> {
    /// A remove callback of an entry (for the CAS, deleting its executable
    /// variant). It runs as returned by the map.
    Callback(RemoveFuture),
    /// An entry to `unref()`: its file is renamed into the temp directory and
    /// deleted once the last reader drops it. `bytes` is what the unit added
    /// to `queued_bytes` when it was queued, which every site that lowers
    /// `queued_bytes` for it subtracts: the entry's counted size can be
    /// corrected while it waits, so it is never read again for this.
    Unref { entry: Arc<Fe>, bytes: u64 },
}

/// Two independent queues: a remove callback and an unref touch different
/// files (for the CAS, an executable variant and the entry's own file), so
/// neither waits for the other. Callbacks run one at a time in queue order;
/// unrefs run in batches.
struct RetirementState<Fe> {
    /// Only [`RetirementUnit::Callback`] units.
    callbacks: VecDeque<RetirementUnit<Fe>>,
    /// Only [`RetirementUnit::Unref`] units.
    unrefs: VecDeque<RetirementUnit<Fe>>,
    /// Whether a [`RetirementDrain`] is running.
    draining: bool,
    /// Bytes (as the map counts them) of the `Unref` units queued or in
    /// progress: evicted entries whose files are still on disk. Released when
    /// the unit's retirement has finished (for an entry only the drain held,
    /// its file is then deleted; see [`RetirementMethod`]) or the unit has
    /// been handed to a detached task because a reader holds it (see
    /// [`RetirementDrain::run`]).
    queued_bytes: u64,
    /// Bytes reserved by writes that have not yet published or failed.
    reserved_bytes: u64,
    /// Largest `queued_bytes + reserved_bytes` seen right after a change.
    peak_bytes: u64,
    /// `None` (the default): reservations are only counted, never waited
    /// for. `Some(cap)`: see [`RetirementQueue::reserve`].
    cap: Option<u64>,
    /// Unrefs handed to detached tasks that have not finished.
    detached_in_flight: u64,
    detached_total: u64,
    /// Detached unrefs whose task has been polled at least once.
    detached_started_total: u64,
    /// Detached unrefs dropped unfinished and put back on the queue.
    requeued_detached_total: u64,
    /// Units whose future panicked, abandoned by the drain (see
    /// [`RetirementDrain::run`]).
    panicked_units_total: u64,
    /// Reservations currently asleep waiting for space.
    waiting_reservations: u64,
}

/// Counts one reservation asleep in [`RetirementQueue::reserve`] until it
/// wakes or is cancelled.
struct WaitingReservation<'a, Fe>(&'a parking_lot::Mutex<RetirementState<Fe>>);

impl<Fe> Drop for WaitingReservation<'_, Fe> {
    fn drop(&mut self) {
        self.0.lock().waiting_reservations -= 1;
    }
}

impl<Fe> RetirementState<Fe> {
    fn note_peak(&mut self) {
        self.peak_bytes = self
            .peak_bytes
            .max(self.queued_bytes.saturating_add(self.reserved_bytes));
    }

    fn settled(&self) -> bool {
        self.queued_units() == 0 && !self.draining && self.detached_in_flight == 0
    }

    fn queued_units(&self) -> usize {
        self.callbacks.len() + self.unrefs.len()
    }

    /// The queue `unit` belongs on.
    fn queue_of(&mut self, unit: &RetirementUnit<Fe>) -> &mut VecDeque<RetirementUnit<Fe>> {
        match unit {
            RetirementUnit::Callback(_) => &mut self.callbacks,
            RetirementUnit::Unref { .. } => &mut self.unrefs,
        }
    }

    fn push_back(&mut self, unit: RetirementUnit<Fe>) {
        self.queue_of(&unit).push_back(unit);
    }

    /// Puts `unit` back at the head of its queue: it was taken and not run.
    fn push_front(&mut self, unit: RetirementUnit<Fe>) {
        self.queue_of(&unit).push_front(unit);
    }
}

/// The retirement of entries that left a filesystem store's map, kept off the
/// paths that evicted them.
///
/// An insertion that crosses the bound (`max_disk_bytes`) evicts down to
/// `max_disk_bytes - evict_disk_bytes`, and the release of an action's input leases can evict an
/// even larger batch (a leased entry cannot be evicted, so the map can be
/// over its limit when the leases end). Each evicted entry's file has to be
/// renamed to a temporary name, one rename at a time in each retirement lane
/// (see [`SharedContext::retire_blocking`]). Run by the writer, or by the
/// action teardown that released the leases, that batch held the writer or
/// the teardown for all of it, and every concurrent writer that queued behind
/// it for the retirement admission. Here the cleanup is queued instead, and
/// one drain task per store runs it, in order: each cleanup's remove
/// callbacks, then its unrefs, as [`InsertCleanup`] runs them. Consecutive
/// unrefs run in batches of up to [`RETIREMENT_DRAIN_BATCH`].
/// Available lanes share up to `READY_RETIREMENT_JOBS` parallel operations per store and busy lanes wait independently.
/// Remove callbacks run one at a time in queue order, beside the unrefs and never in a batch. Of a batch, the drain waits only for the jobs that hold their lanes' admissions and a capacity permit; the other jobs run behind it, up to [`RETIREMENT_BACKGROUND_UNITS`] units (see [`RetirementDrain::run`]).
/// Units start in queue order and may finish in any order; the jobs of one lane are admitted in the order they ask.
///
/// Contracts:
/// - Enqueueing cannot fail and does not wait. An entry is out of the map
///   before its cleanup is queued, so lookups miss it as before.
/// - The drain never waits for an entry's path lock: if a reader holds it,
///   the drain hands that entry's `unref()` to a detached task and moves on.
///   It waits only for the retirement admission, whose holders are running
///   renames and unlinks, and for an executable-variant lease, whose holders
///   are running variant copies. Neither waits for the drain or for a
///   reservation, so no cycle runs through the drain.
/// - A drain dropped unfinished (its task was cancelled, e.g. at runtime
///   shutdown) puts the unit it was running back at the head of the queue, so
///   no unit is silently lost; the next enqueue starts a new drain. Units
///   still queued when the store is dropped are never run: their entries are
///   retiring, so dropping them queues their files for deletion, and a file
///   that deletion does not reach stays at its content path and is indexed
///   again at the next startup; files already renamed into the temp
///   directory are deleted by the startup prune of that directory.
pub struct RetirementQueue<Fe> {
    state: parking_lot::Mutex<RetirementState<Fe>>,
    /// The store's content path, naming the store in backlog reports.
    content_path: String,
    /// The store's retirement lanes, whose longest-held admission holder is
    /// named in backlog reports.
    lanes: RetirementLanes,
    /// How long a drain runs between backlog reports, in milliseconds. See
    /// [`RetirementDrain::run`].
    report_every_ms: AtomicU64,
    /// Woken whenever `queued_bytes` or `reserved_bytes` decreases.
    space_freed: tokio::sync::Notify,
    /// Woken whenever the queue may have become settled.
    settled: tokio::sync::Notify,
    /// Woken whenever units are queued, so that a running drain waiting on
    /// its pieces with nothing queued starts them.
    units_added: tokio::sync::Notify,
}

impl<Fe> Debug for RetirementQueue<Fe> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        let state = self.state.lock();
        f.debug_struct("RetirementQueue")
            .field("units", &state.queued_units())
            .field("draining", &state.draining)
            .field("queued_bytes", &state.queued_bytes)
            .field("reserved_bytes", &state.reserved_bytes)
            .field("cap", &state.cap)
            .field("detached_in_flight", &state.detached_in_flight)
            .finish()
    }
}

/// A snapshot of a store's retirement accounting, for tests and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetirementAccounting {
    pub queued_units: usize,
    pub queued_bytes: u64,
    pub reserved_bytes: u64,
    pub peak_bytes: u64,
    pub draining: bool,
    pub detached_in_flight: u64,
    pub detached_total: u64,
    pub detached_started_total: u64,
    pub requeued_detached_total: u64,
    pub panicked_units_total: u64,
    pub waiting_reservations: u64,
}

/// How long a drain runs before it reports the backlog, and between reports.
///
/// Production exports no metrics by default, so the journal is where a drain
/// that has fallen behind shows; a drain that keeps up within this time logs
/// nothing above debug.
const RETIREMENT_REPORT_EVERY: Duration = Duration::from_secs(10);

/// The most retired files one deletion operation of a lane unlinks
/// ([`RetiredFileDrain::delete_batch`]) before it gives way.
///
/// One operation per file made the deletion pay a blocking-pool round trip
/// per file. On a busy worker (256 actions at once, all using the
/// blocking pool) each submission waits behind other file operations, while
/// the unlinks themselves take microseconds to milliseconds. A batch pays
/// that wait once for this many files, and yields its lane after any file
/// to an operation waiting for it.
const RETIRED_FILE_DELETION_BATCH: usize = 256;

impl<Fe: FileEntry> RetirementQueue<Fe> {
    fn new(content_path: String, lanes: RetirementLanes) -> Self {
        Self {
            content_path,
            lanes,
            report_every_ms: AtomicU64::new(
                u64::try_from(RETIREMENT_REPORT_EVERY.as_millis()).unwrap_or(u64::MAX),
            ),
            state: parking_lot::Mutex::new(RetirementState {
                callbacks: VecDeque::new(),
                unrefs: VecDeque::new(),
                draining: false,
                queued_bytes: 0,
                reserved_bytes: 0,
                peak_bytes: 0,
                cap: None,
                detached_in_flight: 0,
                detached_total: 0,
                detached_started_total: 0,
                requeued_detached_total: 0,
                panicked_units_total: 0,
                waiting_reservations: 0,
            }),
            space_freed: tokio::sync::Notify::new(),
            settled: tokio::sync::Notify::new(),
            units_added: tokio::sync::Notify::new(),
        }
    }

    /// Queues `callbacks` and the unrefs of `entries`, each on its own queue, and starts a drain if
    /// none is running and anything is queued, including units an earlier
    /// drain left when it was dropped.
    fn enqueue(self: &Arc<Self>, callbacks: Vec<RemoveFuture>, entries: Vec<Arc<Fe>>) {
        let mut state = self.state.lock();
        state
            .callbacks
            .extend(callbacks.into_iter().map(RetirementUnit::Callback));
        for entry in entries {
            let bytes = entry.residence().stored_size();
            state.queued_bytes = state.queued_bytes.saturating_add(bytes);
            state.unrefs.push_back(RetirementUnit::Unref { entry, bytes });
        }
        state.note_peak();
        if state.draining || state.queued_units() == 0 {
            // The running drain takes these units before it can find the
            // queue empty: both happen under this lock. It may be waiting
            // on its pieces meanwhile: wake it to start them.
            drop(state);
            self.units_added.notify_waiters();
            return;
        }
        state.draining = true;
        drop(state);
        self.spawn_drain();
    }

    /// Starts a drain. The caller has just set `draining` under the lock.
    fn spawn_drain(self: &Arc<Self>) {
        let drain = RetirementDrain {
            queue: self.clone(),
            pieces: FuturesUnordered::new(),
            finished: false,
        };
        background_spawn!("filesystem_store_retirement_drain", drain.run());
    }

    fn enqueue_cleanup(self: &Arc<Self>, cleanup: InsertCleanup<Arc<Fe>>) {
        let (callbacks, entries) = cleanup.into_parts();
        self.enqueue(callbacks, entries);
    }

    fn release_queued(&self, bytes: u64) {
        let mut state = self.state.lock();
        state.queued_bytes = state.queued_bytes.saturating_sub(bytes);
        drop(state);
        self.space_freed.notify_waiters();
    }

    /// Reserves bytes for an unpublished write.
    /// While waiting, the caller must hold no open-file permit, write permit, indexed entry or executable-variant lease.
    /// With no cap the reservation is only counted.
    /// A capped reservation waits until it fits or the queue and all reservations are empty, so an oversized write can proceed alone.
    async fn reserve(self: &Arc<Self>, bytes: u64) -> SpaceReservation<Fe> {
        loop {
            let notified = self.space_freed.notified();
            tokio::pin!(notified);
            // Registered before the check, so a release between the check
            // and the wait still wakes this waiter.
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                let used = state.queued_bytes.saturating_add(state.reserved_bytes);
                let fits = match state.cap {
                    None => true,
                    Some(cap) => used == 0 || used.saturating_add(bytes) <= cap,
                };
                if fits {
                    state.reserved_bytes = state.reserved_bytes.saturating_add(bytes);
                    state.note_peak();
                    return SpaceReservation {
                        queue: self.clone(),
                        bytes,
                    };
                }
                // The queued bytes this write waits for may belong to units
                // an earlier drain left when it was dropped. No write that
                // waits here can enqueue and restart one, so start it here.
                let restart = !state.draining && state.queued_units() != 0;
                if restart {
                    state.draining = true;
                }
                state.waiting_reservations += 1;
                drop(state);
                if restart {
                    self.spawn_drain();
                }
            }
            let waiting = WaitingReservation(&self.state);
            notified.await;
            drop(waiting);
        }
    }

    fn report_every(&self) -> Duration {
        Duration::from_millis(self.report_every_ms.load(Ordering::Relaxed))
    }

    /// Logs a running drain's backlog at info level. `pending` is the kind
    /// of the unit the drain is waiting for and when it started, if it is
    /// waiting for one.
    fn report_backlog(
        &self,
        started: Instant,
        units_run: u64,
        unref_bytes: u64,
        background_units: usize,
        pending: Option<(&'static str, Instant)>,
    ) {
        let backlog = self.accounting();
        let (pending_unit, pending_ms) = match pending {
            Some((kind, since)) => (kind, since.elapsed().as_millis()),
            None => ("none", 0),
        };
        let holder = longest_retirement_holder(&self.lanes).map(|h| {
            (
                h.operation_id,
                h.lane,
                h.write_id,
                h.write_key,
                h.kind,
                h.acquired.elapsed().as_millis(),
            )
        });
        info!(
            store = %self.content_path,
            units_run,
            unref_bytes,
            elapsed_ms = started.elapsed().as_millis(),
            pending_unit = %pending_unit,
            pending_ms,
            queued_units = backlog.queued_units,
            queued_bytes = backlog.queued_bytes,
            background_units,
            detached_in_flight = backlog.detached_in_flight,
            holder = ?holder,
            "Filesystem store retirement backlog"
        );
    }

    fn accounting(&self) -> RetirementAccounting {
        let state = self.state.lock();
        RetirementAccounting {
            queued_units: state.queued_units(),
            queued_bytes: state.queued_bytes,
            reserved_bytes: state.reserved_bytes,
            peak_bytes: state.peak_bytes,
            draining: state.draining,
            detached_in_flight: state.detached_in_flight,
            detached_total: state.detached_total,
            detached_started_total: state.detached_started_total,
            requeued_detached_total: state.requeued_detached_total,
            panicked_units_total: state.panicked_units_total,
            waiting_reservations: state.waiting_reservations,
        }
    }

    async fn wait_settled(&self) {
        loop {
            let notified = self.settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().settled() {
                return;
            }
            notified.await;
        }
    }

    /// Hands `entry`'s `unref()` to a detached task, which waits for the
    /// reader holding its path lock. Its queued bytes are released by the
    /// caller: from here on the file is held by a reader, as any file a reader
    /// holds.
    ///
    /// The obligation is owned by a [`DetachedUnref`] created here, before
    /// the task is spawned, and moved into it. Dropped unfinished — before its
    /// first poll or while waiting, e.g. because its runtime shut down — it
    /// puts the entry back on the queue with its bytes, so neither the count
    /// nor the unref is lost; the next enqueue starts a drain to run it.
    fn detach_unref(self: &Arc<Self>, entry: Arc<Fe>, bytes: u64) {
        {
            let mut state = self.state.lock();
            state.detached_in_flight += 1;
            state.detached_total += 1;
        }
        let detached = DetachedUnref {
            queue: self.clone(),
            bytes,
            entry: Some(entry),
        };
        background_spawn!("filesystem_store_detached_unref", detached.run());
    }
}

/// A detached `unref()` that is owed until it has finished. See
/// [`RetirementQueue::detach_unref`].
struct DetachedUnref<Fe> {
    queue: Arc<RetirementQueue<Fe>>,
    /// The bytes its unit added to `queued_bytes` when it was queued.
    bytes: u64,
    /// Taken once the unref has finished.
    entry: Option<Arc<Fe>>,
}

impl<Fe: FileEntry> DetachedUnref<Fe> {
    async fn run(mut self) {
        self.queue.state.lock().detached_started_total += 1;
        if let Some(entry) = self.entry.as_ref() {
            entry.unref().await;
        }
        self.entry = None;
    }
}

impl<Fe> Drop for DetachedUnref<Fe> {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock();
        state.detached_in_flight -= 1;
        if let Some(entry) = self.entry.take() {
            // Unfinished: the unref is owed again. `unref()` is safe to run
            // again: it either renamed and recorded the new path, or did
            // neither (see `unref_locked`).
            state.queued_bytes = state.queued_bytes.saturating_add(self.bytes);
            state.unrefs.push_back(RetirementUnit::Unref {
                entry,
                bytes: self.bytes,
            });
            state.requeued_detached_total += 1;
            state.note_peak();
        }
        drop(state);
        self.queue.settled.notify_waiters();
        // A running drain may be waiting on its pieces with nothing queued:
        // wake it to take the requeued unref.
        self.queue.units_added.notify_waiters();
        // A requeued unref is owed by no running drain until one starts; wake
        // waiting reservations so one can start it.
        self.queue.space_freed.notify_waiters();
    }
}

/// Bytes a write has reserved with [`RetirementQueue::reserve`]; released when
/// dropped, once the write has published its file (the map counts it from
/// then on) or has failed.
#[must_use]
pub struct SpaceReservation<Fe> {
    queue: Arc<RetirementQueue<Fe>>,
    bytes: u64,
}

impl<Fe> Debug for SpaceReservation<Fe> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SpaceReservation")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl<Fe> Drop for SpaceReservation<Fe> {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock();
        state.reserved_bytes = state.reserved_bytes.saturating_sub(self.bytes);
        drop(state);
        self.queue.space_freed.notify_waiters();
    }
}

/// The one task allowed to run a store's queued retirement, while it exists.
struct RetirementDrain<Fe> {
    queue: Arc<RetirementQueue<Fe>>,
    /// The pieces of work it has started and not finished: remove callbacks,
    /// and the [`UnrefJob`]s of its batches. Each owns its units
    /// ([`OwedUnits`]), which go back at the queue's head, in order, if the
    /// drain is dropped before they have finished.
    pieces: FuturesUnordered<PieceFuture<Fe>>,
    finished: bool,
}

/// A piece of a drain's work in flight. See [`RetirementDrain::pieces`].
type PieceFuture<Fe> = Pin<Box<dyn Future<Output = PieceDone<Fe>> + Send>>;

/// What a piece of a drain's work is, for its backlog reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PieceKind {
    /// One remove callback.
    Callback,
    /// One [`UnrefJob`] of a batch.
    Unref,
}

impl PieceKind {
    /// Its name in a backlog report's `pending_unit` field.
    const fn name(self) -> &'static str {
        match self {
            Self::Callback => "callback",
            Self::Unref => "unref",
        }
    }
}

/// A finished piece of a drain's work, with the units it ran.
struct PieceDone<Fe> {
    /// The drain's number for the piece.
    id: u64,
    /// Whether the drain waited for it before starting its next batch (an
    /// admitted [`UnrefJob`]), rather than running it behind (a job waiting
    /// for a busy lane, or a callback, which only the next callback waits
    /// for).
    foreground: bool,
    units: Vec<RetirementUnit<Fe>>,
    /// `Ok(None)`: the callback finished. `Ok(Some(outcomes))`: the job
    /// finished, with one outcome per unit. `Err`: its future panicked.
    outcome: Result<Option<Vec<UnrefOutcome>>, Box<dyn core::any::Any + Send>>,
}

/// Units a drain has taken off its queue and not yet finished. Dropped while
/// still owed (the drain was dropped with their piece in flight), it puts
/// them back at the queue's head, in order, with their bytes still counted,
/// so no unit is silently lost, and wakes whatever may start a drain for
/// them.
struct OwedUnits<Fe> {
    queue: Arc<RetirementQueue<Fe>>,
    units: Vec<RetirementUnit<Fe>>,
    owed: bool,
}

impl<Fe> OwedUnits<Fe> {
    /// The units, no longer owed: their piece has finished.
    fn settle(mut self) -> Vec<RetirementUnit<Fe>> {
        self.owed = false;
        core::mem::take(&mut self.units)
    }
}

impl<Fe> Drop for OwedUnits<Fe> {
    fn drop(&mut self) {
        if !self.owed || self.units.is_empty() {
            return;
        }
        let mut state = self.queue.state.lock();
        for unit in self.units.drain(..).rev() {
            state.push_front(unit);
        }
        drop(state);
        self.queue.units_added.notify_waiters();
        self.queue.space_freed.notify_waiters();
    }
}

/// A piece running one remove callback, in place in its [`OwedUnits`], so a
/// callback cancelled part-way is put back as it is and resumed by a later
/// drain.
fn callback_piece<Fe: FileEntry>(
    queue: Arc<RetirementQueue<Fe>>,
    id: u64,
    unit: RetirementUnit<Fe>,
) -> PieceFuture<Fe> {
    let mut owed = OwedUnits {
        queue,
        units: vec![unit],
        owed: true,
    };
    Box::pin(async move {
        // A unit whose future panics can never be polled again. Caught here,
        // the drain abandons it and goes on to the units behind it; uncaught,
        // the drain's `Drop` would put the panicked unit back at the queue's
        // head, and every later drain would panic on it and never reach the
        // rest. Unwind safety: the abandoned future is dropped, never
        // observed again, and the state it shares with the store is behind
        // locks that do not poison.
        let outcome = match owed.units.as_mut_slice() {
            [RetirementUnit::Callback(callback)] => AssertUnwindSafe(callback.as_mut())
                .catch_unwind()
                .await
                .map(|()| None),
            _ => unreachable!("a callback piece holds one callback"),
        };
        PieceDone {
            id,
            foreground: false,
            units: owed.settle(),
            outcome,
        }
    })
}

/// A piece running one [`UnrefJob`] for `units`, the units at its indices.
fn unref_piece<Fe: FileEntry>(
    queue: Arc<RetirementQueue<Fe>>,
    id: u64,
    units: Vec<RetirementUnit<Fe>>,
    job: UnrefJob,
) -> PieceFuture<Fe> {
    let owed = OwedUnits {
        queue,
        units,
        owed: true,
    };
    let foreground = job.admitted;
    let run = job.run;
    Box::pin(async move {
        // See `callback_piece` for why a panic is caught here.
        let outcome = AssertUnwindSafe(run).catch_unwind().await.map(Some);
        PieceDone {
            id,
            foreground,
            units: owed.settle(),
            outcome,
        }
    })
}

/// What woke a drain waiting on its pieces.
enum DrainWake<Fe> {
    Finished(PieceDone<Fe>),
    UnitsAdded,
    ReportDue,
}

impl<Fe: FileEntry> RetirementDrain<Fe> {
    /// Runs queued units until the queue is empty and every piece it started
    /// has finished.
    ///
    /// Callbacks and unrefs are two streams that never wait for each other
    /// (see [`RetirementState`]). Callbacks run one at a time, in queue order:
    /// the next starts when the one before it has finished. A callback runs
    /// behind the unrefs, so a callback waiting seconds for a lane (for the
    /// CAS, every executable variant is in the one `content.exec` lane) holds
    /// back only the callbacks after it, not the unrefs, and consecutive
    /// unrefs form full batches however the two kinds were interleaved when
    /// they were queued.
    /// A batch of unrefs is split into [`UnrefJob`]s. The drain waits for the
    /// jobs that already hold their lanes' admissions and a capacity permit,
    /// which wait only for a blocking thread, and runs the other jobs (of a
    /// busy lane, or of a free lane when no capacity permit was free) behind
    /// it, so a lane held for seconds, or capacity taken by other
    /// retirements, delays only those units, not the batch and every batch
    /// after it. At most [`RETIREMENT_BACKGROUND_UNITS`]
    /// units run behind; at that many it waits for one of them first.
    ///
    /// A run that lasts longer than the queue's report interval
    /// ([`RETIREMENT_REPORT_EVERY`] by default) logs the backlog at info level
    /// once per interval while it runs, and a summary when it catches up, so
    /// a drain that has fallen behind is visible in the journal before it
    /// shows as disk use. The interval is timed while pieces are pending, not
    /// only between them: a piece stalled in the retirement admission, a
    /// rename or a remove callback still produces a report per interval,
    /// naming the oldest pending piece's kind and how long it has been
    /// pending. Reporting never cancels or restarts a piece. Shorter runs log
    /// their summary at debug level.
    ///
    /// "Caught up" means the drain's queue is empty and its pieces have
    /// finished. Unrefs handed to detached tasks may still be pending, and
    /// deleting renamed files is a separate queue: it is not a receipt that
    /// the store's files are gone.
    async fn run(mut self) {
        let started = Instant::now();
        let mut last_report = started;
        let mut units_run: u64 = 0;
        let mut unref_bytes: u64 = 0;
        let mut next_id: u64 = 0;
        // The pieces in flight, by id (so in the order they started), with
        // their kind and start, for the backlog report's pending piece.
        let mut in_flight: BTreeMap<u64, (PieceKind, Instant)> = BTreeMap::new();
        // The admitted jobs of the current batch, which the drain waits for
        // before its next batch.
        let mut foreground: usize = 0;
        // Whether a callback is running: the next waits for it.
        let mut callback_running = false;
        // Units of the pieces running behind the drain.
        let mut background_units: usize = 0;
        loop {
            // Registered before the queue is checked, so a unit queued
            // between the check and the wait still wakes the drain.
            let units_added = self.queue.units_added.notified();
            tokio::pin!(units_added);
            units_added.as_mut().enable();
            let may_start_unrefs =
                foreground == 0 && background_units < RETIREMENT_BACKGROUND_UNITS;
            let may_start = may_start_unrefs || !callback_running;
            if may_start {
                let mut state = self.queue.state.lock();
                if !callback_running && let Some(unit) = state.callbacks.pop_front() {
                    drop(state);
                    let id = next_id;
                    next_id += 1;
                    in_flight.insert(id, (PieceKind::Callback, Instant::now()));
                    callback_running = true;
                    self.pieces
                        .push(callback_piece(self.queue.clone(), id, unit));
                    continue;
                }
                if may_start_unrefs && let Some(unit) = state.unrefs.pop_front() {
                    let mut units = vec![unit];
                    while Fe::BATCHES_UNREFS && units.len() < RETIREMENT_DRAIN_BATCH {
                        let Some(unit) = state.unrefs.pop_front() else {
                            break;
                        };
                        units.push(unit);
                    }
                    drop(state);
                    let unit_started = Instant::now();
                    let entries: Vec<Arc<Fe>> = units
                        .iter()
                        .map(|unit| match unit {
                            RetirementUnit::Unref { entry, .. } => entry.clone(),
                            RetirementUnit::Callback(_) => {
                                unreachable!("a batch holds only unrefs")
                            }
                        })
                        .collect();
                    // The units and `entries` are exactly the drain's
                    // references (`RETIREMENT_DRAIN_REFERENCES`).
                    let jobs = Fe::try_unref_batch(&entries);
                    drop(entries);
                    let mut slots: Vec<Option<RetirementUnit<Fe>>> =
                        units.into_iter().map(Some).collect();
                    for job in jobs {
                        let job_units: Vec<RetirementUnit<Fe>> = job
                            .indices
                            .iter()
                            .map(|&index| {
                                slots[index]
                                    .take()
                                    .expect("each index of a batch is in one job")
                            })
                            .collect();
                        let id = next_id;
                        next_id += 1;
                        in_flight.insert(id, (PieceKind::Unref, unit_started));
                        if job.admitted {
                            foreground += 1;
                        } else {
                            background_units += job_units.len();
                        }
                        self.pieces
                            .push(unref_piece(self.queue.clone(), id, job_units, job));
                    }
                    debug_assert!(
                        slots.iter().all(Option::is_none),
                        "every index of a batch is in a job"
                    );
                    continue;
                }
                if self.pieces.is_empty() {
                    state.draining = false;
                    self.finished = true;
                    drop(state);
                    self.queue.settled.notify_waiters();
                    self.report_caught_up(started, units_run, unref_bytes);
                    return;
                }
            }
            let next_report =
                tokio::time::Instant::from_std(last_report + self.queue.report_every());
            let wake = tokio::select! {
                biased;
                Some(done) = self.pieces.next() => DrainWake::Finished(done),
                () = &mut units_added, if may_start => DrainWake::UnitsAdded,
                () = tokio::time::sleep_until(next_report) => DrainWake::ReportDue,
            };
            let pending = |in_flight: &BTreeMap<u64, (PieceKind, Instant)>| {
                in_flight
                    .first_key_value()
                    .map(|(_, (kind, since))| (kind.name(), *since))
            };
            match wake {
                DrainWake::Finished(done) => {
                    let Some((kind, piece_started)) = in_flight.remove(&done.id) else {
                        unreachable!("every piece is recorded when it starts");
                    };
                    if kind == PieceKind::Callback {
                        callback_running = false;
                    } else if done.foreground {
                        foreground -= 1;
                    } else {
                        background_units -= done.units.len();
                    }
                    if self.finish_piece(done, piece_started, &mut units_run, &mut unref_bytes)
                        == PieceEnd::Stalled
                    {
                        return;
                    }
                    if last_report.elapsed() >= self.queue.report_every() {
                        last_report = Instant::now();
                        self.queue.report_backlog(
                            started,
                            units_run,
                            unref_bytes,
                            background_units,
                            pending(&in_flight),
                        );
                    }
                }
                DrainWake::UnitsAdded => {}
                DrainWake::ReportDue => {
                    last_report = Instant::now();
                    self.queue.report_backlog(
                        started,
                        units_run,
                        unref_bytes,
                        background_units,
                        pending(&in_flight),
                    );
                }
            }
        }
    }

    /// Accounts for a finished piece: releases the bytes of its retired and
    /// detached units, abandons its panicked ones, and puts the ones never
    /// attempted back at the queue's head. Returns [`PieceEnd::Stalled`] if
    /// none of its units ran (its blocking task never started, e.g. at
    /// runtime shutdown): the drain then stops as a dropped drain does, so
    /// the next enqueue or reservation starts a new one, instead of retrying
    /// at once.
    fn finish_piece(
        &self,
        done: PieceDone<Fe>,
        piece_started: Instant,
        units_run: &mut u64,
        unref_bytes: &mut u64,
    ) -> PieceEnd {
        let PieceDone { units, outcome, .. } = done;
        let mut count = units.len() as u64;
        match outcome {
            Ok(Some(outcomes)) => {
                let mut bytes: u64 = 0;
                let mut not_run = Vec::new();
                for (unit, outcome) in units.into_iter().zip(outcomes) {
                    let RetirementUnit::Unref {
                        entry,
                        bytes: unit_bytes,
                    } = unit
                    else {
                        continue;
                    };
                    match outcome {
                        UnrefOutcome::Retired => {
                            bytes = bytes.saturating_add(unit_bytes);
                        }
                        UnrefOutcome::Busy => {
                            bytes = bytes.saturating_add(unit_bytes);
                            self.queue.detach_unref(entry, unit_bytes);
                        }
                        UnrefOutcome::Panicked(message) => {
                            // Its bytes are released there, once.
                            self.abandon_panicked(
                                Some(&RetirementUnit::Unref {
                                    entry,
                                    bytes: unit_bytes,
                                }),
                                Some(message.as_str()),
                                piece_started,
                            );
                        }
                        UnrefOutcome::NotRun => not_run.push(RetirementUnit::Unref {
                            entry,
                            bytes: unit_bytes,
                        }),
                    }
                }
                self.queue.release_queued(bytes);
                *unref_bytes = unref_bytes.saturating_add(bytes);
                if !not_run.is_empty() {
                    // Never attempted: still owed, with their bytes, at the
                    // head of the queue in their order.
                    let requeued = not_run.len();
                    count -= requeued as u64;
                    {
                        let mut state = self.queue.state.lock();
                        for unit in not_run.into_iter().rev() {
                            state.unrefs.push_front(unit);
                        }
                    }
                    if count == 0 {
                        warn!(
                            store = %self.queue.content_path,
                            requeued,
                            "Filesystem store retirement batch did not run; its unrefs are queued again"
                        );
                        *units_run += count;
                        return PieceEnd::Stalled;
                    }
                    warn!(
                        store = %self.queue.content_path,
                        requeued,
                        "Filesystem store retirement batch stopped early; its remaining unrefs are queued again"
                    );
                }
            }
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|message| (*message).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned());
                for unit in &units {
                    self.abandon_panicked(Some(unit), message.as_deref(), piece_started);
                }
            }
            Ok(None) => {}
        }
        *units_run += count;
        PieceEnd::Ran
    }

    /// Accounts for a unit whose future panicked, which the drain abandons.
    ///
    /// A callback's future is the work itself: once it has panicked it cannot
    /// be polled again (unlike a cancelled callback, which `Drop` requeues and
    /// a later drain resumes), so the work it still owed (for the CAS, deleting
    /// an executable variant) is not done. An unref's file is not retired by
    /// this drain: the entry has already left the map, so its file stays where
    /// the panic left it, in the content directory or in the temp directory,
    /// until the entry is dropped: the entry is retiring, so its drop deletes
    /// the file either way, and its bytes stay in the map's retiring count
    /// until then.
    /// Either way the unit is counted in
    /// [`RetirementAccounting::panicked_units_total`] and named in an error,
    /// and an unref's bytes are released so the queue does not count them as
    /// owed forever.
    fn abandon_panicked(
        &self,
        unit: Option<&RetirementUnit<Fe>>,
        message: Option<&str>,
        unit_started: Instant,
    ) {
        let (pending_unit, abandoned_bytes, unref_key) = match unit {
            Some(RetirementUnit::Callback(_)) => ("callback", 0, None),
            Some(RetirementUnit::Unref { entry, bytes }) => (
                "unref",
                *bytes,
                entry
                    .get_encoded_file_path()
                    .try_read()
                    .map(|path| format!("{:?}", path.key)),
            ),
            None => ("none", 0, None),
        };
        self.queue.state.lock().panicked_units_total += 1;
        if abandoned_bytes > 0 {
            self.queue.release_queued(abandoned_bytes);
        }
        error!(
            store = %self.queue.content_path,
            pending_unit,
            pending_ms = unit_started.elapsed().as_millis(),
            abandoned_bytes,
            ?unref_key,
            panic = ?message,
            "Filesystem store retirement unit panicked; the drain abandons it and continues"
        );
    }

    fn report_caught_up(&self, started: Instant, units_run: u64, unref_bytes: u64) {
        let elapsed = started.elapsed();
        let detached_in_flight = self.queue.accounting().detached_in_flight;
        if elapsed >= self.queue.report_every() {
            info!(
                store = %self.queue.content_path,
                units_run,
                unref_bytes,
                elapsed_ms = elapsed.as_millis(),
                detached_in_flight,
                "Filesystem store retirement drain caught up"
            );
        } else {
            debug!(
                store = %self.queue.content_path,
                units_run,
                unref_bytes,
                elapsed_ms = elapsed.as_millis(),
                detached_in_flight,
                "Filesystem store retirement drain caught up"
            );
        }
    }
}

/// How a finished piece left its drain. See [`RetirementDrain::finish_piece`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PieceEnd {
    /// At least one of its units ran; the drain goes on.
    Ran,
    /// None of its units ran; the drain stops.
    Stalled,
}

impl<Fe> Drop for RetirementDrain<Fe> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // The pieces in flight put their units back first, so that a
        // reservation woken below finds them queued.
        drop(core::mem::take(&mut self.pieces));
        let mut state = self.queue.state.lock();
        state.draining = false;
        drop(state);
        // A reservation may be asleep waiting for this drain to free space,
        // and with it gone none will be freed: wake it to recheck, find the
        // queue idle with units left and start a drain itself (see
        // `RetirementQueue::reserve`).
        self.queue.space_freed.notify_waiters();
    }
}

#[derive(Eq, PartialEq, Debug)]
enum PathType {
    Content,
    Temp,
    Custom(OsString),
    /// The file was deleted at its content path by the retirement of its
    /// entry, which nothing else held (see [`RetirementMethod::Delete`]):
    /// nothing of it is left on disk. Its path still resolves to that content
    /// path, where nothing is.
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Generation(u64);

impl Generation {
    pub const fn new(generation: u64) -> Self {
        Self(generation)
    }

    pub const fn inner(&self) -> u64 {
        self.0
    }
}

impl Display for Generation {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// [`EncodedFilePath`] stores the path to the file
/// including the context, path type and key to the file.
/// The whole [`StoreKey`] is stored as opposed to solely
/// the [`DigestInfo`] so that it is more usable for things
/// such as BEP -see Issue #1108
#[derive(Debug)]
pub struct EncodedFilePath {
    settled: AtomicBool,
    snapshot_inode: Option<u64>,
    snapshot_verified: AtomicBool,
    shared_context: Arc<SharedContext>,
    path_type: PathType,
    key: StoreKey<'static>,
    generation: Generation,
    version: Version,
    /// Its entry's cell in the store's map, shared with the entry (see
    /// [`FileEntry::create`]). It says, without this path's lock, whether the
    /// entry has left the map, which decides whether dropping the path deletes
    /// a content file, and its file's unlink is reported to it.
    residence: Arc<Residence>,
}

impl EncodedFilePath {
    /// A path whose entry is in flight: not yet in the store's map.
    fn new(
        shared_context: Arc<SharedContext>,
        path_type: PathType,
        key: StoreKey<'static>,
        generation: Generation,
        version: Version,
    ) -> Self {
        Self {
            shared_context,
            path_type,
            key,
            generation,
            version,
            settled: AtomicBool::new(false),
            snapshot_inode: None,
            snapshot_verified: AtomicBool::new(false),
            // Counted nowhere until its first reading, which the store
            // takes once the file is written or found.
            residence: Arc::new(Residence::new(UnlinkReport::ByStore, 0)),
        }
    }
}

impl EncodedFilePath {
    #[inline]
    fn get_file_path(&self) -> Cow<'_, OsStr> {
        get_file_path_raw(
            &self.path_type,
            self.shared_context.as_ref(),
            &self.key,
            self.generation,
            self.version,
        )
    }
}

#[inline]
fn get_file_path_raw<'a>(
    path_type: &'a PathType,
    shared_context: &SharedContext,
    key: &StoreKey<'a>,
    generation: Generation,
    version: Version,
) -> Cow<'a, OsStr> {
    let folder = match (path_type, version) {
        (PathType::Content | PathType::Deleted, _) => &shared_context.content_path,
        // A temporary file of the sharded layout lives in its key's shard,
        // beside the content file it becomes; see [`SHARD_TEMP_PREFIX`].
        (PathType::Temp, Version::V2Sharded) => {
            return Cow::Owned(to_shard_temp_path(
                &shared_context.content_path,
                key,
                generation,
            ));
        }
        (PathType::Temp, _) => &shared_context.temp_path,
        (PathType::Custom(path), _) => return Cow::Borrowed(path),
    };
    Cow::Owned(to_full_path_from_key(folder, key, generation, version))
}

impl Drop for EncodedFilePath {
    fn drop(&mut self) {
        // `drop()` can be called during shutdown, when every resident entry
        // drops, so a content file is deleted only for an entry its map has
        // retired (left the map, or refused entry) and whose file has not been
        // unlinked. That mark is set under the map's lock in the step that
        // takes the entry out, so a resident entry never deletes its file,
        // whatever the order of drops; a retired one whose retirement was
        // abandoned (a failed rename or delete, a panicked or cancelled
        // unref, a queue dropped with the store) deletes it here.
        match self.path_type {
            PathType::Deleted => return,
            PathType::Content if !self.residence.is_retiring() => return,
            PathType::Content | PathType::Temp | PathType::Custom(_) => {}
        }

        let file_path = self.get_file_path().to_os_string();
        // .fetch_add returns previous value, so we add one to get approximate current value
        let current_active_drop_spawns = self
            .shared_context
            .active_drop_spawns
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        debug!(
            %current_active_drop_spawns,
            ?file_path,
            "Spawned a filesystem_delete_file"
        );
        self.shared_context
            .retire_file(file_path, self.residence.clone());
    }
}

/// This creates the file path from the [`StoreKey`]. If
/// it is a string, the string, prefixed with [`STR_PREFIX`]
/// for backwards compatibility, is stored.
///
/// If it is a [`DigestInfo`], it is prefixed by [`DIGEST_PREFIX`]
/// followed by the string representation of a digest - the hash in hex,
/// a hyphen then the size in bytes
///
/// Previously, only the string representation of the [`DigestInfo`] was
/// used with no prefix
#[inline]
fn to_full_path_from_key(
    folder: &str,
    key: &StoreKey<'_>,
    generation: Generation,
    version: Version,
) -> OsString {
    match (key, version) {
        (StoreKey::Digest(digest_info), Version::Flat) => format!("{folder}/{digest_info}"),
        (StoreKey::Str(str), Version::Flat) => format!("{folder}/{str}"),
        // A string key has no hash to shard by; see [`Version::V2Sharded`].
        (StoreKey::Str(str), Version::V2 | Version::V2Sharded) => {
            format!("{folder}/{STR_FOLDER_V2}/{str}-{generation}")
        }
        (StoreKey::Digest(digest_info), Version::V2Sharded) => {
            let shard = digest_shard(digest_info);
            format!("{folder}/{DIGEST_FOLDER_V2}/{shard}/{digest_info}-{generation}")
        }
        (StoreKey::Str(str), Version::V1) => format!("{folder}/{STR_FOLDER_V1}/{str}"),
        (StoreKey::Digest(digest_info), Version::V2) => {
            format!("{folder}/{DIGEST_FOLDER_V2}/{digest_info}-{generation}")
        }
        (StoreKey::Digest(digest_info), Version::V1) => {
            format!("{folder}/{DIGEST_FOLDER_V1}/{digest_info}")
        }
    }
    .into()
}

/// When [`FilesystemStore`]'s `has` last wrote a file's disk access time, in
/// whole seconds since the Unix epoch; 0 if it has not since the entry was
/// made. It limits those writes to one per file per
/// [`FILESYSTEM_ATIME_TOUCH_INTERVAL`].
///
/// The startup scan rebuilds the eviction order from the files' access times.
/// A `has` promotes an entry in the in-memory order without opening its file,
/// so without this a blob that is only ever asked about (a worker's fast-tier
/// hit touching the server's CAS, which arrives as `FindMissingBlobs`) keeps
/// its old access time and is evicted first after the next restart.
#[derive(Debug, Default)]
pub struct AtimeTouchRecord(AtomicU64);

impl AtimeTouchRecord {
    /// A record for a file whose access time is now, such as one just written.
    pub fn touched_now() -> Self {
        Self(AtomicU64::new(unix_seconds(SystemTime::now())))
    }

    /// Whether the file is due an access-time write at `now_seconds`, taking
    /// the write if so: of concurrent callers, at most one gets `true`.
    fn claim(&self, now_seconds: u64) -> bool {
        let last = self.0.load(Ordering::Relaxed);
        if last != 0 && now_seconds.saturating_sub(last) < FILESYSTEM_ATIME_TOUCH_INTERVAL.as_secs()
        {
            return false;
        }
        self.0
            .compare_exchange(last, now_seconds, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }
}

fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Sets the access time of the file at `path` to `now`, leaving its
/// modification time alone. Opening the file read-only does not itself change
/// its access time.
fn set_file_atime(path: &OsStr, now: SystemTime) -> Result<(), std::io::Error> {
    std::fs::File::open(path)?.set_times(std::fs::FileTimes::new().set_accessed(now))
}

/// A test hook run by the access-time writer before each blocking write.
#[derive(Default)]
struct AtimeWriteHook(parking_lot::Mutex<Option<RetireRenameHookFn>>);

impl Debug for AtimeWriteHook {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("AtimeWriteHook")
            .field(&self.0.lock().is_some())
            .finish()
    }
}

/// Counters of the access-time writes made for a store's `has`; see
/// [`AtimeWriter`].
#[derive(Debug, Default, MetricsComponent)]
pub struct AtimeTouchStats {
    #[metric(help = "Files whose access time a has wrote")]
    pub written: AtomicU64,
    #[metric(
        help = "Files due an access-time write that a has dropped because the writer's queue was full"
    )]
    pub dropped: AtomicU64,
    #[metric(help = "Blocking tasks the access-time writer ran")]
    pub blocking_runs: AtomicU64,
    before_write: AtimeWriteHook,
}

/// The one writer of disk access times for a store's `has`. A `has` puts the
/// entries it found due (see [`AtimeTouchRecord`]) on a queue of at most
/// [`ATIME_TOUCH_QUEUE_CAPACITY`] batches with `try_send`, never waiting; when
/// the queue is full the batch is dropped and counted in
/// [`AtimeTouchStats::dropped`], since an access time is only a hint for the
/// next startup's order. A dropped file is not offered again until its
/// interval has passed. A single task drains the queue and writes each round
/// in one blocking task, so however many `has` batches arrive (as right after
/// a restart, when every loaded entry is due), at most one blocking thread
/// writes access times at a time. The queue holds weak references, so it never
/// keeps an evicted entry, or its file, alive.
#[derive(Debug)]
struct AtimeWriter<Fe> {
    queue: tokio::sync::mpsc::Sender<Vec<Weak<Fe>>>,
    stats: Arc<AtimeTouchStats>,
}

impl<Fe: FileEntry> AtimeWriter<Fe> {
    /// Starts the writer task, which ends when the store, and so the queue's
    /// sender, is dropped.
    fn start() -> Self {
        let (queue, receiver) = tokio::sync::mpsc::channel(ATIME_TOUCH_QUEUE_CAPACITY);
        let stats = Arc::new(AtimeTouchStats::default());
        let worker_stats = stats.clone();
        background_spawn!("filesystem_store_atime_writer", async move {
            run_atime_writer(receiver, worker_stats).await;
        });
        Self { queue, stats }
    }

    /// Queues `entries` for an access-time write, or drops them if the queue
    /// is full.
    fn offer(&self, entries: Vec<Weak<Fe>>) {
        let count = entries.len() as u64;
        if let Err(err) = self.queue.try_send(entries) {
            self.stats.dropped.fetch_add(count, Ordering::Relaxed);
            debug!(
                files = count,
                full = matches!(err, tokio::sync::mpsc::error::TrySendError::Full(_)),
                "Dropped access-time writes after a has"
            );
        }
    }
}

/// The loop of the [`AtimeWriter`] task. Each round takes every queued batch,
/// reads the paths of the entries still alive under their path locks, and
/// writes them in one blocking task, which it waits for before the next round.
/// The write runs after the path locks are released: a file retired in
/// between is gone from that path (a newer file for the key has another
/// generation, so another path), and its write fails with not-found, which is
/// logged at debug. Any other failure is logged at warn. Writing an explicit
/// access time needs the file's owner (or `CAP_FOWNER`), which holds while
/// nativelink writes its own files.
async fn run_atime_writer<Fe: FileEntry>(
    mut receiver: tokio::sync::mpsc::Receiver<Vec<Weak<Fe>>>,
    stats: Arc<AtimeTouchStats>,
) {
    let mut batches = Vec::new();
    while receiver
        .recv_many(&mut batches, ATIME_TOUCH_QUEUE_CAPACITY)
        .await
        > 0
    {
        let mut paths = Vec::new();
        for entries in batches.drain(..) {
            for entry in entries {
                let Some(entry) = entry.upgrade() else {
                    continue;
                };
                paths.push(
                    entry
                        .get_encoded_file_path()
                        .read()
                        .await
                        .get_file_path()
                        .into_owned(),
                );
            }
        }
        if paths.is_empty() {
            continue;
        }
        stats.blocking_runs.fetch_add(1, Ordering::Relaxed);
        let run_stats = stats.clone();
        let written = spawn_blocking!("filesystem_store_atime_writer", move || {
            let hook = run_stats.before_write.0.lock().clone();
            if let Some(hook) = hook {
                hook();
            }
            let now = SystemTime::now();
            for path in paths {
                match set_file_atime(&path, now) {
                    Ok(()) => {
                        run_stats.written.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => debug!(
                        ?err,
                        path = %path.display(),
                        "File retired before its access time was written"
                    ),
                    Err(err) => warn!(
                        ?err,
                        path = %path.display(),
                        "Writing a file's access time after a has failed"
                    ),
                }
            }
        })
        .await;
        if let Err(err) = written {
            warn!(?err, "Task writing access times after a has did not finish");
        }
    }
}

/// The bytes in one unit of `st_blocks`: Linux reports a file's allocation in
/// 512-byte blocks, whatever the filesystem's own block size.
const ST_BLOCK_BYTES: u64 = 512;

/// A file's counted size from a reading of its allocated bytes: at least
/// [`MIN_FILE_DISK_BYTES`] (lattice rule 2 of `cas-disk-bound/design.md`).
pub const fn counted_disk_size(allocated_bytes: u64) -> u64 {
    if allocated_bytes > MIN_FILE_DISK_BYTES {
        allocated_bytes
    } else {
        MIN_FILE_DISK_BYTES
    }
}

/// A pool's transaction groups at one reading of its `txgs` kstat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionGroups {
    /// The group open for new writes: every write already made is in it or
    /// in an earlier group.
    pub open: u64,
    /// The last group whose sync has finished, if any row shows one.
    pub synced: Option<u64>,
}

/// Reads the rows of a ZFS pool's `txgs` kstat
/// (`/proc/spl/kstat/zfs/<pool>/txgs`): a header line, then one row per
/// recent transaction group, its number first and its state (`O` open, `Q`
/// quiescing, `W` waiting for sync, `S` syncing, `C` committed) third.
/// `None` when it has no rows (`zfs_txg_history` 0). The open group is the
/// row in state `O`, or the newest row if none is open.
pub fn parse_transaction_groups(kstat: &str) -> Option<TransactionGroups> {
    let mut newest: Option<u64> = None;
    let mut open: Option<u64> = None;
    let mut synced: Option<u64> = None;
    for row in kstat.lines().skip(1) {
        let mut fields = row.split_whitespace();
        let Some(Ok(group)) = fields.next().map(str::parse::<u64>) else {
            continue;
        };
        let state = fields.nth(1);
        newest = newest.max(Some(group));
        match state {
            Some("O") => open = open.max(Some(group)),
            Some("C") => synced = synced.max(Some(group)),
            _ => {}
        }
    }
    let open = open.or(newest)?;
    Some(TransactionGroups { open, synced })
}

/// When a filesystem's reading of a file's allocated blocks is final.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocationTiming {
    /// It allocates at write (tmpfs, ext4 and the like): a file's first
    /// reading is final, and its store runs no settle pass.
    AtWrite,
    /// ZFS: a file's blocks are allocated when the transaction group holding
    /// its writes syncs, and until then `st_blocks` reads about 1 KiB. Its
    /// store re-reads each file once it is due (see [`SettleQueue`]).
    AtGroupSync,
}

/// What a filesystem store reads of its disk to count its files
/// (`cas-disk-bound/design.md`, R1). The store uses [`KernelDiskProbe`];
/// tests inject one that answers unsettled first.
pub trait DiskProbe: Debug + Send + Sync + 'static {
    /// When this store's readings are final, decided once at its start.
    fn allocation_timing(&self) -> AllocationTiming;

    /// The bytes allocated to the file at `path`, which `metadata` describes:
    /// its `st_blocks` × 512. Called on the blocking pool.
    fn allocated_bytes(&self, path: &Path, metadata: &std::fs::Metadata) -> u64;

    /// The pool's transaction groups, read fresh at every call: `None` when
    /// its `txgs` kstat has no rows (`zfs_txg_history` 0) or cannot be read.
    /// Called on the blocking pool.
    fn transaction_groups(&self) -> Option<TransactionGroups>;
}

/// Why [`KernelDiskProbe::for_content_path`] could not find the pool of a
/// content directory on ZFS. The store still settles its readings, on the
/// time signal (see [`SettleSignal`]).
#[derive(Debug)]
#[allow(dead_code, reason = "its cause is read through its Debug form, in the warning")]
enum PoolLookupFault {
    /// `/proc/self/mountinfo` could not be read.
    MountInfo(std::io::Error),
    /// No mount in `/proc/self/mountinfo` holds the content directory.
    NoMount,
}

/// Why [`KernelDiskProbe::for_content_path`] could not tell the content
/// directory's filesystem. The store then settles its readings, the side
/// that never leaves a file at an unsettled reading.
#[derive(Debug)]
#[allow(dead_code, reason = "its cause is read through its Debug form, in the warning")]
enum FilesystemTypeFault {
    /// `statfs` of the content directory failed.
    #[cfg(target_os = "linux")]
    Statfs(std::io::Error),
    /// The platform has no `statfs` filesystem type to read.
    #[cfg(not(target_os = "linux"))]
    Unsupported,
}

/// The [`DiskProbe`] of a running store: `st_blocks` from the kernel, and the
/// transaction groups from the ZFS pool's kstat.
#[derive(Debug)]
pub struct KernelDiskProbe {
    timing: AllocationTiming,
    /// The pool's `txgs` kstat, if its pool was found.
    kstat_path: Option<PathBuf>,
}

impl KernelDiskProbe {
    /// The probe for a store whose content directory is `content_path`. Its
    /// timing is decided by the filesystem of that directory, its `statfs`
    /// type, not by whether a kstat exists: ZFS settles, anything else
    /// allocates at write. The pool is the first component of the dataset
    /// mounted at the directory (`rpool/cache` gives `rpool`).
    pub fn for_content_path(content_path: &str) -> Self {
        let on_zfs = match Self::is_zfs(Path::new(content_path)) {
            Ok(on_zfs) => on_zfs,
            Err(fault) => {
                warn!(
                    %content_path,
                    ?fault,
                    "Cannot tell the filesystem of the content directory; settling its readings on the time signal"
                );
                true
            }
        };
        if !on_zfs {
            return Self {
                timing: AllocationTiming::AtWrite,
                kstat_path: None,
            };
        }
        let kstat_path = match Self::zfs_pool(Path::new(content_path)) {
            Ok(pool) => Some(PathBuf::from(format!("/proc/spl/kstat/zfs/{pool}/txgs"))),
            Err(fault) => {
                warn!(
                    %content_path,
                    ?fault,
                    "Cannot find the ZFS pool of the content directory; settling its readings on the time signal"
                );
                None
            }
        };
        Self {
            timing: AllocationTiming::AtGroupSync,
            kstat_path,
        }
    }

    #[cfg(target_os = "linux")]
    fn is_zfs(path: &Path) -> Result<bool, FilesystemTypeFault> {
        let stat = rustix::fs::statfs(path)
            .map_err(|errno| FilesystemTypeFault::Statfs(std::io::Error::from(errno)))?;
        #[allow(
            clippy::useless_conversion,
            reason = "the type of `f_type` differs between architectures"
        )]
        let filesystem_type = i64::try_from(stat.f_type).ok();
        Ok(filesystem_type == Some(ZFS_SUPER_MAGIC))
    }

    #[cfg(not(target_os = "linux"))]
    fn is_zfs(_path: &Path) -> Result<bool, FilesystemTypeFault> {
        Err(FilesystemTypeFault::Unsupported)
    }

    /// The pool of the ZFS dataset mounted at the deepest mount point that
    /// holds `path`, from `/proc/self/mountinfo`: each line is the mount's
    /// fields, ` - `, then its filesystem type, its source (the dataset) and
    /// its options; the mount point is the fifth field.
    fn zfs_pool(path: &Path) -> Result<String, PoolLookupFault> {
        let path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let mountinfo =
            std::fs::read_to_string("/proc/self/mountinfo").map_err(PoolLookupFault::MountInfo)?;
        mountinfo
            .lines()
            .filter_map(|line| {
                let (mount, filesystem) = line.split_once(" - ")?;
                let mount_point = Path::new(mount.split_whitespace().nth(4)?);
                let source = filesystem.split_whitespace().nth(1)?;
                path.starts_with(mount_point)
                    .then(|| (mount_point.as_os_str().len(), source))
            })
            .max_by_key(|(depth, _)| *depth)
            .and_then(|(_, source)| source.split('/').next())
            .map(str::to_string)
            .ok_or(PoolLookupFault::NoMount)
    }
}

impl DiskProbe for KernelDiskProbe {
    fn allocation_timing(&self) -> AllocationTiming {
        self.timing
    }

    #[cfg(unix)]
    fn allocated_bytes(&self, _path: &Path, metadata: &std::fs::Metadata) -> u64 {
        use std::os::unix::fs::MetadataExt;
        metadata.blocks().saturating_mul(ST_BLOCK_BYTES)
    }

    /// No `st_blocks` here: the length, the only size the platform reports.
    #[cfg(not(unix))]
    fn allocated_bytes(&self, _path: &Path, metadata: &std::fs::Metadata) -> u64 {
        metadata.len()
    }

    fn transaction_groups(&self) -> Option<TransactionGroups> {
        let kstat = std::fs::read_to_string(self.kstat_path.as_ref()?).ok()?;
        parse_transaction_groups(&kstat)
    }
}

/// A file's first reading (lattice rule 2 of `cas-disk-bound/design.md`):
/// its counted size, and what the settle pass needs to know when it is due.
#[derive(Debug, Clone, Copy)]
struct FirstReading {
    /// `st_blocks` × 512, at least [`MIN_FILE_DISK_BYTES`].
    counted_size: u64,
    /// The pool's open transaction group when it was taken, read fresh;
    /// `None` when the kstat had no rows.
    open_group: Option<u64>,
    taken_at: Instant,
}

impl FirstReading {
    /// Takes a reading of the file at `path` that `metadata` describes. On
    /// the blocking pool.
    fn take(probe: &dyn DiskProbe, path: &Path, metadata: &std::fs::Metadata) -> Self {
        let open_group = match probe.allocation_timing() {
            AllocationTiming::AtWrite => None,
            AllocationTiming::AtGroupSync => probe.transaction_groups().map(|groups| groups.open),
        };
        Self {
            counted_size: counted_disk_size(probe.allocated_bytes(path, metadata)),
            open_group,
            taken_at: Instant::now(),
        }
    }
}

/// What a re-reading of an unsettled file corrects.
enum SettleTarget<Fe> {
    /// An entry, under `key`, whose file is the content file of `generation`
    /// in `version`'s layout. Held weakly: a record never keeps an entry
    /// alive, nor counts as a holder when retirement decides between
    /// deleting and renaming its file.
    Entry {
        key: StoreKey<'static>,
        entry: Weak<Fe>,
        generation: Generation,
        version: Version,
    },
    /// The companion of `key`: its executable variant, at `path`.
    Companion {
        key: StoreKey<'static>,
        path: OsString,
    },
}

/// How far an unsettled file's settling has gone.
#[derive(Debug, Clone, Copy)]
enum SettleProgress {
    /// Waiting for its signal: not yet re-read.
    AwaitingSignal,
    /// Re-read `reads` times, the last re-reading giving `last` (`None` if
    /// the file could not be read then); re-read again at `next_due`.
    Rereading {
        reads: u32,
        last: Option<u64>,
        next_due: Instant,
    },
}

/// A file whose disk reading may not be final yet.
struct UnsettledFile<Fe> {
    target: SettleTarget<Fe>,
    reading: FirstReading,
    /// Its logical length: what it holds while its first reading may
    /// under-count it.
    logical_size: u64,
    progress: SettleProgress,
}

/// Which signal a settle pass used, chosen afresh at each pass
/// (`cas-disk-bound/design.md`, R1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettleSignal {
    /// The pool's `txgs` kstat has rows: a file is due once the group open at
    /// its first reading has synced, at or below `synced`.
    GroupSynced { synced: Option<u64> },
    /// The kstat has no rows: a file is due once [`SETTLE_TIME`] has passed
    /// since its first reading.
    Time,
}

impl SettleSignal {
    fn kind(self) -> &'static str {
        match self {
            Self::GroupSynced { .. } => "group synced",
            Self::Time => "time",
        }
    }

    /// Whether a file not yet re-read is due at `now`. A file read while the
    /// kstat had no rows has no group, and is due by time whatever the
    /// signal.
    fn is_due(self, reading: &FirstReading, now: Instant) -> bool {
        let by_time = now.saturating_duration_since(reading.taken_at) >= SETTLE_TIME;
        match (self, reading.open_group) {
            (Self::GroupSynced { synced }, Some(group)) => synced.is_some_and(|synced| group <= synced),
            (Self::GroupSynced { .. }, None) | (Self::Time, _) => by_time,
        }
    }
}

/// The files of a store on ZFS whose disk readings may not be final, and the
/// settle pass that re-reads them (`cas-disk-bound/design.md`, R1).
///
/// A file is due for its first re-reading once its signal says so; each
/// re-reading is applied at once as a correction through the map
/// ([`EvictingMap::correct_size`], or for a companion
/// [`EvictingMap::correct_companion_size`]), whatever the entry's state, so
/// a correction for an entry not yet inserted is held in its cell and counted
/// at its insert. The file is re-read every [`SETTLE_REREAD_INTERVAL`] until
/// two consecutive re-readings agree or it has been re-read
/// [`SETTLE_MAX_READS`] times; its last re-reading then stands. The pass
/// stats the content path and corrects one size under the map lock.
/// On agreement it tries the path lock without waiting to mark the reading
/// reusable by the next checkpoint.
pub struct SettleQueue<Fe> {
    pacer: Arc<MetadataPacer>,
    state: parking_lot::Mutex<SettleState<Fe>>,
}

// Reserve before dispatch, releasing the lock before any sleep or I/O.
// No unused credit carries across an idle interval.
#[derive(Debug)]
struct MetadataPacer {
    window: parking_lot::Mutex<(Instant, usize)>,
}

impl MetadataPacer {
    fn new() -> Self {
        Self {
            window: parking_lot::Mutex::new((Instant::now(), 0)),
        }
    }

    fn reserve(&self) -> Option<Instant> {
        if !crate::constants::PACE_METADATA || METADATA_INTERVAL.is_zero() {
            return None;
        }
        let mut window = self.window.lock();
        let now = Instant::now();
        if now >= window.0 + METADATA_INTERVAL {
            *window = (now, 0);
        } else if window.1 == METADATA_BURST {
            window.0 += METADATA_INTERVAL;
            window.1 = 0;
        }
        window.1 += 1;
        (window.0 > now).then_some(window.0)
    }

    fn wait_blocking(&self) {
        if let Some(at) = self.reserve() {
            std::thread::sleep(at.saturating_duration_since(Instant::now()));
        }
    }
}

struct SettleState<Fe> {
    /// Files not yet re-read, in the order of their first readings.
    awaiting_signal: VecDeque<UnsettledFile<Fe>>,
    /// Files re-read at least once, in the order of their next re-reading.
    rereading: VecDeque<UnsettledFile<Fe>>,
    /// The logical bytes of the files in `awaiting_signal`.
    awaiting_logical_bytes: u64,
    /// The signal of the last pass, to log when it changes.
    last_signal: Option<&'static str>,
    /// Files whose settling ended at [`SETTLE_MAX_READS`] without two
    /// agreeing re-readings.
    ended_at_max_reads: u64,
}

/// A snapshot of a store's settling, for metrics and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SettleAccounting {
    /// Files whose first reading has not yet been re-read: their counted
    /// size may under-count them.
    pub unsettled_files: u64,
    /// The logical bytes of those files.
    pub unsettled_logical_bytes: u64,
    /// Files re-read at least once, waiting to be re-read again.
    pub rereading_files: u64,
    /// Files whose settling ended at [`SETTLE_MAX_READS`] without two
    /// agreeing re-readings.
    pub ended_at_max_reads: u64,
}

/// One re-reading of an unsettled file.
enum Rereading {
    /// Its counted size now.
    Read(u64),
    /// Its file is not at its path.
    NotFound,
    /// Its file could not be stat'ed for another reason.
    Failed(std::io::Error),
}

impl<Fe> Debug for SettleQueue<Fe> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SettleQueue")
            .field("accounting", &self.accounting())
            .finish()
    }
}

impl<Fe> SettleQueue<Fe> {
    fn new() -> Self {
        Self {
            pacer: Arc::new(MetadataPacer::new()),
            state: parking_lot::Mutex::new(SettleState {
                awaiting_signal: VecDeque::new(),
                rereading: VecDeque::new(),
                awaiting_logical_bytes: 0,
                last_signal: None,
                ended_at_max_reads: 0,
            }),
        }
    }

    fn accounting(&self) -> SettleAccounting {
        let state = self.state.lock();
        SettleAccounting {
            unsettled_files: state.awaiting_signal.len() as u64,
            unsettled_logical_bytes: state.awaiting_logical_bytes,
            rereading_files: state.rereading.len() as u64,
            ended_at_max_reads: state.ended_at_max_reads,
        }
    }

    fn push_awaiting(state: &mut SettleState<Fe>, file: UnsettledFile<Fe>) {
        state.awaiting_logical_bytes = state.awaiting_logical_bytes.saturating_add(file.logical_size);
        state.awaiting_signal.push_back(file);
    }

    /// Enrolls a file at its first reading, on a store whose readings settle
    /// at group sync; on any other store the first reading is final and
    /// nothing is enrolled.
    fn enroll(
        &self,
        timing: AllocationTiming,
        target: SettleTarget<Fe>,
        reading: FirstReading,
        logical_size: u64,
    ) {
        if timing == AllocationTiming::AtWrite {
            return;
        }
        Self::push_awaiting(
            &mut self.state.lock(),
            UnsettledFile {
                target,
                reading,
                logical_size,
                progress: SettleProgress::AwaitingSignal,
            },
        );
    }

    /// Takes the files due at `now` under `signal`, logging the signal if it
    /// differs from the last pass's.
    fn take_due(
        &self,
        signal: SettleSignal,
        now: Instant,
        content_path: &str,
        remaining: &mut (usize, usize),
    ) -> Vec<UnsettledFile<Fe>> {
        let mut state = self.state.lock();
        match state.last_signal {
            Some(last) if last == signal.kind() => {}
            Some(last) => warn!(
                store = %content_path,
                signal = signal.kind(),
                previous = last,
                "Filesystem store settle pass signal changed"
            ),
            None => info!(
                store = %content_path,
                signal = signal.kind(),
                "Filesystem store settle pass signal"
            ),
        }
        state.last_signal = Some(signal.kind());
        let mut due = Vec::new();
        while due.len() < METADATA_BURST
            && remaining.0 > 0
            && state
                .awaiting_signal
                .front()
                .is_some_and(|file| signal.is_due(&file.reading, now))
        {
            remaining.0 -= 1;
            let file = state.awaiting_signal.pop_front().expect("front was just seen");
            state.awaiting_logical_bytes = state.awaiting_logical_bytes.saturating_sub(file.logical_size);
            due.push(file);
        }
        while due.len() < METADATA_BURST
            && remaining.1 > 0
            && state
                .rereading
                .front()
                .is_some_and(|file| match file.progress {
                    SettleProgress::Rereading { next_due, .. } => next_due <= now,
                    SettleProgress::AwaitingSignal => true,
                })
        {
            remaining.1 -= 1;
            due.extend(state.rereading.pop_front());
        }
        due
    }
}

impl<Fe: FileEntry> SettleQueue<Fe> {
    /// The path a re-reading of `target` stats.
    fn path_of(target: &SettleTarget<Fe>, shared_context: &SharedContext) -> OsString {
        match target {
            SettleTarget::Entry {
                key,
                generation,
                version,
                ..
            } => get_file_path_raw(&PathType::Content, shared_context, key, *generation, *version)
                .into_owned(),
            SettleTarget::Companion { path, .. } => path.clone(),
        }
    }

    /// One settle pass at `now`, on the blocking pool: reads the signal,
    /// re-reads every due file, applies each re-reading as a correction, and
    /// hands the cleanup the corrections' evictions owe to `retirement`.
    async fn pass(
        self: &Arc<Self>,
        now: Instant,
        probe: &Arc<dyn DiskProbe>,
        shared_context: &Arc<SharedContext>,
        evicting_map: &Arc<FsEvictingMap<'static, Fe>>,
        retirement: &Arc<RetirementQueue<Fe>>,
    ) -> Result<(), Error> {
        let (settle, probe, shared_context, evicting_map, retirement) = (
            self.clone(),
            probe.clone(),
            shared_context.clone(),
            evicting_map.clone(),
            retirement.clone(),
        );
        spawn_blocking!("filesystem_store_settle_pass", move || {
            settle.pass_blocking(
                now,
                probe.as_ref(),
                &shared_context,
                &evicting_map,
                &retirement,
            );
        })
        .await
        .map_err(Error::from)
    }

    fn pass_blocking(
        &self,
        now: Instant,
        probe: &dyn DiskProbe,
        shared_context: &SharedContext,
        evicting_map: &FsEvictingMap<'static, Fe>,
        retirement: &Arc<RetirementQueue<Fe>>,
    ) {
        let signal = probe
            .transaction_groups()
            .map_or(SettleSignal::Time, |groups| SettleSignal::GroupSynced {
                synced: groups.synced,
            });
        // A pass can run for minutes (a start re-reads every scanned file),
        // so each re-reading is timed by the clock at its stat: `now` plus
        // the time the pass has run, which keeps `now` an injected clock.
        let started = Instant::now();
        // Only consider entries present at the beginning of this pass.
        // A requeued in-flight file must not spin in this same pass.
        let mut remaining = {
            let state = self.state.lock();
            (state.awaiting_signal.len(), state.rereading.len())
        };
        loop {
            let due = self.take_due(signal, now, &shared_context.content_path, &mut remaining);
            if due.is_empty() {
                break;
            }
            for file in due {
                self.pacer.wait_blocking();
                let path = Self::path_of(&file.target, shared_context);
                let read_at = now + started.elapsed();
                let rereading = match std::fs::metadata(&path) {
                    Ok(metadata) => Rereading::Read(counted_disk_size(
                        probe.allocated_bytes(Path::new(&path), &metadata),
                    )),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Rereading::NotFound,
                    Err(err) => Rereading::Failed(err),
                };
                self.apply(
                    file,
                    rereading,
                    read_at,
                    &shared_context.content_path,
                    evicting_map,
                    retirement,
                );
            }
        }
    }

    /// Applies one re-reading of `file`, taken at `read_at`, and requeues it
    /// if it is not settled: its next re-reading is due an interval after
    /// this one.
    fn apply(
        &self,
        mut file: UnsettledFile<Fe>,
        rereading: Rereading,
        read_at: Instant,
        content_path: &str,
        evicting_map: &FsEvictingMap<'static, Fe>,
        retirement: &Arc<RetirementQueue<Fe>>,
    ) {
        let reading = match rereading {
            Rereading::Read(size) => Some(size),
            Rereading::NotFound => {
                // A published file not yet renamed to its content path is
                // still in flight: it is re-read at a later pass. Any other
                // entry or companion whose file is gone has nothing left to
                // count; its sums are its unlink's to lower.
                let in_flight = match &file.target {
                    SettleTarget::Entry { entry, .. } => entry
                        .upgrade()
                        .is_some_and(|entry| entry.residence().state() == ResidenceState::InFlight),
                    SettleTarget::Companion { .. } => false,
                };
                if in_flight {
                    Self::push_awaiting(&mut self.state.lock(), file);
                }
                return;
            }
            Rereading::Failed(err) => {
                warn!(
                    store = %content_path,
                    ?err,
                    "Filesystem store settle pass could not re-read a file; it is re-read later"
                );
                None
            }
        };
        if let Some(size) = reading {
            let cleanup = match &file.target {
                SettleTarget::Entry { key, entry, .. } => {
                    let Some(entry) = entry.upgrade() else {
                        return;
                    };
                    evicting_map.correct_size(key, &entry, size)
                }
                SettleTarget::Companion { key, .. } => {
                    evicting_map.correct_companion_size(key.clone().into(), size)
                }
            };
            if !cleanup.is_empty() {
                retirement.enqueue_cleanup(cleanup);
            }
        }
        let reads = match file.progress {
            SettleProgress::AwaitingSignal => 1,
            SettleProgress::Rereading { reads, last, .. } => {
                if reading.is_some() && reading == last {
                    // Two consecutive re-readings agree: settled.
                    if let SettleTarget::Entry { entry, .. } = &file.target
                        && let Some(entry) = entry.upgrade()
                        && let Some(path) = entry.get_encoded_file_path().try_read()
                    {
                        path.settled.store(true, Ordering::Release);
                    }
                    return;
                }
                reads + 1
            }
        };
        if reads >= SETTLE_MAX_READS {
            // Its last re-reading stands.
            self.state.lock().ended_at_max_reads += 1;
            return;
        }
        file.progress = SettleProgress::Rereading {
            reads,
            last: reading,
            next_due: read_at + SETTLE_REREAD_INTERVAL,
        };
        self.state.lock().rereading.push_back(file);
    }
}

/// Where a store's [`DiskProbe`] comes from.
enum DiskProbeChoice {
    /// The kernel's, for the store's content directory, made once the
    /// directory exists.
    Kernel,
    /// One a test injects.
    Given(Arc<dyn DiskProbe>),
}

/// Who runs a store's settle passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettlePassRunner {
    /// A background task, every [`SETTLE_PASS_PERIOD`], while the store's
    /// map lives.
    Background,
    /// The caller, through [`FilesystemStore::settle_pass_for_test`].
    Caller,
}

/// Starts the settle pass of a store on ZFS: every [`SETTLE_PASS_PERIOD`]
/// until the store's map is dropped.
fn start_settle_pass<Fe: FileEntry>(
    evicting_map: Weak<FsEvictingMap<'static, Fe>>,
    settle: Arc<SettleQueue<Fe>>,
    probe: Arc<dyn DiskProbe>,
    shared_context: Arc<SharedContext>,
    retirement: Arc<RetirementQueue<Fe>>,
) {
    background_spawn!("filesystem_store_settle_pass", async move {
        let mut every = tokio::time::interval(SETTLE_PASS_PERIOD);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let Some(evicting_map) = evicting_map.upgrade() else {
                return;
            };
            if let Err(err) = settle
                .pass(
                    Instant::now(),
                    &probe,
                    &shared_context,
                    &evicting_map,
                    &retirement,
                )
                .await
            {
                warn!(
                    store = %shared_context.content_path,
                    ?err,
                    "Filesystem store settle pass failed; the next pass tries again"
                );
            }
        }
    });
}

/// What [`FileEntry::try_unref_batch`] did with one entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnrefOutcome {
    /// Retired: its file was renamed (or was already gone or already a temp
    /// file), or the rename failed and was logged, as [`FileEntry::try_unref`]
    /// does.
    Retired,
    /// A reader held its path lock; nothing was done to it.
    Busy,
    /// Its retirement panicked part-way; where its file is depends on how far
    /// it got. The message names the failure.
    Panicked(String),
    /// Not attempted (an earlier entry of the batch panicked, or the batch's
    /// blocking task never ran): nothing was done to it and it is still owed.
    NotRun,
}

/// One independent part of a batch of unrefs (see
/// [`FileEntry::try_unref_batch`]): the entries at `indices` in the batch, in
/// order, retired by `run`, which returns one [`UnrefOutcome`] per index.
/// The jobs of a batch finish independently, so the retirement drain does not
/// wait for a slow one to go on with the others.
pub struct UnrefJob {
    /// Positions in the batch of the entries this job retires, in order.
    pub indices: Vec<usize>,
    /// Whether the job already holds every permit it needs (its lanes'
    /// admissions and a capacity permit), so that it waits only for a
    /// blocking thread, never for a permit another retirement holds. A job
    /// that is not admitted holds no permit and waits for its lane and then
    /// for capacity; the drain runs it behind its batch instead of waiting
    /// for it.
    pub admitted: bool,
    /// Retires the entries and returns their outcomes, in `indices` order.
    pub run: Pin<Box<dyn Future<Output = Vec<UnrefOutcome>> + Send>>,
}

impl Debug for UnrefJob {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("UnrefJob")
            .field("indices", &self.indices)
            .field("admitted", &self.admitted)
            .finish_non_exhaustive()
    }
}

pub trait FileEntry: LenEntry + Send + Sync + Debug + 'static {
    /// Responsible for creating the underlying `FileEntry`. `data_size` is
    /// the file's logical length; its counted size is its first reading,
    /// stored in its path's [`Residence`] cell (see
    /// [`Residence::record_first_reading`]).
    fn create(
        data_size: u64,
        generation: Generation,
        encoded_file_path: RwLock<EncodedFilePath>,
    ) -> Self;

    /// Creates a (usually) temp file, opens it and returns the path to the temp file.
    fn make_and_open_file(
        generation: Generation,
        encoded_file_path: EncodedFilePath,
    ) -> impl Future<Output = Result<(Self, FileSlot, OsString), Error>> + Send
    where
        Self: Sized;

    /// Returns the file generation.
    fn generation(&self) -> Generation;

    /// Returns the underlying size of the data in bytes
    fn data_size(&self) -> u64;

    /// Returns the underlying reference to the size of the data in bytes
    fn data_size_mut(&mut self) -> &mut u64;

    /// Gets the underlying `EncodedfilePath`.
    fn get_encoded_file_path(&self) -> &RwLock<EncodedFilePath>;

    /// When `has` last wrote this entry's disk access time; see
    /// [`AtimeTouchRecord`].
    fn atime_touch_record(&self) -> &AtimeTouchRecord;

    /// Like [`LenEntry::unref`], but returns `false` at once, having done
    /// nothing, if it would first have to wait for the entry's path lock (a
    /// reader is using the file). The retirement drain uses it so that it
    /// never waits behind a reader; see [`RetirementQueue`]. The default waits
    /// like `unref()`, for entry types without a path lock.
    fn try_unref(&self) -> impl Future<Output = bool> + Send {
        async move {
            self.unref().await;
            true
        }
    }

    /// Whether the retirement drain hands this type's consecutive unrefs to
    /// [`Self::try_unref_batch`] in batches of up to
    /// [`RETIREMENT_DRAIN_BATCH`]. If not (the default), it runs each one
    /// alone with [`Self::try_unref`], so a unit whose future panics is
    /// abandoned alone (see [`RetirementQueue`]).
    /// [`FileEntryImpl`] batches: its batch does its fallible work on the
    /// blocking pool, where a panic is reported as a failed join instead.
    const BATCHES_UNREFS: bool = false;

    /// [`Self::try_unref`] for each of `entries`, all of one store, split
    /// into [`UnrefJob`]s that together cover every index of `entries` once
    /// and each return one [`UnrefOutcome`] per entry. The retirement drain
    /// uses it for a batch of consecutive unrefs when [`Self::BATCHES_UNREFS`]
    /// is set. It is called with exactly the drain's references to the
    /// entries ([`RETIREMENT_DRAIN_REFERENCES`]) and returns at once; the
    /// jobs hold no reference to `entries` beyond what they clone.
    /// The default is one admitted job that runs them one after another.
    /// [`FileEntryImpl`] makes one job per group of lanes, each running in
    /// parallel with the others.
    fn try_unref_batch(entries: &[Arc<Self>]) -> Vec<UnrefJob>
    where
        Self: Sized,
    {
        let entries: Vec<Arc<Self>> = entries.to_vec();
        vec![UnrefJob {
            indices: (0..entries.len()).collect(),
            admitted: true,
            run: Box::pin(async move {
                let mut outcomes = Vec::with_capacity(entries.len());
                for entry in &entries {
                    outcomes.push(if entry.try_unref().await {
                        UnrefOutcome::Retired
                    } else {
                        UnrefOutcome::Busy
                    });
                }
                outcomes
            }),
        }]
    }

    /// Returns a reader that will read part of the underlying file.
    fn read_file_part(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Future<Output = Result<Take<FileSlot>, Error>> + Send;

    /// [`Self::read_file_part`] together with the part's first piece, of up
    /// to `piece_bytes` bytes in a buffer that starts at `capacity`, opened,
    /// checked and read in one blocking task. The outer
    /// error is the one `read_file_part` would have returned; the inner one
    /// is the first read's. The reader goes on from the end of the piece.
    fn read_file_part_with_first_piece(
        &self,
        offset: u64,
        length: u64,
        piece_bytes: usize,
        capacity: usize,
    ) -> impl Future<Output = Result<(Take<FileSlot>, Result<fs::FilePiece, Error>), Error>> + Send;

    /// This function is a safe way to extract the file name of the underlying file. To protect users from
    /// accidentally creating undefined behavior we encourage users to do the logic they need to do with
    /// the filename inside this function instead of extracting the filename and doing the logic outside.
    /// This is because the filename is not guaranteed to exist after this function returns, however inside
    /// the callback the file is always guaranteed to exist and immutable.
    /// DO NOT USE THIS FUNCTION TO EXTRACT THE FILENAME AND STORE IT FOR LATER USE.
    fn get_file_path_locked<
        T,
        Fut: Future<Output = Result<T, Error>> + Send,
        F: FnOnce(OsString) -> Fut + Send,
    >(
        &self,
        handler: F,
    ) -> impl Future<Output = Result<T, Error>> + Send;
}

fn needs_snapshot_check(entry: &impl FileEntry) -> bool {
    entry.get_encoded_file_path().try_read().is_none_or(|path| {
        path.snapshot_inode.is_some() && !path.snapshot_verified.load(Ordering::Acquire)
    })
}

pub struct FileEntryImpl {
    /// The file's logical length, which reads and `has` report.
    data_size: u64,
    // We lock around this as it gets rewritten when we move between temp and content types.
    // Shared so that a retirement rename can own the write guard until it has
    // recorded the file's new path (see `unref_locked`).
    encoded_file_path: Arc<RwLock<EncodedFilePath>>,
    /// Its cell in the store's map: the same cell as its path's. Its stored
    /// size is the file's counted size on disk, which `len()` returns.
    residence: Arc<Residence>,
    generation: Generation,
    atime_touch: AtimeTouchRecord,
}

impl FileEntryImpl {
    pub fn get_shared_context_for_test(&mut self) -> Arc<SharedContext> {
        self.encoded_file_path
            .read_blocking()
            .shared_context
            .clone()
    }
}

impl FileEntry for FileEntryImpl {
    const BATCHES_UNREFS: bool = true;

    fn create(
        data_size: u64,
        generation: Generation,
        mut encoded_file_path: RwLock<EncodedFilePath>,
    ) -> Self {
        let residence = encoded_file_path.get_mut().residence.clone();
        Self {
            data_size,
            encoded_file_path: Arc::new(encoded_file_path),
            residence,
            generation,
            atime_touch: AtimeTouchRecord::default(),
        }
    }

    /// This encapsulates the logic for the edge case of if the file fails to create
    /// the cleanup of the file is handled without creating a `FileEntry`, which would
    /// try to cleanup the file as well during `drop()`.
    async fn make_and_open_file(
        generation: Generation,
        encoded_file_path: EncodedFilePath,
    ) -> Result<(Self, FileSlot, OsString), Error> {
        let temp_full_path = encoded_file_path.get_file_path().to_os_string();
        let mut created = fs::create_file(temp_full_path.clone()).await;
        if matches!(&created, Err(err) if err.code == Code::NotFound)
            && recreate_missing_shard(&temp_full_path).await
        {
            created = fs::create_file(temp_full_path.clone()).await;
        }
        let temp_file_result = futures::future::ready(created)
            .or_else(|mut err| async {
                let remove_result = fs::remove_file(&temp_full_path).await.err_tip(|| {
                    format!(
                        "Failed to remove file {} in filesystem store",
                        temp_full_path.display()
                    )
                });
                if let Err(remove_err) = remove_result {
                    err = err.merge(remove_err);
                }
                warn!(?err, ?temp_full_path, "Failed to create file",);
                Err(err).err_tip(|| {
                    format!(
                        "Failed to create {} in filesystem store",
                        temp_full_path.display()
                    )
                })
            })
            .await?;

        let mut entry = <Self as FileEntry>::create(
            0, /* Unknown yet, we will fill it in later */
            generation,
            RwLock::new(encoded_file_path),
        );
        // A new file's access time is its creation time.
        entry.atime_touch = AtimeTouchRecord::touched_now();
        Ok((entry, temp_file_result, temp_full_path))
    }

    fn data_size(&self) -> u64 {
        self.data_size
    }

    fn generation(&self) -> Generation {
        self.generation
    }

    fn data_size_mut(&mut self) -> &mut u64 {
        &mut self.data_size
    }

    fn get_encoded_file_path(&self) -> &RwLock<EncodedFilePath> {
        &self.encoded_file_path
    }

    fn atime_touch_record(&self) -> &AtimeTouchRecord {
        &self.atime_touch
    }

    async fn try_unref(&self) -> bool {
        let Some(encoded_file_path) = self.encoded_file_path.try_write_arc() else {
            return false;
        };
        unref_locked(encoded_file_path).await;
        true
    }

    /// Retires the files in parallel across available lanes, with a separate operation per waiting lane.
    /// An entry that nothing but the caller holds
    /// ([`RETIREMENT_DRAIN_REFERENCES`]) is deleted outright; any other is
    /// renamed, for its holders to read (see [`RetirementMethod`]).
    /// Each lane keeps its entries in their order in `entries`.
    /// An entry's path lock is taken inside its lane's operation, without
    /// waiting, just before its rename, and released as soon as the rename is
    /// recorded: an entry a reader holds is `Busy` and untouched, as in
    /// [`Self::try_unref`], and an operation that never starts locks nothing
    /// (each of its entries is `NotRun`). An entry whose path lock is held for
    /// writing when its lane is chosen (by a retirement of its own) is `Busy`
    /// too, and goes to no lane (its job returns at once).
    /// Each job is independent: a job whose lanes and a capacity permit were
    /// free when the batch was split already holds them and is `admitted`; a
    /// job of a busy lane, or of a free lane when no capacity permit was free
    /// and no admitted job could take the lane in, holds nothing and waits
    /// for its lane and then for capacity, and its batch's other jobs do not
    /// wait for it.
    fn try_unref_batch(entries: &[Arc<Self>]) -> Vec<UnrefJob> {
        let mut unplaced = Vec::new();
        // The entries of each lane, by their index in `entries`, in order.
        // The lane is read under a shared lock taken and dropped at once: it
        // never waits.
        let mut lanes: Vec<(usize, Arc<SharedContext>, Vec<usize>)> = Vec::new();
        for (index, entry) in entries.iter().enumerate() {
            let Some((lane, shared_context)) = entry
                .encoded_file_path
                .try_read()
                .map(|path| (retirement_lane(&path), path.shared_context.clone()))
            else {
                unplaced.push(index);
                continue;
            };
            match lanes
                .iter_mut()
                .find(|(other, ctx, _)| *other == lane && Arc::ptr_eq(ctx, &shared_context))
            {
                Some((_, _, indices)) => indices.push(index),
                None => lanes.push((lane, shared_context, vec![index])),
            }
        }
        // Place the largest directories first so the smallest job can absorb each remaining directory.
        lanes.sort_unstable_by_key(|(_, _, indices)| cmp::Reverse(indices.len()));
        // Contended directories still wait independently, without holding any other permit.
        // An admitted job holds its lanes' admissions and a capacity permit,
        // all taken here without waiting, so it waits only for a blocking
        // thread: it never holds a lane while it waits for capacity.
        let mut jobs: Vec<RenameJob> = Vec::new();
        for (lane, context, indices) in lanes {
            let busy = |lane, context, indices| RenameJob {
                lane,
                context,
                indices,
                admission: None,
                extra_directories: Vec::new(),
            };
            let Ok(directory) = context.lanes[lane].admission.clone().try_acquire_owned() else {
                jobs.push(busy(lane, context, indices));
                continue;
            };
            let ready = jobs.iter().enumerate().filter(|(_, job)| {
                job.admission.is_some() && Arc::ptr_eq(&job.context, &context)
            });
            let smallest = ready.clone().min_by_key(|(_, job)| job.indices.len()).map(|(index, _)| index);
            // A new admitted job needs a capacity permit now. Without one,
            // the lane joins the smallest admitted job, whose permit covers
            // it; with no admitted job, the lane's admission is released and
            // its entries wait like a busy lane's, holding nothing.
            let capacity = if ready.count() == READY_RETIREMENT_JOBS {
                None
            } else {
                context.retirement_capacity.clone().try_acquire_owned().ok()
            };
            match (capacity, smallest) {
                (Some(capacity), _) => jobs.push(RenameJob {
                    lane,
                    context,
                    indices,
                    admission: Some(RetirementPermits {
                        _directory: directory,
                        _capacity: capacity,
                    }),
                    extra_directories: Vec::new(),
                }),
                (None, Some(index)) => {
                    let job = &mut jobs[index];
                    job.extra_directories.push(directory);
                    job.indices.extend(indices);
                }
                (None, None) => {
                    drop(directory);
                    jobs.push(busy(lane, context, indices));
                }
            }
        }
        let mut unref_jobs: Vec<UnrefJob> = Vec::with_capacity(jobs.len() + 1);
        if !unplaced.is_empty() {
            let busy = vec![UnrefOutcome::Busy; unplaced.len()];
            unref_jobs.push(UnrefJob {
                indices: unplaced,
                admitted: true,
                run: Box::pin(futures::future::ready(busy)),
            });
        }
        unref_jobs.extend(jobs.into_iter().map(
            |RenameJob {
                 lane,
                 context,
                 indices,
                 admission,
                 extra_directories,
             }| {
                // Once the entry leaves the map, new readers cannot acquire it.
                // The access-time writer may upgrade its weak reference, but only updates the timestamp and tolerates NotFound.
                // The method is chosen here, while the caller holds exactly
                // its own references to the entries; the job holds none.
                let locks: Vec<_> = indices
                    .iter()
                    .map(|&index| {
                        let entry = &entries[index];
                        let method = if Arc::strong_count(entry) == RETIREMENT_DRAIN_REFERENCES {
                            RetirementMethod::Delete
                        } else {
                            RetirementMethod::Rename
                        };
                        (entry.encoded_file_path.clone(), method)
                    })
                    .collect();
                let admitted = admission.is_some();
                let count = indices.len();
                UnrefJob {
                    indices,
                    admitted,
                    run: Box::pin(async move {
                        let progress = Arc::new(BatchProgress::default());
                        let renamed = context
                            .retire_with_directory(RetirementKind::Rename, lane, admission, {
                                let progress = progress.clone();
                                move || {
                                    let _directories = extra_directories;
                                    unref_batch_blocking(&locks, &progress)
                                }
                            })
                            .await;
                        retirement_detail("entry_after_rename");
                        match renamed {
                            Ok(outcomes) => outcomes,
                            Err(err) => {
                                // The operation panicked part-way, or never ran.
                                // The entries it finished are retired; the one it
                                // had started panicked; the rest were never
                                // touched.
                                let mut outcomes = progress.done.lock().clone();
                                let started = progress.started.load(Ordering::Acquire);
                                if started > outcomes.len() {
                                    outcomes.push(UnrefOutcome::Panicked(format!("{err:?}")));
                                }
                                outcomes.resize(count, UnrefOutcome::NotRun);
                                outcomes
                            }
                        }
                    }),
                }
            },
        ));
        unref_jobs
    }

    fn read_file_part(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Future<Output = Result<Take<FileSlot>, Error>> + Send {
        async move {
            let (file, _empty_piece) = self.open_part(offset, length, 0, 0).await?;
            Ok(file)
        }
    }

    fn read_file_part_with_first_piece(
        &self,
        offset: u64,
        length: u64,
        piece_bytes: usize,
        capacity: usize,
    ) -> impl Future<Output = Result<(Take<FileSlot>, Result<fs::FilePiece, Error>), Error>> + Send
    {
        self.open_part(offset, length, piece_bytes, capacity)
    }

    async fn get_file_path_locked<
        T,
        Fut: Future<Output = Result<T, Error>> + Send,
        F: FnOnce(OsString) -> Fut + Send,
    >(
        &self,
        handler: F,
    ) -> Result<T, Error> {
        let encoded_file_path = self.get_encoded_file_path().read().await;
        handler(encoded_file_path.get_file_path().to_os_string()).await
    }
}

impl FileEntryImpl {
    /// Opens the part at `offset` of up to `length` bytes, checks a snapshot
    /// file's descriptor against what the snapshot recorded, and reads a
    /// first piece of up to `first_piece_bytes`, all in one blocking task.
    /// The path's read guard is held for the open and the check only, as
    /// `read_file_part` held it, and released before the read.
    /// The open's error carries the same tip `read_file_part` always gave it.
    async fn open_part(
        &self,
        offset: u64,
        length: u64,
        first_piece_bytes: usize,
        capacity: usize,
    ) -> Result<(Take<FileSlot>, Result<fs::FilePiece, Error>), Error> {
        let path = self.encoded_file_path.read_arc().await;
        let name = path.get_file_path().to_os_string();
        #[cfg(unix)]
        let check = {
            let data_size = self.data_size;
            let name = name.clone();
            move |file: &std::fs::File| -> Result<(), Error> {
                use std::os::unix::fs::MetadataExt;
                let Some(inode) = path.snapshot_inode else {
                    drop(path);
                    return Ok(());
                };
                // Check the descriptor we will read, even for a range request.
                let meta = file.metadata().map_err(Error::from)?;
                if !meta.is_file() || meta.ino() != inode || meta.len() != data_size {
                    return Err(make_err!(
                        Code::NotFound,
                        "Snapshot file changed: {}",
                        name.display()
                    ));
                }
                path.snapshot_verified.store(true, Ordering::Release);
                drop(path);
                Ok(())
            }
        };
        #[cfg(not(unix))]
        let check = move |_: &std::fs::File| -> Result<(), Error> {
            drop(path);
            Ok(())
        };
        let opened =
            fs::open_file_and_read_piece(&name, offset, length, first_piece_bytes, capacity, check)
                .await
                .err_tip(|| {
                    format!("Failed to open file in filesystem store {}", name.display())
                })?;
        match opened {
            fs::OpenedFilePart::CheckFailed(err) => Err(err),
            fs::OpenedFilePart::Opened { file, piece } => Ok((file, piece)),
        }
    }
}

impl Debug for FileEntryImpl {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), core::fmt::Error> {
        f.debug_struct("FileEntryImpl")
            .field("data_size", &self.data_size)
            .field("encoded_file_path", &"<behind mutex>")
            .finish()
    }
}

fn make_temp_digest(mut digest: DigestInfo) -> DigestInfo {
    static DELETE_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hash = *digest.packed_hash();
    hash[24..].clone_from_slice(
        &DELETE_FILE_COUNTER
            .fetch_add(1, Ordering::Relaxed)
            .to_le_bytes(),
    );
    digest.set_packed_hash(*hash);
    digest
}

pub fn make_temp_key(key: &StoreKey) -> StoreKey<'static> {
    StoreKey::Digest(make_temp_digest(key.borrow().into_digest()))
}

#[cfg(unix)]
async fn prepare_executable_dir(content_path: &str) -> Result<bool, Error> {
    fn is_non_writable_error(err: &std::io::Error) -> bool {
        matches!(
            err.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
        )
    }

    let executable_dir = format!("{content_path}{EXECUTABLE_DIR_SUFFIX}");
    let variant_dirs: Vec<String> = executable_variant_folders()
        .iter()
        .map(|folder| format!("{executable_dir}/{folder}"))
        .collect();
    spawn_blocking!("filesystem_store_prepare_executable_dir", move || {
        match std::fs::remove_dir_all(&executable_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            // A read-only cache must remain available for ordinary reads. Do
            // not reuse the directory, though: a surviving executable variant
            // may be stale or torn after an unclean shutdown.
            Err(err) if is_non_writable_error(&err) => return Ok(false),
            Err(err) => {
                return Err(Error::from(err)
                    .append(format!("Failed to clear executable dir {executable_dir}")));
            }
        }

        for variant_dir in variant_dirs {
            match std::fs::create_dir_all(&variant_dir) {
                Ok(()) => {}
                Err(err) if is_non_writable_error(&err) => return Ok(false),
                Err(err) => {
                    return Err(Error::from(err)
                        .append(format!("Failed to create executable dir {variant_dir}")));
                }
            }
        }
        Ok(true)
    })
    .await
    .err_tip(|| "Failed to join executable-dir preparation task")?
}

impl LenEntry for FileEntryImpl {
    /// The file's counted size on disk: its stored size (lattice rule 2 of
    /// `cas-disk-bound/design.md`), its allocated blocks, at least
    /// [`MIN_FILE_DISK_BYTES`].
    #[inline]
    fn len(&self) -> u64 {
        self.residence.stored_size()
    }

    /// The file's actual length; `len()` is its size on disk.
    #[inline]
    fn content_len(&self) -> u64 {
        self.data_size
    }

    fn residence(&self) -> &Residence {
        &self.residence
    }

    fn is_empty(&self) -> bool {
        self.data_size == 0
    }

    // unref() only triggers when an item is removed from the eviction_map. It is possible
    // that another place in code has a reference to `FileEntryImpl` and may later read the
    // file. To support this edge case, we first move the file to a temp file and point
    // target file location to the new temp file. `unref()` should only ever be called once.
    #[inline]
    async fn unref(&self) {
        retirement_detail("entry_path_lock");
        let encoded_file_path = self.encoded_file_path.write_arc().await;
        unref_locked(encoded_file_path).await;
    }
}

/// The body of [`FileEntryImpl::unref`], once its path lock is held.
///
/// The rename and the change of the entry's path to the file's new name are
/// one operation: the owned path guard moves into the admitted blocking
/// closure, which renames the file and records where it went before it
/// releases the guard. Cancelling this future therefore cannot separate them.
/// Dropped before the closure starts (while waiting for the admission), the
/// closure is dropped unrun with the guard: nothing was renamed and the entry
/// still names its content file, so a later `unref()` starts over. Once the
/// closure runs, it finishes, renamed or not, and the entry names wherever the
/// file is; a later `unref()` finds it already `Temp`. Readers wait for the
/// guard, so no reader resolves the path between the rename and its record.
async fn unref_locked(encoded_file_path: async_lock::RwLockWriteGuardArc<EncodedFilePath>) {
    if matches!(
        encoded_file_path.path_type,
        PathType::Temp | PathType::Deleted
    ) {
        // Already retired: renamed by an earlier unref, possibly one whose
        // caller was cancelled after the rename, or the rename into the
        // content path failed.
        debug!(
            key = ?encoded_file_path.key,
            "File is already a temp file",
        );
        return;
    }
    let shared_context = encoded_file_path.shared_context.clone();
    let lane = retirement_lane(&encoded_file_path);
    let renamed = shared_context
        .retire_blocking(RetirementKind::Rename, lane, move || {
            rename_and_record(encoded_file_path);
        })
        .await;
    retirement_detail("entry_after_rename");
    if let Err(err) = renamed {
        // The blocking task could not be joined (e.g. runtime shutdown) or
        // the admission is closed. Whatever the closure did, it recorded.
        warn!(?err, "Retirement rename task did not report");
    }
}

/// A job either already holds the admissions of all its directories and a
/// capacity permit (`admission` and `extra_directories`), or holds nothing
/// and waits for its single directory and then for capacity.
struct RenameJob {
    lane: usize,
    context: Arc<SharedContext>,
    indices: Vec<usize>,
    admission: Option<RetirementPermits>,
    extra_directories: Vec<tokio::sync::OwnedSemaphorePermit>,
}

/// How far a batch's blocking closure ([`unref_batch_blocking`]) got, read
/// by its caller when the closure did not return (it panicked).
#[derive(Debug, Default)]
struct BatchProgress {
    /// Entries the closure has started on.
    started: AtomicUsize,
    /// The outcomes of the entries it has finished, in order.
    done: parking_lot::Mutex<Vec<UnrefOutcome>>,
}

/// How [`unref_batch_blocking`] retires an entry's file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetirementMethod {
    /// Delete the file at its content path ([`delete_and_record`]). Chosen
    /// when the retirement drain holds the only references to the entry
    /// ([`RETIREMENT_DRAIN_REFERENCES`]): the entry has left the map, so no
    /// reader has it or can get it, and its file is never read again. The
    /// file is gone when the operation ends, in one unlink.
    Delete,
    /// Rename the file to a temporary name and record it, deleting it once
    /// the last holder drops the entry ([`rename_and_record`]). Chosen when
    /// anything besides the drain holds the entry: a reader that has the
    /// entry but has not opened its file yet still finds it, at its new
    /// path. A reader that has already opened the file keeps reading it
    /// either way, since an open file outlives its unlink.
    Rename,
}

/// The references to an entry that a retirement drain holds while it runs a
/// batch of unrefs ([`RetirementDrain::run`]): the unit it took off the queue,
/// and the entries slice it hands to [`FileEntry::try_unref_batch`]. An entry
/// with no more references than these has no other holder. Not a tunable: it
/// is a count of the drain's own clones, and a drain holding more would only
/// make every entry look held, so that it is renamed as before.
const RETIREMENT_DRAIN_REFERENCES: usize = 2;

/// The blocking body of [`FileEntryImpl::try_unref_batch`] for one retirement
/// job, run under the admissions of all of its lanes: for each entry in order,
/// takes its path lock without waiting (`Busy` if a reader holds it), and
/// unless it is already retired deletes or renames its file as its
/// [`RetirementMethod`] says and records that ([`delete_and_record`],
/// [`rename_and_record`]), releasing the lock before the next entry. Each
/// entry's start and outcome go into `progress` as it goes, so a panic
/// part-way leaves a record of which entries were retired, which one
/// panicked, and which were never touched.
fn unref_batch_blocking(
    locks: &[(Arc<RwLock<EncodedFilePath>>, RetirementMethod)],
    progress: &BatchProgress,
) -> Vec<UnrefOutcome> {
    for (lock, method) in locks {
        progress.started.fetch_add(1, Ordering::AcqRel);
        let outcome = match lock.try_write_arc() {
            None => UnrefOutcome::Busy,
            Some(encoded_file_path) => {
                match (&encoded_file_path.path_type, method) {
                    (PathType::Temp | PathType::Deleted, _) => debug!(
                        key = ?encoded_file_path.key,
                        "File is already retired",
                    ),
                    (PathType::Content, RetirementMethod::Delete) => {
                        delete_and_record(encoded_file_path);
                    }
                    (PathType::Content | PathType::Custom(_), _) => {
                        rename_and_record(encoded_file_path);
                    }
                }
                UnrefOutcome::Retired
            }
        };
        progress.done.lock().push(outcome);
    }
    progress.done.lock().clone()
}

/// Deletes the entry's content file and records that it is gone, under the
/// entry's path write guard, for [`RetirementMethod::Delete`]. Runs on the
/// blocking pool under the admission of its retirement lane, like
/// [`rename_and_record`]; for a sharded file that lane is its own shard, the
/// directory the unlink acts in.
///
/// A file already gone is recorded as deleted. Either way its unlink is
/// reported to the entry's cell, which lowers the map's retiring sums. Any
/// other failure leaves the entry naming its content file, which is still
/// there, and retiring, so its bytes stay counted and the last reference's
/// drop tries the unlink again; it is logged and counted in
/// `unlink_failures`.
fn delete_and_record(mut encoded_file_path: async_lock::RwLockWriteGuardArc<EncodedFilePath>) {
    let path = encoded_file_path.get_file_path().into_owned();
    match std::fs::remove_file(&path) {
        Ok(()) => {
            encoded_file_path.shared_context.after_retire_file();
            debug!(key = ?encoded_file_path.key, ?path, "Deleted file (unref)");
            encoded_file_path.path_type = PathType::Deleted;
            encoded_file_path.residence.report_unlinked();
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            debug!(
                key = ?encoded_file_path.key,
                ?path,
                "File to delete was already gone (unref)"
            );
            encoded_file_path.path_type = PathType::Deleted;
            encoded_file_path.residence.report_unlinked();
        }
        Err(err) => {
            encoded_file_path
                .shared_context
                .unlink_failures
                .fetch_add(1, Ordering::Relaxed);
            warn!(key = ?encoded_file_path.key, ?path, ?err, "Failed to delete file");
        }
    }
}

/// Where [`rename_and_record`] renames the file of `encoded_file_path`: its
/// temporary key, the layout it is retired in, and its temporary path.
///
/// A sharded file is retired to a temporary name in its own shard, so the
/// rename stays inside one directory (see [`SHARD_TEMP_PREFIX`]). Other
/// layouts go to the temp directory: legacy files may survive a failed
/// migration, but only the new temporary directories are guaranteed to
/// exist on this startup.
fn retirement_target(
    encoded_file_path: &EncodedFilePath,
) -> (StoreKey<'static>, Version, OsString) {
    let new_key = make_temp_key(&encoded_file_path.key);
    let retired_version = match encoded_file_path.version {
        Version::V2Sharded => Version::V2Sharded,
        Version::Flat | Version::V1 | Version::V2 => Version::V2,
    };
    let to_path = get_file_path_raw(
        &PathType::Temp,
        encoded_file_path.shared_context.as_ref(),
        &new_key,
        encoded_file_path.generation,
        retired_version,
    )
    .into_owned();
    (new_key, retired_version, to_path)
}

/// The retirement lane ([`SharedContext::lane_of`]) of the rename that
/// retires the file of `encoded_file_path`: the lane of the directory it is
/// renamed into. For a sharded file that is its own shard, the only
/// directory the rename touches; for another layout it is the temp
/// directory, which every such rename enters.
fn retirement_lane(encoded_file_path: &EncodedFilePath) -> usize {
    let context = &encoded_file_path.shared_context;
    // Only the tail of the hash changes for a temporary key.
    // Selecting a lane must not allocate another temporary file identity.
    let directory = match (&encoded_file_path.key, encoded_file_path.version) {
        (StoreKey::Digest(digest), Version::V2Sharded) => Path::new(&context.content_path)
            .join(DIGEST_FOLDER_V2)
            .join(digest_shard(digest)),
        (StoreKey::Str(_), Version::V2Sharded) => {
            Path::new(&context.content_path).join(STR_FOLDER_V2)
        }
        _ => Path::new(&context.temp_path).join(DIGEST_FOLDER_V2),
    };
    context.lane_of(directory.as_os_str())
}

/// Renames the entry's content file to its temporary name and records the
/// outcome in the entry, under the entry's path write guard. Runs on the
/// blocking pool under the admission of its retirement lane
/// ([`retirement_lane`]).
fn rename_and_record(mut encoded_file_path: async_lock::RwLockWriteGuardArc<EncodedFilePath>) {
    let from_path = encoded_file_path.get_file_path().into_owned();
    let (new_key, retired_version, to_path) = retirement_target(&encoded_file_path);
    let renamed = std::fs::rename(&from_path, &to_path);
    if renamed.is_ok() {
        encoded_file_path.shared_context.after_retire_file();
    }
    match renamed {
        Ok(()) => {
            debug!(
                key = ?encoded_file_path.key,
                ?from_path,
                ?to_path,
                "Renamed file (unref)",
            );
            encoded_file_path.path_type = PathType::Temp;
            encoded_file_path.key = new_key;
            encoded_file_path.version = retired_version;
        }
        Err(err) => {
            // ENOENT from rename is ambiguous: the source may be gone, or a
            // directory component of the destination (the temp dir) may be
            // missing. Confirm the source is genuinely gone before treating
            // it as benign — otherwise a removed temp dir would flip an
            // intact content file to Temp and orphan it on disk.
            let source_gone = err.kind() == std::io::ErrorKind::NotFound
                && matches!(
                    std::fs::metadata(&from_path),
                    Err(meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound
                );
            if source_gone {
                // The file is already gone — typically another thread's
                // eviction beat us, or the entry never got its file on
                // disk. Benign here, and it dominates log volume under
                // heavy write+evict concurrency, so keep it at `debug`.
                // Mark the entry Temp (as a successful rename would) so a
                // repeat unref is a no-op and drop stops claiming the
                // content path.
                debug!(
                    key = ?encoded_file_path.key,
                    "Failed to rename file (already gone, treating as benign)",
                );
                encoded_file_path.path_type = PathType::Temp;
                encoded_file_path.key = new_key;
                encoded_file_path.version = retired_version;
            } else {
                // Either a non-ENOENT failure (EACCES, EXDEV, EBUSY, …) or
                // ENOENT with the source still present (missing temp dir).
                // The content file is intact; leave the entry as Content. It
                // is retiring, so the last reference's drop deletes it.
                warn!(
                    key = ?encoded_file_path.key,
                    ?from_path,
                    ?to_path,
                    ?err,
                    "Failed to rename file",
                );
            }
        }
    }
}

#[inline]
fn digest_from_filename(file_name: &str) -> Result<DigestInfo, Error> {
    let (hash, size) = file_name.split_once('-').err_tip(|| "")?;
    let size = size.parse::<i64>()?;
    DigestInfo::try_new(hash, size)
}

fn key_from_file_v1(file_name: &str, file_type: FileType) -> Result<StoreKey<'_>, Error> {
    match file_type {
        FileType::String => Ok(StoreKey::new_str(file_name)),
        FileType::Digest => digest_from_filename(file_name).map(StoreKey::Digest),
    }
}

pub fn key_and_generation_from_file_v2(
    file_name: &str,
    file_type: FileType,
) -> Result<(StoreKey<'_>, Generation), Error> {
    let (key, generation) = file_name.rsplit_once('-').err_tip(|| "")?;
    let generation = Generation::new(generation.parse::<u64>()?);

    let key = match file_type {
        FileType::String => StoreKey::new_str(key),
        FileType::Digest => digest_from_filename(key).map(StoreKey::Digest)?,
    };

    Ok((key, generation))
}

/// One directory entry, read from disk or matched to a checkpoint record.
struct ScannedFile {
    file_name: String,
    atime: SystemTime,
    data_size: u64,
    allocated_bytes: u64,
    is_file: bool,
    snapshot_inode: Option<u64>,
}

/// A [`ScannedFile`] tagged with the index of the folder it was found in.
type FolderScannedFile = (usize, ScannedFile);

/// Splits a [`Version::V2`] name into the key part and its generation. A name
/// that does not parse sorts as its own key at generation 0, and is rejected
/// later by the regular parse.
fn v2_key_and_generation(file_name: &str) -> (&str, u64) {
    file_name
        .rsplit_once('-')
        .and_then(|(key, generation)| Some((key, generation.parse::<u64>().ok()?)))
        .unwrap_or((file_name, 0))
}

/// The write order of a file: its generation for [`Version::V2`] and
/// [`Version::V2Sharded`], and 0 for
/// the older layouts, which carry none.
fn generation_for_sort(file_name: &str, version: Version) -> u64 {
    if matches!(version, Version::V2 | Version::V2Sharded) {
        v2_key_and_generation(file_name).1
    } else {
        0
    }
}

/// Separates the newest generation of each key from the older generations of
/// the same key, which can survive a crash before deferred cleanup.
///
/// The loader orders files by access time, and an older generation may have
/// been read more recently than its replacement. Settling the generations up
/// front keeps cache pressure during the load from evicting the newest file
/// of a key and then letting an older one back in.
///
/// Each file is tagged with the index of the folder it was found in. The
/// files of one key type are split together across the flat `d2` folder and
/// its shards, since an older generation of a key may sit in the flat folder
/// and its replacement in a shard.
fn split_superseded_generations(
    mut file_infos: Vec<FolderScannedFile>,
) -> (Vec<FolderScannedFile>, Vec<FolderScannedFile>) {
    file_infos.sort_unstable_by(|(_, a), (_, b)| {
        v2_key_and_generation(&a.file_name).cmp(&v2_key_and_generation(&b.file_name))
    });
    let mut newest = Vec::with_capacity(file_infos.len());
    let mut older = Vec::new();
    let mut file_infos = file_infos.into_iter().peekable();
    while let Some(info) = file_infos.next() {
        let key = v2_key_and_generation(&info.1.file_name).0;
        let has_newer = file_infos
            .peek()
            .is_some_and(|next| v2_key_and_generation(&next.1.file_name).0 == key);
        if has_newer {
            older.push(info);
        } else {
            newest.push(info);
        }
    }
    (newest, older)
}

/// The evicting-map age of a file loaded at startup: the signed number of
/// seconds between the store's start (the map's anchor) and the file's last
/// access. A file read before the start is in the past, so the value is
/// negative, the same scale a runtime access uses (seconds elapsed after the
/// anchor). An access time after the start is clamped to the anchor.
pub fn seconds_since_anchor_for_atime(
    file_name: &str,
    atime: SystemTime,
    anchor_time: SystemTime,
) -> Result<i32, Error> {
    if let Ok(age) = anchor_time.duration_since(atime) {
        return Ok(i32::try_from(age.as_secs()).map_or(i32::MIN, |age| -age));
    }
    warn!(
        %file_name,
        atime = %Timestamp::try_from(atime)?,
        anchor_time = %Timestamp::try_from(anchor_time)?,
        "File access time newer than FilesystemStore start time",
    );
    Ok(0)
}

/// The number of shard folders one blocking task of the startup scan reads.
/// 16 shards a task makes 16 tasks for the 256 shards: few enough that a
/// start over empty shards costs about what a start over one folder did,
/// and enough that a large cache is read on several threads at once.
const SHARD_SCAN_BATCH: usize = 16;

/// Why the startup scan deletes a file it finds in a shard rather than load it.
#[derive(Debug, Clone, Copy)]
enum StrayShardFile {
    /// A temporary file (see [`SHARD_TEMP_PREFIX`]) that was being written or
    /// retired when the last process ended: never a blob.
    LeftoverTemp,
    /// A file whose hash does not begin with its shard's name. The store reads
    /// and evicts a digest only at its own shard's path, so such a file could
    /// never be served or evicted; it would only take space.
    WrongShard,
}

/// Deletes a stray file the startup scan found in a shard. A failure is
/// logged, and the file is tried again at the next startup.
fn remove_stray_shard_file(path: &Path, why: StrayShardFile) {
    match std::fs::remove_file(path) {
        Ok(()) => warn!(?path, ?why, "Removed stray file from shard folder"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => warn!(
            ?path,
            ?why,
            ?err,
            "Failed to remove stray file from shard folder"
        ),
    }
}

/// Reads every regular file of each shard folder in `batch` (folder index,
/// full path) on one blocking task: its name, access time, length and
/// allocated bytes. A missing shard folder holds nothing. Anything in a shard
/// that is not a regular file is left alone.
async fn scan_shard_batch(
    batch: Vec<(usize, String)>,
    pacer: Arc<MetadataPacer>,
    #[cfg(unix)] snapshot: Option<Arc<Snapshot>>,
    probe: Arc<dyn DiskProbe>,
) -> Result<Vec<FolderScannedFile>, Error> {
    fs::call_with_permit(move |_permit| {
        let mut found = Vec::new();
        for (folder_index, path) in batch {
            let shard = path.rsplit('/').next().unwrap_or_default().to_string();
            let entries = match std::fs::read_dir(&path) {
                Ok(entries) => entries,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(Error::from(err)
                        .append(format!("Failed reading shard folder {path} in filesystem store")));
                }
            };
            #[cfg(unix)]
            let hints = snapshot.as_ref().map(|s| {
                s.folder(&format!("{DIGEST_FOLDER_V2}/{shard}"))
            });
            for entry in entries {
                let entry = entry.map_err(Error::from)?;
                #[cfg(unix)]
                if let Some(hints) = &hints
                    && let Ok(name) = entry.file_name().into_string()
                    && name.starts_with(&shard)
                    && let Some(hint) = hints.get(&name)
                    && std::os::unix::fs::DirEntryExt::ino(&entry) == hint.inode
                    && entry.file_type().is_ok_and(|ty| ty.is_file())
                {
                    found.push((folder_index, hint.restore(name)));
                    continue;
                }
                pacer.wait_blocking();
                let metadata = entry
                    .metadata()
                    .err_tip(|| "Failed to get metadata in filesystem store")?;
                if !metadata.is_file() {
                    continue;
                }
                let Ok(file_name) = entry.file_name().into_string() else {
                    warn!(?path, file_name = ?entry.file_name(), "Skipping non-UTF-8 file name in shard folder");
                    continue;
                };
                if file_name.starts_with(SHARD_TEMP_PREFIX) {
                    remove_stray_shard_file(&entry.path(), StrayShardFile::LeftoverTemp);
                    continue;
                }
                if !file_name.starts_with(&shard) {
                    remove_stray_shard_file(&entry.path(), StrayShardFile::WrongShard);
                    continue;
                }
                let atime = metadata
                    .accessed()
                    .or_else(|_| metadata.modified())
                    .unwrap_or(SystemTime::UNIX_EPOCH);
                let allocated = probe.allocated_bytes(&entry.path(), &metadata);
                found.push((
                    folder_index,
                    ScannedFile {
                        file_name,
                        atime,
                        data_size: metadata.len(),
                        allocated_bytes: allocated,
                        is_file: true,
                        snapshot_inode: None,
                    },
                ));
            }
        }
        Ok(found)
    })
    .await
}

type FsEvictingMap<'a, Fe> =
    EvictingMap<StoreKeyBorrow, StoreKey<'a>, Arc<Fe>, SystemTime, RemoveCallbackHolder>;

/// The directory in a content path where earlier builds wrote the index
/// checkpoint of a clean stop. Nothing writes it now.
const LEFTOVER_CHECKPOINT_DIRECTORY: &str = ".nativelink-index";

/// Removes the index checkpoint an earlier build left in `content_path`, so
/// the start-up scan neither trips over it nor leaves it on disk uncounted.
/// A failure is logged and the scan goes on; the next start tries again.
async fn remove_leftover_checkpoint(content_path: &str) {
    let directory = Path::new(content_path).join(LEFTOVER_CHECKPOINT_DIRECTORY);
    let removed = fs::call_with_permit(move |_| {
        match std::fs::remove_dir_all(&directory) {
            Ok(()) => {
                info!(?directory, "Removed a leftover filesystem store checkpoint");
                Ok(())
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(Error::from(err)
                .append(format!("Removing leftover checkpoint {}", directory.display()))),
        }
    })
    .await;
    if let Err(err) = removed {
        warn!(?err, "Could not remove a leftover filesystem store checkpoint");
    }
}

/// The scan's own reading of the files it finds: the pool's open group and
/// the time when it started, which every file it finds stores as its first
/// reading's (`cas-disk-bound/design.md`, R1, "The scan").
struct ScanReading<'a, Fe> {
    probe: &'a Arc<dyn DiskProbe>,
    settle: &'a SettleQueue<Fe>,
    open_group: Option<u64>,
    started: Instant,
}

async fn add_files_to_cache<Fe: FileEntry>(
    evicting_map: &FsEvictingMap<'static, Fe>,
    anchor_time: &SystemTime,
    shared_context: &Arc<SharedContext>,
    probe: &Arc<dyn DiskProbe>,
    settle: &SettleQueue<Fe>,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    migrate: bool,
    #[cfg(unix)] snapshot: Option<Arc<Snapshot>>,
) -> Result<Generation, Error> {
    #[expect(clippy::too_many_arguments)]
    async fn process_entry<Fe: FileEntry>(
        evicting_map: &FsEvictingMap<'static, Fe>,
        file_name: &str,
        file_type: FileType,
        version: Version,
        atime: SystemTime,
        data_size: u64,
        allocated_bytes: u64,
        scan: &ScanReading<'_, Fe>,
        anchor_time: &SystemTime,
        shared_context: &Arc<SharedContext>,
        retire: bool,
        snapshot_inode: Option<u64>,
    ) -> Result<Generation, Error> {
        let (key, generation) = match version {
            Version::Flat | Version::V1 => {
                (key_from_file_v1(file_name, file_type)?, Generation::new(0))
            }
            Version::V2 | Version::V2Sharded => {
                key_and_generation_from_file_v2(file_name, file_type)?
            }
        };

        let mut path = EncodedFilePath::new(
            shared_context.clone(),
            PathType::Content,
            key.borrow().into_owned(),
            generation,
            version,
        );
        let settled = snapshot_inode.is_some();
        path.snapshot_inode = snapshot_inode;
        path.settled.store(settled, Ordering::Relaxed);
        let file_entry = Arc::new(Fe::create(data_size, generation, RwLock::new(path)));
        // Count the first reading before insertion. Only a checkpoint of
        // final allocation can skip the settle pass (lattice rule 2).
        let reading = FirstReading {
            counted_size: counted_disk_size(allocated_bytes),
            open_group: scan.open_group,
            taken_at: scan.started,
        };
        file_entry
            .residence()
            .record_first_reading(reading.counted_size);
        if !settled {
            scan.settle.enroll(
                scan.probe.allocation_timing(),
                SettleTarget::Entry {
                    key: key.borrow().into_owned(),
                    entry: Arc::downgrade(&file_entry),
                    generation,
                    version,
                },
                reading,
                data_size,
            );
        }
        if retire {
            // A newer generation of this key is on disk: drop this file
            // without letting it into the map, where it could only add
            // eviction pressure until that newer generation replaced it.
            // Refused through the map, so it is retiring, and counted, until
            // its file is unlinked.
            evicting_map.refuse(&file_entry);
            file_entry.unref().await;
            return Ok(generation);
        }
        let seconds_since_anchor = seconds_since_anchor_for_atime(file_name, atime, *anchor_time)?;
        let (inserted, _) = evicting_map
            .insert_with_time_if(
                key.into_owned().into(),
                file_entry.clone(),
                |present_entry, new_entry| present_entry.generation() < new_entry.generation(),
                seconds_since_anchor,
            )
            .await;
        if !inserted {
            // Older generations can survive a crash before deferred cleanup.
            // Retire rejected files too so the next restart cannot revive them.
            // The map marked it retiring when it refused it.
            file_entry.unref().await;
        }
        Ok(generation)
    }

    async fn read_files(
        folder: Option<&str>,
        pacer: &MetadataPacer,
        #[cfg(unix)] snapshot: Option<&Arc<Snapshot>>,
        shared_context: &SharedContext,
        probe: &Arc<dyn DiskProbe>,
    ) -> Result<Vec<ScannedFile>, Error> {
        // Note: In Dec 2024 this is for backwards compatibility with the old
        // way files were stored on disk. Previously all files were in a single
        // folder regardless of the StoreKey type. This allows old versions of
        // nativelink file version to be upgraded at startup time.
        // This logic can be removed once more time has passed.
        let read_dir = folder.map_or_else(
            || format!("{}/", shared_context.content_path),
            |folder| format!("{}/{folder}/", shared_context.content_path),
        );

        let (_permit, dir_handle) = match fs::read_dir(read_dir).await {
            Ok(dir_handle) => dir_handle.into_inner(),
            Err(err) if err.code == Code::NotFound => return Ok(Vec::new()),
            Err(err) => {
                return Err(err).err_tip(
                    || "Failed opening content directory for iterating in filesystem store",
                );
            }
        };

        #[cfg(unix)]
        let hints = if let (Some(snapshot), Some(folder)) = (snapshot, folder) {
            let snapshot = snapshot.clone();
            let name = folder.to_owned();
            match spawn_blocking!("filesystem_snapshot_folder", move || snapshot.folder(&name)).await {
                Ok(hints) => Some(hints),
                Err(err) => {
                    warn!(?err, "Cannot read snapshot block; scanning metadata");
                    None
                }
            }
        } else {
            None
        };
        #[cfg(unix)]
        let hints = hints.as_ref();
        let read_dir_stream = ReadDirStream::new(dir_handle);
        read_dir_stream
            .map(|dir_entry| async move {
                let dir_entry = dir_entry.unwrap();
                let file_name = dir_entry.file_name().into_string().unwrap();
                #[cfg(unix)]
                if let Some(hint) = hints.and_then(|h| h.get(&file_name))
                    && dir_entry.ino() == hint.inode
                    && dir_entry.file_type().await.is_ok_and(|ty| ty.is_file())
                {
                    return Ok(hint.restore(file_name));
                }
                if let Some(at) = pacer.reserve() {
                    tokio::time::sleep_until(at.into()).await;
                }
                let metadata = dir_entry
                    .metadata()
                    .await
                    .err_tip(|| "Failed to get metadata in filesystem store")?;
                // We need to filter out folders - we do not want to try to cache
                // the per-version key folders, nor the shard folders under
                // `d2`, which the loader reads as folders of their own.
                let is_file = !(folder.is_none() && file_name == LEFTOVER_CHECKPOINT_DIRECTORY)
                    && (metadata.is_file()
                        || !([
                            STR_FOLDER_V2,
                            DIGEST_FOLDER_V2,
                            STR_FOLDER_V1,
                            DIGEST_FOLDER_V1,
                        ]
                        .contains(&file_name.as_str())
                            || (metadata.is_dir() && is_digest_shard_name(&file_name))));
                // Using access time is not perfect, but better than random. We do not update the
                // atime when a file is actually "touched", we rely on whatever the filesystem does
                // when we read the file (usually update on read).
                let atime = metadata
                    .accessed()
                    .or_else(|_| metadata.modified())
                    .unwrap_or(SystemTime::UNIX_EPOCH);
                let allocated = probe.allocated_bytes(&dir_entry.path(), &metadata);
                Result::<ScannedFile, Error>::Ok(ScannedFile {
                    file_name,
                    atime,
                    data_size: metadata.len(),
                    allocated_bytes: allocated,
                    is_file,
                    snapshot_inode: None,
                })
            })
            .buffer_unordered(SIMULTANEOUS_METADATA_READS)
            .try_collect()
            .await
    }

    /// Best effort: a failure leaves the source where it is, so the loader
    /// still picks it up and a later startup retries.
    fn migrate_file(
        from_file: &OsStr,
        to_file: &OsStr,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    ) {
        if let Err(err) = rename_fn(from_file, to_file) {
            warn!(?from_file, ?to_file, ?err, "Failed to migrate file");
        } else {
            debug!(?from_file, ?to_file, "Migrated file");
        }
    }

    /// Note: In Dec 2024 this is for backwards compatibility with the old
    /// way files were stored on disk. Previously all files were in a single
    /// folder regardless of the [`StoreKey`] type.
    async fn migrate_old_cache_1(
        pacer: &MetadataPacer,
        shared_context: &Arc<SharedContext>,
        probe: &Arc<dyn DiskProbe>,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    ) -> Result<(), Error> {
        let file_infos = read_files(
            None,
            pacer,
            #[cfg(unix)]
            None,
            shared_context,
            probe,
        )
        .await?;
        let from_path = &shared_context.content_path;
        let to_path = format!("{}/{DIGEST_FOLDER_V2}", shared_context.content_path);

        for ScannedFile { file_name, .. } in file_infos.into_iter().filter(|x| x.is_file) {
            migrate_file(
                &OsString::from(format!("{from_path}/{file_name}")),
                &OsString::from(format!("{to_path}/{file_name}-0")),
                rename_fn,
            );
        }
        Ok(())
    }

    /// Moves [`Version::V1`] folders into [`Version::V2`].
    async fn migrate_old_cache_2(
        pacer: &MetadataPacer,
        shared_context: &Arc<SharedContext>,
        probe: &Arc<dyn DiskProbe>,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    ) -> Result<(), Error> {
        for (legacy_folder, folder) in [
            (DIGEST_FOLDER_V1, DIGEST_FOLDER_V2),
            (STR_FOLDER_V1, STR_FOLDER_V2),
        ] {
            let file_infos = read_files(
                Some(legacy_folder),
                pacer,
                #[cfg(unix)]
                None,
                shared_context,
                probe,
            )
            .await?;
            let from_path = format!("{}/{legacy_folder}", shared_context.content_path);
            let to_path = format!("{}/{folder}", shared_context.content_path);

            for ScannedFile { file_name, .. } in file_infos.into_iter().filter(|x| x.is_file) {
                migrate_file(
                    &OsString::from(format!("{from_path}/{file_name}")),
                    &OsString::from(format!("{to_path}/{file_name}-0")),
                    rename_fn,
                );
            }
        }
        Ok(())
    }

    // The pool's open group and the time, before any file is read: every
    // write to a file found here is in this group or an earlier one.
    let scan = ScanReading {
        probe,
        settle,
        open_group: match probe.allocation_timing() {
            AllocationTiming::AtWrite => None,
            AllocationTiming::AtGroupSync => {
                let group_probe = probe.clone();
                spawn_blocking!("filesystem_store_scan_group", move || {
                    group_probe.transaction_groups()
                })
                .await
                .map_err(Error::from)?
                .map(|groups| groups.open)
            }
        },
        started: Instant::now(),
    };

    if migrate {
        migrate_old_cache_1(&settle.pacer, shared_context, probe, rename_fn).await?;
        migrate_old_cache_2(&settle.pacer, shared_context, probe, rename_fn).await?;
    }

    // The flat `d2` folder, then its 256 shards: files written before the
    // content directory was sharded stay in the flat folder until evicted.
    let folders: Vec<(String, FileType, Version)> = [
        ("", FileType::Digest, Version::Flat),
        (DIGEST_FOLDER_V1, FileType::Digest, Version::V1),
        (STR_FOLDER_V1, FileType::String, Version::V1),
        (DIGEST_FOLDER_V2, FileType::Digest, Version::V2),
        (STR_FOLDER_V2, FileType::String, Version::V2),
    ]
    .into_iter()
    .map(|(folder, file_type, version)| (folder.to_string(), file_type, version))
    .chain(all_digest_shards().map(|shard| {
        (
            format!("{DIGEST_FOLDER_V2}/{shard}"),
            FileType::Digest,
            Version::V2Sharded,
        )
    }))
    .collect();

    // Every file of every folder, tagged with the index of its folder. The
    // generation-carrying folders of one key type are split together.
    let mut live = Vec::new();
    let mut superseded = Vec::new();
    let mut generational_digests = Vec::new();
    let mut generational_strings = Vec::new();
    let mut shard_folders = Vec::new();
    for (folder_index, (folder, file_type, version)) in folders.iter().enumerate() {
        if *version == Version::V2Sharded {
            shard_folders.push((
                folder_index,
                format!("{}/{folder}", shared_context.content_path),
            ));
            continue;
        }
        let file_infos = read_files(
            Some(folder),
            &settle.pacer,
            #[cfg(unix)]
            snapshot.as_ref(),
            shared_context,
            probe,
        )
        .await?
        .into_iter()
        .filter(|x| x.is_file)
        .map(|info| (folder_index, info));
        match (version, file_type) {
            (Version::V2 | Version::V2Sharded, FileType::Digest) => {
                generational_digests.extend(file_infos);
            }
            (Version::V2 | Version::V2Sharded, FileType::String) => {
                generational_strings.extend(file_infos);
            }
            (Version::Flat | Version::V1, _) => live.extend(file_infos),
        }
    }
    // The shards are scanned in batches, each batch on one blocking task, so
    // that a start over mostly empty shards costs a few tasks rather than one
    // per shard.
    let shard_batches: Vec<Vec<(usize, String)>> = shard_folders
        .chunks(SHARD_SCAN_BATCH)
        .map(<[_]>::to_vec)
        .collect();
    let scanned: Vec<Vec<FolderScannedFile>> = futures::stream::iter(shard_batches)
        .map(|batch| {
            scan_shard_batch(
                batch,
                settle.pacer.clone(),
                #[cfg(unix)]
                snapshot.clone(),
                probe.clone(),
            )
        })
        .buffer_unordered(SHARD_SCAN_PARALLELISM)
        .try_collect()
        .await?;
    generational_digests.extend(scanned.into_iter().flatten());
    for file_infos in [generational_digests, generational_strings] {
        let (newest, older) = split_superseded_generations(file_infos);
        live.extend(newest);
        superseded.extend(older);
    }

    let mut restored = 0_u64;
    // Each insert becomes the newest entry of the evicting map, so the load
    // order IS the eviction order after a restart. Load the least recently
    // accessed file first, across all folders, so it is the first evicted.
    // Ties (relatime keeps atime coarse) fall back to the write order. The
    // atime comes from the map checkpoint or the directory scan.
    live.sort_by_cached_key(|(index, file)| {
        (file.atime, generation_for_sort(&file.file_name, folders[*index].2))
    });

    #[cfg(unix)]
    let mut max_generation = snapshot.as_ref().map_or(0, |s| s.next_generation() - 1);
    #[cfg(not(unix))]
    let mut max_generation = 0;
    for (retire, (folder_index, file)) in superseded
        .into_iter()
        .map(|entry| (true, entry))
        .chain(live.into_iter().map(|entry| (false, entry)))
    {
        let ScannedFile {
            file_name,
            atime,
            data_size,
            allocated_bytes,
            snapshot_inode,
            ..
        } = file;
        restored += u64::from(snapshot_inode.is_some());
        let (folder, file_type, version) = &folders[folder_index];
        let result = process_entry(
            evicting_map,
            &file_name,
            *file_type,
            *version,
            atime,
            data_size,
            allocated_bytes,
            &scan,
            anchor_time,
            shared_context,
            retire,
            snapshot_inode,
        )
        .await;

        match result {
            Ok(generation) => {
                max_generation = cmp::max(max_generation, generation.inner());
            }
            Err(err) => {
                warn!(?file_name, ?err, "Failed to add file to eviction cache",);
                // Ignore result.
                // The flat folder is the content path itself.
                let content_path = &shared_context.content_path;
                let path = if folder.is_empty() {
                    format!("{content_path}/{file_name}")
                } else {
                    format!("{content_path}/{folder}/{file_name}")
                };
                drop(fs::remove_file(path).await);
            }
        }
    }
    info!(restored, "Reused settled filesystem snapshot readings");
    Ok(Generation::new(max_generation.checked_add(1).ok_or_else(
        || {
            make_err!(
                Code::ResourceExhausted,
                "Filesystem generation counter exhausted"
            )
        },
    )?))
}

async fn prune_temp_path(temp_path: &str) -> Result<(), Error> {
    async fn prune_temp_inner(temp_path: &str, subpath: &str) -> Result<(), Error> {
        let (_permit, dir_handle) = match fs::read_dir(format!("{temp_path}/{subpath}")).await {
            Ok(dir_handle) => dir_handle.into_inner(),
            Err(err) if err.code == Code::NotFound => return Ok(()),
            Err(err) => {
                return Err(err).err_tip(|| {
                    "Failed opening temp directory to prune partial downloads in filesystem store"
                });
            }
        };

        let mut read_dir_stream = ReadDirStream::new(dir_handle);
        while let Some(dir_entry) = read_dir_stream.next().await {
            let path = dir_entry?.path();
            if let Err(err) = fs::remove_file(&path).await {
                warn!(?path, ?err, "Failed to delete file",);
            }
        }
        Ok(())
    }

    for folder in [
        STR_FOLDER_V2,
        DIGEST_FOLDER_V2,
        STR_FOLDER_V1,
        DIGEST_FOLDER_V1,
    ] {
        prune_temp_inner(temp_path, folder).await?;
    }
    Ok(())
}

// Sometimes we get files to emplace that are identical to the existing files
// Due to the evict/remove/replace cycle taking some amount of time, we actually
// want to drop these
// Return value is "is duplicate"
pub async fn check_duplicate_files<Fe>(
    evicting_map: &Arc<FsEvictingMap<'_, Fe>>,
    key: &StoreKey<'static>,
    entry: &Arc<Fe>,
) -> Result<bool, Error>
where
    Fe: FileEntry,
{
    check_duplicate_files_with(evicting_map, key, entry, None).await
}

/// [`check_duplicate_files`], reading the new file through `open_temp_file`
/// when its writer still holds it open. The check then needs one more
/// open-file permit, for the existing file, rather than two.
async fn check_duplicate_files_with<Fe>(
    evicting_map: &Arc<FsEvictingMap<'_, Fe>>,
    key: &StoreKey<'static>,
    entry: &Arc<Fe>,
    open_temp_file: Option<&mut FileSlot>,
) -> Result<bool, Error>
where
    Fe: FileEntry,
{
    let temp_file_encoded_file_path = entry.get_encoded_file_path().write().await;
    let maybe_existing_item = evicting_map.get(&key.borrow().into_owned()).await;
    if let Some(existing_item) = maybe_existing_item {
        if Arc::ptr_eq(entry, &existing_item) {
            warn!("Tried to check duplicate of an entry we already have!");
            return Ok(true);
        }
        // A published generation is immutable.
        // Share its path with reads and other comparisons while excluding a retirement rename.
        let existing_item_encoded_file_path = existing_item.get_encoded_file_path().read().await;
        if entry.data_size() == existing_item.data_size() {
            const CHUNK_SIZE: usize = 16 * 1024; // 16kb chunks, kinda picked out of the air
            let file_length = entry.data_size();
            let existing_path = existing_item_encoded_file_path.get_file_path();
            let temp_path = temp_file_encoded_file_path.get_file_path();
            trace!(?existing_path, ?temp_path, "Checking duplicate files");
            let mut opened_temp_file = None;
            let temp_file: &mut (dyn AsyncRead + Unpin + Send) = match open_temp_file {
                Some(file) => {
                    if let Err(err) = file.seek(SeekFrom::Start(0)).await {
                        warn!(
                            ?err,
                            ?temp_path,
                            "Failed to rewind temp file, skipping duplicate check"
                        );
                        return Ok(false);
                    }
                    file
                }
                None => opened_temp_file.insert(fs::open_file(&temp_path, 0, file_length).await?),
            };
            let mut existing_file = match fs::open_file(&existing_path, 0, file_length).await {
                Ok(file) => file,
                Err(err) if err.code == Code::NotFound => {
                    warn!(
                        ?key,
                        ?err,
                        "Map/disk divergence in check_duplicate_files: dropping stale entry",
                    );
                    // Removal calls unref(), which needs the path lock. Release
                    // both locks and the open file before running callbacks.
                    drop(opened_temp_file);
                    drop(existing_item_encoded_file_path);
                    drop(temp_file_encoded_file_path);
                    evicting_map
                        .remove_if(key, |map_entry| Arc::ptr_eq(map_entry, &existing_item))
                        .await;
                    return Ok(false);
                }
                Err(err) => return Err(err),
            };

            let mut temp_buffer: [u8; CHUNK_SIZE] = [0; CHUNK_SIZE];
            let mut existing_buffer: [u8; CHUNK_SIZE] = [0; CHUNK_SIZE];
            for offset in (0..file_length).step_by(CHUNK_SIZE) {
                let buffer_size = if offset + (CHUNK_SIZE as u64) <= file_length {
                    CHUNK_SIZE
                } else if file_length < CHUNK_SIZE as u64 {
                    usize::try_from(file_length)
                        .expect("Always succeeds because file_length < 16384")
                } else {
                    usize::try_from(file_length - offset).expect("Always succeeds because offset < file_length, and offset-file_length must be < 16384")
                };
                if let Err(err) = temp_file.read_exact(&mut temp_buffer[0..buffer_size]).await {
                    warn!(
                        ?err,
                        ?temp_path,
                        file_length,
                        offset,
                        buffer_size,
                        "Failed to read temp file, skipping duplicate check"
                    );
                    return Ok(false);
                }
                if let Err(err) = existing_file
                    .read_exact(&mut existing_buffer[0..buffer_size])
                    .await
                {
                    warn!(
                        ?err,
                        ?existing_path,
                        file_length,
                        offset,
                        buffer_size,
                        "Failed to read existing, skipping duplicate check"
                    );
                    return Ok(false);
                }
                if temp_buffer.ne(&existing_buffer) {
                    trace!(
                        ?existing_path,
                        ?temp_path,
                        "Files are different, so non-duplicate"
                    );
                    return Ok(false);
                }
            }
            trace!(
                ?existing_path,
                ?temp_path,
                "Identical files, so don't need to edit, skipping emplace"
            );
            drop(existing_file);
            drop(opened_temp_file);
            drop(existing_item_encoded_file_path);
            drop(temp_file_encoded_file_path);
            // Comparison can overlap eviction. An identical retired file no
            // longer satisfies this upload unless it is still the mapped entry.
            return Ok(evicting_map
                .get(key)
                .await
                .is_some_and(|current| Arc::ptr_eq(&current, &existing_item)));
        }
        trace!(
            entry_data_size = entry.data_size(),
            existing_data_size = existing_item.data_size(),
            existing_path = ?existing_item_encoded_file_path.get_file_path(),
            "Different data sizes, so non-duplicate"
        );
    } else {
        trace!(
            temp_file = ?temp_file_encoded_file_path.get_file_path(),
            "No existing entry, so not duplicate"
        );
    }
    Ok(false)
}

/// A stage of one `update` or `update_oneshot` write, for [`WriteTrace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WritePhase {
    /// `update` waiting for the first data before it takes a temp file.
    AwaitData,
    /// Creating and opening the temp file, including its open-file permit.
    CreateTemp,
    /// Receiving (for `update`) and writing the data into the temp file.
    Write,
    /// Comparing the upload with the key's stored file, in a detached task.
    DuplicateCheck,
    /// The duplicate check has ended; its result waits for the caller.
    DuplicateChecked,
    /// Waiting for a `max_concurrent_writes` permit.
    WritePermit,
    /// Flushing the temp file, in the detached finalizer like every stage
    /// after it.
    Flush,
    /// `flush_durably`.
    Sync,
    /// Making the temp file read-only.
    Chmod,
    /// `publish_file`: the entry's path lock, the rename and the map
    /// insertion.
    Publish,
    /// Retiring the files the publication displaced or superseded.
    Retire,
    /// The write has ended; its outcome says how.
    Ended,
}

impl WritePhase {
    const fn name(self) -> &'static str {
        match self {
            Self::AwaitData => "await_data",
            Self::CreateTemp => "create_temp",
            Self::Write => "write",
            Self::DuplicateCheck => "duplicate_check",
            Self::DuplicateChecked => "duplicate_checked",
            Self::WritePermit => "write_permit",
            Self::Flush => "flush",
            Self::Sync => "sync",
            Self::Chmod => "chmod",
            Self::Publish => "publish",
            Self::Retire => "retire",
            Self::Ended => "ended",
        }
    }

    /// Whether the stage is one of the store's detached tasks, which
    /// dropping the caller does not cancel, so the write's own stages go on
    /// without the caller. For any other stage, dropping the caller ends the
    /// write's stages, though a blocking operation it already started (such
    /// as the temp file's open) still runs to its end.
    const fn detached(self) -> bool {
        matches!(
            self,
            Self::DuplicateCheck
                | Self::Flush
                | Self::Sync
                | Self::Chmod
                | Self::Publish
                | Self::Retire
        )
    }
}

/// Where one write's time goes, measured on the monotonic clock, so that a
/// write whose caller stopped waiting (an RPC deadline, for one) shows which
/// stage it was in and whether that stage is detached, and the detached part
/// of it reports how it ended. It records this one write only: it says
/// nothing about other writes of the key, nor about what the map holds now.
/// Nothing here changes what the write does or when.
#[derive(Debug)]
struct WriteTrace {
    /// Tells apart concurrent writes of one key.
    id: u64,
    key: String,
    started: Instant,
    state: parking_lot::Mutex<WriteTraceState>,
}

tokio::task_local! {
    static RETIRE_TRACE: Arc<WriteTrace>;
}

fn retirement_detail(stage: &'static str) {
    let _ = RETIRE_TRACE.try_with(|trace| trace.retirement_detail(stage));
}

#[derive(Debug)]
struct WriteTraceState {
    phase: WritePhase,
    phase_started: Instant,
    retirement_stage: Option<(&'static str, usize, Instant)>,
    /// The stages finished so far, in order, with how long each took.
    finished: Vec<(WritePhase, Duration)>,
    /// The duplicate check's answer, once it has one.
    duplicate: Option<bool>,
    /// The duplicate check's failure, if it failed, as the write's outcome
    /// would report it.
    duplicate_failure: Option<String>,
    /// Whether this write's publication inserted its file into the map. A
    /// newer generation may have displaced it since; this is not whether the
    /// key is stored now. It is set once `publish_file` has returned, so
    /// during [`WritePhase::Publish`] the insertion may already have
    /// happened while this is still false.
    inserted: bool,
    /// How the write ended, once it has.
    outcome: Option<String>,
    /// Whether the caller was dropped before the write returned to it.
    caller_gone: bool,
}

impl WriteTraceState {
    fn finished_stages(&self) -> String {
        use core::fmt::Write as _;
        let mut stages = String::new();
        for (phase, took) in &self.finished {
            if !stages.is_empty() {
                stages.push(' ');
            }
            // Writing to a `String` cannot fail.
            let _ = write!(stages, "{}={:.3}ms", phase.name(), took.as_secs_f64() * 1e3);
        }
        stages
    }
}

impl WriteTrace {
    fn start(key: &StoreKey<'_>, phase: WritePhase) -> Arc<Self> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let now = Instant::now();
        Arc::new(Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            key: key.as_str().into_owned(),
            started: now,
            state: parking_lot::Mutex::new(WriteTraceState {
                phase,
                phase_started: now,
                retirement_stage: None,
                finished: Vec::new(),
                duplicate: None,
                duplicate_failure: None,
                inserted: false,
                outcome: None,
                caller_gone: false,
            }),
        })
    }

    fn enter(&self, phase: WritePhase) {
        self.enter_locked(&mut self.state.lock(), phase);
    }

    fn enter_locked(&self, state: &mut WriteTraceState, phase: WritePhase) {
        let now = Instant::now();
        let left = core::mem::replace(&mut state.phase, phase);
        let took = now.saturating_duration_since(state.phase_started);
        state.finished.push((left, took));
        state.phase_started = now;
        trace!(
            key = %self.key,
            phase = %phase.name(),
            write_id = self.id,
            "Filesystem store write stage"
        );
    }

    /// Records the duplicate check's answer. With the caller already gone,
    /// nothing takes the answer up, so the write ends here; if the caller goes
    /// later, before taking the answer up, [`Self::caller_gone`] ends it.
    fn duplicate_checked(&self, is_duplicate: &Result<bool, Error>) {
        let outcome = {
            let mut state = self.state.lock();
            state.duplicate = is_duplicate.as_ref().ok().copied();
            state.duplicate_failure = is_duplicate
                .as_ref()
                .err()
                .map(|err| format!("duplicate check failed: {err:?}"));
            self.enter_locked(&mut state, WritePhase::DuplicateChecked);
            state.caller_gone.then(|| {
                Self::untaken_outcome(
                    &state,
                    "not inserted: no caller took up the duplicate check".to_owned(),
                )
            })
        };
        if let Some(outcome) = outcome {
            self.end(outcome);
        }
    }

    /// The outcome of a write whose duplicate check answered but whose caller
    /// never took the answer up: the check's own failure or match, if it had
    /// one, else `otherwise`. Both orders of the answer and the caller's going
    /// report it alike.
    fn untaken_outcome(state: &WriteTraceState, otherwise: String) -> String {
        if let Some(failure) = &state.duplicate_failure {
            failure.clone()
        } else if state.duplicate == Some(true) {
            "duplicate of the stored file".to_owned()
        } else {
            otherwise
        }
    }

    fn inserted(&self) {
        self.state.lock().inserted = true;
    }

    fn retirement_stage(&self, stage: &'static str, count: usize) {
        self.state.lock().retirement_stage = Some((stage, count, Instant::now()));
    }

    fn retirement_detail(&self, stage: &'static str) {
        let mut trace_state = self.state.lock();
        let count = trace_state
            .retirement_stage
            .map_or(0, |(_, count, _)| count);
        trace_state.retirement_stage = Some((stage, count, Instant::now()));
    }

    /// Records how the detached part of the write ended, and reports it if
    /// the caller is gone, as nobody else will.
    fn end(&self, outcome: String) {
        let mut state = self.state.lock();
        self.enter_locked(&mut state, WritePhase::Ended);
        if state.caller_gone {
            warn!(
                key = %self.key,
                write_id = self.id,
                elapsed_ms = self.started.elapsed().as_millis(),
                inserted = state.inserted,
                outcome = %outcome,
                stages = %state.finished_stages(),
                "Filesystem store write ended after its caller stopped waiting"
            );
        }
        state.outcome = Some(outcome);
    }

    /// Records that the caller stopped waiting, and reports where the write
    /// was. Outside the detached stages nothing of the write goes on without
    /// its caller (a finished duplicate check's answer, for one, is never
    /// taken up), so the write ends here, under the same lock that a detached
    /// stage ending takes: whichever comes second sees the first.
    fn caller_gone(&self) {
        let mut state = self.state.lock();
        state.caller_gone = true;
        let dropped_in = state.phase;
        let phase_ms = state.phase_started.elapsed().as_millis();
        let retirement = state
            .retirement_stage
            .map(|(stage, count, started)| (stage, count, started.elapsed().as_millis()));
        if !dropped_in.detached() && dropped_in != WritePhase::Ended {
            let stopped = format!(
                "not inserted: its caller stopped waiting in {}",
                dropped_in.name()
            );
            let outcome = if dropped_in == WritePhase::DuplicateChecked {
                Self::untaken_outcome(&state, stopped)
            } else {
                stopped
            };
            self.enter_locked(&mut state, WritePhase::Ended);
            state.outcome = Some(outcome);
        }
        warn!(
            key = %self.key,
            phase = %dropped_in.name(),
            detached_stage = dropped_in.detached(),
            inserted = state.inserted,
            write_id = self.id,
            elapsed_ms = self.started.elapsed().as_millis(),
            phase_ms,
            retirement = ?retirement,
            duplicate = ?state.duplicate,
            outcome = ?state.outcome,
            stages = %state.finished_stages(),
            "Caller stopped waiting for a filesystem store write"
        );
    }

    fn returned(&self, result: Result<(), &Error>) {
        let state = self.state.lock();
        debug!(
            key = %self.key,
            phase = %state.phase.name(),
            inserted = state.inserted,
            write_id = self.id,
            elapsed_ms = self.started.elapsed().as_millis(),
            duplicate = ?state.duplicate,
            outcome = ?state.outcome,
            ?result,
            stages = %state.finished_stages(),
            "Filesystem store write returned"
        );
    }
}

/// Held by the caller of one write. Dropped without [`Self::returned`], it
/// reports that the caller stopped waiting, and where the write was.
#[derive(Debug)]
struct CallerWaiting(Option<Arc<WriteTrace>>);

impl CallerWaiting {
    fn returned<T>(mut self, result: &Result<T, Error>) {
        if let Some(trace) = self.0.take() {
            trace.returned(result.as_ref().map(|_| ()));
        }
    }
}

impl Drop for CallerWaiting {
    fn drop(&mut self) {
        if let Some(trace) = self.0.take() {
            trace.caller_gone();
        }
    }
}

/// What is left once a file is published, none of it part of publishing it.
#[must_use = "displaced or superseded files are only retired when this is run"]
#[derive(Debug)]
enum AfterPublication<Fe> {
    /// The file is in the map. Unref the entries its insertion replaced or
    /// evicted.
    Inserted(InsertCleanup<Arc<Fe>>),
    /// A newer generation of the key was published first, so the map kept
    /// that one. Retire this file too, so it cannot leak or reappear after a
    /// restart.
    Superseded(Arc<Fe>),
}

impl<Fe: FileEntry> AfterPublication<Fe> {
    /// Queues the retirement of the displaced or superseded files on the
    /// store's [`RetirementQueue`] and returns the number of units queued,
    /// without waiting for any of them.
    fn defer(self, retirement: &Arc<RetirementQueue<Fe>>) -> usize {
        match self {
            Self::Inserted(cleanup) => {
                let (callbacks, entries) = cleanup.into_parts();
                let units = callbacks.len() + entries.len();
                retirement.enqueue(callbacks, entries);
                units
            }
            Self::Superseded(entry) => {
                retirement.enqueue(Vec::new(), vec![entry]);
                1
            }
        }
    }
}

/// Renames `entry`'s temp file to its content path for `key`, then inserts
/// `entry` into `evicting_map` if no newer generation of `key` is there.
/// Publishing waits for no open-file permit: `rename_fn` runs directly on the
/// blocking pool, and retiring the files the insertion displaced is left to
/// the returned [`AfterPublication`].
async fn publish_file<Fe: FileEntry>(
    evicting_map: &FsEvictingMap<'static, Fe>,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    key: StoreKey<'static>,
    entry: Arc<Fe>,
) -> Result<AfterPublication<Fe>, Error> {
    // Each generation owns a distinct content path. Publish the file before
    // inserting it into the map, so readers only observe completed renames.
    // A delayed unref of another generation cannot touch this file.
    let mut encoded_file_path = entry.get_encoded_file_path().write().await;

    // The temp file is in the flat temp layout; its content file goes to the
    // key's shard (see [`Version::V2Sharded`]).
    let content_version = content_version_for(&key);
    let final_path = get_file_path_raw(
        &PathType::Content,
        encoded_file_path.shared_context.as_ref(),
        &key,
        encoded_file_path.generation,
        content_version,
    );

    let from_path = encoded_file_path.get_file_path();

    // Renames between two directories on one filesystem are serialized in
    // the kernel and can block for a long time, so the rename runs on the
    // blocking pool rather than on a runtime thread, which would stall every
    // other task scheduled on it.
    let result = spawn_blocking!("filesystem_store_emplace_rename", {
        let (from_path, final_path) = (
            from_path.clone().into_owned(),
            final_path.clone().into_owned(),
        );
        move || (rename_fn)(&from_path, &final_path)
    })
    .await
    .map_err(Error::from)
    .and_then(|renamed| renamed.map_err(Error::from))
    .err_tip(|| {
        format!(
            "Failed to rename temp file to final path {}",
            final_path.display()
        )
    });

    if let Err(err) = result {
        error!(?err, ?from_path, ?final_path, "Failed to rename file",);
        // This entry was never visible in the map. Drop cleans up its
        // temporary file and the previous generation remains usable.
        return Err(err);
    }
    trace!(?key, "Finished emplace file");
    encoded_file_path.path_type = PathType::Content;
    encoded_file_path.version = content_version;
    encoded_file_path.key = key.clone();
    // Insertion can unref this entry immediately under cache pressure.
    drop(encoded_file_path);
    let (inserted, cleanup) = evicting_map.insert_if_deferring_cleanup(
        key.clone().into(),
        entry.clone(),
        |present, new| present.generation() < new.generation(),
    );
    if inserted {
        Ok(AfterPublication::Inserted(cleanup))
    } else {
        info!(%key, "Newer generation already emplaced, dropping");
        drop(cleanup);
        Ok(AfterPublication::Superseded(entry))
    }
}

/// Deletes a digest's `.exec` variant (see
/// [`FilesystemStore::get_executable_source`]) when that digest is
/// evicted or replaced in the primary CAS `evicting_map`. Without this, the
/// `.exec` directory is invisible to the bound and is only ever cleared by
/// the startup `remove_dir_all`, so it grows without bound at runtime (#2474).
/// Tying its lifetime to the primary entry instead counts every variant on
/// disk as its digest's companion: in the resident sum (against the bound)
/// while the digest is resident, in the retiring sums until this unlink after.
///
/// A variant is named by its digest alone and serves whichever generation of
/// the digest is resident, while a callback names only the key it was
/// registered for. A callback can run long after its entry left the map (it
/// waits for retirement admission behind earlier retirements), by which time
/// the digest may be resident again with a variant a worker is about to
/// hardlink. So the callback deletes the variant only when no generation of
/// the digest is resident, decided under the digest's
/// [`ExecutableVariantLease`] and held through the unlink:
///
/// - Materialization holds the same lease, so the unlink never races a
///   variant being published.
/// - Fast-path readers return an existing variant only for a digest they saw
///   resident and then saw with its lease free
///   ([`FilesystemStore::variants_servable_without_lease`]). Such a reader
///   looked before this callback took the lease, and a caller that keeps the
///   digest resident (a worker leases its inputs) is still resident when the
///   callback checks, so the variant is kept. A lease on a digest that is not
///   resident does not protect its variant: this callback may already be
///   waiting to delete it, so such a reader takes the per-digest path, whose
///   caller populates the digest first.
/// - A resident generation's own removal later retires the variant.
/// - A digest with no recorded variant has nothing
///   to delete: the callback returns under the lease, with no blocking-pool
///   operation.
///
/// Cancelled before its unlink starts, the callback deletes nothing: the
/// variant stays until the digest's next removal or the startup wipe, and a
/// newer generation never loses its variant to it.
#[cfg(unix)]
#[derive(Debug)]
struct ExecutableVariantRemover<Fe: FileEntry> {
    content_path: String,
    shared_context: Arc<SharedContext>,
    executable_locks: Arc<ExecutableLocks>,
    /// Weak because the map owns this callback.
    evicting_map: Weak<FsEvictingMap<'static, Fe>>,
}

/// What an [`ExecutableVariantRemover`] did with a variant.
#[cfg(unix)]
#[derive(Debug)]
enum VariantRetirement {
    Deleted,
    /// No variant was ever materialized, or it was already deleted.
    Absent,
    /// A generation of the digest is resident again and owns the variant.
    KeptForResidentGeneration,
}

#[cfg(unix)]
impl<Fe: FileEntry> RemoveItemCallback for ExecutableVariantRemover<Fe> {
    fn callback<'a>(
        &'a self,
        store_key: StoreKey<'a>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let StoreKey::Digest(digest) = store_key else {
                return;
            };
            let variant_paths: Vec<OsString> = executable_variant_folders()
                .iter()
                .map(|folder| executable_variant_path(&self.content_path, folder, &digest))
                .collect();
            // The shared folder's path names the variant in logs and picks the
            // lane. On macOS a main executable's variant is in its own folder,
            // which shares that lane: such variants are few.
            let variant_path = variant_paths[0].clone();
            retirement_detail("variant_lease");
            let lease = ExecutableVariantLease::acquire(&self.executable_locks, digest).await;
            let key = StoreKey::Digest(digest);
            let map = self.evicting_map.upgrade();
            if map.as_ref().is_some_and(|map| !map.has_companion(&key)) {
                return;
            }
            let lane = self.shared_context.lane_of_file(&variant_path);
            let retired = self
                .shared_context
                .retire_blocking(RetirementKind::Variant, lane, {
                    move || {
                        // Released only once the unlink has really ended, even
                        // if this callback is cancelled meanwhile.
                        let _lease = lease;
                        if map.as_ref().is_some_and(|map| map.is_resident(&key)) {
                            return Ok(VariantRetirement::KeptForResidentGeneration);
                        }
                        // A digest's variant is in one folder at most.
                        let mut retirement = VariantRetirement::Absent;
                        for variant_path in &variant_paths {
                            match std::fs::remove_file(variant_path) {
                                Ok(()) => {
                                    retirement = VariantRetirement::Deleted;
                                    break;
                                }
                                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                                Err(err) => return Err(Error::from(err)),
                            }
                        }
                        // Still under the lease, after the unlink.
                        if let Some(map) = map {
                            // Removing a charge cannot displace another entry.
                            let cleanup = map.set_companion_size(key.into(), None);
                            debug_assert!(cleanup.is_empty());
                        }
                        Ok(retirement)
                    }
                })
                .await
                .and_then(|retired| retired);
            retirement_detail("callback_after_variant");
            match retired {
                Ok(VariantRetirement::Deleted) => debug!(
                    ?variant_path,
                    "Deleted executable variant for evicted digest"
                ),
                Ok(VariantRetirement::Absent) => {}
                Ok(VariantRetirement::KeptForResidentGeneration) => debug!(
                    ?variant_path,
                    "Kept executable variant of a digest that is resident again"
                ),
                Err(err) => warn!(
                    ?variant_path,
                    ?err,
                    "Failed to delete executable variant for evicted digest"
                ),
            }
        })
    }
}

/// Keeps the named blobs resident while their resolved filesystem paths are in use.
struct DigestPins<'a, Fe: FileEntry> {
    store: &'a FilesystemStore<Fe>,
    digests: &'a [DigestInfo],
}

impl<Fe: FileEntry> Drop for DigestPins<'_, Fe> {
    fn drop(&mut self) {
        self.store.release_resident_digests(self.digests);
    }
}

/// Why a content census counts a file in the content directories as one the
/// store's map does not index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtraContentReason {
    /// The map has no entry for the file's key.
    NoEntry,
    /// The map's entry for the file's key is another generation.
    OtherGeneration { resident: Generation },
    /// The file's name is no key of the folder it is in.
    UnparsableName,
}

/// One file a content census found that the store's map does not index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtraContentFile {
    pub path: PathBuf,
    pub reason: ExtraContentReason,
}

/// The files in a filesystem store's content directories, counted against
/// the entries of its map, by [`FilesystemStore::content_census`].
///
/// The count is a measurement, not a repair: it changes nothing on disk or in
/// the map. Files move while it runs, so a few files in flight are expected
/// on either side: a published file is renamed into place just before its
/// entry is inserted, and an evicted entry leaves the map before its
/// retirement renames or deletes its file, so every entry waiting in the
/// retirement queue still has its content file and counts as
/// [`ExtraContentReason::NoEntry`] until it is retired.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContentCensus {
    /// Regular files in the content folders, temporary files excluded.
    pub files: u64,
    /// Temporary files ([`SHARD_TEMP_PREFIX`]) in the content folders:
    /// uploads in progress, and retired files waiting to be deleted.
    pub temp_files: u64,
    /// Files counted in `files` whose key has no entry in the map, or whose
    /// name is no key at all.
    pub unindexed_files: u64,
    /// Files counted in `files` whose key's entry in the map is another
    /// generation.
    pub superseded_files: u64,
    /// Entries in the map when the census finished.
    pub entries: u64,
    /// Up to [`FILESYSTEM_CONTENT_CENSUS_SAMPLE`] of the files counted in
    /// `unindexed_files` and `superseded_files`, in the order found.
    pub sample: Vec<ExtraContentFile>,
}

/// The deletion backlog of one retirement lane: retired files waiting to be
/// deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeletionLaneBacklog {
    pub files: usize,
    /// The bytes their entries counted in the map (0 for a temporary upload
    /// file, whose length is not tracked).
    pub bytes: u64,
}

/// What a filesystem store has taken out of its map but not yet removed from
/// disk, by [`FilesystemStore::retirement_backlog`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetirementBacklog {
    /// Units waiting in the retirement queue; the units a drain has taken
    /// and is running are not counted.
    pub queued_units: usize,
    /// Bytes of the entries waiting in the queue or being retired by a
    /// drain, as the map counted them.
    pub queued_bytes: u64,
    /// Retirements handed to a task that waits for a reader to release the
    /// entry.
    pub detached_in_flight: u64,
    /// The deletion queue of each retirement lane, by lane index.
    pub deletion_lanes: Vec<DeletionLaneBacklog>,
    /// Entries out of the map, or refused entry, whose files have not been
    /// unlinked: every retired file still on disk, wherever it waits.
    pub retiring: RetiringCount,
    /// Unlinks of retired files that have failed since the store started.
    pub unlink_failures: u64,
}

impl RetirementBacklog {
    /// Files waiting in every lane's deletion queue.
    pub fn deletion_files(&self) -> usize {
        self.deletion_lanes.iter().map(|lane| lane.files).sum()
    }

    /// Bytes waiting in every lane's deletion queue.
    pub fn deletion_bytes(&self) -> u64 {
        self.deletion_lanes
            .iter()
            .fold(0, |sum, lane| sum.saturating_add(lane.bytes))
    }
}

/// The content folders a census reads: every folder the startup scan loads
/// from (see [`add_files_to_cache`]), with the key type and layout of its
/// file names.
fn census_folders(content_path: &str) -> Vec<(PathBuf, FileType, Version)> {
    let root = Path::new(content_path);
    [
        (root.to_path_buf(), FileType::Digest, Version::Flat),
        (root.join(DIGEST_FOLDER_V1), FileType::Digest, Version::V1),
        (root.join(STR_FOLDER_V1), FileType::String, Version::V1),
        (root.join(DIGEST_FOLDER_V2), FileType::Digest, Version::V2),
        (root.join(STR_FOLDER_V2), FileType::String, Version::V2),
    ]
    .into_iter()
    .chain(all_digest_shards().map(|shard| {
        (
            root.join(DIGEST_FOLDER_V2).join(shard),
            FileType::Digest,
            Version::V2Sharded,
        )
    }))
    .collect()
}

/// The key and generation a content file's name stands for in `version`.
fn census_key(
    file_name: &str,
    file_type: FileType,
    version: Version,
) -> Option<(StoreKey<'static>, Generation)> {
    let (key, generation) = match version {
        Version::Flat | Version::V1 => (
            key_from_file_v1(file_name, file_type).ok()?,
            Generation::new(0),
        ),
        Version::V2 | Version::V2Sharded => {
            key_and_generation_from_file_v2(file_name, file_type).ok()?
        }
    };
    Some((key.into_owned(), generation))
}

impl ContentCensus {
    fn note_extra(&mut self, path: PathBuf, reason: ExtraContentReason) {
        match reason {
            ExtraContentReason::OtherGeneration { .. } => self.superseded_files += 1,
            ExtraContentReason::NoEntry | ExtraContentReason::UnparsableName => {
                self.unindexed_files += 1;
            }
        }
        if self.sample.len() < FILESYSTEM_CONTENT_CENSUS_SAMPLE {
            self.sample.push(ExtraContentFile { path, reason });
        }
    }

    /// Looks the files of `batch` up in `evicting_map`, without changing it,
    /// and counts each one it does not index.
    fn look_up<Fe: FileEntry>(
        &mut self,
        evicting_map: &FsEvictingMap<'static, Fe>,
        batch: &mut Vec<(PathBuf, StoreKey<'static>, Generation)>,
    ) {
        // Only each entry's generation is copied out: the census holds no
        // reference to an entry, which would make a retirement racing with it
        // rename the entry's file instead of deleting it.
        let found = evicting_map.peek_projections(
            batch.iter().map(|(_, key, _)| key),
            |entry| entry.generation(),
        );
        for ((path, _, generation), resident) in batch.drain(..).zip(found) {
            match resident {
                None => self.note_extra(path, ExtraContentReason::NoEntry),
                Some(resident) if resident != generation => {
                    self.note_extra(path, ExtraContentReason::OtherGeneration { resident });
                }
                Some(_) => {}
            }
        }
    }

    /// Reads the folders of a store's content path and counts its files
    /// against `evicting_map`. Blocking: it reads directories and takes the
    /// map's lock once per [`FILESYSTEM_CONTENT_CENSUS_LOOKUP_BATCH`] files.
    /// Only directory entries are read, never a file's metadata, so a census
    /// costs about what listing the folders does.
    fn take<Fe: FileEntry>(
        content_path: &str,
        evicting_map: &FsEvictingMap<'static, Fe>,
    ) -> Result<Self, Error> {
        let mut census = Self::default();
        let mut batch = Vec::with_capacity(FILESYSTEM_CONTENT_CENSUS_LOOKUP_BATCH);
        for (folder, file_type, version) in census_folders(content_path) {
            let entries = match std::fs::read_dir(&folder) {
                Ok(entries) => entries,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(Error::from(err).append(format!(
                        "Content census could not read {}",
                        folder.display()
                    )));
                }
            };
            for entry in entries {
                let entry = entry.map_err(Error::from)?;
                if !entry.file_type().map_err(Error::from)?.is_file() {
                    continue;
                }
                let file_name = entry.file_name();
                let path = entry.path();
                let Some(file_name) = file_name.to_str() else {
                    census.files += 1;
                    census.note_extra(path, ExtraContentReason::UnparsableName);
                    continue;
                };
                if file_name.starts_with(SHARD_TEMP_PREFIX) {
                    census.temp_files += 1;
                    continue;
                }
                census.files += 1;
                match census_key(file_name, file_type, version) {
                    None => census.note_extra(path, ExtraContentReason::UnparsableName),
                    Some((key, generation)) => {
                        batch.push((path, key, generation));
                        if batch.len() == FILESYSTEM_CONTENT_CENSUS_LOOKUP_BATCH {
                            census.look_up(evicting_map, &mut batch);
                        }
                    }
                }
            }
        }
        census.look_up(evicting_map, &mut batch);
        census.entries = u64::try_from(evicting_map.entry_count()).unwrap_or(u64::MAX);
        Ok(census)
    }
}

#[derive(Debug, MetricsComponent)]
pub struct FilesystemStore<Fe: FileEntry = FileEntryImpl> {
    #[metric]
    shared_context: Arc<SharedContext>,
    #[metric(group = "evicting_map")]
    evicting_map: Arc<FsEvictingMap<'static, Fe>>,
    /// Reads the disk to count the store's files (lattice rule 2 of
    /// `cas-disk-bound/design.md`).
    disk_probe: Arc<dyn DiskProbe>,
    /// The files whose disk readings may not be final yet. See
    /// [`SettleQueue`].
    settle: Arc<SettleQueue<Fe>>,
    #[metric(help = "Size of the configured read buffer size")]
    read_buffer_size: usize,
    /// See [`FilesystemSpec::evict_page_cache`]. When false (the default) the
    /// per-blob `posix_fadvise(DONTNEED)` calls are skipped.
    evict_page_cache: bool,
    stopping: tokio_util::sync::CancellationToken,
    disk_work: Arc<RwLock<()>>,
    weak_self: Weak<Self>,
    /// Where entries that left `evicting_map` through an insertion or a
    /// lease release wait to be retired. See [`RetirementQueue`].
    retirement: Arc<RetirementQueue<Fe>>,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    /// Limits concurrent write operations to prevent disk I/O saturation.
    /// A permit covers a write's flush, fsync and rename, so it is owned by
    /// the task doing that work (see [`FilesystemStore::finalize_temp_file`]).
    write_semaphore: Option<Arc<Semaphore>>,
    /// A monotonic counter by which we stamp newly added files.
    next_generation: AtomicU64,
    #[cfg(unix)]
    publisher: Publisher,
    #[cfg(unix)]
    anchor_seconds: u64,
    /// See [`DurabilityBarrier`]: amortizes device-wide durability barriers on
    /// platforms that require it (macOS) and compiles to a zero-sized `sync_all`
    /// wrapper elsewhere.
    durability: DurabilityBarrier,
    /// Per-digest single-flight locks guarding creation of the executable
    /// variant in `{content_path}.exec`, so each variant's writable fd is
    /// opened exactly once. See [`ExecutableVariantLease`].
    #[cfg(unix)]
    executable_locks: Arc<ExecutableLocks>,
    /// False when the startup wipe could not safely remove old executable
    /// variants from a read-only filesystem. Ordinary CAS reads remain
    /// available, but executable hardlink sources must not reuse stale files.
    #[cfg(unix)]
    executable_variants_enabled: bool,
    /// Writes the disk access times of the files a `has` finds. See
    /// [`AtimeWriter`].
    atime_writer: AtimeWriter<Fe>,
    #[metric(group = "atime_touches")]
    atime_touch_stats: Arc<AtimeTouchStats>,
}

/// The per-digest executable-variant locks. The outer lock is sync and only
/// ever held to get, insert, check or remove a per-digest entry — never across
/// I/O.
#[cfg(unix)]
type ExecutableLocks = std::sync::Mutex<HashMap<DigestInfo, Arc<Mutex<()>>>>;

/// Exclusive right to materialize or delete one digest's executable variant.
/// Materialization and [`ExecutableVariantRemover`] both hold it, and readers
/// that skip it check that no one holds it ([`FilesystemStore::variants_servable_without_lease`]).
///
/// A lease holds the digest's lock *and* that lock is still the digest's
/// entry in [`ExecutableLocks`]. Only a lease removes the entry, when it is
/// dropped and before it releases the lock, so the map stays bounded. A
/// caller that waited on a lock whose lease has since retired it finds the
/// entry gone or replaced and queues on the current lock instead. Holding a
/// retired lock therefore never licenses a write: at most one writer per
/// digest, including between an old waiter and a newcomer.
///
/// Every entry therefore belongs to a lease: whoever inserts an entry locks
/// its fresh lock in the same poll, or else queues behind the caller that took
/// it first, whose lease then retires the entry. Cancelling a queued caller
/// only drops its claim on the lock.
///
/// The lease moves into the blocking task that does the copy or the unlink.
/// That task runs to completion even when its caller is cancelled, and the
/// lease is released only when the task — the actual writer — has finished.
#[cfg(unix)]
struct ExecutableVariantLease {
    locks: Arc<ExecutableLocks>,
    digest: DigestInfo,
    guard: MutexGuardArc<()>,
}

#[cfg(unix)]
impl ExecutableVariantLease {
    async fn acquire(locks: &Arc<ExecutableLocks>, digest: DigestInfo) -> Self {
        loop {
            let guard = locks
                .lock()
                .expect("executable_locks poisoned")
                .entry(digest)
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .lock_arc();
            let guard = guard.await;
            let current = locks
                .lock()
                .expect("executable_locks poisoned")
                .get(&digest)
                .is_some_and(|entry| Arc::ptr_eq(entry, MutexGuardArc::source(&guard)));
            if current {
                return Self {
                    locks: locks.clone(),
                    digest,
                    guard,
                };
            }
            // The lease we waited behind retired this lock; dropping `guard`
            // lets its other waiters notice the same, and we queue on the
            // digest's current lock.
        }
    }
}

#[cfg(unix)]
impl Debug for ExecutableVariantLease {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ExecutableVariantLease")
            .field("digest", &self.digest)
            .finish_non_exhaustive()
    }
}

#[cfg(unix)]
impl Drop for ExecutableVariantLease {
    fn drop(&mut self) {
        let mut locks = self.locks.lock().expect("executable_locks poisoned");
        if locks
            .get(&self.digest)
            .is_some_and(|entry| Arc::ptr_eq(entry, MutexGuardArc::source(&self.guard)))
        {
            locks.remove(&self.digest);
        }
        // `guard` is released after this, once the entry is gone.
    }
}

/// The temporary file of one executable-variant materialization attempt.
///
/// Each attempt creates its own uniquely named file with `O_EXCL`, so no
/// attempt ever opens a file another attempt created — in particular not one
/// a failed attempt left behind read-only. Names are unique within the
/// process; files from an earlier process are gone because executable
/// variants are enabled only after the startup wipe clears the directory.
/// Dropping it removes the file unless it was published by the rename.
#[cfg(unix)]
#[derive(Debug)]
struct ExecutableVariantTemp {
    path: OsString,
    remove_on_drop: bool,
}

#[cfg(unix)]
impl ExecutableVariantTemp {
    fn create(variant_path: &OsStr, src: std::fs::File) -> std::io::Result<Self> {
        Self::create_with(variant_path, |path| {
            crate::executable_copy::Input::create_variant(src, path)
        })
    }

    fn create_with(
        variant_path: &OsStr,
        copy: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> std::io::Result<Self> {
        static NEXT_ATTEMPT: AtomicU64 = AtomicU64::new(0);
        let mut path = variant_path.to_os_string();
        path.push(format!(
            ".{}.tmp",
            NEXT_ATTEMPT.fetch_add(1, Ordering::Relaxed)
        ));
        // The helper can die after opening the file but before it can clean up.
        let mut temp = Self {
            path,
            remove_on_drop: true,
        };
        if let Err(error) = copy(Path::new(&temp.path)) {
            // An exclusive create that collided never owned the existing file.
            temp.remove_on_drop = error.kind() != std::io::ErrorKind::AlreadyExists;
            return Err(error);
        }
        Ok(temp)
    }
}

#[cfg(unix)]
impl Drop for ExecutableVariantTemp {
    fn drop(&mut self) {
        if !self.remove_on_drop {
            return;
        }
        if let Err(err) = std::fs::remove_file(&self.path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                path = ?self.path,
                ?err,
                "Failed to remove an unpublished executable-variant temporary file"
            );
        }
    }
}

impl<Fe: FileEntry> FilesystemStore<Fe> {
    pub async fn new(spec: &FilesystemSpec) -> Result<Arc<Self>, Error> {
        Self::new_with_timeout_and_rename_fn(spec, |from, to| std::fs::rename(from, to)).await
    }

    pub async fn new_with_timeout_and_rename_fn(
        spec: &FilesystemSpec,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    ) -> Result<Arc<Self>, Error> {
        Self::new_with_retirement_lanes(
            spec,
            rename_fn,
            FILESYSTEM_RETIREMENT_PARALLELISM,
            DiskProbeChoice::Kernel,
            SettlePassRunner::Background,
        )
        .await
    }

    /// Tests may pass one to put every retirement in the same directory
    /// queue. The store reads its disk through `probe`, and its settle passes
    /// run only when the test calls [`Self::settle_pass_for_test`].
    pub async fn new_with_retirement_lanes_for_test(
        spec: &FilesystemSpec,
        lanes: usize,
        probe: Arc<dyn DiskProbe>,
    ) -> Result<Arc<Self>, Error> {
        Self::new_with_retirement_lanes(
            spec,
            |from, to| std::fs::rename(from, to),
            lanes,
            DiskProbeChoice::Given(probe),
            SettlePassRunner::Caller,
        )
        .await
    }

    /// A store that reads its disk through `probe`, whose settle passes run
    /// only when the test calls [`Self::settle_pass_for_test`].
    pub async fn new_with_disk_probe_for_test(
        spec: &FilesystemSpec,
        probe: Arc<dyn DiskProbe>,
    ) -> Result<Arc<Self>, Error> {
        Self::new_with_retirement_lanes(
            spec,
            |from, to| std::fs::rename(from, to),
            FILESYSTEM_RETIREMENT_PARALLELISM,
            DiskProbeChoice::Given(probe),
            SettlePassRunner::Caller,
        )
        .await
    }

    async fn new_with_retirement_lanes(
        spec: &FilesystemSpec,
        rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
        lanes: usize,
        disk_probe: DiskProbeChoice,
        settle_runner: SettlePassRunner,
    ) -> Result<Arc<Self>, Error> {
        /// Makes every folder of `folders` under `path` on one blocking task.
        async fn create_subdirs(
            path: &str,
            folders: impl IntoIterator<Item = String>,
        ) -> Result<bool, Error> {
            let dirs: Vec<String> = folders
                .into_iter()
                .map(|folder| format!("{path}/{folder}"))
                .collect();
            fs::call_with_permit(move |_| {
                let mut writable = true;
                for dir in dirs {
                    match std::fs::create_dir_all(&dir) {
                        Ok(()) => {}
                        Err(err) if matches!(err.kind(), std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem) => {
                            warn!(%dir, ?err, "Cannot create directory on read-only volume; retaining legacy files");
                            writable = false;
                        }
                        Err(err) => return Err(Error::from(err).append(format!("Failed to create directory {dir}"))),
                    }
                }
                Ok(writable)
            })
            .await
        }

        // Directory membership is always authoritative. Earlier builds
        // wrote an index checkpoint at a clean stop: remove what one left.
        remove_leftover_checkpoint(&spec.content_path).await;
        let anchor_time = SystemTime::now();

        let bounds = spec
            .eviction_policy
            .as_ref()
            .map(EvictionBounds::from)
            .unwrap_or_default();
        let evicting_map = Arc::new(EvictingMap::new(bounds, anchor_time));

        // Create the generation-aware temp and content directories.

        // The temp directory stays flat; the content directory also gets the
        // 256 shard directories new digest files are published into (see
        // [`Version::V2Sharded`]), so no publish has to make one.
        let flat_folders = || [STR_FOLDER_V2, DIGEST_FOLDER_V2].map(str::to_string);
        let temp_dirs_writable = create_subdirs(&spec.temp_path, flat_folders()).await?;
        let content_dirs_writable = create_subdirs(
            &spec.content_path,
            flat_folders()
                .into_iter()
                .chain(all_digest_shards().map(|shard| format!("{DIGEST_FOLDER_V2}/{shard}"))),
        )
        .await?;
        // Nothing to migrate into; skip the scan rather than warn per file.
        let migrate = temp_dirs_writable && content_dirs_writable;
        // Decided once the content directory exists: its filesystem decides
        // whether its readings settle.
        let disk_probe: Arc<dyn DiskProbe> = match disk_probe {
            DiskProbeChoice::Kernel => {
                let content_path = spec.content_path.clone();
                Arc::new(
                    spawn_blocking!("filesystem_store_disk_probe", move || {
                        KernelDiskProbe::for_content_path(&content_path)
                    })
                    .await
                    .map_err(Error::from)?,
                )
            }
            DiskProbeChoice::Given(probe) => probe,
        };

        // Executable-variant directory: a sibling of `content_path` holding
        // per-digest 0o555 copies used as hardlink sources for executable
        // inputs (see `get_executable_source`). Cleared on writable
        // startup — the variants are regenerable and we never want a stale one
        // to leak across runs. If a read-only filesystem prevents the wipe,
        // ordinary CAS reads remain enabled but executable variants do not.
        // Unix-only: the executable bit (and the ETXTBSY race it guards
        // against) does not apply on Windows.
        let shared_context = Arc::new(SharedContext::new(
            spec.temp_path.clone(),
            spec.content_path.clone(),
            lanes,
        ));
        shared_context.watch_retirement_waiters();
        #[cfg(unix)]
        let executable_locks = Arc::<ExecutableLocks>::default();

        #[cfg(unix)]
        let executable_variants_enabled = {
            let enabled = prepare_executable_dir(&spec.content_path).await?;
            if !enabled {
                warn!(
                    executable_dir = %format!("{}{EXECUTABLE_DIR_SUFFIX}", spec.content_path),
                    "Executable directory is not writable; serving CAS reads with executable variants disabled"
                );
            }
            if enabled {
                // Only register cleanup when executable variants are enabled.
                // Otherwise surviving variants are deliberately quarantined,
                // and repeated deletion warnings would obscure the fallback.
                evicting_map.add_remove_callback(RemoveCallbackHolder::new(Arc::new(
                    ExecutableVariantRemover {
                        content_path: spec.content_path.clone(),
                        shared_context: shared_context.clone(),
                        executable_locks: executable_locks.clone(),
                        evicting_map: Arc::downgrade(&evicting_map),
                    },
                )));
            }
            enabled
        };

        let retirement = Arc::new(RetirementQueue::new(
            shared_context.content_path.clone(),
            shared_context.lanes.clone(),
        ));
        // The settle pass runs from before the scan: it corrects the files the
        // scan finds once they are due, whether or not they are inserted yet.
        let settle = Arc::new(SettleQueue::new());
        if settle_runner == SettlePassRunner::Background
            && disk_probe.allocation_timing() == AllocationTiming::AtGroupSync
        {
            start_settle_pass(
                Arc::downgrade(&evicting_map),
                settle.clone(),
                disk_probe.clone(),
                shared_context.clone(),
                retirement.clone(),
            );
        }
        let scan_started = Instant::now();
        #[cfg(unix)]
        let snapshot = {
            let root = PathBuf::from(&spec.content_path);
            let eligible = migrate && bounds.max_seconds == 0;
            spawn_blocking!("filesystem_snapshot_open", move || Snapshot::load(
                &root, eligible
            ))
            .await
            .map_err(Error::from)?
            .err_tip(|| "Cannot invalidate an unused filesystem snapshot")?
            .map(Arc::new)
        };
        #[cfg(unix)]
        let publisher = Publisher::new(snapshot.as_deref());
        #[cfg(unix)]
        if let Some(snapshot) = &snapshot {
            info!(content_path = %spec.content_path, next = snapshot.next_generation(), "Reconciling filesystem snapshot");
        }
        let next_generation = add_files_to_cache(
            &evicting_map,
            &anchor_time,
            &shared_context,
            &disk_probe,
            &settle,
            rename_fn,
            migrate,
            #[cfg(unix)]
            snapshot,
        )
        .await?;
        tracing::warn!(
            content_path = %spec.content_path,
            elapsed_ms = u64::try_from(scan_started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "Finished scanning filesystem store"
        );
        prune_temp_path(&shared_context.temp_path).await?;

        let read_buffer_size = if spec.read_buffer_size == 0 {
            DEFAULT_BUFF_SIZE
        } else {
            spec.read_buffer_size as usize
        };
        let write_semaphore = if spec.max_concurrent_writes > 0 {
            Some(Arc::new(Semaphore::new(spec.max_concurrent_writes)))
        } else {
            None
        };
        let durability = DurabilityBarrier::for_content_path(&shared_context.content_path).await;

        let atime_writer = AtimeWriter::start();
        let store = Arc::new_cyclic(|weak_self| Self {
            #[cfg(unix)]
            publisher,
            #[cfg(unix)]
            anchor_seconds: unix_seconds(anchor_time),
            shared_context,
            evicting_map,
            disk_probe,
            settle,
            read_buffer_size,
            evict_page_cache: spec.evict_page_cache,
            stopping: Default::default(),
            disk_work: Default::default(),
            weak_self: weak_self.clone(),
            retirement,
            rename_fn,
            next_generation: AtomicU64::new(next_generation.inner()),
            write_semaphore,
            durability,
            #[cfg(unix)]
            executable_locks,
            #[cfg(unix)]
            executable_variants_enabled,
            atime_touch_stats: atime_writer.stats.clone(),
            atime_writer,
        });
        #[cfg(unix)]
        if migrate && bounds.max_seconds == 0 && settle_runner == SettlePassRunner::Background {
            let weak = Arc::downgrade(&store);
            background_spawn!("filesystem_snapshot", async move {
                loop {
                    tokio::time::sleep(crate::constants::SNAPSHOT_PERIOD).await;
                    let Some(store) = weak.upgrade() else { return };
                    if store.stopping.is_cancelled() {
                        return;
                    }
                    match spawn_blocking!("snapshot_write", move || store
                        .publisher
                        .checkpoint(&store))
                    .await
                    {
                        Ok(Ok(())) => (),
                        result => warn!(?result, "Filesystem checkpoint failed"),
                    }
                }
            });
        }
        Ok(store)
    }

    fn admit(&self) -> Result<async_lock::RwLockReadGuardArc<()>, Error> {
        self.disk_work
            .try_read_arc()
            .filter(|_| !self.stopping.is_cancelled())
            .ok_or_else(|| make_err!(Code::Unavailable, "Filesystem store is shutting down"))
    }

    /// Refuses new disk work and interrupts uploads and downloads in
    /// progress. Seal the latest prepared snapshot without walking the map
    /// or waiting on an in-progress checkpoint.
    pub fn stop_mutations(&self) {
        self.stopping.cancel();
        #[cfg(unix)]
        self.publisher.stop(
            Path::new(&self.shared_context.content_path),
            self.next_generation.load(Ordering::Acquire),
        );
    }

    /// Run the periodic writer deterministically in filesystem-store tests.
    #[cfg(unix)]
    pub async fn checkpoint_for_test(self: &Arc<Self>) -> Result<(), Error> {
        let store = self.clone();
        spawn_blocking!("test_snapshot", move || store.publisher.checkpoint(&store))
            .await
            .map_err(Error::from)?
            .map_err(Error::from)
    }

    pub fn get_arc(&self) -> Option<Arc<Self>> {
        self.weak_self.upgrade()
    }

    /// Reserve a digest before it is populated so active action inputs cannot
    /// be evicted while they are being materialized. The lease does not make
    /// an absent digest resident: until it is populated, its executable
    /// variant is not served (see [`Self::get_executable_source`]).
    pub fn lease_digest(&self, digest: &DigestInfo) {
        let Ok(_work) = self.admit() else { return };
        let key: StoreKey<'static> = (*digest).into();
        self.evicting_map.lease_key(StoreKeyBorrow::from(key));
    }

    /// Pin before resolution so a miss is protected as soon as it is populated.
    #[must_use = "hold the pins until the resolved paths have been used"]
    pub fn pin_digests<'a>(&'a self, digests: &'a [DigestInfo]) -> impl Drop + 'a {
        for digest in digests {
            self.lease_digest(digest);
        }
        DigestPins {
            store: self,
            digests,
        }
    }

    /// Reserve the whole input tree through linking, including misses.
    pub fn pin_inputs<'a>(&'a self, digests: &'a [DigestInfo]) -> Result<impl Drop + 'a, Error> {
        let _work = self.admit()?;
        let keys: Vec<_> = digests
            .iter()
            .map(|d| StoreKeyBorrow::from(StoreKey::Digest(*d)))
            .collect();
        self.evicting_map.lease_keys(&keys);
        Ok(DigestPins {
            store: self,
            digests,
        })
    }

    /// Read a batch under the tree's pins as resolution reaches it.
    /// A suspect size still goes through the single-file self-healing path.
    pub fn get_pinned(&self, digests: &[DigestInfo]) -> Result<Vec<Option<Arc<Fe>>>, Error> {
        let _work = self.admit()?;
        let keys: Vec<_> = digests
            .iter()
            .map(|d| StoreKeyBorrow::from(StoreKey::Digest(*d)))
            .collect();
        let mut entries = self.evicting_map.get_leased(&keys);
        for (entry, digest) in entries.iter_mut().zip(digests) {
            if is_zero_digest(digest)
                || entry.as_ref().is_some_and(|e| {
                    e.data_size() != digest.size_bytes() || needs_snapshot_check(e.as_ref())
                })
            {
                *entry = None;
            }
        }
        Ok(entries)
    }

    /// Release a batch of action-input leases and trim retained entries once.
    ///
    /// The entries the release evicts are retired by the store's
    /// [`RetirementQueue`]; this does not wait for them.
    pub async fn release_digests(&self, digests: &[DigestInfo]) {
        self.release_resident_digests(digests);
    }

    fn release_resident_digests(&self, digests: &[DigestInfo]) {
        let Ok(_work) = self.admit() else { return };
        let cleanup = self
            .evicting_map
            .release_keys_deferring_cleanup(digests.iter().map(|digest| StoreKey::Digest(*digest)));
        self.retirement.enqueue_cleanup(cleanup);
    }

    /// Waits until every retirement queued so far, including unrefs handed to
    /// detached tasks, has finished. For tests that check the effects of an
    /// eviction after the write or release that caused it has returned.
    pub async fn retirement_settled_for_test(&self) {
        self.retirement.wait_settled().await;
    }

    /// The store's retirement accounting. See [`RetirementQueue`].
    pub fn retirement_accounting(&self) -> RetirementAccounting {
        self.retirement.accounting()
    }

    /// The store's settling of its files' disk readings. See [`SettleQueue`].
    pub fn settle_accounting(&self) -> SettleAccounting {
        self.settle.accounting()
    }

    /// Runs one settle pass at `now`, for a store made by
    /// [`Self::new_with_disk_probe_for_test`], whose passes run only here.
    pub async fn settle_pass_for_test(&self, now: Instant) -> Result<(), Error> {
        self.settle
            .pass(
                now,
                &self.disk_probe,
                &self.shared_context,
                &self.evicting_map,
                &self.retirement,
            )
            .await
    }

    /// The map's resident sum, as eviction compares it with the bound.
    pub fn resident_bytes(&self) -> u64 {
        self.evicting_map.resident_bytes()
    }

    /// Takes `entry`'s first reading from `metadata` as a publication does,
    /// for a test that publishes the entry itself
    /// ([`Self::publish_for_test`]).
    pub async fn count_first_reading_for_test(
        &self,
        key: &StoreKey<'static>,
        entry: &Arc<Fe>,
        metadata: &std::fs::Metadata,
        data_size: u64,
    ) -> Result<(), Error> {
        self.count_first_reading(key, entry, metadata, data_size)
            .await
    }

    /// Applies a correction of `entry`'s counted size, as the settle pass
    /// does, and queues the cleanup it owes.
    pub fn correct_size_for_test(&self, key: &StoreKey<'static>, entry: &Arc<Fe>, size: u64) {
        let cleanup = self.evicting_map.correct_size(key, entry, size);
        self.retirement.enqueue_cleanup(cleanup);
    }

    /// Publishes `entry`, a written temp file, as `key`: renames it to its
    /// content path and inserts it, as a write does after its fsync.
    pub async fn publish_for_test(&self, key: StoreKey<'static>, entry: Arc<Fe>) -> Result<(), Error> {
        publish_file(&self.evicting_map, self.rename_fn, key, entry)
            .await?
            .defer(&self.retirement);
        Ok(())
    }

    /// What this store has taken out of its map but not yet removed from
    /// disk: its retirement queue and each lane's deletion queue.
    pub fn retirement_backlog(&self) -> RetirementBacklog {
        let accounting = self.retirement.accounting();
        RetirementBacklog {
            queued_units: accounting.queued_units,
            queued_bytes: accounting.queued_bytes,
            detached_in_flight: accounting.detached_in_flight,
            deletion_lanes: self
                .shared_context
                .lanes
                .iter()
                .map(|lane| {
                    let retired_files = lane.retired_files.lock();
                    DeletionLaneBacklog {
                        files: retired_files.paths.len(),
                        bytes: retired_files.bytes,
                    }
                })
                .collect(),
            retiring: self.evicting_map.retiring(),
            unlink_failures: self.shared_context.unlink_failures.load(Ordering::Relaxed),
        }
    }

    /// Counts the files in this store's content folders against the entries
    /// of its map (see [`ContentCensus`]), on the blocking pool, changing
    /// neither.
    pub async fn content_census(&self) -> Result<ContentCensus, Error> {
        let content_path = self.shared_context.content_path.clone();
        let evicting_map = self.evicting_map.clone();
        fs::call_with_permit(move |_permit| ContentCensus::take(&content_path, &evicting_map))
            .await
    }

    /// Records `backlog` as the `cache.retirement.*`, `cache.retiring.*` and
    /// `cache.deletion.*` instruments under `attrs`, each lane's deletion
    /// figures under its [`CACHE_RETIREMENT_LANE`]. `failures_recorded` is
    /// the number of unlink failures already added to
    /// `cache.deletion.failures`; the new ones are added and it is updated.
    fn record_retirement_backlog(
        backlog: &RetirementBacklog,
        attrs: &[KeyValue],
        failures_recorded: &mut u64,
    ) {
        let metrics = &*CACHE_METRICS;
        metrics.retiring_files.record(backlog.retiring.files, attrs);
        metrics.retiring_size.record(backlog.retiring.bytes, attrs);
        let new_failures = backlog.unlink_failures.saturating_sub(*failures_recorded);
        if new_failures > 0 {
            metrics.deletion_failures.add(new_failures, attrs);
            *failures_recorded = backlog.unlink_failures;
        }
        metrics
            .retirement_queued
            .record(u64::try_from(backlog.queued_units).unwrap_or(u64::MAX), attrs);
        metrics
            .retirement_queued_size
            .record(backlog.queued_bytes, attrs);
        metrics
            .retirement_detached
            .record(backlog.detached_in_flight, attrs);
        let mut lane_attrs = attrs.to_vec();
        lane_attrs.push(KeyValue::new(CACHE_RETIREMENT_LANE, 0_i64));
        let lane_attr = lane_attrs.len() - 1;
        for (lane, deletion) in backlog.deletion_lanes.iter().enumerate() {
            lane_attrs[lane_attr] = KeyValue::new(
                CACHE_RETIREMENT_LANE,
                i64::try_from(lane).unwrap_or(i64::MAX),
            );
            metrics.deletion_queued.record(
                u64::try_from(deletion.files).unwrap_or(u64::MAX),
                &lane_attrs,
            );
            metrics
                .deletion_queued_size
                .record(deletion.bytes, &lane_attrs);
        }
    }

    /// Records `census` as the `cache.content.*` gauges under `attrs`, and
    /// logs a sample of the files the map does not index, if there are any,
    /// beside the retirement backlog of the same moment (files whose entries
    /// wait for retirement are among them; see [`ContentCensus`]).
    fn report_content_census(&self, census: &ContentCensus, attrs: &[KeyValue]) {
        let metrics = &*CACHE_METRICS;
        metrics.content_files.record(census.files, attrs);
        metrics.content_temp_files.record(census.temp_files, attrs);
        metrics
            .content_unindexed_files
            .record(census.unindexed_files, attrs);
        metrics
            .content_superseded_files
            .record(census.superseded_files, attrs);
        metrics.content_entries.record(census.entries, attrs);
        let backlog = self.retirement_backlog();
        if census.unindexed_files == 0 && census.superseded_files == 0 {
            info!(
                store = %self.shared_context.content_path,
                files = census.files,
                temp_files = census.temp_files,
                entries = census.entries,
                "Filesystem store content census"
            );
            return;
        }
        warn!(
            store = %self.shared_context.content_path,
            files = census.files,
            temp_files = census.temp_files,
            unindexed_files = census.unindexed_files,
            superseded_files = census.superseded_files,
            entries = census.entries,
            retirement_queued_units = backlog.queued_units,
            retiring_files = backlog.retiring.files,
            retirement_detached = backlog.detached_in_flight,
            deletion_queued_files = backlog.deletion_files(),
            sample = ?census.sample,
            "Filesystem store content census found files its map does not index"
        );
    }

    /// Starts the census and backlog reports of this store under `attrs`, on
    /// the current runtime. Each task holds the store only while it reports,
    /// and ends once the store is dropped. Outside a runtime it starts
    /// nothing.
    fn start_disk_reports(&self, attrs: Vec<KeyValue>) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let census_store = self.weak_self.clone();
        let census_attrs = attrs.clone();
        background_spawn!("filesystem_store_content_census", async move {
            let mut every = tokio::time::interval(FILESYSTEM_CONTENT_CENSUS_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let Some(store) = census_store.upgrade() else {
                    return;
                };
                match store.content_census().await {
                    Ok(census) => store.report_content_census(&census, &census_attrs),
                    Err(err) => warn!(
                        store = %store.shared_context.content_path,
                        ?err,
                        "Filesystem store content census failed"
                    ),
                }
            }
        });
        let backlog_store = self.weak_self.clone();
        background_spawn!("filesystem_store_retirement_backlog", async move {
            let mut every = tokio::time::interval(FILESYSTEM_RETIREMENT_BACKLOG_SAMPLE_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut failures_recorded = 0;
            loop {
                every.tick().await;
                let Some(store) = backlog_store.upgrade() else {
                    return;
                };
                Self::record_retirement_backlog(
                    &store.retirement_backlog(),
                    &attrs,
                    &mut failures_recorded,
                );
                let settle = store.settle_accounting();
                let metrics = &*CACHE_METRICS;
                metrics.unsettled_files.record(settle.unsettled_files, &attrs);
                metrics
                    .unsettled_size
                    .record(settle.unsettled_logical_bytes, &attrs);
                metrics
                    .settle_ended_at_max_reads
                    .record(settle.ended_at_max_reads, &attrs);
            }
        });
    }

    /// Runs `hook` on the blocking pool after each successful retirement
    /// rename or deletion of this store's files, before the entry records it,
    /// so a test can stop a retirement at that point.
    /// The counters of this store's access-time writes after a `has`.
    pub fn atime_touch_stats(&self) -> &AtimeTouchStats {
        &self.atime_touch_stats
    }

    /// Sets a hook the access-time writer runs on its blocking thread before
    /// each round of writes, so a test can hold the writer.
    pub fn set_before_atime_write_hook_for_test(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.atime_touch_stats.before_write.0.lock() = hook;
    }

    pub fn set_after_retire_file_hook_for_test(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.shared_context.after_retire_file.0.lock() = hook;
    }

    /// Hands `entry` to a detached `unref()`, as the drain does for an entry a
    /// reader holds, so a test can cancel that task. `entry` must already be
    /// out of the map.
    pub fn detach_unref_for_test(&self, entry: Arc<Fe>) {
        let bytes = entry.residence().stored_size();
        self.retirement.detach_unref(entry, bytes);
    }

    /// See [`SharedContext::peak_blocking_retirement_for_test`].
    pub fn peak_blocking_retirement_for_test(&self) -> BlockingRetirementPeak {
        self.shared_context.peak_blocking_retirement_for_test()
    }

    /// Retirements of this store currently waiting for its admission.
    pub fn waiting_retirements_for_test(&self) -> usize {
        self.shared_context.retirement_waiters.waiting.lock().len()
    }

    /// Sets how long a retirement waits for the admission before it is
    /// reported, and how often waits are checked. Takes effect from the watch
    /// task's next check.
    pub fn set_retirement_wait_warning_for_test(&self, after: Duration, check_every: Duration) {
        let waiters = &self.shared_context.retirement_waiters;
        waiters.warning_ms.store(
            u64::try_from(after.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        waiters.check_ms.store(
            u64::try_from(check_every.as_millis().max(1)).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Runs `hook` in the store's waiting-retirement check right after it has
    /// selected a waiter, before it reads the holder, so a test can act in
    /// that gap.
    pub fn set_retirement_wait_selected_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        *self.shared_context.retirement_waiters.selected.0.lock() = hook;
    }

    /// Runs `hook` on the blocking pool in every admitted retirement operation
    /// (a rename or a variant unlink) of this store, before the operation, so
    /// a test can hold the admission in an actual operation.
    pub fn set_before_retirement_operation_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        *self.shared_context.before_retirement_operation.0.lock() = hook;
    }

    /// Runs `hook` on the blocking pool in every retired-file drain of this
    /// store, before each deletion, so a test can hold a deletion in
    /// progress.
    pub fn set_before_file_deletion_hook_for_test(
        &self,
        hook: Option<Arc<dyn Fn() + Send + Sync>>,
    ) {
        *self.shared_context.before_file_deletion.0.lock() = hook;
    }

    /// Sets how long a retirement drain runs between backlog reports (see
    /// [`RetirementDrain::run`]), so a test can see a report without waiting
    /// [`RETIREMENT_REPORT_EVERY`].
    ///
    /// # Panics
    ///
    /// If `every` is shorter than a millisecond: a drain waiting for a unit
    /// reports once per interval, and a zero interval would report without
    /// pause.
    pub fn set_retirement_report_interval_for_test(&self, every: Duration) {
        assert!(
            every >= Duration::from_millis(1),
            "retirement report interval {every:?} is shorter than 1ms"
        );
        self.retirement.report_every_ms.store(
            u64::try_from(every.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// Sets the cap on queued plus reserved bytes that writes wait for (see
    /// [`RetirementQueue::reserve`]). `None`, the default, makes reservations
    /// count only. No configuration sets it: enabling it is a separate
    /// decision.
    pub fn set_retirement_reservation_cap(&self, cap: Option<u64>) {
        self.retirement.state.lock().cap = cap;
        self.retirement.space_freed.notify_waiters();
    }

    fn get_and_update_generation(&self) -> Result<Generation, Error> {
        self.next_generation
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |generation| {
                generation.checked_add(1)
            })
            .map(Generation::new)
            .map_err(|_| {
                make_err!(
                    Code::ResourceExhausted,
                    "Filesystem generation counter exhausted"
                )
            })
    }

    /// Path of the read-only executable (0o555) variant for `digest` in
    /// `folder`.
    #[cfg(unix)]
    fn variant_path(&self, folder: &str, digest: &DigestInfo) -> OsString {
        executable_variant_path(&self.shared_context.content_path, folder, digest)
    }

    /// Resolves the executable variant for many digests at once, batching the
    /// warm path's existence checks into a single dispatch.
    ///
    /// Every input file carrying the executable bit resolves through here, and
    /// in a toolchain-heavy input tree that is nearly all of them. The `stat(2)`
    /// this needs costs single-digit microseconds on tmpfs, while the permit
    /// acquisition and thread hop to dispatch one cost tens: asking per path
    /// spent ~4.6s per action on a 15k-file tree, and asking once for the tree
    /// spends ~37ms.
    ///
    /// A hit also counts as a use of the blob. The variant lives outside the
    /// eviction index, so a toolchain binary that every action hardlinks from
    /// its variant would otherwise never move in the LRU and be evicted as the
    /// coldest entry of a full store, taking its variant with it under the
    /// next action's batch. One batched lookup refreshes every hit's position.
    /// A variant whose blob is no longer indexed is reported `NotFound`, not
    /// handed out: the caller then fills the fast store again, which puts the
    /// blob back in the index so its next eviction deletes the variant too.
    ///
    /// Each result is otherwise what [`Self::get_executable_source`]
    /// returns for its digest, under the same lifetime precondition. That
    /// index check comes after the stat, so on its own it cannot exclude a
    /// variant whose deletion had started before the digest was indexed
    /// again; `materialized_variants` already counts only digests seen
    /// resident before their lease was seen free.
    pub async fn get_executable_sources(
        &self,
        digests: &[DigestInfo],
    ) -> Vec<Result<ExecutableSource, Error>> {
        let Ok(_work) = self.admit() else {
            return digests
                .iter()
                .map(|_| {
                    Err(make_err!(
                        Code::Unavailable,
                        "Filesystem store is shutting down"
                    ))
                })
                .collect();
        };
        let hits = self.materialized_variants(digests).await;
        let hit_keys: Vec<StoreKey<'static>> = digests
            .iter()
            .zip(&hits)
            .filter(|(_, hit)| hit.is_some())
            .map(|(digest, _)| StoreKey::Digest(*digest))
            .collect();
        let mut indexed = vec![None; hit_keys.len()];
        if !hit_keys.is_empty() {
            self.evicting_map
                .sizes_for_keys(hit_keys.iter(), &mut indexed, false /* peek */)
                .await;
        }
        let mut indexed = indexed.into_iter();

        let mut tasks = Vec::with_capacity(digests.len());
        for (digest, hit) in digests.iter().copied().zip(hits) {
            let orphaned = hit.is_some() && indexed.next().flatten().is_none();
            tasks.push(async move {
                match hit {
                    Some(_) if orphaned => Err(make_err!(
                        Code::NotFound,
                        "{digest} has an executable variant on disk but no indexed blob; fill the fast store again"
                    )),
                    Some(source) => Ok(source),
                    None => self.get_executable_source(&digest).await,
                }
            });
        }
        futures::stream::iter(tasks)
            .buffered(MAX_CONCURRENT_VARIANT_LOOKUPS)
            .collect()
            .await
    }

    /// Whether a reader that finds each digest's variant may return it without
    /// taking its [`ExecutableVariantLease`]: a generation of the digest is
    /// resident, and then no one holds the lease, that is, no one may be
    /// materializing or deleting the variant. Both must be seen in that order
    /// and *before* looking at the file: see [`ExecutableVariantRemover`],
    /// which keeps the variant only if a generation is resident when it checks
    /// under the lease. Seeing the lease free first would miss a removal that
    /// took the lease, found no generation and is deleting the variant while
    /// the digest is populated again.
    #[cfg(unix)]
    fn variants_servable_without_lease(&self, digests: &[DigestInfo]) -> Vec<bool> {
        let resident: Vec<bool> = digests
            .iter()
            .map(|digest| self.evicting_map.is_resident(&StoreKey::Digest(*digest)))
            .collect();
        let locks = self
            .executable_locks
            .lock()
            .expect("executable_locks poisoned");
        digests
            .iter()
            .zip(resident)
            .map(|(digest, resident)| resident && !locks.contains_key(digest))
            .collect()
    }

    /// Reports which digests already have an executable variant on disk, and
    /// where, in one batched existence check per folder: the shared folder for
    /// every digest, then, on macOS, the main-executable folder for the few
    /// that missed. A digest that is not resident or whose lease is held
    /// counts as a miss, so it takes the per-digest path, which waits for the
    /// lease and needs the blob resident.
    #[cfg(unix)]
    async fn materialized_variants(&self, digests: &[DigestInfo]) -> Vec<Option<ExecutableSource>> {
        let mut found = vec![None; digests.len()];
        // Variants disabled and a failed batch are the same situation: nothing
        // is known to exist, so every digest takes the per-digest path, which
        // reports real errors per file.
        if !self.executable_variants_enabled {
            return found;
        }
        let servable = self.variants_servable_without_lease(digests);
        for folder in executable_variant_folders() {
            let source = if *folder == MAIN_EXECUTABLE_FOLDER {
                ExecutableSource::Private
            } else {
                ExecutableSource::Shared
            };
            self.find_variants(digests, &servable, &mut found, folder, source)
                .await;
        }
        found
    }

    /// Fills in each servable digest `found` has no variant for whose variant
    /// is in `folder`. A failed batch finds nothing.
    #[cfg(unix)]
    async fn find_variants(
        &self,
        digests: &[DigestInfo],
        servable: &[bool],
        found: &mut [Option<ExecutableSource>],
        folder: &str,
        source: fn(OsString) -> ExecutableSource,
    ) {
        let candidates: Vec<(usize, OsString)> = found
            .iter()
            .zip(digests)
            .zip(servable)
            .enumerate()
            .filter(|(_, ((hit, _), servable))| hit.is_none() && **servable)
            .map(|(index, ((_, digest), _))| (index, self.variant_path(folder, digest)))
            .collect();
        if candidates.is_empty() {
            return;
        }
        let exists = fs::exists_many(candidates.iter().map(|(_, path)| path.into()).collect())
            .await
            .unwrap_or_default();
        for ((index, path), hit) in candidates.into_iter().zip(exists) {
            if hit {
                found[index] = Some(source(path));
            }
        }
    }

    /// The executable variant for `digest` already on disk, in any folder,
    /// regardless of residency or lease: for callers that hold the lease.
    #[cfg(unix)]
    async fn variant_on_disk(
        &self,
        digest: &DigestInfo,
    ) -> Option<(ExecutableSource, std::fs::Metadata)> {
        for folder in executable_variant_folders() {
            let path = self.variant_path(folder, digest);
            if let Ok(metadata) = fs::metadata(&path).await {
                return Some((
                    if *folder == MAIN_EXECUTABLE_FOLDER {
                        ExecutableSource::Private(path)
                    } else {
                        ExecutableSource::Shared(path)
                    },
                    metadata,
                ));
            }
        }
        None
    }

    /// Non-unix never builds executable variants, so there is never one on disk
    /// to find and nothing to batch.
    #[cfg(not(unix))]
    async fn materialized_variants(&self, digests: &[DigestInfo]) -> Vec<Option<ExecutableSource>> {
        vec![None; digests.len()]
    }

    /// Returns the path to a private, read-only **executable** (0o555) copy of
    /// the blob for `digest`, creating it at most once. Callers **hardlink**
    /// the returned path into action input trees instead of copying the
    /// executable per action, or, for a Mach-O main executable on macOS, clone
    /// it (see [`ExecutableSource::Private`]).
    ///
    /// Actions share the read-only 0o444 CAS blob by hardlink.
    /// Changing its mode would affect other actions (#2347), so the 0o555 variant needs its own inode.
    /// A launcher cloned during a copy in the worker could inherit the writer.
    /// That writer can cause ETXTBSY even after the worker closes its own descriptor.
    /// Only the copy helper opens the writer, and it exits before publication.
    ///
    /// Lifetime: the result is a bare path, not a handle, and the variant is
    /// deleted by a removal of the digest's entry (see
    /// `ExecutableVariantRemover`). A caller that holds a lease on the
    /// digest ([`Self::lease_digest`]) from before this call until it has
    /// hardlinked the path, as a worker does for its action's inputs, finds
    /// the variant still there despite automatic eviction and despite the
    /// pending cleanup of an older removal: a path is returned only while a
    /// generation of the digest is resident, and the lease keeps that
    /// generation from being evicted. A digest that is leased but not resident
    /// gets an error, not its existing variant, so the caller populates it
    /// first. Nothing protects an unleased caller, an explicit removal of the
    /// leased entry (such as dropping an entry whose file went missing), or
    /// deletion from outside the store.
    #[cfg(unix)]
    pub async fn get_executable_source(
        &self,
        digest: &DigestInfo,
    ) -> Result<ExecutableSource, Error> {
        let _work = self.admit()?;
        if !self.executable_variants_enabled {
            return Err(make_err!(
                Code::FailedPrecondition,
                "Executable hardlink sources are disabled because the startup wipe could not safely clear the read-only executable directory"
            ));
        }

        // Fast path: the variant already exists, so the caller can link it
        // with no writable fd anywhere in sight. Unless the digest is not
        // resident or someone holds the lease: either may mean a removal is
        // about to delete the file.
        if let Some(Some(source)) = self
            .materialized_variants(core::slice::from_ref(digest))
            .await
            .pop()
        {
            return Ok(source);
        }

        // Resolve the on-disk CAS blob (0o444) to copy from before taking the
        // lease: resolving may reap an expired entry, whose removal callback
        // takes this digest's lease. Must be present in this tier; callers
        // populate the fast store first.
        let file_entry = self
            .get_file_entry_for_digest(digest)
            .await
            .err_tip(|| "Resolving CAS blob for executable variant")?;

        // Only one caller starts a copy helper for a cold digest.
        let lease = ExecutableVariantLease::acquire(&self.executable_locks, *digest).await;
        let key = StoreKey::Digest(*digest);
        if !self.evicting_map.is_resident(&key) {
            return Err(make_err!(
                Code::NotFound,
                "CAS blob {digest} left the store before executable publication"
            ));
        }
        let map = self.evicting_map.clone();
        let retirement = self.retirement.clone();
        let probe = self.disk_probe.clone();
        let settle = self.settle.clone();
        let work = Arc::new(_work);
        let publication = work.clone();
        // Charges the variant as the key's companion at its own first
        // reading, under lattice rule 2, and enrolls it for settling, whose
        // corrections go through `correct_companion_size`. On the blocking
        // pool: the reading reads the pool's kstat.
        let record_variant = move |variant_path: &OsStr, metadata: &std::fs::Metadata| {
            let _work = publication;
            let reading = FirstReading::take(probe.as_ref(), Path::new(variant_path), metadata);
            retirement.enqueue_cleanup(
                map.set_companion_size(key.clone().into(), Some(reading.counted_size)),
            );
            settle.enroll(
                probe.allocation_timing(),
                SettleTarget::Companion {
                    key,
                    path: variant_path.to_os_string(),
                },
                reading,
                metadata.len(),
            );
        };

        // Another caller may have published the variant while we waited.
        if let Some((source, metadata)) = self.variant_on_disk(digest).await {
            let variant_path = source.path().to_os_string();
            spawn_blocking!("filesystem_store_record_variant", move || {
                record_variant(&variant_path, &metadata);
            })
            .await
            .err_tip(|| "Recording an executable variant found on disk")?;
            return Ok(source);
        }

        let result = self
            .create_executable_variant(&file_entry, digest, lease, record_variant)
            .await;

        // Removal during a copy waits for the variant lease before unlinking.
        // A newer resident generation retains the same copy.
        if let Ok(source) = &result
            && self.evicting_map.get(&digest.into()).await.is_none()
        {
            warn!(
                %digest,
                variant_path = ?source.path(),
                "Digest removed while materializing its executable variant"
            );
        }

        result
    }

    /// Non-unix has no executable bit and no `ETXTBSY`, so just hardlink the
    /// CAS blob directly.
    #[cfg(not(unix))]
    pub async fn get_executable_source(
        &self,
        digest: &DigestInfo,
    ) -> Result<ExecutableSource, Error> {
        let file_entry = self.get_file_entry_for_digest(digest).await?;
        file_entry
            .get_file_path_locked(|p| async move { Ok(ExecutableSource::Shared(p)) })
            .await
    }

    /// Materializes the 0o555 executable variant of `file_entry`'s blob, under
    /// `lease`, which the blocking copy holds until it has finished, in the
    /// folder that says how callers materialize it.
    #[cfg(unix)]
    async fn create_executable_variant(
        &self,
        file_entry: &Fe,
        digest: &DigestInfo,
        lease: ExecutableVariantLease,
        record_variant: impl FnOnce(&OsStr, &std::fs::Metadata) + Send + 'static,
    ) -> Result<ExecutableSource, Error> {
        let src_path = file_entry
            .get_file_path_locked(|p| async move { Ok(p) })
            .await?;

        let shared_path = self.variant_path(DIGEST_FOLDER_V2, digest);
        let private_path = self.variant_path(MAIN_EXECUTABLE_FOLDER, digest);
        let rename_fn = self.rename_fn;

        // The blocking task holds the lease and temporary file even if its caller is cancelled.
        // It collects the helper's exit status before publishing the inode by rename.
        spawn_blocking!(
            "filesystem_store_executable_variant",
            move || -> Result<ExecutableSource, Error> {
                use std::io::Seek;
                let _lease = lease;
                let mut src = std::fs::File::open(&src_path).map_err(|e| {
                    make_err!(Code::Internal, "executable-variant copy failed: {e:?}")
                })?;
                // Decided before the variant is published, so it is only ever
                // found in the folder that says how to materialize it. Read
                // from the blob, which has the same bytes as the copy.
                let main_executable =
                    fs::requires_private_executable_inode(&mut src).map_err(|e| {
                        make_err!(Code::Internal, "executable-variant header read: {e:?}")
                    })?;
                src.rewind().map_err(|e| {
                    make_err!(Code::Internal, "executable-variant copy failed: {e:?}")
                })?;
                let source = if main_executable {
                    ExecutableSource::Private(private_path)
                } else {
                    ExecutableSource::Shared(shared_path)
                };
                let mut temp = ExecutableVariantTemp::create(source.path(), src).map_err(|e| {
                    make_err!(Code::Internal, "executable-variant copy failed: {e:?}")
                })?;
                let metadata = std::fs::metadata(&temp.path).map_err(|e| {
                    make_err!(Code::Internal, "executable-variant allocation read: {e:?}")
                })?;
                rename_fn(&temp.path, source.path()).map_err(|e| {
                    make_err!(Code::Internal, "executable-variant rename failed: {e:?}")
                })?;
                temp.remove_on_drop = false;
                // Keep publication and charging together even if the caller is cancelled.
                record_variant(source.path(), &metadata);
                Ok(source)
            }
        )
        .await
        .err_tip(|| "executable-variant spawn_blocking join failed")?
    }

    // The synchronous pinned fast path sends unverified entries here too.
    async fn verify_snapshot_entry(
        &self,
        key: &StoreKey<'static>,
        entry: &Arc<Fe>,
    ) -> Result<(), Error> {
        if needs_snapshot_check(entry.as_ref()) {
            if let Err(err) = entry.read_file_part(0, 0).await {
                if err.code == Code::NotFound {
                    self.evicting_map
                        .remove_if(key, |current| Arc::ptr_eq(current, entry))
                        .await;
                }
                return Err(err);
            }
        }
        Ok(())
    }

    pub async fn get_file_entry_for_digest(&self, digest: &DigestInfo) -> Result<Arc<Fe>, Error> {
        let _work = self.admit()?;
        // Zero-digest blobs have no backing file on disk (FilesystemStore
        // never persists zero-byte content). The previous implementation
        // returned a synthetic FileEntry whose content_path did not exist,
        // which downstream callers would then try to hard_link from,
        // silently producing missing or empty output files in worker
        // execution directories. Return NotFound so callers are forced to
        // take the explicit zero-digest path (e.g. fs::create_file).
        if is_zero_digest(digest) {
            return Err(make_err!(
                Code::NotFound,
                "{digest} is a zero-digest; FilesystemStore does not persist zero-byte files. \
                 Callers must materialise empty files directly rather than going through get_file_entry_for_digest."
            ));
        }
        let key = digest.into();
        let entry = self
            .evicting_map
            .get(&key)
            .await
            .ok_or_else(|| make_err!(Code::NotFound, "{digest} not found in filesystem store. This may indicate the file was evicted due to cache pressure. Consider increasing 'max_disk_bytes' in your filesystem store's eviction_policy configuration."))?;
        self.verify_snapshot_entry(&key, &entry).await?;
        // Writes check their length, so an entry indexed short came from the
        // startup scan. Dropped here, not by the scan: an action cache keys
        // values of any length by digest.
        if entry.data_size() != digest.size_bytes() {
            warn!(%digest, data_size = entry.data_size(), "Dropping a file that is not its digest's length");
            self.evicting_map
                .remove_if(&key, |map_entry| Arc::ptr_eq(map_entry, &entry))
                .await;
            return Err(make_err!(
                Code::NotFound,
                "{digest} was {} bytes in filesystem store and was dropped",
                entry.data_size()
            ));
        }
        Ok(entry)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the reservation travels with the temp file it covers"
    )]
    async fn update_file(
        self: Pin<&Self>,
        entry: Fe,
        mut temp_file: FileSlot,
        final_key: StoreKey<'static>,
        work: async_lock::RwLockReadGuardArc<()>,
        mut reader: DropCloserReadHalf,
        upload_size: UploadSizeInfo,
        reservation: SpaceReservation<Fe>,
        trace: &Arc<WriteTrace>,
    ) -> Result<u64, Error> {
        trace.enter(WritePhase::Write);
        let stopping = self.stopping.cancelled();
        tokio::pin!(stopping);
        let mut data_size = 0;
        loop {
            let mut data = tokio::select! {
                biased;
                () = &mut stopping => return Err(make_err!(Code::Unavailable, "Upload interrupted by shutdown")),
                result = reader.recv() => result,
            }.err_tip(|| "Failed to receive data in filesystem store")?;
            let data_len = data.len();
            if data_len == 0 {
                break;
            }
            temp_file
                .write_all_buf(&mut data)
                .await
                .err_tip(|| "Failed to write data into filesystem store")?;
            data_size += data_len as u64;
        }

        upload_size.validate_size(data_size)?;
        let store = self
            .get_arc()
            .err_tip(|| "Store disappeared after upload")?;
        let trace = trace.clone();
        finish_accepted_write(&self.stopping, async move {
            Pin::new(store.as_ref())
                .finalize_temp_file(
                    entry,
                    temp_file,
                    data_size,
                    final_key,
                    work,
                    reservation,
                    &trace,
                )
                .await
        })
        .await?;
        Ok(data_size)
    }

    /// Makes a completely written temp file durable and publishes it as
    /// `final_key`.
    ///
    /// The `max_concurrent_writes` permit bounds the flush, the fsync and the
    /// publication (the rename and the map insertion), so it must be held
    /// until they have really finished. Once the permit is granted, it moves
    /// with the file and the entry into one detached task that does all of
    /// that work and releases the permit only when it ends. Dropping the
    /// caller can therefore never release the permit while its write is
    /// still running: like the rename on its own before (see issue #495), the
    /// write finishes, or fails and cleans up, without the caller.
    ///
    /// While it holds the permit, that task must not wait for an open-file
    /// permit, nor for a lock that is held by a task waiting for one: writers
    /// queued for the write permit keep their temp files, and with them
    /// open-file permits, until they get it. So the duplicate check, which
    /// opens the stored file and takes its entry's lock, runs before the
    /// write permit is requested, and the cleanup of entries displaced by the
    /// insertion runs after it is released.
    async fn finalize_temp_file(
        self: Pin<&Self>,
        mut entry: Fe,
        mut temp_file: FileSlot,
        data_size: u64,
        final_key: StoreKey<'static>,
        work: async_lock::RwLockReadGuardArc<()>,
        reservation: SpaceReservation<Fe>,
        trace: &Arc<WriteTrace>,
    ) -> Result<(), Error> {
        let store = self
            .get_arc()
            .err_tip(|| "Filesystem store dropped while finalizing a write")?;
        let work = Arc::new(work);
        *entry.data_size_mut() = data_size;
        let entry = Arc::new(entry);
        // A blob identical to the stored one needs no second copy. The check
        // can remove the stored entry, when it has expired or its file is
        // gone, and then has to retire it, so like the publication it runs
        // in a detached task that the caller cannot cancel (see issue #495).
        // It holds no write permit, so it may wait for open-file permits.
        trace.enter(WritePhase::DuplicateCheck);
        // The reservation travels with the temp file: a caller cancelled
        // while this task still holds the file leaves both to it.
        let (is_duplicate, mut temp_file, reservation) =
            background_spawn!("filesystem_store_check_duplicate", {
                let evicting_map = self.evicting_map.clone();
                let duplicate_work = work.clone();
                let (final_key, entry) = (final_key.clone(), entry.clone());
                let trace = trace.clone();
                async move {
                    let _work = duplicate_work;
                    let is_duplicate = check_duplicate_files_with(
                        &evicting_map,
                        &final_key,
                        &entry,
                        Some(&mut temp_file),
                    )
                    .await;
                    trace.duplicate_checked(&is_duplicate);
                    (is_duplicate, temp_file, reservation)
                }
            })
            .await
            .err_tip(|| "Failed to join duplicate check task in filesystem store")?;
        if is_duplicate? {
            trace.end("duplicate of the stored file".to_owned());
            return Ok(());
        }
        trace.enter(WritePhase::WritePermit);
        // Waiting for the permit may be cancelled: no protected work has
        // started yet.
        let permit = match &self.write_semaphore {
            Some(sem) => Some(Arc::clone(sem).acquire_owned().await.map_err(|err| {
                Error::from_std_err(Code::Internal, &err).append("Write semaphore closed")
            })?),
            None => None,
        };
        trace.enter(WritePhase::Flush);
        let trace = trace.clone();
        background_spawn!("filesystem_store_finalize_file", async move {
            let _work = work;
            let published: Result<AfterPublication<Fe>, Error> = async {
                // tokio defers write errors to the next write or flush call, so without an explicit flush
                // the final write's failure is silently swallowed by `sync_all`, and a truncated file would
                // be renamed into the content path.
                temp_file
                    .flush()
                    .await
                    .err_tip(|| "Failed to flush in filesystem store")?;
                trace.enter(WritePhase::Sync);
                store
                    .flush_durably(&temp_file)
                    .await
                    .err_tip(|| "Failed to sync in filesystem store")?;
                trace.enter(WritePhase::Chmod);
                // Lock the blob down as read-only before publishing it, as
                // `emplace_file` does, but through the open file: setting
                // permissions by path would take another open-file permit.
                // Then take the first reading, on the open descriptor, after
                // the fsync: the file counts it from its publication. Both run
                // in one blocking task rather than one each.
                let ((chmod, metadata), temp_file) = temp_file
                    .with_blocking_file(|file| {
                        #[cfg(unix)]
                        let chmod = {
                            use std::os::unix::fs::PermissionsExt;
                            file.set_permissions(std::fs::Permissions::from_mode(0o444))
                        };
                        #[cfg(not(unix))]
                        let chmod: std::io::Result<()> = Ok(());
                        Ok((chmod, file.metadata()))
                    })
                    .await
                    .err_tip(
                        || "Failed to read the written file's allocation in filesystem store",
                    )?;
                if let Err(err) = chmod {
                    warn!(?err, ?temp_file, "Failed to set CAS blob read-only");
                }
                let metadata = metadata.err_tip(
                    || "Failed to read the written file's allocation in filesystem store",
                )?;
                store
                    .count_first_reading(&final_key, &entry, &metadata, data_size)
                    .await?;
                if store.evict_page_cache {
                    temp_file.advise_dontneed();
                }
                trace!(?temp_file, "Dropping file to finalize_temp_file");
                drop(temp_file);

                trace.enter(WritePhase::Publish);
                publish_file(&store.evicting_map, store.rename_fn, final_key, entry).await
            }
            .await;
            drop(permit);
            // Published (now counted by the map) or failed.
            drop(reservation);
            let published = match published {
                Ok(published) => published,
                Err(err) => {
                    trace.end(format!("failed: {err:?}"));
                    return Err(err);
                }
            };
            let outcome = match &published {
                AfterPublication::Inserted(_) => {
                    trace.inserted();
                    "inserted"
                }
                AfterPublication::Superseded(_) => "superseded by a newer generation",
            };
            // The write's retirement phase now only queues: the diagnostic
            // records how many units it handed to the store's drain.
            trace.enter(WritePhase::Retire);
            let queued = published.defer(&store.retirement);
            trace.retirement_stage("queued", queued);
            trace.end(outcome.to_owned());
            Ok(())
        })
        .await
        .err_tip(|| "Failed to join finalize task in filesystem store")?
    }

    /// Takes the first reading of `entry`, a file to be published as `key`,
    /// from `metadata`, which describes it: stores it as the entry's counted
    /// size while it is in flight, and enrolls the file for settling (lattice
    /// rule 2 of `cas-disk-bound/design.md`). The probe is given the file's
    /// content path, the path the settle pass re-reads.
    async fn count_first_reading(
        &self,
        key: &StoreKey<'static>,
        entry: &Arc<Fe>,
        metadata: &std::fs::Metadata,
        data_size: u64,
    ) -> Result<(), Error> {
        let generation = entry.generation();
        let version = content_version_for(key);
        let content_path = get_file_path_raw(
            &PathType::Content,
            &self.shared_context,
            key,
            generation,
            version,
        )
        .into_owned();
        let probe = self.disk_probe.clone();
        let metadata = metadata.clone();
        let reading = spawn_blocking!("filesystem_store_first_reading", move || {
            FirstReading::take(probe.as_ref(), Path::new(&content_path), &metadata)
        })
        .await
        .map_err(Error::from)?;
        entry.residence().record_first_reading(reading.counted_size);
        self.settle.enroll(
            self.disk_probe.allocation_timing(),
            SettleTarget::Entry {
                key: key.clone(),
                entry: Arc::downgrade(entry),
                generation,
                version,
            },
            reading,
            data_size,
        );
        Ok(())
    }

    async fn emplace_file(
        &self,
        key: StoreKey<'static>,
        entry: Arc<Fe>,
        work: async_lock::RwLockReadGuardArc<()>,
    ) -> Result<(), Error> {
        let evicting_map = self.evicting_map.clone();
        let retirement = self.retirement.clone();
        let rename_fn = self.rename_fn;

        // We need to guarantee that this will get to the end even if the parent future is dropped.
        // See: https://github.com/TraceMachina/nativelink/issues/495
        background_spawn!("filesystem_store_emplace_file", async move {
            let _work = work;
            // Sometimes we get files to emplace that are identical to the existing files
            // Due to the evict/remove/replace cycle taking some amount of time, we actually
            // want to drop these
            if check_duplicate_files(&evicting_map, &key, &entry).await? {
                return Ok(());
            }

            // Lock the blob down as read-only *before* it lands at its final
            // content path, so every hardlink of it (the worker directory cache
            // and `download_to_directory`) inherits an immutable, read-only
            // inode. This is what preserves the input-tree hermeticity contract
            // (actions cannot mutate their inputs) without a per-materialization
            // chmod walk, and it means callers must never `chmod` a hardlinked
            // blob — anything needing a different mode (e.g. an executable's +x
            // bit) must take a private copy. Content-addressed blobs are
            // write-once and replaced by `rename` rather than in-place writes,
            // and unlink only needs the *parent directory* to be writable, so a
            // read-only file mode is safe for both overwrite-by-rename and
            // eviction. Best-effort: a failure here (e.g. the temp file was
            // already evicted out from under us) must not abort the emplace.
            let from_path = entry
                .get_encoded_file_path()
                .read()
                .await
                .get_file_path()
                .into_owned();
            if let Err(err) = fs::set_file_mode_readonly(&from_path, false).await {
                warn!(?err, ?from_path, "Failed to set CAS blob read-only");
            }

            publish_file(&evicting_map, rename_fn, key, entry)
                .await?
                .defer(&retirement);
            Ok(())
        })
        .await
        .err_tip(|| "Failed to create spawn in filesystem store update_file")?
    }

    /// Makes `file`'s contents durable with `sync_all` semantics.
    async fn flush_durably(&self, file: &FileSlot) -> Result<(), Error> {
        self.durability.flush_file(file).await
    }

    pub fn get_eviction_snapshot(&self) -> EvictionSnapshot {
        self.evicting_map.get_snapshot()
    }

    // Only for tests, so we can run check_duplicate_files
    pub fn get_evicting_map(&self) -> Arc<FsEvictingMap<'static, Fe>> {
        self.evicting_map.clone()
    }

    /// Takes the admission of every retirement lane of this store (see
    /// [`SharedContext::retire_blocking`]) until the permits are dropped, so a
    /// test can stand in for slow earlier retirements without making them.
    /// The lanes are taken in order, one at a time; a retirement operation
    /// holds one lane, so this never deadlocks with one.
    pub async fn hold_retirement_admission_for_test(
        &self,
    ) -> Vec<tokio::sync::OwnedSemaphorePermit> {
        let mut permits = Vec::with_capacity(self.shared_context.lanes.len());
        for lane in self.shared_context.lanes.iter() {
            permits.push(
                lane.admission
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("retirement admission is never closed"),
            );
        }
        permits
    }

    /// Takes every free retirement capacity permit of the store, without
    /// waiting, and holds them until the returned permits are dropped, as
    /// retirements waiting for blocking threads do.
    pub fn hold_retirement_capacity_for_test(&self) -> Vec<tokio::sync::OwnedSemaphorePermit> {
        core::iter::from_fn(|| {
            self.shared_context
                .retirement_capacity
                .clone()
                .try_acquire_owned()
                .ok()
        })
        .collect()
    }

    /// Holds the admission of retirement lane `lane` alone until the returned
    /// permit is dropped, as a slow operation of that lane does.
    pub async fn hold_retirement_lane_for_test(
        &self,
        lane: usize,
    ) -> tokio::sync::OwnedSemaphorePermit {
        self.shared_context.lanes[lane]
            .admission
            .clone()
            .acquire_owned()
            .await
            .expect("retirement admission is never closed")
    }

    /// The retirement lane of the shard directory `digest` is published into,
    /// so a test can tell which digests' retirements share a lane.
    pub fn retirement_lane_of_digest_for_test(&self, digest: &DigestInfo) -> usize {
        let content_path = &self.shared_context.content_path;
        let shard = digest_shard(digest);
        self.shared_context.lane_of(OsStr::new(&format!(
            "{content_path}/{DIGEST_FOLDER_V2}/{shard}"
        )))
    }

    /// Callers holding or queued for `digest`'s executable-variant lease, so a
    /// test can tell when a caller is waiting behind another.
    #[cfg(unix)]
    pub fn executable_variant_lease_claims_for_test(&self, digest: &DigestInfo) -> usize {
        self.executable_locks
            .lock()
            .expect("executable_locks poisoned")
            .get(digest)
            .map_or(0, |lock| Arc::strong_count(lock) - 1)
    }

    /// Returns the number of device-wide durability barriers issued by this
    /// store's flush coalescer, or `None` on platforms without one.
    pub fn full_flush_count_for_test(&self) -> Option<u64> {
        self.durability.full_flush_count_for_test()
    }

    async fn update_traced(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        upload_size: UploadSizeInfo,
        trace: &Arc<WriteTrace>,
    ) -> Result<u64, Error> {
        let temp_key = make_temp_key(&key);

        // There's a possibility of deadlock here where we take all of the
        // file semaphores with make_and_open_file and the semaphores for
        // whatever is populating reader is exhasted on the threads that
        // have the FileSlots and not on those which can't.  To work around
        // this we don't take the FileSlot until there's something on the
        // reader available to know that the populator is active.
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => return Err(make_err!(Code::Unavailable, "Upload interrupted by shutdown")),
            result = reader.peek() => result?,
        };

        // Reserve before the temp file takes an open-file permit.
        // An upload of unknown size reserves zero bytes.
        let work = self.admit()?;
        let reserved_size = match upload_size {
            UploadSizeInfo::ExactSize(size) => size,
            UploadSizeInfo::MaxSize(_) => 0,
        };
        let reservation = tokio::select! {
            () = self.stopping.cancelled() => return Err(make_err!(Code::Unavailable, "Upload interrupted by shutdown")),
            reservation = self.retirement.reserve(reserved_size) => reservation,
        };

        trace.enter(WritePhase::CreateTemp);
        let (entry, temp_file, temp_full_path) = self.make_temp_file_admitted(temp_key).await?;

        self.update_file(
            entry,
            temp_file,
            key.into_owned(),
            work,
            reader,
            upload_size,
            reservation,
            trace,
        )
        .await
        .err_tip(|| {
            format!(
                "While processing with temp file {}",
                temp_full_path.display()
            )
        })
    }

    async fn update_oneshot_traced(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        data: Bytes,
        work: async_lock::RwLockReadGuardArc<()>,
        trace: &Arc<WriteTrace>,
    ) -> Result<(), Error> {
        let temp_key = make_temp_key(&key);
        // The whole payload is already here.
        // Space is released by local retirement work or by cancellation of partial uploads.
        let reservation = self.retirement.reserve(data.len() as u64).await;
        let (entry, mut temp_file, temp_full_path) =
            self.make_temp_file_admitted(temp_key)
                .await
                .err_tip(|| "Failed to create temp file in filesystem store update_oneshot")?;

        trace.enter(WritePhase::Write);
        // Write directly without channel overhead
        if !data.is_empty() {
            temp_file
                .write_all(&data)
                .await
                .err_tip(|| format!("Failed to write data to {}", temp_full_path.display()))?;
        }

        self.finalize_temp_file(
            entry,
            temp_file,
            data.len() as u64,
            key.into_owned(),
            work,
            reservation,
            trace,
        )
        .await
        .err_tip(|| "In filesystem store update_oneshot")
    }

    // Separated out so tests can use this
    pub async fn make_temp_file(
        &self,
        temp_key: StoreKey<'static>,
    ) -> Result<(Fe, FileSlot, OsString), Error> {
        let _work = self.admit()?;
        self.make_temp_file_admitted(temp_key).await
    }

    async fn make_temp_file_admitted(
        &self,
        temp_key: StoreKey<'static>,
    ) -> Result<(Fe, FileSlot, OsString), Error> {
        let generation = self.get_and_update_generation()?;

        Fe::make_and_open_file(
            generation,
            EncodedFilePath::new(
                self.shared_context.clone(),
                PathType::Temp,
                temp_key,
                generation,
                // Written in the shard its content file will be renamed into
                // (see [`SHARD_TEMP_PREFIX`]).
                Version::V2Sharded,
            ),
        )
        .await
    }
}

#[async_trait]
impl<Fe: FileEntry> StoreDriver for FilesystemStore<Fe> {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn shutdown(self: Pin<&Self>) -> Result<(), Error> {
        const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
        let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        while self
            .shared_context
            .active_drop_spawns
            .load(Ordering::Acquire)
            > 0
        {
            if tokio::time::Instant::now() >= deadline {
                warn!(
                    remaining = self.shared_context.active_drop_spawns.load(Ordering::Acquire),
                    content_path = %self.shared_context.content_path,
                    "Timed out waiting for background filesystem store deletions to drain on shutdown"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn remove(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        let _work = self.admit()?;
        Ok(self.evicting_map.remove(&key.into_owned()).await)
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        let _work = self.admit()?;
        let own_keys = keys
            .iter()
            .map(|sk| sk.borrow().into_owned())
            .collect::<Vec<_>>();
        // A `has` promotes the entries it finds in the in-memory order. Write
        // their files' disk access times too, which the startup scan orders
        // by, at most once per file per `FILESYSTEM_ATIME_TOUCH_INTERVAL`, so
        // the order survives a restart. A `has` from a client and one from a
        // worker's fast-tier touch are treated alike, as the in-memory order
        // treats them alike.
        let now_seconds = unix_seconds(SystemTime::now());
        let mut atime_due = Vec::new();
        let mut pending = Vec::new();
        let mut hits = 0;
        self.evicting_map
            .sizes_for_keys_visiting(own_keys.iter(), results, false /* peek */, |entry| {
                if needs_snapshot_check(entry.as_ref()) {
                    pending.push((hits, entry.clone()));
                }
                hits += 1;
                if entry.atime_touch_record().claim(now_seconds) {
                    atime_due.push(Arc::downgrade(entry));
                }
            })
            .await;
        // The visitor runs once per hit, in request order. Open only after
        // releasing the map lock and use the exact entry that supplied the size.
        if !pending.is_empty() {
            let mut checks = pending.into_iter().peekable();
            for (index, (key, result)) in own_keys
                .iter()
                .zip(results.iter_mut())
                .filter(|(_, size)| size.is_some())
                .enumerate()
            {
                if let Some((_, entry)) = checks.next_if(|(hit, _)| *hit == index)
                    && let Err(err) = self.verify_snapshot_entry(key, &entry).await
                {
                    if err.code != Code::NotFound {
                        return Err(err);
                    }
                    *result = None;
                }
            }
        }
        if !atime_due.is_empty() {
            self.atime_writer.offer(atime_due);
        }
        // We need to do a special pass to ensure our zero files exist.
        // If our results failed and the result was a zero file, we need to
        // create the file by spec.
        for (key, result) in keys.iter().zip(results.iter_mut()) {
            if result.is_some() || !is_zero_digest(key.borrow()) {
                continue;
            }
            let (mut tx, rx) = make_buf_channel_pair();
            let send_eof_result = tx.send_eof();
            self.update(key.borrow(), rx, UploadSizeInfo::ExactSize(0))
                .await
                .err_tip(|| format!("Failed to create zero file for key {}", key.as_str()))
                .merge(
                    send_eof_result
                        .err_tip(|| "Failed to send zero file EOF in filesystem store has"),
                )?;

            *result = Some(0);
        }
        Ok(())
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        upload_size: UploadSizeInfo,
    ) -> Result<u64, Error> {
        if is_zero_digest(key.borrow()) {
            let size = tokio::select! { () = self.stopping.cancelled() => return Err(make_err!(Code::Unavailable, "Upload interrupted by shutdown")), result = reader.drain() => result? };
            UploadSizeInfo::ExactSize(0).validate_size(size)?;
            upload_size.validate_size(size)?;
            return Ok(0);
        }

        let trace = WriteTrace::start(&key, WritePhase::AwaitData);
        let caller = CallerWaiting(Some(trace.clone()));
        // The store must wake and release an incomplete upload at shutdown even if
        // its client never polls this request again.
        let store = self
            .get_arc()
            .err_tip(|| "Store disappeared before upload")?;
        let key = key.into_owned();
        let result = nativelink_util::spawn!("filesystem_store_stream_upload", async move {
            Pin::new(store.as_ref())
                .update_traced(key, reader, upload_size, &trace)
                .await
        })
        .await
        .err_tip(|| "Joining filesystem upload")?;
        caller.returned(&result);
        result
    }

    fn optimized_for(&self, optimization: StoreOptimizations) -> bool {
        matches!(
            optimization,
            StoreOptimizations::FileUpdates
                | StoreOptimizations::LargeFileUploadChunks
                | StoreOptimizations::SubscribesToUpdateOneshot
        )
    }

    async fn update_oneshot(self: Pin<&Self>, key: StoreKey<'_>, data: Bytes) -> Result<(), Error> {
        if is_zero_digest(key.borrow()) {
            UploadSizeInfo::ExactSize(0).validate_size(data.len() as u64)?;
            return Ok(());
        }

        let trace = WriteTrace::start(&key, WritePhase::CreateTemp);
        let caller = CallerWaiting(Some(trace.clone()));
        let store = self
            .get_arc()
            .err_tip(|| "Store disappeared before write")?;
        let work = self.admit()?;
        let key = key.into_owned();
        let result = finish_accepted_write(&self.stopping, async move {
            Pin::new(store.as_ref())
                .update_oneshot_traced(key, data, work, &trace)
                .await
        })
        .await;
        caller.returned(&result);
        result
    }

    async fn update_with_whole_file(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        path: OsString,
        mut file: FileSlot,
        upload_size: UploadSizeInfo,
    ) -> Result<(u64, Option<FileSlot>), Error> {
        let work = self.admit()?;
        let store = self
            .get_arc()
            .err_tip(|| "Store disappeared before file upload")?;
        let key = key.into_owned();
        finish_accepted_write(&self.stopping, async move {
            file.flush()
                .await
                .err_tip(|| "Flushing whole-file upload before checking its size")?;
            let metadata = file
                .as_ref()
                .metadata()
                .await
                .err_tip(|| format!("While reading metadata for {}", path.display()))?;
            let file_size = metadata.len();
            upload_size.validate_size(file_size)?;
            if is_zero_digest(key.borrow()) {
                UploadSizeInfo::ExactSize(0).validate_size(file_size)?;
                // Empty CAS blobs are implicit; ordinary empty values still need a file.
                return Ok((0, None));
            }
            store.flush_durably(&file)
                .await
                .err_tip(|| "Failed to sync in filesystem store update_with_whole_file")?;
            let generation = store.get_and_update_generation()?;
            let entry = Arc::new(Fe::create(
                file_size,
                generation,
                RwLock::new(EncodedFilePath::new(
                    store.shared_context.clone(),
                    PathType::Custom(path),
                    key.borrow().into_owned(),
                    generation,
                    Version::V2,
                )),
            ));
            // Its first reading is from the metadata just read, with no
            // descriptor at its publication.
            let content_key = key.borrow().into_owned();
            store
                .count_first_reading(&content_key, &entry, &metadata, file_size)
                .await?;
            // We are done with the file, if we hold a reference to the file here, it could
            // result in a deadlock if `emplace_file()` also needs file descriptors.
            trace!(?file, "Dropping file to to update_with_whole_file");
            if store.evict_page_cache {
                file.advise_dontneed();
            }
            drop(file);
            // Reserve after closing the file so a capped reservation holds no open-file permit.
            let reservation = store.retirement.reserve(file_size).await;
            store.emplace_file(key.into_owned(), entry, work)
                .await
                .err_tip(|| "Could not move file into store in upload_file_to_store, maybe dest is on different volume?")?;
            drop(reservation);
            Ok((file_size, None))
        }).await
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        if is_zero_digest(key.borrow()) {
            self.has(key.borrow())
                .await
                .err_tip(|| "Failed to check if zero digest exists in filesystem store")?;
            writer
                .send_eof()
                .err_tip(|| "Failed to send zero EOF in filesystem store get_part")?;
            return Ok(());
        }
        let _work = self.admit()?;
        let owned_key = key.into_owned();
        let entry = self.evicting_map.get(&owned_key).await.ok_or_else(|| {
            make_err!(
                Code::NotFound,
                "{} not found in filesystem store here",
                owned_key.as_str()
            )
        })?;
        let read_limit = length.unwrap_or(u64::MAX);
        let expected = entry.data_size().saturating_sub(offset).min(read_limit);
        let piece_bytes = fs::piece_bytes(self.read_buffer_size);
        // The part is read in pieces, each one blocking task (the first with
        // the open), and sent on in chunks of the read buffer's size, as each
        // chunk was when it was its own `tokio::fs` read.
        let (mut temp_file, mut piece) = match entry
            .read_file_part_with_first_piece(
                offset,
                read_limit,
                piece_bytes,
                fs::piece_capacity(expected, piece_bytes),
            )
            .await
        {
            Ok(opened) => opened,
            Err(err) => {
                // If the file is not found, we need to remove it from the eviction map.
                if err.code == Code::NotFound {
                    // Map said the file was present but `open()` hit ENOENT.
                    // Self-heals: we remove the stale entry below and a
                    // fast/slow caller re-populates from the slow store, so
                    // this is a recoverable warn, not a fatal error.
                    warn!(
                        ?err,
                        key = ?owned_key,
                        "Filesystem store map/disk divergence: removing entry; reader will fall through to slow store",
                    );
                    self.evicting_map
                        .remove_if(&owned_key, |map_entry| Arc::ptr_eq(map_entry, &entry))
                        .await;
                }
                return Err(err);
            }
        };

        let stopping = self.stopping.cancelled();
        tokio::pin!(stopping);
        let mut read: u64 = 0;
        loop {
            let fs::FilePiece { data, reached_end } =
                piece.err_tip(|| "Failed to read data in filesystem store")?;
            read += data.len() as u64;
            for chunk in fs::piece_chunks(data, self.read_buffer_size) {
                tokio::select! {
                    biased;
                    () = &mut stopping => return Err(make_err!(Code::Unavailable, "Download interrupted by shutdown")),
                    result = writer.send(chunk) => result,
                }.err_tip(|| "Failed to send chunk in filesystem store get_part")?;
            }
            if reached_end {
                if read < expected {
                    self.evicting_map
                        .remove_if(&owned_key, |current| Arc::ptr_eq(current, &entry))
                        .await;
                    return Err(make_err!(
                        Code::NotFound,
                        "Unexpected EOF for {}",
                        owned_key.as_str()
                    ));
                }
                break;
            }
            (temp_file, piece) = fs::read_piece(
                temp_file,
                piece_bytes,
                fs::piece_capacity(expected.saturating_sub(read), piece_bytes),
            )
            .await
            .err_tip(|| "Failed to read data in filesystem store")?;
        }
        if self.evict_page_cache {
            temp_file.get_ref().advise_dontneed();
        }
        writer
            .send_eof()
            .err_tip(|| "Filed to send EOF in filesystem store get_part")?;

        Ok(())
    }

    fn inner_store(&self, _digest: Option<StoreKey>) -> &dyn StoreDriver {
        self
    }

    fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_health(self: Arc<Self>, registry: &mut HealthRegistryBuilder) {
        registry.register_indicator(self);
    }

    fn enable_cache_size_metrics(&self, attrs: &[KeyValue]) -> bool {
        self.evicting_map.enable_cache_size_metrics(attrs.to_vec());
        self.start_disk_reports(attrs.to_vec());
        true
    }

    fn register_remove_callback(self: Arc<Self>, callback: RemoveCallback) -> Result<(), Error> {
        self.evicting_map
            .add_remove_callback(RemoveCallbackHolder::new(callback));
        Ok(())
    }
}

#[async_trait]
impl<Fe: FileEntry> HealthStatusIndicator for FilesystemStore<Fe> {
    fn get_name(&self) -> &'static str {
        "FilesystemStore"
    }

    /// Lightweight probe: `stat()` the `content_path` directory. No
    /// write-semaphore / eviction-map contention with production
    /// traffic, and bounded so a hung NFS / EBS mount can't wedge the
    /// indicator.
    async fn check_health(&self, _namespace: Cow<'static, str>) -> HealthStatus {
        const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

        let content_path = &self.shared_context.content_path;
        let stat = tokio::fs::metadata(&content_path);
        match timeout(HEALTH_PROBE_TIMEOUT, stat).await {
            Ok(Ok(meta)) if meta.is_dir() => {
                HealthStatus::new_ok(self, "FilesystemStore::check_health: ok".into())
            }
            Ok(Ok(_)) => HealthStatus::new_failed(
                self,
                format!(
                    "FilesystemStore::check_health: content_path {content_path} is not a directory"
                )
                .into(),
            ),
            Ok(Err(e)) => {
                warn!(
                    ?e,
                    %content_path,
                    "FilesystemStore::check_health: stat errored",
                );
                HealthStatus::new_failed(
                    self,
                    format!("FilesystemStore::check_health: stat errored: {e}").into(),
                )
            }
            Err(_) => {
                warn!(
                    %content_path,
                    timeout_secs = HEALTH_PROBE_TIMEOUT.as_secs(),
                    "FilesystemStore::check_health: stat timed out",
                );
                HealthStatus::Timeout {
                    struct_name: self.struct_name(),
                }
            }
        }
    }
}

#[cfg(all(test, unix))]
#[test]
fn killed_variant_helper_leaves_no_temporary_file() -> std::io::Result<()> {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;

    let dir = tempfile::tempdir()?;
    let variant = dir.path().join("tool");
    let result = ExecutableVariantTemp::create_with(variant.as_os_str(), |path| {
        // Kill only this child, after it has written a partial file.
        let status = Command::new("/bin/sh")
            .args([
                "-c",
                r#"set -C; echo partial > "$1" && kill -KILL $$"#,
                "copy",
            ])
            .arg(path)
            .status()?;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert_eq!(std::fs::read(path)?, b"partial\n");
        Err(std::io::ErrorKind::Interrupted.into())
    });
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::Interrupted);
    assert!(std::fs::read_dir(dir.path())?.next().is_none());
    Ok(())
}

#[cfg(all(test, unix))]
#[test]
fn variant_guard_preserves_a_colliding_file() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let variant = dir.path().join("tool");
    let result = ExecutableVariantTemp::create_with(variant.as_os_str(), |path| {
        std::fs::write(path, b"keep")?;
        crate::executable_copy::Input::create_variant(std::fs::File::open(path)?, path)
    });
    assert_eq!(
        result.unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    let original = std::fs::read_dir(dir.path())?.next().unwrap()?;
    assert_eq!(std::fs::read(original.path())?, b"keep");
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn executable_variant_writer_is_never_in_the_worker() -> std::io::Result<()> {
    use std::fs::{File, Permissions, read_dir, read_link};
    use std::io::{Write, pipe};
    use std::os::fd::{AsRawFd, OwnedFd};
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    fn worker_has_fd(path: &Path) -> std::io::Result<bool> {
        for entry in read_dir("/proc/self/fd")? {
            if read_link(entry?.path()).is_ok_and(|target| target == path) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    const SCRIPT: &[u8] = b"#!/bin/sh\nexit 0\n#";
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let target = root.join("tool");

    // Reproduce the old race with a duplicate of the same open file description.
    // Like a descriptor inherited at clone, it survives close and rename.
    let old = root.join("old.tmp");
    let mut writer = File::create(&old)?;
    writer.write_all(SCRIPT)?;
    writer.set_permissions(Permissions::from_mode(0o555))?;
    let inherited = writer.try_clone()?;
    drop(writer);
    std::fs::rename(&old, &target)?;
    assert!(worker_has_fd(&target)?);
    assert_eq!(
        Command::new(&target).status().unwrap_err().raw_os_error(),
        Some(libc::ETXTBSY)
    );
    // Keep the old inode busy through publication of the new one.
    std::fs::remove_file(&target)?;

    // Writing more than a full pipe proves the helper opened the destination and started reading.
    // Hold EOF until we inspect the worker's descriptors.
    let (reader, mut sender) = pipe()?;
    // SAFETY: F_GETPIPE_SZ takes only the live pipe descriptor.
    let capacity = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_GETPIPE_SZ) };
    assert!(capacity > 0);
    let mut data = SCRIPT.to_vec();
    data.resize(capacity as usize + SCRIPT.len(), b'x');
    let source = File::from(OwnedFd::from(reader));
    let mut temp = std::thread::scope(|scope| -> std::io::Result<_> {
        let copying = scope.spawn(|| ExecutableVariantTemp::create(target.as_os_str(), source));
        sender.write_all(&data)?;
        let entries = read_dir(&root)?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(entries.len(), 1);
        let path = entries[0].path();
        assert!(path.as_os_str().as_encoded_bytes().ends_with(b".tmp"));
        assert!(
            !worker_has_fd(&path)?,
            "worker holds the executable during copy"
        );
        drop(sender);
        let temp = copying.join().unwrap()?;
        assert_eq!(temp.path, path);
        Ok(temp)
    })?;
    std::fs::rename(&temp.path, &target)?;
    temp.remove_on_drop = false;
    assert_eq!(std::fs::read(&target)?, data);
    assert!(Command::new(&target).status()?.success());
    drop(inherited);
    Ok(())
}

#[cfg(all(test, unix))]
mod executable_variant_lease_tests {
    use core::pin::pin;
    use std::sync::Arc;

    use futures::executor::block_on;
    use futures::poll;
    use nativelink_util::common::DigestInfo;

    use super::{ExecutableLocks, ExecutableVariantLease};

    fn holders(locks: &ExecutableLocks, digest: &DigestInfo) -> Option<usize> {
        locks
            .lock()
            .unwrap()
            .get(digest)
            .map(|lock| Arc::strong_count(lock) - 1)
    }

    /// Callers that queued on a lock which its lease then retired, and callers
    /// arriving afterwards, must still get the digest's lease one at a time.
    /// Polling by hand makes every interleaving point explicit: no timing.
    #[test]
    fn retired_lock_waiters_and_newcomers_take_turns() {
        block_on(async {
            let locks = Arc::<ExecutableLocks>::default();
            let digest = DigestInfo::new([7; 32], 1);

            let first = ExecutableVariantLease::acquire(&locks, digest).await;
            let mut old_1 = pin!(ExecutableVariantLease::acquire(&locks, digest));
            let mut old_2 = pin!(ExecutableVariantLease::acquire(&locks, digest));
            assert!(poll!(&mut old_1).is_pending());
            assert!(poll!(&mut old_2).is_pending());
            // Both old waiters hold the first lock: it, plus two waiters.
            assert_eq!(holders(&locks, &digest), Some(3));

            // A waiter cancelled while queued leaves nothing behind: the entry
            // stays owned by the lease it waited for, which retires it.
            {
                let mut cancelled = pin!(ExecutableVariantLease::acquire(&locks, digest));
                assert!(poll!(&mut cancelled).is_pending());
                assert_eq!(holders(&locks, &digest), Some(4));
            }
            assert_eq!(holders(&locks, &digest), Some(3));

            // Retiring the lease removes its entry before releasing the lock.
            drop(first);
            assert_eq!(holders(&locks, &digest), None);

            // A newcomer installs and takes a fresh lock. The old waiters may
            // now take the retired lock, but must find it retired and queue on
            // the newcomer's lock instead of proceeding.
            let newcomer = ExecutableVariantLease::acquire(&locks, digest).await;
            assert!(poll!(&mut old_1).is_pending());
            assert!(poll!(&mut old_2).is_pending());
            assert_eq!(holders(&locks, &digest), Some(3));

            // Retiring the newcomer's lease lets exactly one old waiter in.
            drop(newcomer);
            let polled = (poll!(&mut old_1), poll!(&mut old_2));
            let (winner, mut loser) = match polled {
                (core::task::Poll::Ready(lease), core::task::Poll::Pending) => (lease, old_2),
                (core::task::Poll::Pending, core::task::Poll::Ready(lease)) => (lease, old_1),
                (one, two) => panic!(
                    "exactly one old waiter must win: {:?} {:?}",
                    one.is_ready(),
                    two.is_ready()
                ),
            };
            assert!(poll!(&mut loser).is_pending());
            assert_eq!(holders(&locks, &digest), Some(2));

            drop(winner);
            let last = loser.await;
            assert_eq!(holders(&locks, &digest), Some(1));
            drop(last);
            assert!(locks.lock().unwrap().is_empty(), "every lease retired");
        });
    }
}

#[cfg(test)]
mod retirement_admission_tests {
    use core::time::Duration;
    use std::sync::Arc;

    use nativelink_error::Error;
    use nativelink_macro::nativelink_test;
    use nativelink_util::background_spawn;
    use tokio::sync::oneshot;

    use super::{FILESYSTEM_RETIREMENT_PARALLELISM, SharedContext};

    #[test]
    fn shutdown_while_waiting_for_admission_returns_control_to_the_runtime() {
        use futures::FutureExt;

        #[expect(clippy::disallowed_methods, reason = "the test needs a closed runtime")]
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        drop(runtime);
        let ctx = Arc::new(SharedContext::new(String::new(), String::new(), 1));
        let held = ctx.lanes[0].admission.clone().try_acquire_owned().unwrap();
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _entered = handle.enter();
                // A closed runtime drops each new watcher immediately.
                let pending = ctx
                    .acquire_retirement_admission(0, None)
                    .now_or_never()
                    .is_none();
                sent.send(pending).unwrap();
            });
            let first_poll = received.recv_timeout(Duration::from_secs(5));
            // Even a spinning poll can finish and join on the failure path.
            drop(held);
            assert_eq!(first_poll, Ok(true));
        });
    }

    /// A retirement operation that has started keeps the store's admission
    /// after its caller is cancelled, until the operation itself returns, so
    /// a cancelled caller never lets a second operation run alongside it.
    /// Adapted from the independent review's probe (`t_d05da3eb`, run7610).
    #[nativelink_test]
    async fn started_retirement_keeps_admission_after_caller_abort() -> Result<(), Error> {
        let ctx = Arc::new(SharedContext::new(
            String::new(),
            String::new(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        ));
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let first = background_spawn!("first_retirement", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, 0, move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("the first operation never started")
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert_eq!(
            ctx.lanes[0].admission.available_permits(),
            0,
            "the started operation keeps admission"
        );

        let (second_tx, mut second_rx) = oneshot::channel();
        let second = background_spawn!("second_retirement", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, 0, move || {
                    second_tx.send(()).unwrap();
                })
                .await
            }
        });
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                second_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ),
            "a second operation ran while the first was still running"
        );
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), second_rx)
            .await
            .expect("the second operation never ran")
            .unwrap();
        second.await.unwrap()?;
        assert_eq!(ctx.lanes[0].admission.available_permits(), 1);
        Ok(())
    }

    /// The rename and unlink of each shard share a lane, distinct from every other shard.
    #[test]
    fn each_shard_has_its_own_lane_for_both_rename_and_unlink() {
        let ctx = SharedContext::new(
            "/temp".to_string(),
            "/content".to_string(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        );
        let lanes: std::collections::HashSet<usize> = super::all_digest_shards()
            .map(|shard| {
                let directory = format!("/content/{}/{shard}", super::DIGEST_FOLDER_V2);
                let lane = ctx.lane_of(std::ffi::OsStr::new(&directory));
                assert_eq!(lane, ctx.lane_of(std::ffi::OsStr::new(&directory)));
                assert_eq!(
                    lane,
                    ctx.lane_of_file(std::ffi::OsStr::new(&format!("{directory}/.tmp-x-1")))
                );
                lane
            })
            .collect();
        assert_eq!(lanes.len(), super::all_digest_shards().count());
        assert!(!lanes.contains(&ctx.lane_of(std::ffi::OsStr::new("/temp/d2"))));
    }

    #[nativelink_test]
    async fn unrelated_directories_share_the_store_capacity() -> Result<(), Error> {
        let ctx = Arc::new(SharedContext::new(String::new(), String::new(), 2));
        let first = ctx.acquire_retirement_admission(1, None).await?;
        let _second = ctx.acquire_retirement_admission(2, None).await?;
        let third = ctx.acquire_retirement_admission(3, None);
        tokio::pin!(third);
        assert!(futures::poll!(&mut third).is_pending());
        drop(first);
        third.await?;
        Ok(())
    }

    /// An operation in another lane runs while one is held; a second
    /// operation in the held lane waits until the first has finished.
    #[nativelink_test]
    async fn lanes_run_in_parallel_and_one_lane_runs_one_operation() -> Result<(), Error> {
        let ctx = Arc::new(SharedContext::new(
            String::new(),
            String::new(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        ));
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let first = background_spawn!("held_lane_retirement", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, 0, move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("the first operation never started")
            .unwrap();

        tokio::time::timeout(
            Duration::from_secs(5),
            ctx.retire_blocking(super::RetirementKind::Rename, 1, || ()),
        )
        .await
        .expect("an operation of another lane waited for the held lane")?;

        let (same_tx, mut same_rx) = oneshot::channel();
        let same = background_spawn!("same_lane_retirement", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Variant, 0, move || {
                    same_tx.send(()).unwrap();
                })
                .await
            }
        });
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(same_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "a second operation of the held lane ran beside the first"
        );
        release_tx.send(()).unwrap();
        first.await.unwrap()?;
        tokio::time::timeout(Duration::from_secs(5), same_rx)
            .await
            .expect("the held lane's second operation never ran")
            .unwrap();
        same.await.unwrap()?;
        Ok(())
    }

    /// A deletion batch yields its lane to a retirement waiting for it after
    /// the file it is deleting, so the waiter waits for one unlink, not for
    /// the rest of the batch. Before, a batch held the lane for up to
    /// `RETIRED_FILE_DELETION_BATCH` unlinks, and the retirement drain, which
    /// waits for every lane of its batch, waited with it.
    #[nativelink_test]
    async fn a_deletion_batch_yields_its_lane_to_a_waiting_retirement() -> Result<(), Error> {
        const FILES: usize = 4;
        let ctx = Arc::new(SharedContext::new(
            String::new(),
            String::new(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        ));
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(parking_lot::Mutex::new(release_rx));
        *ctx.before_file_deletion.0.lock() = Some(Arc::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.lock().recv().unwrap();
        }));
        let directory = format!("{}/00", super::DIGEST_FOLDER_V2);
        let lane = ctx.lane_of(std::ffi::OsStr::new(&directory));
        assert_ne!(lane, 0, "the shard has its own lane");
        for index in 0..FILES {
            // As `EncodedFilePath::drop` does before it queues a file.
            ctx.active_drop_spawns
                .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            ctx.retire_file(
                format!("{directory}/.tmp-absent-{index}").into(),
                Arc::new(nativelink_util::evicting_map::Residence::new(
                    nativelink_util::evicting_map::UnlinkReport::ByStore,
                    0,
                )),
            );
        }
        tokio::time::timeout(Duration::from_secs(60), entered_rx.recv())
            .await
            .expect("the first deletion never started")
            .unwrap();

        let (renamed_tx, renamed_rx) = oneshot::channel();
        let rename = background_spawn!("rename_behind_deletions", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, lane, move || {
                    renamed_tx.send(()).unwrap();
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(60), async {
            while ctx.lanes[lane]
                .waiting
                .load(core::sync::atomic::Ordering::Acquire)
                == 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the rename never waited for the lane");

        // One unlink ends; the rename runs next, with three files still queued.
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(60), renamed_rx)
            .await
            .expect("the rename waited for the rest of the deletion batch")
            .unwrap();
        rename.await.unwrap()?;

        for _ in 1..FILES {
            release_tx.send(()).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                {
                    let retired_files = ctx.lanes[lane].retired_files.lock();
                    if retired_files.paths.is_empty() && !retired_files.draining {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the yielded drain never deleted the rest");
        *ctx.before_file_deletion.0.lock() = None;
        Ok(())
    }

    /// A deletion batch yields its capacity permit, as its lane, to a
    /// retirement of another lane waiting for the store's capacity.
    #[nativelink_test]
    async fn a_deletion_batch_yields_the_capacity_to_another_lane() -> Result<(), Error> {
        const FILES: usize = 4;
        // Two permits: one held below, one taken by the deletion batch.
        let ctx = Arc::new(SharedContext::new(String::new(), String::new(), 2));
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(parking_lot::Mutex::new(release_rx));
        *ctx.before_file_deletion.0.lock() = Some(Arc::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.lock().recv().unwrap();
        }));
        let lane_of_shard = |shard: &str| {
            ctx.lane_of(std::ffi::OsStr::new(&format!(
                "{}/{shard}",
                super::DIGEST_FOLDER_V2
            )))
        };
        let (deleting, held, waiting) = (
            lane_of_shard("00"),
            lane_of_shard("01"),
            lane_of_shard("02"),
        );
        let held = ctx.acquire_retirement_admission(held, None).await?;
        for index in 0..FILES {
            ctx.active_drop_spawns
                .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            ctx.retire_file(
                format!("{}/00/.tmp-absent-{index}", super::DIGEST_FOLDER_V2).into(),
                Arc::new(nativelink_util::evicting_map::Residence::new(
                    nativelink_util::evicting_map::UnlinkReport::ByStore,
                    0,
                )),
            );
        }
        tokio::time::timeout(Duration::from_secs(60), entered_rx.recv())
            .await
            .expect("the first deletion never started")
            .unwrap();

        let (renamed_tx, renamed_rx) = oneshot::channel();
        let rename = background_spawn!("rename_waiting_for_capacity", {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, waiting, move || {
                    renamed_tx.send(()).unwrap();
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(60), async {
            while ctx
                .capacity_waiting
                .load(core::sync::atomic::Ordering::Acquire)
                == 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the rename never waited for the capacity");

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(60), renamed_rx)
            .await
            .expect("the rename waited for the rest of the deletion batch")
            .unwrap();
        rename.await.unwrap()?;

        for _ in 1..FILES {
            release_tx.send(()).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                {
                    let retired_files = ctx.lanes[deleting].retired_files.lock();
                    if retired_files.paths.is_empty() && !retired_files.draining {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the yielded drain never deleted the rest");
        drop(held);
        *ctx.before_file_deletion.0.lock() = None;
        Ok(())
    }
}

#[cfg(test)]
mod write_trace_tests {
    use std::borrow::Cow;

    use nativelink_error::{Error, make_err};
    use nativelink_util::store_trait::StoreKey;

    use super::{CallerWaiting, FILESYSTEM_RETIREMENT_PARALLELISM, WritePhase, WriteTrace};

    fn trace_in(phase: WritePhase) -> (std::sync::Arc<WriteTrace>, CallerWaiting) {
        let trace = WriteTrace::start(&StoreKey::Str(Cow::Borrowed("key")), WritePhase::CreateTemp);
        trace.enter(phase);
        let caller = CallerWaiting(Some(trace.clone()));
        (trace, caller)
    }

    #[test]
    fn retirement_stage_is_scoped_to_each_write_and_survives_caller_drop() {
        let (first, caller) = trace_in(WritePhase::Retire);
        let (second, second_caller) = trace_in(WritePhase::Retire);
        first.retirement_stage("callbacks", 4);
        second.retirement_stage("unrefs", 7);
        drop(caller);
        assert_eq!(
            first
                .state
                .lock()
                .retirement_stage
                .map(|(stage, count, _)| (stage, count)),
            Some(("callbacks", 4))
        );
        assert_eq!(
            second
                .state
                .lock()
                .retirement_stage
                .map(|(stage, count, _)| (stage, count)),
            Some(("unrefs", 7))
        );
        assert_ne!(first.id, second.id);
        drop(second_caller);
    }

    #[nativelink_macro::nativelink_test]
    async fn scoped_retirement_reports_admission_while_permit_is_held() {
        use core::task::Poll;

        use futures::poll;
        let ctx = std::sync::Arc::new(super::SharedContext::new(
            String::new(),
            String::new(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        ));
        let permit = ctx.lanes[0]
            .admission
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (trace, caller) = trace_in(WritePhase::Retire);
        trace.retirement_stage("callbacks", 3);
        let future = super::RETIRE_TRACE.scope(
            trace.clone(),
            ctx.retire_blocking(super::RetirementKind::Rename, 0, || ()),
        );
        tokio::pin!(future);
        assert!(matches!(poll!(&mut future), Poll::Pending));
        assert_eq!(
            trace
                .state
                .lock()
                .retirement_stage
                .map(|(stage, count, _)| (stage, count)),
            Some(("rename_admission", 3))
        );
        drop(caller);
        drop(permit);
        tokio::time::timeout(std::time::Duration::from_secs(5), future)
            .await
            .unwrap()
            .unwrap();
    }

    #[nativelink_macro::nativelink_test]
    async fn concurrent_scopes_keep_operation_and_admission_attributed() {
        use std::time::Duration;
        let ctx = std::sync::Arc::new(super::SharedContext::new(
            String::new(),
            String::new(),
            FILESYSTEM_RETIREMENT_PARALLELISM,
        ));
        let (first, first_caller) = trace_in(WritePhase::Retire);
        let (second, second_caller) = trace_in(WritePhase::Retire);
        first.retirement_stage("callbacks", 3);
        second.retirement_stage("unrefs", 7);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let first_task = tokio::spawn(super::RETIRE_TRACE.scope(first.clone(), {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Rename, 0, move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
                .unwrap();
            }
        }));
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .unwrap()
            .unwrap();
        let second_task = tokio::spawn(super::RETIRE_TRACE.scope(second.clone(), {
            let ctx = ctx.clone();
            async move {
                ctx.retire_blocking(super::RetirementKind::Variant, 0, || ())
                    .await
                    .unwrap();
            }
        }));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if second.state.lock().retirement_stage.map(|s| s.0) == Some("variant_admission") {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            first.state.lock().retirement_stage.map(|(s, n, _)| (s, n)),
            Some(("rename_operation", 3))
        );
        assert_eq!(
            second.state.lock().retirement_stage.map(|(s, n, _)| (s, n)),
            Some(("variant_admission", 7))
        );
        drop(first_caller);
        drop(second_caller);
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), first_task)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), second_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first.state.lock().retirement_stage.map(|(s, _, _)| s),
            Some("rename_completion_handoff")
        );
        assert_eq!(
            second.state.lock().retirement_stage.map(|(s, _, _)| s),
            Some("variant_completion_handoff")
        );
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "needs its own current-thread runtime with exactly one blocking thread, which tokio's spawn_blocking occupies"
    )]
    fn queued_retirement_reports_queue_until_blocking_worker_is_available() {
        use std::time::Duration;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
            tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .unwrap()
                .unwrap();
            let ctx = std::sync::Arc::new(super::SharedContext::new(
                String::new(),
                String::new(),
                FILESYSTEM_RETIREMENT_PARALLELISM,
            ));
            let (trace, caller) = trace_in(WritePhase::Retire);
            trace.retirement_stage("unrefs", 2);
            let future = super::RETIRE_TRACE.scope(
                trace.clone(),
                ctx.retire_blocking(super::RetirementKind::Rename, 0, || ()),
            );
            tokio::pin!(future);
            assert!(matches!(
                futures::poll!(&mut future),
                core::task::Poll::Pending
            ));
            assert_eq!(
                trace.state.lock().retirement_stage.map(|(s, n, _)| (s, n)),
                Some(("rename_queue", 2))
            );
            drop(caller);
            release_tx.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), future)
                .await
                .unwrap()
                .unwrap();
            blocker.await.unwrap();
            assert_eq!(
                trace.state.lock().retirement_stage.map(|(s, _, _)| s),
                Some("rename_completion_handoff")
            );
        });
    }

    fn check_failure() -> Error {
        make_err!(nativelink_error::Code::Internal, "check failed")
    }

    /// Either order reports a failed duplicate check as this same outcome.
    fn check_failure_outcome() -> String {
        format!("duplicate check failed: {:?}", check_failure())
    }

    fn end_of(trace: &WriteTrace) -> (WritePhase, Option<String>) {
        let state = trace.state.lock();
        (state.phase, state.outcome.clone())
    }

    /// The duplicate check answers, then the caller goes before taking the
    /// answer up: the caller's going ends the write.
    #[test]
    fn caller_gone_after_the_duplicate_check_answered_ends_the_write() {
        for (answer, outcome) in [
            (
                Ok(false),
                "not inserted: its caller stopped waiting in duplicate_checked".to_owned(),
            ),
            (Ok(true), "duplicate of the stored file".to_owned()),
            (Err(check_failure()), check_failure_outcome()),
        ] {
            let (trace, caller) = trace_in(WritePhase::DuplicateCheck);
            trace.duplicate_checked(&answer);
            assert_eq!(
                end_of(&trace).1,
                None,
                "the caller may still take the answer up"
            );
            drop(caller);
            assert_eq!(end_of(&trace), (WritePhase::Ended, Some(outcome)));
        }
    }

    /// The caller goes while the duplicate check runs: the check's answer
    /// ends the write.
    #[test]
    fn duplicate_check_answering_after_the_caller_went_ends_the_write() {
        for (answer, outcome) in [
            (
                Ok(false),
                "not inserted: no caller took up the duplicate check".to_owned(),
            ),
            (Ok(true), "duplicate of the stored file".to_owned()),
            (Err(check_failure()), check_failure_outcome()),
        ] {
            let (trace, caller) = trace_in(WritePhase::DuplicateCheck);
            drop(caller);
            assert_eq!(
                end_of(&trace),
                (WritePhase::DuplicateCheck, None),
                "the check goes on without the caller"
            );
            trace.duplicate_checked(&answer);
            assert_eq!(end_of(&trace), (WritePhase::Ended, Some(outcome)));
        }
    }

    /// A caller that took its result is not gone, and a detached stage does
    /// not end with the caller.
    #[test]
    fn returned_caller_is_not_gone_and_detached_stages_outlive_the_caller() {
        let (trace, caller) = trace_in(WritePhase::Publish);
        caller.returned(&Ok::<(), Error>(()));
        assert!(!trace.state.lock().caller_gone);
        let (trace, caller) = trace_in(WritePhase::Retire);
        drop(caller);
        assert_eq!(end_of(&trace), (WritePhase::Retire, None));
        trace.end("inserted".to_owned());
        assert_eq!(
            end_of(&trace),
            (WritePhase::Ended, Some("inserted".to_owned()))
        );
    }
}

#[cfg(test)]
mod metadata_pacing_tests {
    #[test]
    fn fallback_does_not_wait_after_a_burst_by_default() {
        let pacer = super::MetadataPacer::new();
        for _ in 0..=super::METADATA_BURST {
            assert!(pacer.reserve().is_none());
        }
    }
}
