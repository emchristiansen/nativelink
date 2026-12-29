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

use core::fmt::{Debug, Formatter};
use core::marker::PhantomData;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::{Instant, SystemTime};

use async_lock::RwLock;
use bytes::Bytes;
use futures::executor::block_on;
use futures::task::Poll;
use futures::{Future, FutureExt, poll};
use nativelink_config::stores::{FilesystemEvictionPolicy, FilesystemSpec};
use nativelink_error::{Code, Error, ErrorContext, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_store::constants::{
    ATIME_TOUCH_QUEUE_CAPACITY, MIN_FILE_DISK_BYTES, SETTLE_MAX_READS, SETTLE_REREAD_INTERVAL,
    SETTLE_TIME,
};
#[cfg(target_family = "unix")]
use nativelink_store::filesystem_store::ExecutableSource;
use nativelink_store::filesystem_store::{
    AllocationTiming, DiskProbe, TransactionGroups,
    AtimeTouchRecord, BlockingRetirementPeak, DIGEST_FOLDER_V1, DIGEST_FOLDER_V2, EncodedFilePath,
    ExtraContentFile, ExtraContentReason, FileEntry, FileEntryImpl, FileType, FilesystemStore,
    Generation, SHARD_TEMP_PREFIX,
    STR_FOLDER_V1, STR_FOLDER_V2, check_duplicate_files, digest_shard,
    key_and_generation_from_file_v2, make_temp_key, seconds_since_anchor_for_atime,
};
use nativelink_util::buf_channel::make_buf_channel_pair;
use nativelink_util::common::{DigestInfo, fs, make_temp_path};
use nativelink_util::evicting_map::{LenEntry, Residence, ResidenceState, RetiringCount};
use nativelink_util::health_utils::{HealthStatus, HealthStatusIndicator};
use nativelink_util::store_trait::{
    RemoveItemCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo,
};
use nativelink_util::{background_spawn, spawn, spawn_blocking};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, Take};
use tokio::sync::{Barrier, Semaphore};
use tokio::time::sleep;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReadDirStream;
use tracing::{debug, info};

const VALID_HASH: &str = "0123456789abcdef000000000000000000010000000000000123456789abcdef";

fn make_random_data(sz: usize) -> Vec<u8> {
    let mut value = vec![0u8; sz];
    let mut rng = SmallRng::seed_from_u64(1);
    rng.fill(&mut value[..]);
    value
}

/// A filesystem eviction policy that holds `files` small files and evicts
/// the oldest when one more arrives. A file of a few bytes counts
/// `MIN_FILE_DISK_BYTES` on any filesystem: its allocation, settled or not,
/// is at most that.
fn holds_small_files(files: u64) -> Option<FilesystemEvictionPolicy> {
    Some(FilesystemEvictionPolicy {
        max_disk_bytes: (files + 1) * MIN_FILE_DISK_BYTES,
        ..Default::default()
    })
}

trait FileEntryHooks {
    fn on_make_and_open(
        _encoded_file_path: &EncodedFilePath,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        core::future::ready(Ok(()))
    }
    fn on_unref<Fe: FileEntry>(_entry: &Fe) {}
    fn on_unref_async<Fe: FileEntry>(_entry: &Fe) -> impl Future<Output = ()> + Send {
        core::future::ready(())
    }
    fn on_read_error() -> impl Future<Output = ()> + Send {
        core::future::ready(())
    }
    fn on_drop<Fe: FileEntry>(_entry: &Fe) {}
}

struct TestFileEntry<Hooks: FileEntryHooks + 'static + Sync + Send> {
    inner: Option<FileEntryImpl>,
    _phantom: PhantomData<Hooks>,
}

impl<Hooks: FileEntryHooks + 'static + Sync + Send> Debug for TestFileEntry<Hooks> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), core::fmt::Error> {
        f.debug_struct("TestFileEntry")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<Hooks: FileEntryHooks + 'static + Sync + Send> FileEntry for TestFileEntry<Hooks> {
    fn create(
        data_size: u64,
        generation: Generation,
        encoded_file_path: RwLock<EncodedFilePath>,
    ) -> Self {
        Self {
            inner: Some(FileEntryImpl::create(
                data_size,
                generation,
                encoded_file_path,
            )),
            _phantom: PhantomData,
        }
    }

    async fn make_and_open_file(
        generation: Generation,
        encoded_file_path: EncodedFilePath,
    ) -> Result<(Self, fs::FileSlot, OsString), Error> {
        Hooks::on_make_and_open(&encoded_file_path).await?;
        let (inner, file_slot, path) =
            FileEntryImpl::make_and_open_file(generation, encoded_file_path).await?;
        Ok((
            Self {
                inner: Some(inner),
                _phantom: PhantomData,
            },
            file_slot,
            path,
        ))
    }

    fn data_size(&self) -> u64 {
        self.inner.as_ref().unwrap().data_size()
    }

    fn data_size_mut(&mut self) -> &mut u64 {
        self.inner.as_mut().unwrap().data_size_mut()
    }

    fn get_encoded_file_path(&self) -> &RwLock<EncodedFilePath> {
        self.inner.as_ref().unwrap().get_encoded_file_path()
    }

    fn atime_touch_record(&self) -> &AtimeTouchRecord {
        self.inner.as_ref().unwrap().atime_touch_record()
    }

    async fn try_unref(&self) -> bool {
        // Like `FileEntryImpl`: give up at once while a reader holds the
        // path, before running the hooks, so a hooked unref runs once. (A
        // reader taking the lock between this check and the inner attempt
        // makes the hooks run again in the detached unref.)
        if self.get_encoded_file_path().try_write().is_none() {
            return false;
        }
        Hooks::on_unref(self);
        Hooks::on_unref_async(self).await;
        self.inner.as_ref().unwrap().try_unref().await
    }

    fn generation(&self) -> Generation {
        self.inner.as_ref().unwrap().generation()
    }

    async fn read_file_part(&self, offset: u64, length: u64) -> Result<Take<fs::FileSlot>, Error> {
        let result = self
            .inner
            .as_ref()
            .unwrap()
            .read_file_part(offset, length)
            .await;
        if result.is_err() {
            Hooks::on_read_error().await;
        }
        result
    }

    async fn read_file_part_with_first_piece(
        &self,
        offset: u64,
        length: u64,
        piece_bytes: usize,
        capacity: usize,
    ) -> Result<(Take<fs::FileSlot>, Result<fs::FilePiece, Error>), Error> {
        let result = self
            .inner
            .as_ref()
            .unwrap()
            .read_file_part_with_first_piece(offset, length, piece_bytes, capacity)
            .await;
        if result.is_err() {
            Hooks::on_read_error().await;
        }
        result
    }

    async fn get_file_path_locked<
        T,
        Fut: Future<Output = Result<T, Error>> + Send,
        F: FnOnce(OsString) -> Fut + Send,
    >(
        &self,
        handler: F,
    ) -> Result<T, Error> {
        self.inner
            .as_ref()
            .unwrap()
            .get_file_path_locked(handler)
            .await
    }
}

impl<Hooks: FileEntryHooks + 'static + Sync + Send> LenEntry for TestFileEntry<Hooks> {
    fn len(&self) -> u64 {
        self.inner.as_ref().unwrap().len()
    }

    fn residence(&self) -> &Residence {
        self.inner.as_ref().unwrap().residence()
    }

    fn content_len(&self) -> u64 {
        self.inner.as_ref().unwrap().content_len()
    }

    fn is_empty(&self) -> bool {
        self.inner.as_ref().unwrap().is_empty()
    }

    async fn unref(&self) {
        Hooks::on_unref(self);
        Hooks::on_unref_async(self).await;
        self.inner.as_ref().unwrap().unref().await;
    }
}

impl<Hooks: FileEntryHooks + 'static + Sync + Send> Drop for TestFileEntry<Hooks> {
    fn drop(&mut self) {
        // Let the owning runtime drain its file deletions after this destructor returns.
        drop(self.inner.take());
        Hooks::on_drop(self);
    }
}

async fn read_file_contents(file_name: &OsStr) -> Result<Vec<u8>, Error> {
    let mut file = fs::open_file(file_name, 0, u64::MAX)
        .await
        .err_tip(|| format!("Failed to open file: {}", file_name.display()))?;
    let mut data = vec![];
    file.read_to_end(&mut data)
        .await
        .err_tip(|| "Error reading file to end")?;
    Ok(data)
}

/// Waits until no file of any store in this test binary is open. The tests
/// run in parallel and every store start opens its shard folders, so the
/// count can stay above zero for a while; the bound is 10 s.
async fn wait_for_no_open_files() -> Result<(), Error> {
    let mut counter = 0;
    while fs::get_open_files_for_test() != 0 {
        sleep(Duration::from_millis(1)).await;
        counter += 1;
        if counter > 10_000 {
            return Err(make_err!(
                Code::Internal,
                "Timed out waiting all files to close"
            ));
        }
    }
    Ok(())
}

/// Find a file backing `key` in the content directory.
async fn find_content_file(
    content_path: &str,
    key: &StoreKey<'_>,
) -> Result<Option<OsString>, Error> {
    // A digest is looked for in its shard, then in the flat folder it was
    // written to before the content directory was sharded.
    let (folders, prefix) = match key {
        StoreKey::Digest(digest) => (
            vec![
                format!("{DIGEST_FOLDER_V2}/{}", digest_shard(digest)),
                DIGEST_FOLDER_V2.to_string(),
            ],
            format!("{digest}-"),
        ),
        StoreKey::Str(name) => (vec![STR_FOLDER_V2.to_string()], format!("{name}-")),
    };
    for folder in folders {
        let (_permit, dir_handle) = fs::read_dir(format!("{content_path}/{folder}"))
            .await
            .err_tip(|| "Failed opening content directory")?
            .into_inner();
        let mut read_dir_stream = ReadDirStream::new(dir_handle);
        while let Some(dir_entry) = read_dir_stream.next().await {
            let dir_entry = dir_entry?;
            if dir_entry.file_name().to_string_lossy().starts_with(&prefix) {
                return Ok(Some(dir_entry.path().into_os_string()));
            }
        }
    }
    Ok(None)
}

/// Every temporary file in the content shards (see `SHARD_TEMP_PREFIX`):
/// files being written, and retired files not yet unlinked.
fn shard_temp_files(content_path: &str) -> Result<Vec<std::path::PathBuf>, Error> {
    let mut found = Vec::new();
    for byte in 0..=u8::MAX {
        let dir = format!("{content_path}/{DIGEST_FOLDER_V2}/{byte:02x}");
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(Error::from(err).append(format!("listing {dir}"))),
        };
        for entry in entries {
            let entry = entry?;
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(SHARD_TEMP_PREFIX)
            {
                found.push(entry.path());
            }
        }
    }
    Ok(found)
}

/// The content folder a digest is published into: its shard under `d2`.
fn digest_content_dir(content_path: &str, digest: &DigestInfo) -> String {
    format!("{content_path}/{DIGEST_FOLDER_V2}/{}", digest_shard(digest))
}

/// As [`find_content_file`], erroring when nothing backs `key`.
async fn content_file_path(content_path: &str, key: &StoreKey<'_>) -> Result<OsString, Error> {
    find_content_file(content_path, key)
        .await?
        .err_tip(|| format!("No content file for {key:?} under {content_path}"))
}

/// Whether the content directory holds a file for `key`.
async fn content_file_exists(content_path: &str, key: &StoreKey<'_>) -> Result<bool, Error> {
    Ok(find_content_file(content_path, key).await?.is_some())
}

/// Helper function to ensure there are no temporary or content files left.
/// The content directory's empty shard folders under `d2` do not count. A
/// failed write removes its temporary file from a background task, so this
/// polls, within a bound.
async fn check_storage_dir_empty(storage_path: &str) -> Result<(), Error> {
    let mut found = Vec::new();
    for _ in 0..10_000 {
        found.clear();
        for folder in [DIGEST_FOLDER_V2, STR_FOLDER_V2] {
            let dir = format!("{storage_path}/{folder}");
            for entry in std::fs::read_dir(&dir).err_tip(|| format!("Failed opening {dir}"))? {
                let path = entry?.path();
                if path.is_dir() {
                    for inner in std::fs::read_dir(&path)
                        .err_tip(|| format!("Failed opening {}", path.display()))?
                    {
                        found.push(inner?.path());
                    }
                } else {
                    found.push(path);
                }
            }
        }
        if found.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_millis(1)).await;
    }
    panic!("No files should exist in storage directory, found: {found:?}");
}

/// No temporary file is left: neither in the temp directory nor in the
/// content shards, where temporary files of sharded digests live.
async fn check_temp_files_gone(temp_path: &str, content_path: &str) -> Result<(), Error> {
    check_storage_dir_empty(temp_path).await?;
    wait_for_empty_temp_dir(content_path).await
}

/// The names of the files in `dir`, sorted. Folders (the shard folders under
/// `d2`) are left out.
async fn list_file_names(dir: &str) -> Result<Vec<String>, Error> {
    let (_permit, dir_handle) = fs::read_dir(dir)
        .await
        .err_tip(|| format!("Failed opening {dir}"))?
        .into_inner();
    let mut names = Vec::new();
    let mut read_dir_stream = ReadDirStream::new(dir_handle);
    while let Some(dir_entry) = read_dir_stream.next().await {
        let dir_entry = dir_entry?;
        if dir_entry.file_type().await?.is_dir() {
            continue;
        }
        names.push(dir_entry.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

async fn assert_entries_readable(store: &FilesystemStore) -> Result<(), Error> {
    for (key, value) in LEGACY_STR_ENTRIES {
        let store_key = StoreKey::new_str(key);
        assert_eq!(
            store.has(store_key.borrow()).await?,
            Some(value.len() as u64),
            "string key {key} should be resident"
        );
        assert_eq!(
            store.get_part_unchunked(store_key, 0, None).await?,
            Bytes::from(value),
            "string key {key} should map to its own contents"
        );
    }
    Ok(())
}

const HASH1: &str = "0123456789abcdef000000000000000000010000000000000123456789abcdef";
const HASH2: &str = "0123456789abcdef000000000000000000020000000000000123456789abcdef";
const VALUE1: &str = "0123456789";
const VALUE2: &str = "9876543210";
const STRING_NAME: &str = "String_Filename";

#[nativelink_test]
async fn evict_page_cache_defaults_off_and_round_trips_when_on() -> Result<(), Error> {
    assert!(
        !FilesystemSpec::default().evict_page_cache,
        "evict_page_cache should default to off"
    );

    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let store = Store::new(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            evict_page_cache: true,
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, VALUE1.into()).await?;
    let content = store
        .get_part_unchunked(StoreKey::Digest(digest), 0, None)
        .await?;
    assert_eq!(content, VALUE1.as_bytes());
    Ok(())
}

#[nativelink_test]
async fn valid_results_after_shutdown_test() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    {
        let store = Store::new(
            FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                eviction_policy: None,
                ..Default::default()
            })
            .await?,
        );
        // Insert dummy value into store.
        store.update_oneshot(digest, VALUE1.into()).await?;

        assert_eq!(
            store.has(digest).await,
            Ok(Some(VALUE1.len() as u64)),
            "Expected filesystem store to have hash: {}",
            HASH1
        );
    }
    {
        // With a new store ensure content is still readable (ie: restores from shutdown).
        let store = Box::pin(
            FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
                content_path,
                temp_path,
                eviction_policy: None,
                ..Default::default()
            })
            .await?,
        );

        let key = StoreKey::Digest(digest);

        let content = store.get_part_unchunked(key, 0, None).await?;
        assert_eq!(content, VALUE1.as_bytes());
    }

    Ok(())
}

#[nativelink_test]
async fn temp_files_get_deleted_on_replace_test() -> Result<(), Error> {
    static ENTRIES_DROPPED: AtomicU32 = AtomicU32::new(0);
    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        fn on_drop<Fe: FileEntry>(_file_entry: &Fe) {
            ENTRIES_DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }

    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Box::pin(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: holds_small_files(3),
            ..Default::default()
        })
        .await?,
    );

    store.update_oneshot(digest1, VALUE1.into()).await?;

    {
        // Check to ensure our file exists where it should and content matches.
        let content_file = content_file_path(&content_path, &StoreKey::Digest(digest1)).await?;
        let data = read_file_contents(&content_file).await?;
        assert_eq!(
            &data[..],
            VALUE1.as_bytes(),
            "Expected file content to match"
        );
    }

    // Replace content.
    store.update_oneshot(digest1, VALUE2.into()).await?;
    // The replaced generation is retired by the store's retirement drain,
    // after the write has returned; looking before it settles raced it (this
    // test failed three runs in six on the unchanged code).
    store.retirement_settled_for_test().await;

    {
        // Replacing the content publishes a new generation, so re-discover it.
        let content_file = content_file_path(&content_path, &StoreKey::Digest(digest1)).await?;
        let data = read_file_contents(&content_file).await?;
        assert_eq!(
            &data[..],
            VALUE2.as_bytes(),
            "Expected file content to match"
        );
    }

    loop {
        if ENTRIES_DROPPED.load(Ordering::Relaxed) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }

    assert!(logs_contain(
        "Spawned a filesystem_delete_file current_active_drop_spawns=1"
    ));
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while !logs_contain("Dropped a filesystem_delete_file current_active_drop_spawns=0") {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the deletion must finish and be logged");

    check_temp_files_gone(&temp_path, &content_path).await
}

// This test ensures that if a file is overridden and an open stream to the file already
// exists, the open stream will continue to work properly and when the stream is done the
// temporary file (of the object that was deleted) is cleaned up.
#[nativelink_test]
async fn file_continues_to_stream_on_content_replace_test() -> Result<(), Error> {
    static ENTRIES_DROPPED: AtomicU32 = AtomicU32::new(0);
    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        fn on_drop<Fe: FileEntry>(_file_entry: &Fe) {
            ENTRIES_DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }

    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: holds_small_files(3),
            read_buffer_size: 1,
            ..Default::default()
        })
        .await?,
    );

    // Insert data into store.
    store.update_oneshot(digest1, VALUE1.into()).await?;

    let (writer, mut reader) = make_buf_channel_pair();
    let store_clone = store.clone();
    let digest1_clone = digest1;
    background_spawn!(
        "file_continues_to_stream_on_content_replace_test_store_get",
        async move { store_clone.get(digest1_clone, writer).await.unwrap() },
    );

    {
        // Check to ensure our first byte has been received. The future should be stalled here.
        let first_byte = reader
            .consume(Some(1))
            .await
            .err_tip(|| "Error reading first byte")?;
        assert_eq!(
            first_byte[0],
            VALUE1.as_bytes()[0],
            "Expected first byte to match"
        );
    }

    // Replace content.
    store.update_oneshot(digest1, VALUE2.into()).await?;

    // The write queued the replaced entry's retirement; wait for it.
    store.retirement_settled_for_test().await;

    {
        // Now ensure we only have 1 retired file - we know it is a digest.
        let mut num_files = 0;
        for path in shard_temp_files(&content_path)? {
            num_files += 1;
            let data = read_file_contents(path.as_os_str()).await?;
            assert_eq!(
                &data[..],
                VALUE1.as_bytes(),
                "Expected file content to match"
            );
        }
        assert_eq!(
            num_files, 1,
            "There should only be one file in the temp directory"
        );
    }

    let remaining_file_data = reader
        .consume(Some(1024))
        .await
        .err_tip(|| "Error reading remaining bytes")?;

    assert_eq!(
        &remaining_file_data,
        &VALUE1.as_bytes()[1..],
        "Expected file content to match"
    );

    loop {
        if ENTRIES_DROPPED.load(Ordering::Relaxed) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }

    // Now ensure our temp file was cleaned up.
    check_temp_files_gone(&temp_path, &content_path).await
}

// Eviction has a different code path than a file replacement, so we check that if a
// file is evicted and has an open stream on it, it will stay alive and eventually
// get deleted.
#[nativelink_test]
async fn file_gets_cleans_up_on_cache_eviction() -> Result<(), Error> {
    static ENTRIES_DROPPED: AtomicU32 = AtomicU32::new(0);
    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        fn on_drop<Fe: FileEntry>(_file_entry: &Fe) {
            ENTRIES_DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }

    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, VALUE2.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: holds_small_files(1),
            read_buffer_size: 1,
            ..Default::default()
        })
        .await?,
    );

    // Insert data into store.
    store.update_oneshot(digest1, VALUE1.into()).await.unwrap();

    let mut reader = {
        let (writer, reader) = make_buf_channel_pair();
        let store_clone = store.clone();
        background_spawn!(
            "file_gets_cleans_up_on_cache_eviction_store_get",
            async move { store_clone.get(digest1, writer).await.unwrap() },
        );
        reader
    };
    // Ensure we have received 1 byte in our buffer. This will ensure we have a reference to
    // our file open.
    assert!(reader.peek().await.is_ok(), "Could not peek into reader");

    // Insert new content. This will evict the old item.
    store.update_oneshot(digest2, VALUE2.into()).await?;

    // The write queued the evicted entry's retirement; wait for it.
    store.retirement_settled_for_test().await;

    {
        // Now ensure we only have 1 retired file - we know it is a digest.
        let mut num_files = 0;
        for path in shard_temp_files(&content_path)? {
            num_files += 1;
            let data = read_file_contents(path.as_os_str()).await?;
            assert_eq!(
                &data[..],
                VALUE1.as_bytes(),
                "Expected file content to match"
            );
        }
        assert_eq!(
            num_files, 1,
            "There should only be one file in the temp directory"
        );
    }

    let reader_data = reader
        .consume(Some(1024))
        .await
        .err_tip(|| "Error reading remaining bytes")?;

    assert_eq!(&reader_data, VALUE1, "Expected file content to match");

    loop {
        if ENTRIES_DROPPED.load(Ordering::Relaxed) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }

    // Now ensure our temp file was cleaned up.
    check_temp_files_gone(&temp_path, &content_path).await
}

// Test to ensure that if we are holding a reference to `FileEntry` and the contents are
// replaced, the `FileEntry` continues to use the old data.
// `FileEntry` file contents should be immutable for the lifetime of the object.
#[nativelink_test]
async fn digest_contents_replaced_continues_using_old_data() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            ..Default::default()
        })
        .await?,
    );
    // Insert data into store.
    store.update_oneshot(digest, VALUE1.into()).await?;
    let file_entry = store.get_file_entry_for_digest(&digest).await?;
    {
        // The file contents should equal our initial data.
        let mut reader = file_entry.read_file_part(0, u64::MAX).await?;
        let mut file_contents = String::new();
        reader.read_to_string(&mut file_contents).await?;
        assert_eq!(file_contents, VALUE1);
    }

    // Now replace the data.
    store.update_oneshot(digest, VALUE2.into()).await?;

    {
        // The file contents still equal our old data.
        let mut reader = file_entry.read_file_part(0, u64::MAX).await?;
        let mut file_contents = String::new();
        reader.read_to_string(&mut file_contents).await?;
        assert_eq!(file_contents, VALUE1);
    }

    Ok(())
}

#[nativelink_test]
async fn eviction_on_insert_calls_unref_once() -> Result<(), Error> {
    const SMALL_VALUE: &str = "01";
    const BIG_VALUE: &str = "0123";

    static UNREFED_DIGESTS: LazyLock<Mutex<Vec<StoreKey<'static>>>> =
        LazyLock::new(|| Mutex::new(Vec::new()));
    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        fn on_unref<Fe: FileEntry>(file_entry: &Fe) {
            block_on(file_entry.get_file_path_locked(move |path_str| async move {
                let path = Path::new(&path_str);
                let (digest, _generation) = key_and_generation_from_file_v2(
                    path.file_name().unwrap().to_str().unwrap(),
                    FileType::Digest,
                )
                .unwrap();
                UNREFED_DIGESTS.lock().push(digest.borrow().into_owned());
                Ok(())
            }))
            .unwrap();
        }
    }

    let small_digest = StoreKey::Digest(DigestInfo::try_new(HASH1, SMALL_VALUE.len())?);
    let big_digest = DigestInfo::try_new(HASH1, BIG_VALUE.len())?;

    let store = Box::pin(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new(&FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: holds_small_files(1),
            ..Default::default()
        })
        .await?,
    );
    // Insert data into store.
    store
        .update_oneshot(small_digest.borrow(), SMALL_VALUE.into())
        .await?;
    store.update_oneshot(big_digest, BIG_VALUE.into()).await?;
    // The write queued the evicted entry's retirement; wait for it.
    store.retirement_settled_for_test().await;

    {
        // Our first digest should have been unrefed exactly once.
        let unrefed_digests = UNREFED_DIGESTS.lock();
        assert_eq!(
            unrefed_digests.len(),
            1,
            "Expected exactly 1 unrefed digest"
        );
        assert_eq!(unrefed_digests[0], small_digest, "Expected digest to match");
    }

    Ok(())
}

#[nativelink_test]
async fn rename_on_insert_fails_due_to_filesystem_error_proper_cleanup_happens() -> Result<(), Error>
{
    // Send more than one write piece so the first reaches disk before EOF.
    const PIECE: usize = 1024 * 1024;
    const SIZE: usize = PIECE + 1;

    async fn wait_for_temp_file<Fut: Future<Output = Result<(), Error>>, F: Fn() -> Fut>(
        content_path: &str,
        yield_fn: F,
    ) -> Result<std::path::PathBuf, Error> {
        loop {
            yield_fn().await?;
            // Now ensure we only have 1 temp file in the shards - we know it is a digest.
            let temp_files = shard_temp_files(content_path)?;
            if let Some(path) = temp_files.first() {
                assert_eq!(temp_files.len(), 1, "There should only be one temp file");
                {
                    // Some filesystems won't sync automatically, so force it.
                    let file_handle = fs::open_file(path.clone().into_os_string(), 0, u64::MAX)
                        .await
                        .err_tip(|| "Failed to open temp file")?;
                    // We don't care if it fails, this is only best attempt.
                    drop(file_handle.get_ref().as_ref().sync_all().await);
                }
                // Ensure we have written to the file too. This ensures we have an open file handle.
                // Failing to do this may result in the file existing, but the `update_fut` not actually
                // sending data to it yet.
                if std::fs::metadata(path)?.len() >= PIECE as u64 {
                    return Ok(path.clone());
                }
            }
        }
        // Unreachable.
    }

    static FILE_DELETED_BARRIER: LazyLock<Arc<Barrier>> =
        LazyLock::new(|| Arc::new(Barrier::new(2)));

    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        fn on_drop<Fe: FileEntry>(_file_entry: &Fe) {
            background_spawn!(
                "rename_on_insert_fails_due_to_filesystem_error_proper_cleanup_happens_local_hooks_on_drop",
                FILE_DELETED_BARRIER.wait()
            );
        }
    }

    let digest = DigestInfo::try_new(HASH1, SIZE)?;

    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Box::pin(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: None,
            ..Default::default()
        })
        .await?,
    );

    let (mut tx, rx) = make_buf_channel_pair();
    let update_fut = Arc::new(async_lock::Mutex::new(store.update(
        digest,
        rx,
        UploadSizeInfo::MaxSize(SIZE as u64),
    )));
    // This will process as much of the future as it can before it needs to pause.
    // Our temp file will be created and opened and ready to have contents streamed
    // to it.
    assert_eq!(poll!(&mut *update_fut.lock().await)?, Poll::Pending);
    tx.send(Bytes::from(vec![1; SIZE])).await?;

    // Now we extract that temp file that is generated.
    let written = wait_for_temp_file(&content_path, || {
        let update_fut_clone = update_fut.clone();
        async move {
            // This will ensure we yield to our future and other potential spawns.
            tokio::task::yield_now().await;
            assert_eq!(poll!(&mut *update_fut_clone.lock().await)?, Poll::Pending);
            Ok(())
        }
    });
    tokio::time::timeout(TASK_JOIN_LIMIT, written)
        .await
        .expect("first write did not reach the temp file")?;

    // Now make it impossible for the file to be moved into the final path.
    // This will trigger an error on `rename()`.
    fs::remove_dir_all(&content_path).await?;

    // Because send_eof() waits for shutdown of the rx side, we cannot just await in this thread.
    background_spawn!(
        "rename_on_insert_fails_due_to_filesystem_error_proper_cleanup_happens_send_eof",
        async move {
            tx.send_eof().unwrap();
        },
    );

    // Now finish waiting on update(). This should result in an error because we deleted our dest
    // folder.
    let update_result = &mut *update_fut.lock().await;
    assert!(
        update_result.await.is_err(),
        "Expected update to fail due to temp file being deleted before rename"
    );

    // Delete may happen on another thread, so wait for it.
    FILE_DELETED_BARRIER.wait().await;

    // Now it should have cleaned up its temp files.
    {
        check_temp_files_gone(&temp_path, &content_path).await?;
    }

    // Finally ensure that our entry is not in the store.
    assert_eq!(
        store.has(digest).await?,
        None,
        "Entry should not be in store"
    );
    Ok(())
}

#[nativelink_test]
async fn get_part_timeout_test() -> Result<(), Error> {
    let large_value = "x".repeat(1024);
    let digest = DigestInfo::try_new(HASH1, large_value.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    store
        .update_oneshot(digest, large_value.clone().into())
        .await?;

    let (writer, mut reader) = make_buf_channel_pair();
    let store_clone = store.clone();
    let digest_clone = digest;

    let _drop_guard = spawn!("get_part_timeout_test_get", async move {
        store_clone.get(digest_clone, writer).await
    });

    let file_data = reader
        .consume(Some(1024))
        .await
        .err_tip(|| "Error reading bytes")?;

    assert_eq!(
        &file_data,
        large_value.as_bytes(),
        "Expected file content to match"
    );

    Ok(())
}

#[nativelink_test]
async fn get_part_is_zero_digest() -> Result<(), Error> {
    let digest = DigestInfo::new(Sha256::new().finalize().into(), 0);
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    let store_clone = store.clone();
    let (mut writer, mut reader) = make_buf_channel_pair();

    let _drop_guard = spawn!("get_part_is_zero_digest_get_part", async move {
        drop(
            store_clone
                .get_part(digest, &mut writer, 0, None)
                .await
                .err_tip(|| "Failed to get_part"),
        );
    });

    let file_data = reader
        .consume(Some(1024))
        .await
        .err_tip(|| "Error reading bytes")?;

    let empty_bytes = Bytes::new();
    assert_eq!(&file_data, &empty_bytes, "Expected file content to match");

    Ok(())
}

#[nativelink_test]
async fn has_with_results_on_zero_digests() -> Result<(), Error> {
    let digest = DigestInfo::new(Sha256::new().finalize().into(), 0);
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    let keys = vec![digest.into()];
    let mut results = vec![None];
    drop(
        store
            .has_with_results(&keys, &mut results)
            .await
            .err_tip(|| "Failed to get_part"),
    );
    assert_eq!(results, vec![Some(0)]);

    check_storage_dir_empty(&content_path).await?;

    Ok(())
}

async fn wrap_update_zero_digest<F>(updater: F) -> Result<(), Error>
where
    F: AsyncFnOnce(DigestInfo, Arc<FilesystemStore>) -> Result<(), Error>,
{
    let digest = DigestInfo::new(Sha256::new().finalize().into(), 0);
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            read_buffer_size: 1,
            ..Default::default()
        },
        |from, to| std::fs::rename(from, to),
    )
    .await?;
    updater(digest, store).await?;
    check_storage_dir_empty(&content_path).await?;
    check_temp_files_gone(&temp_path, &content_path).await?;
    Ok(())
}

#[nativelink_test]
async fn update_whole_file_with_zero_digest() -> Result<(), Error> {
    wrap_update_zero_digest(async |digest, store| {
        let temp_file_dir = make_temp_path("update_with_zero_digest");
        std::fs::create_dir_all(&temp_file_dir)?;
        let temp_file_path = Path::new(&temp_file_dir).join("zero-length-file");
        std::fs::write(&temp_file_path, b"")
            .err_tip(|| format!("Writing to {temp_file_path:?}"))?;
        let file_slot = fs::open_file(&temp_file_path, 0, 0).await?.into_inner();
        store
            .update_with_whole_file(
                digest,
                temp_file_path.into(),
                file_slot,
                UploadSizeInfo::ExactSize(0),
            )
            .await?;
        Ok(())
    })
    .await
}

#[nativelink_test]
async fn update_oneshot_with_zero_digest() -> Result<(), Error> {
    wrap_update_zero_digest(async |digest, store| store.update_oneshot(digest, Bytes::new()).await)
        .await
}

#[nativelink_test]
async fn update_with_zero_digest() -> Result<(), Error> {
    wrap_update_zero_digest(async |digest, store| {
        let (mut writer, reader) = make_buf_channel_pair();
        writer.send_eof()?;
        store
            .update(digest, reader, UploadSizeInfo::ExactSize(0))
            .await
            .map(|_| ())
    })
    .await
}

#[nativelink_test]
async fn get_file_entry_for_zero_digest_returns_not_found() -> Result<(), Error> {
    // Regression test for: zero-digest blobs have no backing file on disk,
    // so `get_file_entry_for_digest` previously handed back a synthetic
    // FileEntry whose content_path did not exist. Downstream callers (the
    // worker output-materialisation path) would then try to hard_link from
    // that non-existent source, silently producing missing or empty output
    // files in worker exec dirs.
    //
    // After the fix, `get_file_entry_for_digest` returns NotFound for
    // zero digests so callers are forced to materialise empty files
    // directly (e.g. via `fs::create_file`). This complements the
    // DirectoryCache zero-byte short-circuit (input-fetch path); this
    // test covers the FilesystemStore API used by the output-upload /
    // hardlink path.
    let digest = DigestInfo::new(Sha256::new().finalize().into(), 0);
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            read_buffer_size: 1,
            ..Default::default()
        },
        |from, to| std::fs::rename(from, to),
    )
    .await?;

    let err = store
        .get_file_entry_for_digest(&digest)
        .await
        .expect_err("zero digest must not return a synthetic FileEntry");
    assert_eq!(err.code, Code::NotFound, "expected NotFound, got: {err:?}");
    Ok(())
}

/// Regression test for: <https://github.com/TraceMachina/nativelink/issues/495>.
#[nativelink_test(flavor = "multi_thread")]
async fn update_file_future_drops_before_rename() -> Result<(), Error> {
    // Mutex can be used to signal to the rename function to pause execution.
    static RENAME_REQUEST_PAUSE_MUX: async_lock::Mutex<()> = async_lock::Mutex::new(());
    // Boolean used to know if the rename function is currently paused.
    static RENAME_IS_PAUSED: AtomicBool = AtomicBool::new(false);

    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;

    let content_path = make_temp_path("content_path");
    let store = Arc::pin(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: make_temp_path("temp_path"),
                eviction_policy: None,
                ..Default::default()
            },
            |from, to| {
                // If someone locked our mutex, it means we need to pause, so we
                // simply request a lock on the same mutex.
                if RENAME_REQUEST_PAUSE_MUX.try_lock().is_none() {
                    RENAME_IS_PAUSED.store(true, Ordering::Release);
                    while RENAME_REQUEST_PAUSE_MUX.try_lock().is_none() {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    RENAME_IS_PAUSED.store(false, Ordering::Release);
                }
                std::fs::rename(from, to)
            },
        )
        .await?,
    );

    // Populate our first store entry.
    let first_file_entry = {
        store.update_oneshot(digest, VALUE1.into()).await?;
        store.get_file_entry_for_digest(&digest).await?
    };

    // 1. Request the next rename function to block.
    // 2. Request to replace our data.
    // 3. When we are certain that our rename function is paused, drop
    //    the replace/update future.
    // 4. Then drop the lock.
    {
        let rename_pause_request_lock = RENAME_REQUEST_PAUSE_MUX.lock().await;
        let mut update_fut = store.update_oneshot(digest, VALUE2.into()).boxed();

        loop {
            // Try to advance our update future.
            assert_eq!(poll!(&mut update_fut), Poll::Pending);

            // Once we are sure the rename function is paused break.
            if RENAME_IS_PAUSED.load(Ordering::Acquire) {
                break;
            }
            // Give a little time for background/kernel threads to run.
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            VALUE1.as_bytes(),
            "the old generation must remain readable until the rename completes",
        );
        // Writing these out explicitly so users know this is what we are testing.
        // Note: The order they are dropped matters.
        drop(update_fut);
        drop(rename_pause_request_lock);
    }
    // Cancellation must not stop the background publish. The index changes
    // only once the rename has completed.
    let new_file_entry = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let entry = store.get_file_entry_for_digest(&digest).await?;
            if !Arc::ptr_eq(&first_file_entry, &entry) {
                return Ok::<_, Error>(entry);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled upload did not finish publishing")?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE2.as_bytes()
    );

    // Ensure the entry we inserted was properly flagged as moved (from temp -> content dir).
    new_file_entry
        .get_file_path_locked(move |file_path| async move {
            let expected_prefix =
                format!("{}/{digest}-", digest_content_dir(&content_path, &digest));
            assert!(
                file_path.to_string_lossy().starts_with(&expected_prefix),
                "expected {file_path:?} to be a content file for {digest}"
            );
            Ok(())
        })
        .await?;

    Ok(())
}

#[nativelink_test]
async fn deleted_file_removed_from_store() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    store.update_oneshot(digest, VALUE1.into()).await?;

    let stored_file_path = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    std::fs::remove_file(stored_file_path)?;

    let get_part_res = store.get_part_unchunked(digest, 0, None).await;
    assert_eq!(get_part_res.unwrap_err().code, Code::NotFound);

    // Repeat with a string typed key.

    let string_key = StoreKey::new_str(STRING_NAME);

    store
        .update_oneshot(string_key.borrow(), VALUE2.into())
        .await
        .unwrap();

    let stored_file_path =
        content_file_path(&content_path, &StoreKey::new_str(STRING_NAME)).await?;
    std::fs::remove_file(stored_file_path)?;

    let string_digest_get_part_res = store.get_part_unchunked(string_key, 0, None).await;
    assert_eq!(string_digest_get_part_res.unwrap_err().code, Code::NotFound);

    Ok(())
}

/// A [`DiskProbe`] the test scripts: the allocated bytes it reports for a
/// file are found by the file's logical length, so each blob of a test has
/// its own script. Each reading takes the next answer of its script, and the
/// last answer repeats; a length with no script reports the length itself.
/// The transaction groups are what the test last set.
#[derive(Debug)]
struct ScriptedProbe {
    timing: AllocationTiming,
    answers: Mutex<HashMap<u64, VecDeque<u64>>>,
    groups: Mutex<Option<TransactionGroups>>,
    /// Readings taken of each length, in order.
    readings: Mutex<HashMap<u64, u32>>,
    /// How long a re-reading (any reading after the first) of a length
    /// takes, as a slow stat in a long pass does.
    reread_delays: Mutex<HashMap<u64, Duration>>,
}

impl ScriptedProbe {
    fn new(timing: AllocationTiming) -> Arc<Self> {
        Arc::new(Self {
            timing,
            answers: Mutex::new(HashMap::new()),
            groups: Mutex::new(None),
            readings: Mutex::new(HashMap::new()),
            reread_delays: Mutex::new(HashMap::new()),
        })
    }

    fn delay_rereadings(&self, length: u64, delay: Duration) {
        self.reread_delays.lock().insert(length, delay);
    }

    /// Counts each file at its length, as a filesystem that allocates at
    /// write and does not compress: eviction arithmetic is then the same on
    /// whatever filesystem the test runs on.
    fn lengths() -> Arc<Self> {
        Self::new(AllocationTiming::AtWrite)
    }

    fn script(&self, length: u64, answers: &[u64]) {
        self.answers
            .lock()
            .insert(length, answers.iter().copied().collect());
    }

    fn set_groups(&self, groups: Option<TransactionGroups>) {
        *self.groups.lock() = groups;
    }

    fn readings_of(&self, length: u64) -> u32 {
        self.readings.lock().get(&length).copied().unwrap_or(0)
    }
}

impl DiskProbe for ScriptedProbe {
    fn allocation_timing(&self) -> AllocationTiming {
        self.timing
    }

    fn allocated_bytes(&self, _path: &Path, metadata: &std::fs::Metadata) -> u64 {
        let length = metadata.len();
        let reading = {
            let mut readings = self.readings.lock();
            let count = readings.entry(length).or_insert(0);
            *count += 1;
            *count
        };
        let delay = self.reread_delays.lock().get(&length).copied();
        if let Some(delay) = delay.filter(|_| reading > 1) {
            std::thread::sleep(delay);
        }
        let mut answers = self.answers.lock();
        match answers.get_mut(&length) {
            Some(script) if script.len() > 1 => script.pop_front().unwrap(),
            Some(script) => script.front().copied().unwrap_or(length),
            None => length,
        }
    }

    fn transaction_groups(&self) -> Option<TransactionGroups> {
        *self.groups.lock()
    }
}

fn store_spec(eviction_policy: Option<FilesystemEvictionPolicy>) -> FilesystemSpec {
    FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        eviction_policy,
        ..Default::default()
    }
}

fn disk_bound(max_disk_bytes: u64) -> Option<FilesystemEvictionPolicy> {
    Some(FilesystemEvictionPolicy {
        max_disk_bytes,
        ..Default::default()
    })
}

/// A file counts its allocated bytes, at least `MIN_FILE_DISK_BYTES`, while
/// `has` reports its content length.
#[nativelink_test]
async fn has_reports_content_length_while_eviction_counts_disk_bytes() -> Result<(), Error> {
    let probe = ScriptedProbe::lengths();
    let value_5kb: String = "xabcd".repeat(1024);
    probe.script(5 * 1024, &[8 * 1024]);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&store_spec(None), probe)
            .await?;
    let digest_5kb = DigestInfo::try_new(HASH2, value_5kb.len())?;
    store.update_oneshot(digest_5kb, value_5kb.into()).await?;
    store
        .update_oneshot(StoreKey::new_str("action_result"), "x".repeat(538).into())
        .await?;
    assert_eq!(
        store.get_file_entry_for_digest(&digest_5kb).await?.len(),
        8 * 1024,
        "a file counts its allocated bytes"
    );
    assert_eq!(
        store.resident_bytes(),
        8 * 1024 + MIN_FILE_DISK_BYTES,
        "a file allocated under the floor counts the floor"
    );
    assert_eq!(
        store.has(digest_5kb).await?,
        Some(5 * 1024),
        "has() must report the content length, not the bytes on disk"
    );
    assert_eq!(
        store.has(StoreKey::new_str("action_result")).await?,
        Some(538)
    );
    assert_eq!(store.has(StoreKey::new_str("missing")).await?, None);

    // Room for two files at the floor: the third pushes the total to the
    // bound and evicts the oldest. Counted by content length (1 + 2 + 3
    // bytes) all three would stay.
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(disk_bound(3 * MIN_FILE_DISK_BYTES)),
        ScriptedProbe::lengths(),
    )
    .await?;
    let digests = [1, 2, 3].map(|size| DigestInfo::try_new(HASH1, size).unwrap());
    for digest in digests {
        let data = make_random_data(usize::try_from(digest.size_bytes()).unwrap());
        store.update_oneshot(digest, data.into()).await?;
    }
    assert_eq!(
        store.has(digests[0]).await?,
        None,
        "each file counts at least the floor, so the oldest was evicted"
    );
    assert_eq!(store.has(digests[1]).await?, Some(2));
    assert_eq!(store.has(digests[2]).await?, Some(3));
    Ok(())
}

/// A pass time that leaves a re-reading due: an interval after a pass, and a
/// second more for the time each re-reading takes into its pass.
const REREAD_AFTER: Duration = SETTLE_REREAD_INTERVAL.saturating_add(Duration::from_secs(1));

/// The transaction groups of the scripted pool: `open` open, the one before
/// it synced.
const fn groups(open: u64) -> Option<TransactionGroups> {
    Some(TransactionGroups {
        open,
        synced: Some(open - 1),
    })
}

/// Accounting on the group signal: each entry counts its first reading
/// (at least the floor) until its transaction group syncs, then each
/// re-reading until two consecutive ones agree, and the map's resident sum is
/// the sum of the stored sizes throughout.
#[nativelink_test]
async fn settle_pass_corrects_each_file_once_its_group_syncs() -> Result<(), Error> {
    const SETTLED: u64 = 9 * MIN_FILE_DISK_BYTES;
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(10));
    let value: String = "v".repeat(40_000);
    // Unsettled at the first reading (2 blocks), settled from then on.
    probe.script(40_000, &[1024, SETTLED]);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        probe.clone(),
    )
    .await?;
    let digest = DigestInfo::try_new(HASH1, value.len())?;
    store.update_oneshot(digest, value.into()).await?;
    let entry = store.get_file_entry_for_digest(&digest).await?;
    assert_eq!(entry.len(), MIN_FILE_DISK_BYTES, "the first reading, at the floor");
    assert_eq!(store.resident_bytes(), MIN_FILE_DISK_BYTES);
    assert_eq!(store.settle_accounting().unsettled_files, 1);
    assert_eq!(store.settle_accounting().unsettled_logical_bytes, 40_000);

    // Its group (10) has not synced: nothing is re-read.
    let now = Instant::now();
    store.settle_pass_for_test(now).await?;
    assert_eq!(probe.readings_of(40_000), 1);
    assert_eq!(entry.len(), MIN_FILE_DISK_BYTES);

    // Group 10 syncs: the file is re-read once and corrected at once.
    probe.set_groups(groups(12));
    store.settle_pass_for_test(now).await?;
    assert_eq!(probe.readings_of(40_000), 2);
    assert_eq!(entry.len(), SETTLED);
    assert_eq!(store.resident_bytes(), SETTLED);
    assert_eq!(store.settle_accounting().unsettled_files, 0);
    assert_eq!(store.settle_accounting().rereading_files, 1);

    // Not re-read again before the interval; then a second reading agrees
    // and its settling ends.
    store.settle_pass_for_test(now).await?;
    assert_eq!(probe.readings_of(40_000), 2);
    store
        .settle_pass_for_test(now + REREAD_AFTER)
        .await?;
    assert_eq!(probe.readings_of(40_000), 3);
    assert_eq!(store.settle_accounting().rereading_files, 0);
    assert_eq!(store.settle_accounting().ended_at_max_reads, 0);
    assert_eq!(store.resident_bytes(), SETTLED);
    Ok(())
}

/// The time signal and a slow sync: with no kstat rows, a file is due once
/// `SETTLE_TIME` has passed since its first reading, a kstat that loses its
/// rows between passes moving a waiting file to the time signal at the next
/// pass. A file that still reads 2 blocks then is re-read at the interval and
/// takes its settled size once it appears; one whose re-readings never agree
/// is re-read `SETTLE_MAX_READS` times and no more.
#[nativelink_test]
async fn settle_pass_falls_back_to_time_and_follows_a_slow_sync() -> Result<(), Error> {
    const SETTLED: u64 = 5 * MIN_FILE_DISK_BYTES;
    const SLOW: u64 = 20_000;
    const RESTLESS: u64 = 21_000;
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(20));
    // Unsettled at the first reading and the first re-reading, then settled.
    probe.script(SLOW, &[1024, 1024, SETTLED]);
    // Re-readings that never agree.
    probe.script(
        RESTLESS,
        &[
            1024,
            2 * MIN_FILE_DISK_BYTES,
            3 * MIN_FILE_DISK_BYTES,
            2 * MIN_FILE_DISK_BYTES,
            3 * MIN_FILE_DISK_BYTES,
            2 * MIN_FILE_DISK_BYTES,
        ],
    );
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        probe.clone(),
    )
    .await?;
    let slow = DigestInfo::try_new(HASH1, usize::try_from(SLOW).unwrap())?;
    let restless = DigestInfo::try_new(HASH2, usize::try_from(RESTLESS).unwrap())?;
    let start = Instant::now();
    store
        .update_oneshot(slow, "s".repeat(usize::try_from(SLOW).unwrap()).into())
        .await?;
    store
        .update_oneshot(restless, "r".repeat(usize::try_from(RESTLESS).unwrap()).into())
        .await?;
    let entry = store.get_file_entry_for_digest(&slow).await?;

    // The kstat loses its rows: the pass uses time, and nothing is due yet.
    probe.set_groups(None);
    store.settle_pass_for_test(start).await?;
    assert_eq!(probe.readings_of(SLOW), 1);
    assert_eq!(store.settle_accounting().unsettled_files, 2);

    // Advance past both initial readings regardless of how long the writes took.
    let due = Instant::now() + SETTLE_TIME;
    store.settle_pass_for_test(due).await?;
    assert_eq!(probe.readings_of(SLOW), 2);
    assert_eq!(entry.len(), MIN_FILE_DISK_BYTES);

    // The sync lands: the next re-reading corrects it, and the one after
    // agrees and ends its settling.
    store
        .settle_pass_for_test(due + REREAD_AFTER)
        .await?;
    assert_eq!(probe.readings_of(SLOW), 3);
    assert_eq!(entry.len(), SETTLED);
    store
        .settle_pass_for_test(due + 2 * REREAD_AFTER)
        .await?;
    assert_eq!(probe.readings_of(SLOW), 4);
    assert_eq!(entry.len(), SETTLED);

    // The restless file has been re-read three times; the fourth is its last.
    store
        .settle_pass_for_test(due + 3 * REREAD_AFTER)
        .await?;
    assert_eq!(probe.readings_of(RESTLESS), 1 + SETTLE_MAX_READS);
    assert_eq!(store.settle_accounting().rereading_files, 0);
    assert_eq!(store.settle_accounting().ended_at_max_reads, 1);
    store
        .settle_pass_for_test(due + 10 * REREAD_AFTER)
        .await?;
    assert_eq!(probe.readings_of(SLOW), 4, "a settled file is not re-read");
    assert_eq!(
        probe.readings_of(RESTLESS),
        1 + SETTLE_MAX_READS,
        "no file is re-read for ever"
    );
    assert_eq!(
        store.resident_bytes(),
        SETTLED + 3 * MIN_FILE_DISK_BYTES,
        "the last re-reading stands"
    );
    Ok(())
}

/// A long pass: a file re-read late in a pass is due again an interval
/// after its own stat, not after the pass began, so a pass that runs long
/// never brings a re-reading due again seconds after the one before.
#[nativelink_test]
async fn a_rereading_late_in_a_long_pass_is_due_an_interval_after_its_stat() -> Result<(), Error> {
    const SLOW: u64 = 20_000;
    const LATE: u64 = 21_000;
    const STAT_TIME: Duration = Duration::from_secs(2);
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(70));
    // Never settled, so each file keeps being re-read.
    probe.script(SLOW, &[1024]);
    probe.script(LATE, &[1024]);
    // The first file's re-readings take a while, so the second is re-read
    // that much later in the same pass.
    probe.delay_rereadings(SLOW, STAT_TIME);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        probe.clone(),
    )
    .await?;
    store
        .update_oneshot(
            DigestInfo::try_new(HASH1, usize::try_from(SLOW).unwrap())?,
            "s".repeat(usize::try_from(SLOW).unwrap()).into(),
        )
        .await?;
    store
        .update_oneshot(
            DigestInfo::try_new(HASH2, usize::try_from(LATE).unwrap())?,
            "l".repeat(usize::try_from(LATE).unwrap()).into(),
        )
        .await?;

    probe.set_groups(groups(71));
    let pass = Instant::now();
    store.settle_pass_for_test(pass).await?;
    assert_eq!((probe.readings_of(SLOW), probe.readings_of(LATE)), (2, 2));

    // Half a stat after an interval from the pass's start: the first file,
    // stat'ed at its start, is due; the second, stat'ed `STAT_TIME` later,
    // is not yet.
    store
        .settle_pass_for_test(pass + SETTLE_REREAD_INTERVAL + STAT_TIME / 2)
        .await?;
    assert_eq!(probe.readings_of(SLOW), 3);
    assert_eq!(
        probe.readings_of(LATE),
        2,
        "a re-reading taken late in a pass is not due an interval after the pass began"
    );

    // An interval after its own stat, it is.
    store
        .settle_pass_for_test(pass + SETTLE_REREAD_INTERVAL + STAT_TIME + STAT_TIME)
        .await?;
    assert_eq!(probe.readings_of(LATE), 3);
    Ok(())
}

/// A correction that arrives before its entry is inserted is held in the
/// entry's cell, and the insert counts it.
#[nativelink_test]
async fn correction_before_insert_is_counted_at_insert() -> Result<(), Error> {
    const SETTLED: u64 = 7 * MIN_FILE_DISK_BYTES;
    // A scanned file: the scan takes every file's reading before it inserts
    // any, and the settle pass corrects the file from its reading on.
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let value: String = "c".repeat(30_000);
    let digest = DigestInfo::try_new(HASH1, value.len())?;
    {
        let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                ..Default::default()
            },
            ScriptedProbe::lengths(),
        )
        .await?;
        store.update_oneshot(digest, value.into()).await?;
    }
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(30));
    probe.script(30_000, &[1024, SETTLED]);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &FilesystemSpec {
            content_path,
            temp_path,
            ..Default::default()
        },
        probe.clone(),
    )
    .await?;
    let entry = store.get_file_entry_for_digest(&digest).await?;
    assert_eq!(entry.len(), MIN_FILE_DISK_BYTES, "the scan's reading");
    probe.set_groups(groups(31));
    store.settle_pass_for_test(Instant::now()).await?;
    assert_eq!(store.resident_bytes(), SETTLED);

    // A published file: its correction can land between its first reading
    // and its insert (its group syncs while the publication waits for the
    // path lock and the rename); held in its cell, it is counted by the
    // insert.
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(40));
    probe.script(31_000, &[1024]);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        probe.clone(),
    )
    .await?;
    let value: String = "p".repeat(31_000);
    let digest = DigestInfo::try_new(HASH2, value.len())?;
    let key = StoreKey::Digest(digest);
    let (mut entry, mut temp_file, _temp_path) =
        store.make_temp_file(make_temp_key(&key)).await?;
    temp_file.write_all(value.as_bytes()).await?;
    temp_file.as_ref().sync_all().await?;
    *entry.data_size_mut() = 31_000;
    let entry = Arc::new(entry);
    let metadata = temp_file.as_ref().metadata().await?;
    drop(temp_file);
    store
        .count_first_reading_for_test(&key, &entry, &metadata, 31_000)
        .await?;
    assert_eq!(entry.len(), MIN_FILE_DISK_BYTES);
    // Before its file is at its content path the pass finds nothing to read,
    // and keeps the file for a later pass.
    probe.set_groups(groups(41));
    store.settle_pass_for_test(Instant::now()).await?;
    assert_eq!(store.settle_accounting().unsettled_files, 1);
    store.correct_size_for_test(&key, &entry, SETTLED);
    assert_eq!(entry.residence().state(), ResidenceState::InFlight);
    assert_eq!(store.resident_bytes(), 0, "an entry in flight is in no sum");
    store.publish_for_test(key, entry.clone()).await?;
    assert_eq!(store.resident_bytes(), SETTLED);
    Ok(())
}

/// The scan counts each found file at its disk reading, so a store whose
/// files' logical sum exceeds its bound while their disk sum does not
/// evicts nothing at its start.
#[nativelink_test]
async fn scan_counts_disk_bytes_and_evicts_nothing_under_the_bound() -> Result<(), Error> {
    const FILES: usize = 4;
    const LENGTH: usize = 64 * 1024;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let spec = FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        // Room for the files' disk bytes (compressed to a sixteenth), not
        // their lengths.
        eviction_policy: disk_bound(2 * FILES as u64 * MIN_FILE_DISK_BYTES),
        ..Default::default()
    };
    let digests: Vec<DigestInfo> = (0..FILES)
        .map(|index| {
            DigestInfo::try_new(&format!("{index:02x}{}", "0".repeat(62)), LENGTH).unwrap()
        })
        .collect();
    let compressed = ScriptedProbe::lengths();
    compressed.script(LENGTH as u64, &[MIN_FILE_DISK_BYTES]);
    {
        let store =
            FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, compressed)
                .await?;
        for digest in &digests {
            store
                .update_oneshot(*digest, make_random_data(LENGTH).into())
                .await?;
        }
        assert!((FILES * LENGTH) as u64 > spec.eviction_policy.unwrap().max_disk_bytes);
    }
    let compressed = ScriptedProbe::lengths();
    compressed.script(LENGTH as u64, &[MIN_FILE_DISK_BYTES]);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, compressed).await?;
    for digest in &digests {
        assert_eq!(store.has(*digest).await?, Some(LENGTH as u64));
    }
    assert_eq!(store.resident_bytes(), FILES as u64 * MIN_FILE_DISK_BYTES);
    Ok(())
}

/// Waits until `store`'s retiring sums count `files` files.
async fn wait_for_retiring_count<Fe: FileEntry>(store: &FilesystemStore<Fe>, files: u64) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while store.retirement_backlog().retiring.files != files {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the retiring count must reach its expected value");
}

/// The bound: with `max_disk_bytes` set, writing more than the bound leaves
/// the resident sum at or under it.
#[nativelink_test]
async fn writing_past_the_disk_bound_keeps_the_resident_sum_under_it() -> Result<(), Error> {
    const BOUND: u64 = 10 * MIN_FILE_DISK_BYTES;
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(disk_bound(BOUND)),
        ScriptedProbe::lengths(),
    )
    .await?;
    for index in 0..40_u64 {
        let length = 2 * MIN_FILE_DISK_BYTES + index;
        let digest = DigestInfo::try_new(&format!("{index:02x}{}", "1".repeat(62)), length)?;
        store
            .update_oneshot(digest, make_random_data(usize::try_from(length).unwrap()).into())
            .await?;
        assert!(store.resident_bytes() < BOUND, "after write {index}");
    }
    Ok(())
}

/// The sums under every order of settle, evict and unlink: a correction
/// before eviction, one after its entry left the map (while its retirement
/// waits, its file still at its content path), and one after its unlink. The
/// resident and retiring sums end at zero, and never go below it.
#[nativelink_test]
async fn sums_end_at_zero_whatever_the_order_of_settle_evict_and_unlink() -> Result<(), Error> {
    const SETTLED: u64 = 3 * MIN_FILE_DISK_BYTES;
    for order in 0..3 {
        let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
        probe.set_groups(groups(50));
        probe.script(12_000, &[1024, SETTLED]);
        // Room for one file at the floor: a second write evicts the first.
        let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
            &store_spec(holds_small_files(1)),
            probe.clone(),
        )
        .await?;
        let value: String = "o".repeat(12_000);
        let digest = DigestInfo::try_new(HASH1, value.len())?;
        let other = DigestInfo::try_new(HASH2, 100)?;
        store.update_oneshot(digest, value.into()).await?;
        probe.set_groups(groups(51));
        match order {
            // Settle, which evicts it.
            0 => {
                store.settle_pass_for_test(Instant::now()).await?;
                assert_eq!(store.has(digest).await?, None, "settling evicted it");
            }
            // Evict, then settle while its retirement waits, then unlink.
            1 => {
                let admission = store.hold_retirement_admission_for_test().await;
                store
                    .update_oneshot(other, make_random_data(100).into())
                    .await?;
                assert_eq!(
                    store.retirement_backlog().retiring.bytes,
                    MIN_FILE_DISK_BYTES
                );
                store.settle_pass_for_test(Instant::now()).await?;
                assert_eq!(store.retirement_backlog().retiring.bytes, SETTLED);
                drop(admission);
            }
            // Evict and unlink, then settle.
            _ => {
                store
                    .update_oneshot(other, make_random_data(100).into())
                    .await?;
                store.retirement_settled_for_test().await;
                wait_for_retiring_count(&store, 0).await;
                store.settle_pass_for_test(Instant::now()).await?;
            }
        }
        store.retirement_settled_for_test().await;
        wait_for_retiring_count(&store, 0).await;
        assert_eq!(
            store.retirement_backlog().retiring,
            RetiringCount::default(),
            "order {order}"
        );
        remove_digest(&store, other).await?;
        store.retirement_settled_for_test().await;
        wait_for_retiring_count(&store, 0).await;
        assert_eq!(store.resident_bytes(), 0, "order {order}");
        assert_eq!(
            store.retirement_backlog().retiring,
            RetiringCount::default(),
            "order {order}"
        );
    }
    Ok(())
}

/// Removes `digest` from `store` as a client's delete does.
async fn remove_digest<Fe: FileEntry>(
    store: &FilesystemStore<Fe>,
    digest: DigestInfo,
) -> Result<bool, Error> {
    Pin::new(store).remove(StoreKey::Digest(digest)).await
}

/// Overshoot (R0): a store at its bound whose deletions are held keeps its
/// resident entries; the files it evicts wait in its retiring count instead,
/// and eviction never empties it.
#[nativelink_test]
async fn held_deletion_grows_the_retiring_count_not_the_evictions() -> Result<(), Error> {
    const FILES: u64 = 4;
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(holds_small_files(FILES)),
        ScriptedProbe::lengths(),
    )
    .await?;
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    store.set_before_file_deletion_hook_for_test(Some(Arc::new(move || {
        if release_rx.lock().recv().is_err() {
            return;
        }
    })));
    let digest = |index: u64| {
        DigestInfo::try_new(&format!("{index:02x}{}", "2".repeat(62)), 100 + index).unwrap()
    };
    // Held here, each evicted entry is renamed for its holder, and its file
    // is deleted through the deletion lanes once it is dropped.
    let mut held = Vec::new();
    for index in 0..3 * FILES {
        store
            .update_oneshot(
                digest(index),
                make_random_data(usize::try_from(100 + index).unwrap()).into(),
            )
            .await?;
        held.push(store.get_file_entry_for_digest(&digest(index)).await?);
    }
    // Each eviction lowered the resident sum, so the newest files stay.
    assert_eq!(store.resident_bytes(), FILES * MIN_FILE_DISK_BYTES);
    for index in 2 * FILES..3 * FILES {
        assert!(store.has(digest(index)).await?.is_some(), "file {index}");
    }
    store.retirement_settled_for_test().await;
    drop(held);
    let retiring = store.retirement_backlog().retiring;
    assert_eq!(retiring.files, 2 * FILES, "the overshoot is the retiring count");
    assert_eq!(retiring.bytes, 2 * FILES * MIN_FILE_DISK_BYTES);
    assert_eq!(store.resident_bytes(), FILES * MIN_FILE_DISK_BYTES);
    for _ in 0..2 * FILES {
        release_tx.send(()).unwrap();
    }
    wait_for_retiring_count(&store, 0).await;
    store.set_before_file_deletion_hook_for_test(None);
    assert_eq!(store.resident_bytes(), FILES * MIN_FILE_DISK_BYTES);
    Ok(())
}

/// A companion counts its own reading, and an entry with a companion leaves
/// the resident sum at zero when it is removed.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn an_entry_with_a_companion_leaves_the_resident_sum_at_zero() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        ScriptedProbe::lengths(),
    )
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    store.get_executable_source(&digest).await?;
    assert_eq!(store.resident_bytes(), 2 * MIN_FILE_DISK_BYTES);
    assert!(remove_digest(&store, digest).await?);
    store.retirement_settled_for_test().await;
    assert_eq!(store.resident_bytes(), 0);
    wait_for_retiring_count(&store, 0).await;
    Ok(())
}

/// `update_with_whole_file` counts the reading of the metadata it reads.
#[nativelink_test]
async fn update_with_whole_file_counts_its_metadata_reading() -> Result<(), Error> {
    const ALLOCATED: u64 = 3 * MIN_FILE_DISK_BYTES;
    let probe = ScriptedProbe::lengths();
    probe.script(5_000, &[ALLOCATED]);
    let spec = store_spec(None);
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
            .await?,
    );
    let value = "w".repeat(5_000);
    let digest = DigestInfo::try_new(HASH1, value.len())?;
    let file_path = OsString::from(format!("{}/whole_file", spec.temp_path));
    let mut file = fs::create_file(&file_path).await?;
    file.write_all(value.as_bytes()).await?;
    file.flush().await?;
    store
        .update_with_whole_file(
            digest,
            file_path,
            file,
            UploadSizeInfo::ExactSize(value.len() as u64),
        )
        .await?;
    assert_eq!(probe.readings_of(5_000), 1);
    assert_eq!(store.resident_bytes(), ALLOCATED);
    assert_eq!(store.has(digest).await?, Some(5_000));
    Ok(())
}

/// The retirement queue's `queued_bytes` falls by what each unit added when
/// it was queued: a correction between the enqueue and the drain leaves it at
/// zero after the drain.
#[nativelink_test]
async fn correction_between_enqueue_and_drain_leaves_queued_bytes_at_zero() -> Result<(), Error>
{
    const SETTLED: u64 = 6 * MIN_FILE_DISK_BYTES;
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(60));
    probe.script(24_000, &[1024, SETTLED]);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &store_spec(None),
        probe.clone(),
    )
    .await?;
    let value: String = "q".repeat(24_000);
    let digest = DigestInfo::try_new(HASH1, value.len())?;
    store.update_oneshot(digest, value.into()).await?;
    let admission = store.hold_retirement_admission_for_test().await;
    // Replacing the digest queues the first generation's retirement.
    store.update_oneshot(digest, "r".repeat(100).into()).await?;
    assert_eq!(
        store.retirement_backlog().queued_bytes,
        MIN_FILE_DISK_BYTES
    );
    probe.set_groups(groups(61));
    store.settle_pass_for_test(Instant::now()).await?;
    drop(admission);
    store.retirement_settled_for_test().await;
    assert_eq!(store.retirement_backlog().queued_bytes, 0);
    Ok(())
}
#[nativelink_test]
async fn update_with_whole_file_closes_file() -> Result<(), Error> {
    #[expect(clippy::collection_is_never_read)] // TODO(jhpratt) investigate
    let mut permits = vec![];
    // Grab all permits to ensure only 2 permits are available.
    {
        // We need two so the duplicate file work works!
        wait_for_no_open_files().await?;
        while fs::OPEN_FILE_SEMAPHORE.available_permits() > 2 {
            permits.push(fs::get_permit().await);
        }
        assert_eq!(
            fs::OPEN_FILE_SEMAPHORE.available_permits(),
            2,
            "Expected 2 permits to be available"
        );
    }
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let value = "x".repeat(1024);

    let digest = DigestInfo::try_new(HASH1, value.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            read_buffer_size: 1,
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, value.clone().into()).await?;

    let file_path = OsString::from(format!("{temp_path}/dummy_file"));
    let mut file = fs::create_file(&file_path).await?;
    {
        file.write_all(value.as_bytes()).await?;
        file.as_mut().sync_all().await?;
        file.seek(tokio::io::SeekFrom::Start(0)).await?;
    }

    store
        .update_with_whole_file(
            digest,
            file_path,
            file,
            UploadSizeInfo::ExactSize(value.len() as u64),
        )
        .await?;
    Ok(())
}

// Ensure that update_with_whole_file() moves the file without making a copy.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn update_with_whole_file_uses_same_inode() -> Result<(), Error> {
    use std::os::unix::fs::MetadataExt;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let value: String = "x".repeat(1024);

    let digest = DigestInfo::try_new(HASH1, value.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    let file_path = OsString::from(format!("{temp_path}/dummy_file"));
    let original_inode = {
        let mut file = fs::create_file(&file_path).await?;
        file.write_all(value.as_bytes()).await?;
        file.flush().await?;
        let original_inode = file.as_ref().metadata().await?.ino();

        let result = store
            .update_with_whole_file(
                digest,
                file_path,
                file,
                UploadSizeInfo::ExactSize(value.len() as u64),
            )
            .await?;
        assert!(
            result.1.is_none(),
            "Expected filesystem store to consume the file"
        );
        original_inode
    };

    let expected_file_name = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    // Content blobs are stored read-only (0o444), so they cannot be opened for
    // write (`fs::create_file` opens read+write+truncate). Stat the path
    // directly to read the inode instead of opening the file.
    let new_inode = tokio::fs::metadata(&expected_file_name).await?.ino();
    assert_eq!(
        original_inode, new_inode,
        "Expected the same inode for the file"
    );

    Ok(())
}

#[nativelink_test]
async fn file_slot_taken_when_ready() -> Result<(), Error> {
    static FILE_SEMAPHORE: Semaphore = Semaphore::const_new(1);
    static WRITER_SEMAPHORE: Semaphore = Semaphore::const_new(1);
    static FILE_PERMIT: Mutex<Option<tokio::sync::SemaphorePermit<'_>>> = Mutex::new(None);
    static WRITER_PERMIT: Mutex<Option<tokio::sync::SemaphorePermit<'_>>> = Mutex::new(None);

    struct SingleSemaphoreHooks;
    impl FileEntryHooks for SingleSemaphoreHooks {
        async fn on_make_and_open(_encoded_file_path: &EncodedFilePath) -> Result<(), Error> {
            *FILE_PERMIT.lock() =
                Some(FILE_SEMAPHORE.acquire().await.map_err(|e| {
                    make_err!(Code::Internal, "Unable to acquire semaphore: {e:?}")
                })?);
            // Drop the writer permit now that we have one.
            WRITER_PERMIT.lock().take();
            Ok(())
        }
    }

    *WRITER_PERMIT.lock() = Some(WRITER_SEMAPHORE.acquire().await.unwrap());
    *FILE_PERMIT.lock() = Some(FILE_SEMAPHORE.acquire().await.unwrap());

    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let value_1: String = "x".repeat(1024);
    let value_2: String = "y".repeat(1024);

    let digest_1 = DigestInfo::try_new(HASH1, value_1.len())?;
    let digest_2 = DigestInfo::try_new(HASH2, value_2.len())?;

    let store = Box::pin(
        FilesystemStore::<TestFileEntry<SingleSemaphoreHooks>>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                read_buffer_size: 1,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );

    let value_1 = Bytes::from(value_1);
    let value_2 = Bytes::from(value_2);

    let (mut writer_1, reader_1) = make_buf_channel_pair();
    let (mut writer_2, reader_2) = make_buf_channel_pair();
    let size_1 = UploadSizeInfo::ExactSize(value_1.len().try_into()?);
    let size_2 = UploadSizeInfo::ExactSize(value_2.len().try_into()?);
    let store_ref = &store;
    let update_1_fut = async move {
        let result = store_ref.update(digest_1, reader_1, size_1).await;
        FILE_PERMIT.lock().take();
        result
    };
    let update_2_fut = async move {
        let result = store_ref.update(digest_2, reader_2, size_2).await;
        FILE_PERMIT.lock().take();
        result
    };

    let writer_1_fut = async move {
        let _permit = WRITER_SEMAPHORE.acquire().await.unwrap();
        writer_1.send(value_1.slice(0..1)).await?;
        writer_1.send(value_1.slice(1..2)).await?;
        writer_1.send(value_1.slice(2..3)).await?;
        writer_1.send(value_1.slice(3..)).await?;
        writer_1.send_eof()?;
        Ok::<_, Error>(())
    };
    let writer_2_fut = async move {
        writer_2.send(value_2.slice(0..1)).await?;
        writer_2.send(value_2.slice(1..2)).await?;
        writer_2.send(value_2.slice(2..3)).await?;
        // Allow the update to get a file permit.
        FILE_PERMIT.lock().take();
        writer_2.send(value_2.slice(3..)).await?;
        writer_2.send_eof()?;
        Ok::<_, Error>(())
    };

    let (res_1, res_2, res_3, res_4) = tokio::time::timeout(Duration::from_secs(10), async move {
        tokio::join!(update_1_fut, update_2_fut, writer_1_fut, writer_2_fut)
    })
    .await
    .map_err(|err| Error::from_std_err(Code::Internal, &err).append("Deadlock detected"))?;
    res_1.merge(res_2).merge(res_3).merge(res_4)
}

// If we insert a file larger than the max_bytes eviction policy, it should be safely
// evicted, without deadlocking.
#[nativelink_test]
async fn safe_small_safe_eviction() -> Result<(), Error> {
    let store_spec = FilesystemSpec {
        content_path: make_temp_path("safe_fs"),
        temp_path: make_temp_path("safe_fs_temp"),
        eviction_policy: disk_bound(1),
        ..Default::default()
    };
    let store = Store::new(<FilesystemStore>::new(&store_spec).await?);

    // > than the max_bytes
    let bytes = 2;

    let data = make_random_data(bytes);
    let digest = DigestInfo::try_new(VALID_HASH, data.len()).unwrap();

    assert_eq!(
        store.has(digest).await,
        Ok(None),
        "Expected data to not exist in store"
    );

    store.update_oneshot(digest, data.clone().into()).await?;

    assert_eq!(
        store.has(digest).await,
        Ok(None),
        "Expected data to not exist in store, because eviction"
    );

    let (tx, mut rx) = make_buf_channel_pair();

    assert_eq!(
        store.get(digest, tx).await,
        Err(Error {
            code: Code::NotFound,
            messages: vec![format!(
                "{VALID_HASH}-{bytes} not found in filesystem store here"
            )],
            context: ErrorContext::None,
        }),
        "Expected data to not exist in store, because eviction"
    );

    assert!(rx.recv().await.is_err());

    Ok(())
}

#[nativelink_test]
async fn add_too_early_files() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let demo_file_folder = format!("{content_path}/{STR_FOLDER_V2}");
    fs::create_dir_all(&demo_file_folder).await?;
    let demo_file_path = format!("{demo_file_folder}/foo-0");
    std::fs::write(&demo_file_path, "demo text")
        .err_tip(|| format!("writing to {demo_file_path}"))?;
    debug!(%demo_file_path, "demo file path");

    // Add 60 seconds to the access time to trigger the logging message about access times
    fs_set_times::set_atime(
        &demo_file_path,
        SystemTime::now()
            .checked_add(Duration::from_mins(1))
            .unwrap()
            .into(),
    )?;

    FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        read_buffer_size: 1,
        ..Default::default()
    })
    .await
    .err_tip(|| "during FileSystemStore::new")?;

    assert!(logs_contain(
        "File access time newer than FilesystemStore start time file_name=foo-0 atime=20"
    ));

    Ok(())
}

#[nativelink_test]
async fn check_health_ok_when_content_path_is_a_directory() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(&content_path).await?;
    fs::create_dir_all(&temp_path).await?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path,
        eviction_policy: None,
        ..Default::default()
    })
    .await?;

    match HealthStatusIndicator::check_health(&*store, Cow::Borrowed("test")).await {
        HealthStatus::Ok { .. } => Ok(()),
        other => panic!("expected HealthStatus::Ok, got {other:?}"),
    }
}

#[nativelink_test]
async fn check_health_failed_when_content_path_is_missing() -> Result<(), Error> {
    // Construct the store against a real path, then delete it so the
    // stat() inside check_health fails with ENOENT.
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(&content_path).await?;
    fs::create_dir_all(&temp_path).await?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path,
        eviction_policy: None,
        ..Default::default()
    })
    .await?;

    fs::remove_dir_all(&content_path).await?;

    match HealthStatusIndicator::check_health(&*store, Cow::Borrowed("test")).await {
        HealthStatus::Failed { message, .. } => {
            assert!(
                message.contains("stat") || message.contains("not a directory"),
                "unexpected failure message: {message}",
            );
            Ok(())
        }
        other => panic!("expected HealthStatus::Failed, got {other:?}"),
    }
}

/// `get_executable_source` must return a private **0o555** inode that
/// is created exactly once: distinct from the read-only **0o444** CAS blob,
/// stable across calls (so callers hardlink-many), and leaving the CAS blob's
/// mode/inode untouched. This is what lets the worker materialize executable
/// inputs by hardlink alone — with no per-action writable fd — which is the
/// fix for the `ETXTBSY` ("Text file busy") race on executable inputs.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn executable_hardlink_source_created_once_and_readonly() -> Result<(), Error> {
    use std::os::unix::fs::MetadataExt;

    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, VALUE1.into()).await?;

    // The CAS blob itself is stored read-only 0o444.
    let blob_path = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    let blob_meta = fs::metadata(&blob_path).await?;
    assert_eq!(
        blob_meta.mode() & 0o777,
        0o444,
        "CAS blob must be stored read-only 0o444"
    );
    let blob_ino = blob_meta.ino();

    // First call materializes the executable variant: a separate 0o555 inode
    // with identical content, which callers share.
    let ExecutableSource::Shared(exec1) = store.get_executable_source(&digest).await? else {
        panic!("a file that is not a main executable must be shared");
    };
    let exec_meta1 = fs::metadata(&exec1).await?;
    assert_eq!(
        exec_meta1.mode() & 0o777,
        0o555,
        "executable variant must be 0o555 (read + execute, no write)"
    );
    assert_ne!(
        exec_meta1.ino(),
        blob_ino,
        "executable variant must be a private inode, not the shared CAS blob"
    );
    assert_eq!(
        read_file_contents(exec1.as_os_str()).await?,
        VALUE1.as_bytes(),
        "executable variant content must match the CAS blob"
    );

    // Second call is created-once: same path and same inode (callers hardlink
    // this one inode many times rather than re-copying per action).
    let exec2 = store.get_executable_source(&digest).await?;
    assert_eq!(
        ExecutableSource::Shared(exec1.clone()),
        exec2,
        "executable variant path must be stable"
    );
    assert_eq!(
        fs::metadata(exec2.path()).await?.ino(),
        exec_meta1.ino(),
        "second call must reuse the same variant inode (created once)"
    );

    // Creating the variant must not have mutated the shared CAS blob.
    let blob_meta_after = fs::metadata(&blob_path).await?;
    assert_eq!(
        blob_meta_after.mode() & 0o777,
        0o444,
        "CAS blob mode must be untouched by variant creation"
    );
    assert_eq!(
        blob_meta_after.ino(),
        blob_ino,
        "CAS blob inode must be untouched by variant creation"
    );

    // Hardlinking the variant yields an executable that shares its inode — the
    // hardlink-only materialization the worker now performs.
    let dest = OsString::from(format!("{temp_path}/materialized_exec"));
    fs::hard_link(&exec1, &dest).await?;
    let dest_meta = fs::metadata(&dest).await?;
    assert_eq!(
        dest_meta.ino(),
        exec_meta1.ino(),
        "hardlinked executable must share the variant inode"
    );
    assert_eq!(
        dest_meta.mode() & 0o111,
        0o111,
        "materialized executable must carry the +x bits"
    );

    Ok(())
}

/// Which renames a [`RenameGate`] scripts. Every other rename passes straight
/// through.
#[cfg(target_family = "unix")]
#[derive(Clone, Copy, Debug)]
enum GatedRenames {
    /// Renames publishing executable variants into `{content_path}.exec`.
    ExecutableVariants,
    /// Renames publishing ordinary blobs into the content directory.
    ContentPublishes,
}

#[cfg(target_family = "unix")]
impl GatedRenames {
    fn selects(self, to: &OsStr) -> bool {
        let into_executable_variants = to.to_string_lossy().contains(".exec/");
        match self {
            Self::ExecutableVariants => into_executable_variants,
            Self::ContentPublishes => !into_executable_variants,
        }
    }
}

/// Scripted stand-in for `rename(2)` that lets a test hold or fail one kind of
/// rename ([`GatedRenames`]), in order. Each test owns its own `static` gate,
/// because a store takes its rename hook as a plain `fn` pointer.
///
/// Only the writers a test expects can be held. A rename beyond that count is
/// an extra writer: it fails at once instead of waiting, so a defect that adds
/// a writer — however late it arrives — ends the test with a failure rather
/// than leaving it awaiting a writer that no release will ever reach.
#[cfg(target_family = "unix")]
#[derive(Debug)]
struct RenameGate {
    gated: GatedRenames,
    state: std::sync::Mutex<RenameGateState>,
    changed: std::sync::Condvar,
}

#[cfg(target_family = "unix")]
#[derive(Debug)]
struct RenameGateState {
    /// Gated renames that have started.
    entered: u32,
    /// Gated rename `i` proceeds only once `i < released`.
    released: u32,
    /// Bit `i` makes gated rename `i` fail instead of renaming.
    fail_mask: u32,
    /// Gated renames the test expects; rename `i >= expected` is an
    /// extra writer and fails immediately without waiting.
    expected: u32,
}

#[cfg(target_family = "unix")]
impl RenameGate {
    const fn new(gated: GatedRenames, released: u32, fail_mask: u32, expected: u32) -> Self {
        Self {
            gated,
            state: std::sync::Mutex::new(RenameGateState {
                entered: 0,
                released,
                fail_mask,
                expected,
            }),
            changed: std::sync::Condvar::new(),
        }
    }

    fn rename(&self, from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        if !self.gated.selects(to) {
            return std::fs::rename(from, to);
        }
        let mut state = self.state.lock().unwrap();
        let index = state.entered;
        state.entered += 1;
        self.changed.notify_all();
        if index >= state.expected {
            return Err(std::io::Error::other(format!(
                "unexpected extra writer (rename {index})"
            )));
        }
        while index >= state.released {
            state = self.changed.wait(state).unwrap();
        }
        let fail = state.fail_mask & (1 << index) != 0;
        drop(state);
        if fail {
            return Err(std::io::Error::other("publish blocked by test"));
        }
        std::fs::rename(from, to)
    }

    fn entered(&self) -> u32 {
        self.state.lock().unwrap().entered
    }

    fn released(&self) -> u32 {
        self.state.lock().unwrap().released
    }

    fn release(&self, released: u32) {
        self.state.lock().unwrap().released = released;
        self.changed.notify_all();
    }

    /// Waits, without blocking the test runtime, until `count` gated
    /// renames have started.
    async fn wait_entered(&self, count: u32) -> Result<(), Error> {
        for _ in 0..10_000 {
            if self.entered() >= count {
                return Ok(());
            }
            sleep(Duration::from_millis(1)).await;
        }
        Err(make_err!(
            Code::DeadlineExceeded,
            "Only {} of {count} gated renames started",
            self.entered()
        ))
    }

    /// Blocks until the test has released `released` renames, or until
    /// `limit` passes, then releases them itself. Returns whether it had to.
    /// Run it on a blocking-pool thread: a test whose runtime thread is stuck
    /// inside a held rename cannot release it, so this is what ends that test.
    fn release_after(&self, limit: Duration, released: u32) -> bool {
        let state = self.state.lock().unwrap();
        // Measure time spent inside the gate, starting when the rename arrives.
        // The drop guard also wakes us if setup fails before reaching the gate.
        let state = self
            .changed
            .wait_while(state, |state| {
                state.entered == 0 && state.released < released
            })
            .unwrap();
        let (mut state, wait) = self
            .changed
            .wait_timeout_while(state, limit, |state| state.released < released)
            .unwrap();
        if wait.timed_out() {
            state.released = released;
            self.changed.notify_all();
        }
        wait.timed_out()
    }
}

/// Releases every held rename when dropped, so a failing assertion cannot
/// strand a blocking-pool thread (and hang runtime shutdown) inside the gate.
#[cfg(target_family = "unix")]
#[derive(Debug)]
struct ReleaseAllOnDrop(&'static RenameGate);

#[cfg(target_family = "unix")]
impl Drop for ReleaseAllOnDrop {
    fn drop(&mut self) {
        self.0.release(u32::MAX);
    }
}

/// How long a test waits for a task it owns before failing instead.
#[cfg(target_family = "unix")]
const TASK_JOIN_LIMIT: Duration = Duration::from_mins(1);

/// Joins a test-owned task, failing instead of waiting forever if it never
/// finishes. The gate already rules out a hang inside it; this bounds the
/// test against any other.
#[cfg(target_family = "unix")]
async fn join_bounded<T>(task: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(TASK_JOIN_LIMIT, task)
        .await
        .expect("test-owned task did not finish within TASK_JOIN_LIMIT")
        .expect("test-owned task panicked")
}

/// Names in the executable-variant directory: published variants and any
/// temporary file a materialization left behind.
#[cfg(target_family = "unix")]
fn executable_dir_entries(content_path: &str) -> Result<Vec<String>, Error> {
    let mut names = std::fs::read_dir(format!("{content_path}.exec/{DIGEST_FOLDER_V2}"))?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<Vec<_>, std::io::Error>>()?;
    names.sort();
    Ok(names)
}

/// The variant this process may hardlink must have no open writer anywhere in
/// the process: an inherited writable fd is what turns a later `execve` into
/// `ETXTBSY`.
#[cfg(target_os = "linux")]
fn assert_no_open_fd_for(path: &OsStr) -> Result<(), Error> {
    let target = std::fs::canonicalize(path)?;
    for entry in std::fs::read_dir("/proc/self/fd")? {
        if let Ok(link) = std::fs::read_link(entry?.path()) {
            assert_ne!(link, target, "published executable variant has an open fd");
        }
    }
    Ok(())
}

/// A failed attempt to publish an executable variant must not poison its
/// digest. The attempt copies the read-only (0o444) CAS blob to a temporary
/// file, makes it 0o555 and renames it into place; when the rename fails, the
/// next attempt for the same digest must still build and publish the variant,
/// and nothing from the failed attempt may remain. Before the fix the failed
/// attempt left its fixed `.tmp` path behind read-only, so every retry's copy
/// into it failed with `EACCES` for as long as that leftover persisted.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn executable_variant_retry_succeeds_after_failed_publish() -> Result<(), Error> {
    use std::os::unix::fs::MetadataExt;

    static GATE: RenameGate = RenameGate::new(GatedRenames::ExecutableVariants, u32::MAX, 0b1, 2);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    const SCRIPT: &str = "#!/bin/sh\necho executable-variant-ran\n";
    let _release = ReleaseAllOnDrop(&GATE);

    let content_path = make_temp_path("content_path");
    let digest = DigestInfo::try_new(HASH1, SCRIPT.len())?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    store.update_oneshot(digest, SCRIPT.into()).await?;
    let blob_path = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    let blob_meta = fs::metadata(&blob_path).await?;
    assert_eq!(blob_meta.mode() & 0o777, 0o444);

    // The worker resolves executable inputs through the batch entry point.
    let mut first = store.get_executable_sources(&[digest]).await.into_iter().map(|r| r.map(ExecutableSource::into_path)).collect::<Vec<_>>();
    let first_err = first.pop().unwrap().expect_err("injected rename failure");
    assert!(
        format!("{first_err:?}").contains("executable-variant rename failed"),
        "unexpected first error: {first_err:?}"
    );
    assert_eq!(GATE.entered(), 1);

    let retry = store
        .get_executable_sources(&[digest])
        .await
        .into_iter()
        .map(|r| r.map(ExecutableSource::into_path))
        .collect::<Vec<_>>()
        .pop()
        .unwrap()
        .err_tip(|| "Retrying the executable variant after a failed publish")?;
    assert_eq!(GATE.entered(), 2, "the retry must publish exactly once");

    let variant_meta = fs::metadata(&retry).await?;
    assert_eq!(variant_meta.mode() & 0o777, 0o555);
    assert_ne!(variant_meta.ino(), blob_meta.ino());
    assert_eq!(read_file_contents(&retry).await?, SCRIPT.as_bytes());
    assert_eq!(
        executable_dir_entries(&content_path)?,
        vec![digest.to_string()],
        "only the published variant may remain; temporary files must be removed"
    );
    #[cfg(target_os = "linux")]
    assert_no_open_fd_for(&retry)?;
    // The published variant runs: no writer holds it (`ETXTBSY`) and it is
    // executable (`EACCES`).
    let ran = std::process::Command::new(&retry).output()?;
    assert!(ran.status.success(), "variant failed to run: {ran:?}");
    assert_eq!(ran.stdout, b"executable-variant-ran\n");

    // Warm reuse: the same inode, with no further materialization.
    let warm = store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    assert_eq!(warm, retry);
    assert_eq!(fs::metadata(&warm).await?.ino(), variant_meta.ino());
    assert_eq!(GATE.entered(), 2);

    // The shared CAS blob is untouched throughout.
    let blob_meta_after = fs::metadata(&blob_path).await?;
    assert_eq!(blob_meta_after.mode() & 0o777, 0o444);
    assert_eq!(blob_meta_after.ino(), blob_meta.ino());
    assert_eq!(read_file_contents(&blob_path).await?, SCRIPT.as_bytes());
    Ok(())
}

/// Cancelling a caller must not let a second writer start while the first
/// materialization is still running. The copy runs on a blocking thread that
/// outlives a cancelled caller, so that thread, not the caller, must keep the
/// digest's single-flight lock until it has finished. A later caller then
/// waits and reuses the published variant rather than copying again.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn cancelled_executable_variant_caller_keeps_single_writer() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ExecutableVariants, 0, 0, 1);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);

    let content_path = make_temp_path("content_path");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    store.update_oneshot(digest, VALUE1.into()).await?;

    // The first caller copies and chmods, then holds in the rename; cancel it
    // there. Awaiting the aborted task proves its future has been dropped.
    let first = background_spawn!("cancelled_variant_first", {
        let store = store.clone();
        async move { store.get_executable_source(&digest).await.map(ExecutableSource::into_path) }
    });
    GATE.wait_entered(1).await?;
    first.abort();
    let cancelled = tokio::time::timeout(TASK_JOIN_LIMIT, first)
        .await
        .expect("cancelled task did not finish within TASK_JOIN_LIMIT");
    assert!(cancelled.is_err_and(|e| e.is_cancelled()));

    // While the cancelled caller's copy is unfinished, a new caller must wait
    // for it instead of starting a second writer.
    let mut second = background_spawn!("cancelled_variant_second", {
        let store = store.clone();
        async move { store.get_executable_source(&digest).await.map(ExecutableSource::into_path) }
    });
    if let Ok(early) = tokio::time::timeout(Duration::from_secs(2), &mut second).await {
        panic!("second caller finished while the first writer was unfinished: {early:?}");
    }
    // Witness that the waiting caller did not write either: a second writer
    // would by now have copied and reached its own (held) rename.
    assert_eq!(
        GATE.entered(),
        1,
        "a second writer started while the first was unfinished"
    );
    GATE.release(1);
    let variant = join_bounded(second).await?;
    assert_eq!(
        GATE.entered(),
        1,
        "exactly one writer may materialize the variant"
    );
    assert_eq!(read_file_contents(&variant).await?, VALUE1.as_bytes());
    assert_eq!(
        executable_dir_entries(&content_path)?,
        vec![digest.to_string()]
    );
    Ok(())
}

/// After a failed materialization, callers that were already waiting on the
/// failed attempt's lock and callers arriving afresh must still serialize on
/// one lock. Before the fix the failed attempt removed the lock entry while
/// old waiters held it, so a newcomer created a second lock and wrote
/// alongside an old waiter.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn executable_variant_waiters_and_newcomers_share_one_writer() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ExecutableVariants, 0, 0b1, 2);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);

    let content_path = make_temp_path("content_path");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let spawn_lookup = || {
        let store = store.clone();
        background_spawn!("variant_lookup", async move {
            store.get_executable_source(&digest).await.map(ExecutableSource::into_path)
        })
    };

    // The first writer holds in its rename while two more callers queue on
    // its lock; then its rename fails.
    let failing = spawn_lookup();
    GATE.wait_entered(1).await?;
    let waiters = [spawn_lookup(), spawn_lookup()];
    // Give both callers time to pass the fast-path check and queue on the
    // writer's lock. Nothing observable marks that, so this settles rather
    // than proves it; the test passes whichever way they arrive, and a
    // mutation run that restores the old lock removal shows it discriminates.
    sleep(Duration::from_millis(500)).await;
    GATE.release(1);
    let failed = join_bounded(failing)
        .await
        .expect_err("injected rename failure");
    assert!(format!("{failed:?}").contains("executable-variant rename failed"));

    // One old waiter takes over and holds in its own rename. A newcomer must
    // queue behind it rather than start a second writer.
    GATE.wait_entered(2).await?;
    let mut newcomer = spawn_lookup();
    if let Ok(early) = tokio::time::timeout(Duration::from_secs(2), &mut newcomer).await {
        panic!("newcomer finished while an old waiter was writing: {early:?}");
    }
    // Witness that nobody else wrote alongside the old waiter: another writer
    // would by now have reached its own (held) rename.
    assert_eq!(
        GATE.entered(),
        2,
        "a second writer started alongside the old waiter"
    );
    GATE.release(2);

    let variant = join_bounded(newcomer).await?;
    for waiter in waiters {
        assert_eq!(join_bounded(waiter).await?, variant);
    }
    assert_eq!(
        GATE.entered(),
        2,
        "one failed and one successful writer only"
    );
    assert_eq!(read_file_contents(&variant).await?, VALUE1.as_bytes());
    assert_eq!(
        executable_dir_entries(&content_path)?,
        vec![digest.to_string()]
    );
    Ok(())
}

/// A store whose `.exec` directory cannot be cleared must still start and
/// serve ordinary CAS reads. It must not, however, trust an executable variant
/// left behind by an earlier process: that file may be stale or torn after an
/// unclean shutdown, so the executable hardlink fast path stays disabled until
/// the directory can be wiped on a later writable startup.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn read_only_executable_dir_preserves_cas_reads_without_reusing_variants() -> Result<(), Error>
{
    use std::os::unix::fs::PermissionsExt;

    struct RestoreWritable(String);

    impl Drop for RestoreWritable {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755))
                .expect("restore executable digest directory permissions");
        }
    }

    drop_all_fs_read_caps()?;

    let content_path = make_temp_path("content_path_read_only_exec");
    let temp_path = make_temp_path("temp_path_read_only_exec");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let spec = FilesystemSpec {
        content_path: content_path.clone(),
        temp_path,
        ..Default::default()
    };

    {
        let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        store.update_oneshot(digest, VALUE1.into()).await?;
        store.get_executable_source(&digest).await?;
    }

    let executable_digest_dir = format!("{content_path}.exec/{DIGEST_FOLDER_V2}");
    fs::set_permissions(
        &executable_digest_dir,
        std::fs::Permissions::from_mode(0o555),
    )
    .await?;
    let _restore_permissions = RestoreWritable(executable_digest_dir);

    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes(),
        "read-only executable cleanup must not prevent ordinary CAS reads"
    );
    debug!("Reading executable source for {digest:?}");
    let res = store.get_executable_source(&digest).await;
    debug!("Executable source result is {res:?}");
    let err = res.expect_err("a surviving executable variant must not be trusted");
    assert_eq!(err.code, Code::FailedPrecondition);

    Ok(())
}

/// Regression test for #2474: the `.exec` variant directory was never
/// registered in `evicting_map`, so it was invisible to `max_bytes` and only
/// ever cleared by the startup `remove_dir_all` — growing without bound at
/// runtime. Evicting a digest from the primary CAS must also delete its
/// `.exec` sibling, bounding total `.exec` disk use to the primary store's
/// own eviction policy instead of letting it grow forever.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn evicting_digest_deletes_its_executable_variant() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, VALUE2.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            // A blob and its executable variant; the second blob evicts the first.
            eviction_policy: holds_small_files(2),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;

    let variant_path = OsString::from(format!("{content_path}.exec/{DIGEST_FOLDER_V2}/{digest1}"));
    store.get_executable_source(&digest1).await?;
    fs::metadata(&variant_path)
        .await
        .err_tip(|| "Executable variant should exist right after creation")?;

    // max_count: 1 means inserting a second digest evicts the first from the
    // primary evicting_map, which must also delete digest1's `.exec` sibling.
    store.update_oneshot(digest2, VALUE2.into()).await?;
    // The eviction's cleanup runs on the store's retirement drain, after the
    // write has returned; checking before it settles raced it (this test
    // failed two runs in three on the unchanged code).
    store.retirement_settled_for_test().await;

    let err = fs::metadata(&variant_path)
        .await
        .expect_err("Executable variant must be deleted when its digest is evicted");
    assert_eq!(
        err.code,
        Code::NotFound,
        "Expected the executable variant to be gone, got: {err:?}"
    );

    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn publishing_an_executable_variant_evicts_for_its_allocated_bytes() -> Result<(), Error> {
    // Two small blobs and one small variant fill it.
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: holds_small_files(2),
        ..Default::default()
    })
    .await?;
    let older = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let tool = DigestInfo::try_new(HASH2, VALUE2.len())?;
    store.update_oneshot(older, VALUE1.into()).await?;
    store.update_oneshot(tool, VALUE2.into()).await?;
    store.lease_digest(&tool);
    let executable = store.get_executable_source(&tool).await.map(ExecutableSource::into_path)?;
    assert_eq!(store.has(older).await?, None);
    assert_eq!(store.has(tool).await?, Some(VALUE2.len() as u64));
    assert_eq!(
        store.get_executable_source(&tool).await.map(ExecutableSource::into_path)?,
        executable
    );
    store.release_digests(&[tool]).await;
    assert_eq!(store.has(tool).await?, Some(VALUE2.len() as u64));
    Ok(())
}

/// The warm variant path never consults the eviction index, so a toolchain
/// binary that every action hardlinks from its variant looked idle to the LRU
/// and was evicted first when the store filled, taking its variant with it
/// mid-batch. A variant hit must count as a use of the blob.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn executable_variant_hit_refreshes_blob_recency() -> Result<(), Error> {
    const HASH3: &str = "0123456789abcdef000000000000000000030000000000000123456789abcdef";
    const VALUE3: &str = "5555555555";
    let content_path = make_temp_path("content_path");
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, VALUE2.len())?;
    let digest3 = DigestInfo::try_new(HASH3, VALUE3.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            // Two blobs and one executable variant; the third blob evicts one.
            eviction_policy: holds_small_files(3),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;
    store.get_executable_source(&digest1).await?;
    store.update_oneshot(digest2, VALUE2.into()).await?;

    // digest1 is the older entry, but its variant is used again here.
    let sources = store.get_executable_sources(&[digest1]).await;
    assert_eq!(sources.len(), 1);
    let variant_path = OsString::from(format!("{content_path}.exec/{DIGEST_FOLDER_V2}/{digest1}"));
    assert_eq!(
        sources.into_iter().next().unwrap()?,
        ExecutableSource::Shared(variant_path.clone())
    );

    // The third insert evicts one entry; it must be the one not used since.
    store.update_oneshot(digest3, VALUE3.into()).await?;
    assert!(
        store.has(digest1).await?.is_some(),
        "the blob behind a used variant must stay resident"
    );
    assert!(
        store.has(digest2).await?.is_none(),
        "the entry not used since must be the one evicted"
    );
    fs::metadata(&variant_path)
        .await
        .err_tip(|| "the used variant must survive the eviction")?;
    Ok(())
}

/// A variant left on disk after its blob dropped out of the index is not a
/// hit: handing it out would keep an untracked file in use for good. It is a
/// miss, so the caller fills the fast store again and the blob is indexed.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn orphaned_executable_variant_is_a_miss() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        })
        .await?,
    );
    // The variant without its blob, as a deletion that never ran leaves it.
    let variant_path = format!("{content_path}.exec/{DIGEST_FOLDER_V2}/{digest}");
    fs::create_dir_all(format!("{content_path}.exec/{DIGEST_FOLDER_V2}")).await?;
    std::fs::write(&variant_path, VALUE1)?;

    let sources = store.get_executable_sources(&[digest]).await;
    assert_eq!(sources.len(), 1);
    let err = sources
        .into_iter()
        .next()
        .unwrap()
        .expect_err("an orphaned variant must not be handed out");
    assert_eq!(err.code, Code::NotFound, "{err:?}");
    Ok(())
}

/// Waits until `store`'s map has no entries: a removal has taken its entry
/// out, and its callbacks may still be waiting.
#[cfg(target_family = "unix")]
async fn wait_until_map_empty(store: &FilesystemStore<FileEntryImpl>) -> Result<(), Error> {
    let evicting_map = store.get_evicting_map();
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while evicting_map.len_for_test() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| {
        make_err!(
            Code::DeadlineExceeded,
            "the removal never took its entry out"
        )
    })
}

/// Starts removing `digest`'s only generation while an earlier retirement
/// holds the store's retirement admission, and returns once the entry is out
/// of the map: its executable-variant cleanup is now waiting for admission.
#[cfg(target_family = "unix")]
async fn start_delayed_removal(
    store: &Arc<FilesystemStore<FileEntryImpl>>,
    digest: DigestInfo,
) -> Result<
    (
        Vec<tokio::sync::OwnedSemaphorePermit>,
        tokio::task::JoinHandle<bool>,
    ),
    Error,
> {
    let admission = store.hold_retirement_admission_for_test().await;
    let removal = background_spawn!("delayed_removal", {
        let evicting_map = store.get_evicting_map();
        async move { evicting_map.remove(&StoreKey::Digest(digest)).await }
    });
    wait_until_map_empty(store).await?;
    assert!(
        !removal.is_finished(),
        "the removal's cleanup must be waiting"
    );
    Ok((admission, removal))
}

/// Hardlinks `variant` the way a worker materializes an executable input, and
/// checks the link's bytes and mode.
#[cfg(target_family = "unix")]
async fn hardlink_executable_input(variant: &OsStr, input: &str) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::hard_link(variant, input).err_tip(|| "Hardlinking the executable variant")?;
    assert_eq!(
        read_file_contents(OsStr::new(input)).await?,
        VALUE1.as_bytes()
    );
    let mode = std::fs::metadata(input)?.permissions().mode();
    assert_eq!(mode & 0o777, 0o555, "executable input must be 0o555");
    Ok(())
}

/// A removal's variant cleanup can wait for retirement admission long after
/// its entry left the map. Meanwhile a worker may lease the digest, upload it
/// again and resolve its executable variant (creating one, or finding one the
/// old generation left). The old cleanup must not delete the variant the
/// resident, leased generation's worker is about to hardlink.
#[cfg(target_family = "unix")]
async fn check_delayed_old_removal_keeps_new_generations_variant(
    old_generation_had_variant: bool,
) -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    if old_generation_had_variant {
        store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    }
    let (admission, removal) = start_delayed_removal(&store, digest).await?;

    store.lease_digest(&digest);
    store.update_oneshot(digest, VALUE1.into()).await?;
    let resolve = background_spawn!("resolve_new_generations_variant", {
        let store = store.clone();
        async move { store.get_executable_source(&digest).await.map(ExecutableSource::into_path) }
    });
    // Admit the old cleanup only once the worker has resolved its variant, or
    // is queued for the variant lease behind someone holding it (the old
    // cleanup is the only other claimant).
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while !resolve.is_finished() && store.executable_variant_lease_claims_for_test(&digest) < 2
        {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the worker neither resolved its variant nor queued for it");
    drop(admission);
    assert!(join_bounded(removal).await);
    let variant = join_bounded(resolve).await?;

    assert!(
        store
            .get_evicting_map()
            .is_resident(&StoreKey::Digest(digest)),
        "the new, leased generation stays resident"
    );
    hardlink_executable_input(&variant, &format!("{content_path}-input")).await?;
    store.release_digests(&[digest]).await;
    Ok(())
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn delayed_old_removal_keeps_variant_created_for_new_generation() -> Result<(), Error> {
    check_delayed_old_removal_keeps_new_generations_variant(false).await
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn delayed_old_removal_keeps_variant_reused_by_new_generation() -> Result<(), Error> {
    check_delayed_old_removal_keeps_new_generations_variant(true).await
}

/// A variant whose digest is not resident again when its delayed cleanup is
/// admitted is still deleted.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn delayed_removal_deletes_variant_of_digest_not_resident() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let variant = store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    let (admission, removal) = start_delayed_removal(&store, digest).await?;
    drop(admission);
    assert!(join_bounded(removal).await);
    assert!(
        !Path::new(&variant).exists(),
        "the variant of a digest no longer resident must be deleted"
    );
    assert_eq!(executable_dir_entries(&content_path)?, Vec::<String>::new());
    Ok(())
}

/// Cancelling a removal while its variant cleanup waits for admission deletes
/// nothing and leaves the digest's variant lease free: a later generation
/// resolves the variant at once, and that generation's removal deletes it.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn cancelled_delayed_removal_leaves_variant_lease_free() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let variant = store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    let (admission, removal) = start_delayed_removal(&store, digest).await?;
    removal.abort();
    let cancelled = tokio::time::timeout(TASK_JOIN_LIMIT, removal)
        .await
        .expect("cancelled removal did not finish within TASK_JOIN_LIMIT");
    assert!(cancelled.is_err_and(|e| e.is_cancelled()));
    drop(admission);

    store.update_oneshot(digest, VALUE1.into()).await?;
    let resolved = tokio::time::timeout(
        Duration::from_secs(2),
        async { store.get_executable_source(&digest).await.map(ExecutableSource::into_path) },
    )
    .await
    .expect("the cancelled cleanup must not leave the variant lease held")?;
    assert_eq!(resolved, variant);
    hardlink_executable_input(&resolved, &format!("{content_path}-input")).await?;

    assert!(
        store
            .get_evicting_map()
            .remove(&StoreKey::Digest(digest))
            .await
    );
    assert!(!Path::new(&variant).exists());
    Ok(())
}

/// A remove callback that holds the cleanup of every entry removed after
/// `key` in the same removal: removals run their entries' callbacks one at a
/// time, so while this waits, a later entry's executable-variant cleanup has
/// not started and holds no variant lease.
#[cfg(target_family = "unix")]
#[derive(Debug)]
struct CleanupGate {
    key: DigestInfo,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

#[cfg(target_family = "unix")]
impl RemoveItemCallback for CleanupGate {
    fn callback<'a>(
        &'a self,
        store_key: StoreKey<'a>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if store_key != StoreKey::Digest(self.key) {
                return;
            }
            self.entered.add_permits(1);
            drop(self.release.acquire().await);
        })
    }
}

/// Which source a worker's executable lookup goes through.
#[cfg(target_family = "unix")]
#[derive(Clone, Copy, Debug)]
enum ExecutableLookup {
    /// [`FilesystemStore::get_executable_sources`], the worker's
    /// batched input-tree path.
    Batch,
    /// [`FilesystemStore::get_executable_source`].
    Single,
}

#[cfg(target_family = "unix")]
async fn lookup_executable(
    store: &FilesystemStore<FileEntryImpl>,
    lookup: ExecutableLookup,
    digest: DigestInfo,
) -> Result<OsString, Error> {
    match lookup {
        ExecutableLookup::Batch => store
            .get_executable_sources(&[digest])
            .await
            .into_iter()
            .map(|r| r.map(ExecutableSource::into_path))
            .collect::<Vec<_>>()
            .pop()
            .expect("one result per digest"),
        ExecutableLookup::Single => store.get_executable_source(&digest).await.map(ExecutableSource::into_path),
    }
}

/// Resolves `digest`'s executable source the way the worker's
/// `resolve_exec_files` does: a failed lookup means the blob is not resident,
/// so the worker populates the fast store (here, uploads it again) and
/// resolves once more. Returns the source and whether the first lookup
/// already accepted it.
#[cfg(target_family = "unix")]
async fn resolve_executable_like_worker(
    store: &FilesystemStore<FileEntryImpl>,
    lookup: ExecutableLookup,
    digest: DigestInfo,
    value: &'static str,
) -> Result<(OsString, bool), Error> {
    if let Ok(source) = lookup_executable(store, lookup, digest).await {
        return Ok((source, true));
    }
    store.update_oneshot(digest, value.into()).await?;
    let source = store
        .get_executable_source(&digest)
        .await
        .map(ExecutableSource::into_path)
        .err_tip(|| "Resolving executable variant after populating")?;
    Ok((source, false))
}

/// Where the digest's primary entry stands when the worker resolves its
/// executable source, after the digest's old removal has taken the entry out
/// but before that removal's variant cleanup has started.
#[cfg(target_family = "unix")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrimaryAtLookup {
    /// The worker's lease reserves the digest, but nothing put it back.
    ReservedAbsent,
    /// The worker leased the digest and uploaded it again.
    Reinserted,
}

/// An eviction takes `digest`'s entry out of the map, but its
/// executable-variant cleanup waits, before taking the variant lease, behind
/// an earlier entry's cleanup. A worker then leases the digest, resolves its
/// executable source and only later hardlinks it, after the old cleanup has
/// run. The hardlink must find the variant: a source the worker accepted is
/// one the old cleanup leaves in place.
#[cfg(target_family = "unix")]
async fn check_old_cleanup_before_variant_lease(
    lookup: ExecutableLookup,
    primary: PrimaryAtLookup,
) -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;

    const EARLIER: &str = "earlier-01";
    const EXECUTABLE: &str = "executable";
    const NEWCOMER: &str = "newcomer-entry";
    const EARLIER_HASH: &str = "0123456789abcdef000000000000000000030000000000000123456789abcdef";
    const NEWCOMER_HASH: &str = "0123456789abcdef000000000000000000040000000000000123456789abcdef";

    let content_path = make_temp_path("content_path");
    // Both primary blobs and the executable copy fit until the newcomer arrives.
    // Removing the earlier blob alone still leaves enough bytes to evict the executable.
    // Each file counts the floor, but the newcomer counts two.
    let probe = ScriptedProbe::lengths();
    probe.script(NEWCOMER.len() as u64, &[2 * MIN_FILE_DISK_BYTES]);
    let executable_bytes = 2 * MIN_FILE_DISK_BYTES;
    let newcomer_bytes = 2 * MIN_FILE_DISK_BYTES;
    let max_disk_bytes = MIN_FILE_DISK_BYTES + executable_bytes + 1;
    assert!(executable_bytes + newcomer_bytes >= max_disk_bytes);
    assert!(newcomer_bytes < max_disk_bytes);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: disk_bound(max_disk_bytes),
            ..Default::default()
        },
        probe,
    )
    .await?;
    let earlier = DigestInfo::try_new(EARLIER_HASH, EARLIER.len())?;
    let digest = DigestInfo::try_new(HASH1, EXECUTABLE.len())?;
    let newcomer = DigestInfo::try_new(NEWCOMER_HASH, NEWCOMER.len())?;
    let key = StoreKey::Digest(digest);

    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    store
        .clone()
        .register_remove_callback(Arc::new(CleanupGate {
            key: earlier,
            entered: entered.clone(),
            release: release.clone(),
        }))?;

    store.update_oneshot(earlier, EARLIER.into()).await?;
    store.update_oneshot(digest, EXECUTABLE.into()).await?;
    let variant = store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    assert!(Path::new(&variant).exists());

    assert!(
        store
            .get_evicting_map()
            .is_resident(&StoreKey::Digest(earlier))
    );
    assert!(store.get_evicting_map().is_resident(&key));

    let eviction = background_spawn!("evicting_insertion", {
        let store = store.clone();
        async move { store.update_oneshot(newcomer, NEWCOMER.into()).await }
    });
    drop(
        tokio::time::timeout(TASK_JOIN_LIMIT, entered.acquire())
            .await
            .expect("the eviction never reached the earlier entry's cleanup"),
    );
    assert!(!store.get_evicting_map().is_resident(&key));
    assert_eq!(
        store.executable_variant_lease_claims_for_test(&digest),
        0,
        "the old cleanup must not have taken the variant lease yet"
    );
    assert!(
        Path::new(&variant).exists(),
        "the old cleanup has deleted nothing yet"
    );

    store.lease_digest(&digest);
    if primary == PrimaryAtLookup::Reinserted {
        store.update_oneshot(digest, EXECUTABLE.into()).await?;
    }
    let (source, accepted_at_first_lookup) =
        resolve_executable_like_worker(&store, lookup, digest, EXECUTABLE).await?;
    assert_eq!(source, variant);
    info!(
        ?lookup,
        ?primary,
        accepted_at_first_lookup,
        "resolved executable source before the old cleanup ran"
    );

    // The old cleanup now runs to completion before the worker hardlinks.
    release.add_permits(1);
    join_bounded(eviction).await?;

    let input = format!("{content_path}-input");
    let linked = fs::hard_link(&source, &input).await;
    assert!(
        linked.is_ok(),
        "{lookup:?}/{primary:?}: the worker accepted {} at first lookup: \
         {accepted_at_first_lookup}, but the old cleanup deleted it: {linked:?}",
        Path::new(&source).display()
    );
    assert_eq!(
        read_file_contents(OsStr::new(&input)).await?,
        EXECUTABLE.as_bytes()
    );
    let mode = std::fs::metadata(&input)?.permissions().mode();
    assert_eq!(mode & 0o777, 0o555, "executable input must be 0o555");
    assert!(
        store.get_evicting_map().is_resident(&key),
        "the leased digest the worker linked from is resident"
    );
    store.release_digests(&[digest]).await;
    Ok(())
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn batch_lookup_of_reserved_absent_digest_survives_old_cleanup() -> Result<(), Error> {
    check_old_cleanup_before_variant_lease(ExecutableLookup::Batch, PrimaryAtLookup::ReservedAbsent)
        .await
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn single_lookup_of_reserved_absent_digest_survives_old_cleanup() -> Result<(), Error> {
    check_old_cleanup_before_variant_lease(
        ExecutableLookup::Single,
        PrimaryAtLookup::ReservedAbsent,
    )
    .await
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn batch_lookup_of_reinserted_digest_survives_old_cleanup() -> Result<(), Error> {
    check_old_cleanup_before_variant_lease(ExecutableLookup::Batch, PrimaryAtLookup::Reinserted)
        .await
}

#[cfg(target_family = "unix")]
#[nativelink_test]
async fn single_lookup_of_reinserted_digest_survives_old_cleanup() -> Result<(), Error> {
    check_old_cleanup_before_variant_lease(ExecutableLookup::Single, PrimaryAtLookup::Reinserted)
        .await
}

/// Control for the tests above: when the old cleanup already holds the
/// variant lease, a worker's lookup of the reserved but absent digest does not
/// take the warm path. It populates the digest, and the cleanup, admitted
/// afterwards, keeps the variant of the now-resident digest.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn lookup_of_reserved_absent_digest_waits_for_cleanup_holding_variant_lease()
-> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let variant = store.get_executable_source(&digest).await.map(ExecutableSource::into_path)?;
    let (admission, removal) = start_delayed_removal(&store, digest).await?;
    assert_eq!(store.executable_variant_lease_claims_for_test(&digest), 1);

    store.lease_digest(&digest);
    let first = store.get_executable_sources(&[digest]).await.into_iter().map(|r| r.map(ExecutableSource::into_path)).collect::<Vec<_>>();
    assert!(
        first[0].is_err(),
        "a digest whose variant lease is held is not a warm hit: {first:?}"
    );
    store.update_oneshot(digest, VALUE1.into()).await?;
    let resolve = background_spawn!("resolve_after_populate", {
        let store = store.clone();
        async move { store.get_executable_source(&digest).await.map(ExecutableSource::into_path) }
    });
    drop(admission);
    assert!(join_bounded(removal).await);
    let source = join_bounded(resolve).await?;
    assert_eq!(source, variant);
    hardlink_executable_input(&source, &format!("{content_path}-input")).await?;
    store.release_digests(&[digest]).await;
    Ok(())
}

/// The start of a thin 64-bit Mach-O file of `filetype`.
#[cfg(target_family = "unix")]
fn mach_o(filetype: u32) -> Bytes {
    let mut file: Vec<u8> = [0xfeed_facf_u32, 0x0100_000c, 0, filetype]
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect();
    file.resize(64, 0);
    file.into()
}

#[cfg(target_family = "unix")]
const MH_EXECUTE: u32 = 0x2;
#[cfg(target_os = "macos")]
const MH_DYLIB: u32 = 0x6;

/// On macOS a main executable's variant is kept apart from the shared ones and
/// handed out to be cloned, whether it is created, found by one digest or
/// found in a batch, while a library beside it stays shared.
#[cfg(target_os = "macos")]
#[nativelink_test]
async fn main_executable_variant_is_kept_apart_to_be_cloned() -> Result<(), Error> {
    use std::os::unix::fs::MetadataExt;

    let content_path = make_temp_path("content_path");
    let main_digest = DigestInfo::try_new(HASH1, 64)?;
    let dylib_digest = DigestInfo::try_new(HASH2, 64)?;
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        })
        .await?,
    );
    store
        .update_oneshot(main_digest, mach_o(MH_EXECUTE))
        .await?;
    store.update_oneshot(dylib_digest, mach_o(MH_DYLIB)).await?;

    let main = ExecutableSource::Private(OsString::from(format!(
        "{content_path}.exec/main/{main_digest}"
    )));
    let dylib = ExecutableSource::Shared(OsString::from(format!(
        "{content_path}.exec/{DIGEST_FOLDER_V2}/{dylib_digest}"
    )));
    assert_eq!(store.get_executable_source(&main_digest).await?, main);
    let meta = fs::metadata(main.path()).await?;
    assert_eq!(meta.mode() & 0o777, 0o555);
    assert_eq!(read_file_contents(main.path()).await?, mach_o(MH_EXECUTE));

    assert_eq!(store.get_executable_source(&main_digest).await?, main);
    let sources: Vec<ExecutableSource> = store
        .get_executable_sources(&[main_digest, dylib_digest])
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
    assert_eq!(sources, [main.clone(), dylib]);
    assert_eq!(
        fs::metadata(main.path()).await?.ino(),
        meta.ino(),
        "a main-executable variant must be found again, not created again"
    );
    Ok(())
}

/// Where a variant is decides how it is materialized, so a main executable's
/// variant goes with its blob exactly as a shared one does: evicting the blob
/// deletes it, and one left without its blob is a miss.
#[cfg(target_os = "macos")]
#[nativelink_test]
async fn main_executable_variant_is_evicted_with_its_blob() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let main_digest = DigestInfo::try_new(HASH1, 64)?;
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            // A blob and its executable variant; the second blob evicts the first.
            eviction_policy: holds_small_files(2),
            ..Default::default()
        })
        .await?,
    );
    store
        .update_oneshot(main_digest, mach_o(MH_EXECUTE))
        .await?;
    let variant_path = store
        .get_executable_source(&main_digest)
        .await?
        .path()
        .to_owned();

    store
        .update_oneshot(DigestInfo::try_new(HASH2, VALUE2.len())?, VALUE2.into())
        .await?;
    let err = fs::metadata(&variant_path)
        .await
        .expect_err("evicting the blob must delete its main-executable variant");
    assert_eq!(err.code, Code::NotFound, "{err:?}");

    std::fs::write(&variant_path, mach_o(MH_EXECUTE))?;
    let sources = store.get_executable_sources(&[main_digest]).await;
    let err = sources
        .into_iter()
        .next()
        .unwrap()
        .expect_err("an orphaned main-executable variant must not be handed out");
    assert_eq!(err.code, Code::NotFound, "{err:?}");
    Ok(())
}

/// Only dyld resolves `@executable_path` through the inode's name, so other
/// systems keep sharing every variant.
#[cfg(all(target_family = "unix", not(target_os = "macos")))]
#[nativelink_test]
async fn main_executable_variant_is_shared_off_macos() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let digest = DigestInfo::try_new(HASH1, 64)?;
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, mach_o(MH_EXECUTE)).await?;

    assert_eq!(
        store.get_executable_source(&digest).await?,
        ExecutableSource::Shared(OsString::from(format!(
            "{content_path}.exec/{DIGEST_FOLDER_V2}/{digest}"
        )))
    );
    Ok(())
}

#[nativelink_test]
async fn streamed_updates_preserve_bytes_across_write_boundaries() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    const MIB: usize = 1024 * 1024;
    for (size, chunk_size) in [(4096, 127), (2 * MIB, 8191), (3 * MIB + 17, MIB + 13)] {
        let data = Bytes::from(make_random_data(size));
        let digest = DigestInfo::try_new(HASH1, size)?;
        let (mut tx, rx) = make_buf_channel_pair();
        let ((), written) = tokio::try_join!(
            async {
                for chunk in data.chunks(chunk_size) {
                    tx.send(Bytes::copy_from_slice(chunk)).await?;
                }
                tx.send_eof()
            },
            store.update(digest, rx, UploadSizeInfo::ExactSize(size as u64))
        )?;
        assert_eq!(written, size as u64);
        assert_eq!(store.get_part_unchunked(digest, 0, None).await?, data);
    }
    Ok(())
}

/// This test simulates a full disk without needing one. It writes past the `RLIMIT_FSIZE`
/// cap, thus failing with `EFBIG`, which tokio defers exactly like `ENOSPC`. The
/// [`SIGXFSZ`](`libc::SIGXFSZ`) signal must be ignored or the kernel will kill the process
/// instead of failing the write.
/// Run this case alone in a child because both the signal handler and limit
/// affect every thread in the process.
#[cfg(unix)]
#[nativelink_test]
async fn deferred_write_error_does_not_emplace_truncated_file() -> Result<(), Error> {
    use rlimit::Resource;

    const CHILD: &str = "NATIVELINK_FSIZE_TEST_CHILD";
    const DONE: &str = "deferred write assertions passed";
    if std::env::var_os(CHILD).is_none() {
        let output = tokio::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "deferred_write_error_does_not_emplace_truncated_file",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .await?;
        // An exact filter matching zero tests also exits successfully.
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains(DONE),
            "{output:?}"
        );
        return Ok(());
    }

    const FILE_SIZE_LIMIT: u64 = 1024 * 1024;

    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let data = vec![0u8; 2 * 1024 * 1024]; // 2MiB
    let digest = DigestInfo::try_new(&"aa".repeat(32), data.len())?;

    // The first piece fits, the second fails, and the third write must
    // surface the deferred error before finalization.
    let (mut tx, rx) = make_buf_channel_pair();
    let size = 3 * 1024 * 1024;
    let streamed_digest = DigestInfo::try_new(HASH2, size)?;
    tx.send(Bytes::from(vec![0; size])).await?;
    tx.send_eof()?;

    // SAFETY: Only this test runs in the child, and SIG_IGN installs no callback.
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    let (old_soft, hard) = Resource::FSIZE.get()?;
    Resource::FSIZE.set(FILE_SIZE_LIMIT, hard)?;

    let result = store.update_oneshot(digest, data.into()).await;
    let streamed = store
        .update(streamed_digest, rx, UploadSizeInfo::ExactSize(size as u64))
        .await;
    Resource::FSIZE.set(old_soft, hard)?;

    let error = streamed.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Failed to write data into filesystem store"),
        "{error}"
    );
    assert!(result.is_err(), "deferred write error must surface");

    // No file may reach the content path.
    check_storage_dir_empty(&content_path).await?;
    println!("{DONE}");
    Ok(())
}

async fn setup_store_for_duplicates()
-> Result<(DigestInfo, Pin<Box<Arc<FilesystemStore>>>), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;

    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, VALUE1.into()).await?;
    Ok((digest, store))
}

#[nativelink_test]
async fn duplicate_uploads_and_reads_share_the_resident_path() -> Result<(), Error> {
    let (digest, store) = setup_store_for_duplicates().await?;
    let resident = store.get_file_entry_for_digest(&digest).await?;
    // Keep a reader in the open step for the whole burst.
    // An exclusive duplicate check cannot finish until this guard drops.
    let held = resident.get_encoded_file_path().read().await;
    let store = &store;
    // Sixteen pairs exercise contention without exhausting the test process's file permits.
    let pairs = (0..16).map(|_| async move {
        let ((), bytes) = tokio::try_join!(
            store.update_oneshot(digest, VALUE1.into()),
            store.get_part_unchunked(digest, 0, None),
        )?;
        assert_eq!(bytes, Bytes::from_static(VALUE1.as_bytes()));
        Ok::<(), Error>(())
    });
    tokio::time::timeout(TASK_JOIN_LIMIT, futures::future::try_join_all(pairs))
        .await
        .expect("duplicates and reads must finish while the resident path is shared")?;
    drop(held);
    assert!(Arc::ptr_eq(&resident, &store.get_file_entry_for_digest(&digest).await?));
    Ok(())
}

#[nativelink_test]
async fn duplicate_upload_of_same_entry() -> Result<(), Error> {
    let (digest, store) = setup_store_for_duplicates().await?;

    let entry = store.get_file_entry_for_digest(&digest).await?;

    assert!(
        check_duplicate_files(&store.get_evicting_map(), &StoreKey::Digest(digest), &entry).await?,
        "Expected duplicate"
    );
    assert!(logs_contain(
        "Tried to check duplicate of an entry we already have!"
    ));
    Ok(())
}

#[nativelink_test]
async fn detect_duplicate_upload_different_size() -> Result<(), Error> {
    let (digest, store) = setup_store_for_duplicates().await?;

    let key = &StoreKey::Digest(digest);
    let temp_key = make_temp_key(key);
    let (entry, _temp_file, _temp_full_path) = store.make_temp_file(temp_key).await?;

    assert!(
        !check_duplicate_files(&store.get_evicting_map(), key, &Arc::new(entry)).await?,
        "Expected non-duplicate"
    );
    assert!(logs_contain(
        "Different data sizes, so non-duplicate entry_data_size=0 existing_data_size=10"
    ));
    Ok(())
}

#[nativelink_test]
async fn detect_duplicate_upload() -> Result<(), Error> {
    let (digest, store) = setup_store_for_duplicates().await?;

    let key = &StoreKey::Digest(digest);
    let temp_key = make_temp_key(key);
    let (mut entry, mut temp_file, temp_full_path) = store.make_temp_file(temp_key).await?;
    info!(?temp_full_path, "Temp full path");
    let mut data = Bytes::from_static(VALUE1.as_bytes());
    temp_file.write_all_buf(&mut data).await?;
    temp_file.flush().await?;
    *entry.data_size_mut() = 10;

    let arc_entry = Arc::new(entry);
    assert!(
        check_duplicate_files(&store.get_evicting_map(), key, &arc_entry).await?,
        "Expected duplicate"
    );
    assert!(logs_contain(
        "Identical files, so don't need to edit, skipping emplace"
    ));
    // Keep it alive until here to avoid early drop and delete, which breaks the test
    drop(arc_entry);
    Ok(())
}

#[nativelink_test]
async fn detect_same_key_different_contents() -> Result<(), Error> {
    let (digest, store) = setup_store_for_duplicates().await?;

    let key = &StoreKey::Digest(digest);
    let temp_key = make_temp_key(key);
    let (mut entry, mut temp_file, _temp_full_path) = store.make_temp_file(temp_key).await?;
    let mut data = Bytes::from_static(VALUE2.as_bytes());
    temp_file.write_all_buf(&mut data).await?;
    temp_file.flush().await?;
    *entry.data_size_mut() = 10;

    assert!(
        !check_duplicate_files(&store.get_evicting_map(), key, &Arc::new(entry)).await?,
        "Expected non-duplicate"
    );
    assert!(logs_contain("Files are different, so non-duplicate"));
    Ok(())
}

/// An upload must repair a stale index entry instead of failing the duplicate
/// comparison with ENOENT. Cover both digest and arbitrary string keys.
#[nativelink_test]
async fn upload_self_heals_map_disk_divergence() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    for key in [
        StoreKey::Digest(DigestInfo::try_new(HASH1, VALUE1.len())?),
        StoreKey::new_str("upload-with-missing-file-123"),
    ] {
        store.update_oneshot(key.borrow(), VALUE1.into()).await?;
        let stale_entry = store.get_evicting_map().get(&key).await.unwrap();
        stale_entry
            .get_file_path_locked(|path| async move { fs::remove_file(path).await })
            .await?;
        assert_eq!(store.has(key.borrow()).await?, Some(VALUE1.len() as u64));

        store.update_oneshot(key.borrow(), VALUE1.into()).await?;
        let replacement = store.get_evicting_map().get(&key).await.unwrap();
        assert!(!Arc::ptr_eq(&stale_entry, &replacement));
        assert_eq!(
            store.get_part_unchunked(key, 0, None).await?,
            VALUE1.as_bytes(),
        );
    }
    assert!(logs_contain("Map/disk divergence in check_duplicate_files"));
    Ok(())
}

#[nativelink_test]
async fn stale_read_does_not_remove_replacement_upload() -> Result<(), Error> {
    static READ_FAILED: Semaphore = Semaphore::const_new(0);
    static RESUME_READ: Semaphore = Semaphore::const_new(0);

    struct GatedReadHooks;
    impl FileEntryHooks for GatedReadHooks {
        async fn on_read_error() {
            READ_FAILED.add_permits(1);
            RESUME_READ.acquire().await.unwrap().forget();
        }
    }

    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let store = FilesystemStore::<TestFileEntry<GatedReadHooks>>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    store
        .get_file_entry_for_digest(&digest)
        .await?
        .get_file_path_locked(|path| async move { fs::remove_file(path).await })
        .await?;
    let reading_store = store.clone();
    let read = spawn!("stale_read", async move {
        reading_store.get_part_unchunked(digest, 0, None).await
    });
    tokio::time::timeout(Duration::from_secs(5), READ_FAILED.acquire())
        .await
        .expect("read never reached the missing file")
        .unwrap()
        .forget();

    store.update_oneshot(digest, VALUE1.into()).await?;
    let replacement = store.get_file_entry_for_digest(&digest).await?;
    RESUME_READ.add_permits(1);
    assert_eq!(read.await.unwrap().unwrap_err().code, Code::NotFound);
    assert!(Arc::ptr_eq(
        &replacement,
        &store.get_file_entry_for_digest(&digest).await?,
    ));
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes(),
    );
    Ok(())
}

#[nativelink_test]
async fn duplicate_comparison_checks_every_byte_and_empty_files() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let key = StoreKey::new_str("duplicate-boundaries");
    // The old loop underflowed for empty files and skipped the last byte for
    // files whose length was one more than a full comparison chunk.
    for size in [0, 1, 16 * 1024 + 1] {
        let original = Bytes::from(vec![b'a'; size]);
        store.update_oneshot(key.borrow(), original.clone()).await?;
        store.update_oneshot(key.borrow(), original.clone()).await?;
        let mut replacement = original.to_vec();
        if let Some(last) = replacement.last_mut() {
            *last = b'b';
        }
        let replacement = Bytes::from(replacement);
        store
            .update_oneshot(key.borrow(), replacement.clone())
            .await?;
        assert_eq!(
            store.get_part_unchunked(key.borrow(), 0, None).await?,
            replacement
        );
    }
    Ok(())
}

#[nativelink_test]
async fn failed_publish_preserves_previous_generation() -> Result<(), Error> {
    static FAIL_RENAME: AtomicBool = AtomicBool::new(false);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        if FAIL_RENAME.load(Ordering::Acquire) {
            return Err(std::io::Error::other("publish blocked by test"));
        }
        std::fs::rename(from, to)
    }

    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let key = StoreKey::new_str("replace-me");
    store.update_oneshot(key.borrow(), VALUE1.into()).await?;
    FAIL_RENAME.store(true, Ordering::Release);
    assert!(
        store
            .update_oneshot(key.borrow(), VALUE2.into())
            .await
            .is_err()
    );
    assert_eq!(
        store.get_part_unchunked(key, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

#[nativelink_test]
async fn older_upload_finishing_last_does_not_replace_newer_generation() -> Result<(), Error> {
    static STARTED: Semaphore = Semaphore::const_new(0);
    struct StartedHooks;
    impl FileEntryHooks for StartedHooks {
        async fn on_make_and_open(_path: &EncodedFilePath) -> Result<(), Error> {
            STARTED.add_permits(1);
            Ok(())
        }
    }

    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<TestFileEntry<StartedHooks>>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let (mut tx, rx) = make_buf_channel_pair();
    let older_store = store.clone();
    let upload = spawn!("older_upload", async move {
        older_store
            .update("key", rx, UploadSizeInfo::ExactSize(VALUE1.len() as u64))
            .await
    });
    tx.send(VALUE1.into()).await?;
    tokio::time::timeout(Duration::from_secs(5), STARTED.acquire())
        .await
        .expect("first upload never started")
        .unwrap()
        .forget();
    store.update_oneshot("key", VALUE2.into()).await?;
    tx.send_eof()?;
    upload.await.unwrap()?;
    assert_eq!(
        store.get_part_unchunked("key", 0, None).await?,
        VALUE2.as_bytes()
    );
    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?,
        vec!["key-2"],
        "the rejected generation must be retired from the content directory",
    );
    Ok(())
}

// Drop root capabilities to read all files so we can write tests about permissions
#[cfg(target_os = "linux")]
fn drop_all_fs_read_caps() -> Result<(), Error> {
    use caps::{CapSet, Capability};

    debug!(
        effective = ?caps::read(None, CapSet::Effective)?,
        permitted = ?caps::read(None, CapSet::Permitted)?,
        "Capabilities"
    );
    if caps::has_cap(None, CapSet::Permitted, Capability::CAP_DAC_READ_SEARCH)? {
        caps::drop(None, CapSet::Effective, Capability::CAP_DAC_READ_SEARCH)?;
    }
    if caps::has_cap(None, CapSet::Permitted, Capability::CAP_DAC_OVERRIDE)? {
        caps::drop(None, CapSet::Effective, Capability::CAP_DAC_OVERRIDE)?;
    }
    Ok(())
}

// There are no capabilities to drop off Linux; a non-root run already gets
// permission errors, which is all these tests need.
#[cfg(all(unix, not(target_os = "linux")))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "Keeps the Linux signature, which can fail"
)]
const fn drop_all_fs_read_caps() -> Result<(), Error> {
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn duplicate_comparison_propagates_permission_errors() -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;

    drop_all_fs_read_caps()?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    debug!("Did first update");
    let entry = store.get_file_entry_for_digest(&digest).await?;
    entry
        .get_file_path_locked(|path| async move {
            debug!("Locked down {path:?} permissions");
            let res = fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).await;
            debug!(
                "{path:?} permissions are now {:?}",
                fs::metadata(&path).await?.permissions()
            );
            res
        })
        .await?;
    let result = store.update_oneshot(digest, VALUE1.into()).await;
    debug!("Checked {digest}, got {result:?}");
    entry
        .get_file_path_locked(|path| async move {
            debug!("Opened up {path:?} permissions");
            let res = fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).await;
            debug!(
                "{path:?} permissions are now {:?}",
                fs::metadata(&path).await?.permissions()
            );
            res
        })
        .await?;
    assert_eq!(result.unwrap_err().code, Code::PermissionDenied);
    assert!(Arc::ptr_eq(
        &entry,
        &store.get_file_entry_for_digest(&digest).await?
    ));
    Ok(())
}

/// Map/disk divergence (map says present, file is gone) must surface as a
/// recoverable warn and remove the stale entry — not a fatal error.
#[nativelink_test]
async fn get_part_on_map_disk_divergence_warns_and_removes_entry() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, VALUE1.into()).await?;

    // Delete the backing file out from under the still-present map entry.
    let content_file = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    fs::remove_file(&content_file).await?;

    let err = store
        .get_part_unchunked(digest, 0, None)
        .await
        .expect_err("divergent read must fail");
    assert_eq!(
        err.code,
        Code::NotFound,
        "divergent read must surface NotFound"
    );

    assert!(
        logs_contain("Filesystem store map/disk divergence"),
        "divergence must be logged as a recoverable warn"
    );
    assert!(
        !logs_contain("process probably need restarted"),
        "stale fatal-sounding message must be gone"
    );
    assert_eq!(
        store.has(digest).await?,
        None,
        "stale entry must be removed from the map"
    );

    Ok(())
}

/// unref must be idempotent when the file is already gone: the entry is
/// marked Temp so a second unref early-returns instead of racing the
/// vanished path again.
#[nativelink_test]
async fn unref_is_idempotent_when_file_already_gone() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest, VALUE1.into()).await?;
    let file_entry = store.get_file_entry_for_digest(&digest).await?;

    let content_file = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    fs::remove_file(&content_file).await?;

    // First unref: rename hits ENOENT (benign) and flips the entry to Temp.
    file_entry.unref().await;
    // Second unref: must hit the Temp early-return, proving the flip stuck.
    file_entry.unref().await;

    assert!(
        logs_contain("File is already a temp file"),
        "second unref should early-return as a Temp file (idempotent)"
    );

    Ok(())
}

/// rename ENOENT is ambiguous: a missing temp directory must not be mistaken
/// for a vanished source. With the source still present, unref must warn and
/// leave the content file intact rather than flip to Temp and orphan it.
/// Only a file in the flat `d2` folder (written before the content directory
/// was sharded) is retired through the temp directory, so the test plants one.
#[nativelink_test]
async fn unref_does_not_orphan_content_file_when_temp_dir_missing() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let flat_dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    std::fs::create_dir_all(&flat_dir)?;
    std::fs::write(format!("{flat_dir}/{digest}-1"), VALUE1)?;
    let store = Box::pin(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: None,
            ..Default::default()
        })
        .await?,
    );
    let file_entry = store.get_file_entry_for_digest(&digest).await?;

    // Remove the temp dir so rename's destination parent is gone (ENOENT)
    // while the source content file is perfectly intact.
    fs::remove_dir_all(format!("{temp_path}/{DIGEST_FOLDER_V2}")).await?;

    file_entry.unref().await;

    assert!(
        logs_contain("Failed to rename file"),
        "missing temp dir (source present) must warn, not be treated as benign"
    );
    assert!(
        !logs_contain("treating as benign"),
        "an intact content file must not take the benign vanished-source path"
    );
    // The content file must still exist — not orphaned by a wrong Temp flip.
    let content_file = content_file_path(&content_path, &StoreKey::Digest(digest)).await?;
    assert_eq!(
        read_file_contents(&content_file).await?,
        VALUE1.as_bytes(),
        "content file must remain intact after a failed unref rename"
    );

    Ok(())
}

// Exercises the macOS flush coalescer's round machinery under a burst of
// concurrent uploads (on other platforms this is a plain concurrency smoke
// test). Two hundred small, independently durable blobs are used because each
// upload would otherwise issue its own multi-millisecond `F_FULLFSYNC` on
// macOS. The data volume is deliberately small so file I/O does not hide the
// synchronization behavior: every blob must complete and survive restart,
// while the device-wide barrier count must remain far below the blob count.
#[nativelink_test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_upload_burst_round_trip_test() -> Result<(), Error> {
    const NUM_BLOBS: u64 = 200;
    // Each in-flight upload holds its file and, on macOS, a duplicate
    // descriptor for `fsync`. Two hundred of those exceed the usual soft
    // limit of 256, so raise this process before the burst.
    #[cfg(unix)]
    {
        const OPEN_FILES: u64 = 4096;
        let limit = rlimit::increase_nofile_limit(OPEN_FILES)
            .err_tip(|| "Raising the open-file limit for the upload burst")?;
        if limit < OPEN_FILES {
            return Err(make_err!(
                Code::Internal,
                "open-file hard limit is {limit}; {NUM_BLOBS} concurrent uploads need {OPEN_FILES}"
            ));
        }
    }
    let content_path = make_temp_path("content_path_burst");
    let temp_path = make_temp_path("temp_path_burst");
    let spec = FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        eviction_policy: None,
        ..Default::default()
    };
    let make_digest = |i: u64| {
        let mut hash = [0u8; 32];
        hash[0] = 0xbb;
        hash[1..9].copy_from_slice(&i.to_le_bytes());
        DigestInfo::new(hash, 25)
    };
    {
        let filesystem_store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
        let store = Store::new(filesystem_store.clone());
        let mut handles = Vec::new();
        for i in 0..NUM_BLOBS {
            let store = store.clone();
            handles.push(tokio::spawn(async move {
                let content = format!("burst-content-{i:011}");
                store
                    .update_oneshot(make_digest(i), content.into_bytes().into())
                    .await
            }));
        }
        for handle in handles {
            handle.await.expect("upload task panicked")?;
        }
        #[cfg(target_os = "macos")]
        {
            let full_flush_count = filesystem_store
                .full_flush_count_for_test()
                .expect("writable test store must have a flush coalescer");
            assert!(
                full_flush_count > 0 && full_flush_count < NUM_BLOBS / 2,
                "{NUM_BLOBS} concurrent uploads should share device-wide barriers; observed {full_flush_count} F_FULLFSYNC rounds"
            );
        }
        for i in 0..NUM_BLOBS {
            assert_eq!(
                store.get_part_unchunked(make_digest(i), 0, None).await?,
                format!("burst-content-{i:011}").as_bytes(),
                "round trip failed for blob {i}"
            );
        }
    }
    // A fresh store over the same paths must find every published blob.
    let store = Store::new(FilesystemStore::<FileEntryImpl>::new(&spec).await?);
    for i in 0..NUM_BLOBS {
        assert_eq!(
            store.has(make_digest(i)).await?,
            Some(25),
            "blob {i} missing after restart"
        );
    }
    Ok(())
}

/// Regression test. Operations on the eviction map (add/removal) can run at different times
/// w.r.t. moving files on a filesystem. In the past, file names contained only the digest and size.
///
/// The following happened in past.
/// - An entry was evicted from the map. The removal fs task was scheduled.
/// - Meanwhile, a client reuploads the file. A new entry is added to the map, and the file is moved
///   into the cache on the filesystem.
/// - Now the fs removal task runs, removing the file on the filesystem, leaving an entry in the map.
///
/// This was mitigated by making file names unique using a generation counter.
#[nativelink_test]
async fn eviction_unref_blocked_in_the_drain_does_not_hold_the_writer() -> Result<(), Error> {
    // Before the retirement drain, the writer retired what its insertion
    // evicted and waited here; now it only queues that retirement.
    static ENTERED: Semaphore = Semaphore::const_new(0);
    static RELEASE: Semaphore = Semaphore::const_new(0);
    struct Hooks;
    impl FileEntryHooks for Hooks {
        async fn on_unref_async<Fe: FileEntry>(entry: &Fe) {
            if entry.content_len() == VALUE1.len() as u64 {
                ENTERED.add_permits(1);
                let permit = RELEASE.acquire().await.unwrap();
                permit.forget();
            }
        }
    }
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let other = "y".repeat(64);
    let digest2 = DigestInfo::try_new(HASH2, other.len())?;
    let store = Arc::new(
        FilesystemStore::<TestFileEntry<Hooks>>::new(&FilesystemSpec {
            content_path: make_temp_path("diagnostic-content"),
            temp_path: make_temp_path("diagnostic-temp"),
            eviction_policy: holds_small_files(1),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;
    let writer = store.clone();
    let task = tokio::spawn(async move { writer.update_oneshot(digest2, other.into()).await });
    tokio::time::timeout(Duration::from_secs(5), ENTERED.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the writer waited for the unref of the entry it evicted")
        .unwrap()?;
    assert_eq!(store.has(digest2).await?, Some(digest2.size_bytes()));
    assert_eq!(store.has(digest1).await?, None);
    assert!(store.retirement_accounting().draining);
    RELEASE.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), store.retirement_settled_for_test())
        .await
        .expect("the drain did not finish");
    Ok(())
}

#[nativelink_test]
async fn eviction_whose_entry_path_is_held_is_detached_from_the_drain() -> Result<(), Error> {
    static ENTERED: Semaphore = Semaphore::const_new(0);
    struct Hooks;
    impl FileEntryHooks for Hooks {
        async fn on_unref_async<Fe: FileEntry>(_entry: &Fe) {
            ENTERED.add_permits(1);
        }
    }
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let other = "z".repeat(64);
    let digest2 = DigestInfo::try_new(HASH2, other.len())?;
    let store = Arc::new(
        FilesystemStore::<TestFileEntry<Hooks>>::new(&FilesystemSpec {
            content_path: make_temp_path("diagnostic-lock-content"),
            temp_path: make_temp_path("diagnostic-lock-temp"),
            eviction_policy: holds_small_files(1),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;
    let entry = store.get_file_entry_for_digest(&digest1).await?;
    let held = entry.get_encoded_file_path().read().await;
    tokio::time::timeout(
        Duration::from_secs(5),
        store.update_oneshot(digest2, other.into()),
    )
    .await
    .expect("the writer waited for a reader of the entry it evicted")?;
    // The drain handed the held entry to a detached unref, which entered the
    // unref and now waits for the reader.
    tokio::time::timeout(Duration::from_secs(5), ENTERED.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let accounting = store.retirement_accounting();
            if !accounting.draining && accounting.queued_units == 0 {
                return accounting;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map(|accounting| assert_eq!(accounting.detached_in_flight, 1, "{accounting:?}"))
    .expect("the drain waited behind a reader");
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), store.retirement_settled_for_test())
        .await
        .expect("the detached unref did not finish");
    assert_eq!(store.retirement_accounting().detached_total, 1);
    assert_eq!(store.has(digest2).await?, Some(digest2.size_bytes()));
    Ok(())
}

#[nativelink_test]
async fn concurrent_evicting_writes_return_while_their_retirements_wait() -> Result<(), Error> {
    static ENTERED: Semaphore = Semaphore::const_new(0);
    static RELEASE: Semaphore = Semaphore::const_new(0);
    struct Hooks;
    impl FileEntryHooks for Hooks {
        async fn on_unref_async<Fe: FileEntry>(entry: &Fe) {
            ENTERED.add_permits(1);
            if entry.content_len() == 20 {
                RELEASE.acquire().await.unwrap().forget();
            }
        }
    }
    let first = DigestInfo::try_new(HASH1, 10)?;
    let second = DigestInfo::try_new(HASH2, 20)?;
    let third = DigestInfo::try_new("a".repeat(64).as_str(), 30)?;
    let fourth = DigestInfo::try_new("b".repeat(64).as_str(), 40)?;
    let store = Arc::new(
        FilesystemStore::<TestFileEntry<Hooks>>::new(&FilesystemSpec {
            content_path: make_temp_path("diagnostic-concurrent-content"),
            temp_path: make_temp_path("diagnostic-concurrent-temp"),
            eviction_policy: holds_small_files(2),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(first, "1".repeat(10).into()).await?;
    store.update_oneshot(second, "2".repeat(20).into()).await?;
    let entry = store.get_file_entry_for_digest(&first).await?;
    // Fetching first makes it MRU: touch second to ensure first is evicted first.
    store.get_file_entry_for_digest(&second).await?;
    let held = entry.get_encoded_file_path().read().await;
    // The first write evicts `first`, whose reader holds its path; the second
    // evicts `second`, whose unref blocks in the drain. Neither write waits.
    let writes = futures::future::try_join(
        {
            let store = store.clone();
            async move { store.update_oneshot(third, "3".repeat(30).into()).await }
        },
        {
            let store = store.clone();
            async move { store.update_oneshot(fourth, "4".repeat(40).into()).await }
        },
    );
    tokio::time::timeout(Duration::from_secs(5), writes)
        .await
        .expect("an evicting write waited for its retirement")?;
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), ENTERED.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    assert_eq!(store.has(third).await?, Some(30));
    assert_eq!(store.has(fourth).await?, Some(40));
    drop(held);
    RELEASE.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), store.retirement_settled_for_test())
        .await
        .expect("retirement did not finish");
    drop(entry);
    Ok(())
}

#[nativelink_test]
async fn stale_unref_must_not_delete_reuploaded_file() -> Result<(), Error> {
    static UNREF_GATE: Semaphore = Semaphore::const_new(0);

    struct GatedUnrefHooks;
    impl FileEntryHooks for GatedUnrefHooks {
        async fn on_unref_async<Fe: FileEntry>(entry: &Fe) {
            if entry.content_len() == VALUE1.len() as u64 {
                let _permit = UNREF_GATE
                    .acquire()
                    .await
                    .expect("unref gate closed unexpectedly");
            }
        }
    }

    // Sized apart from VALUE1 so the hook can tell the two unrefs apart.
    let other_value = "y".repeat(64);
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, other_value.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<TestFileEntry<GatedUnrefHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: holds_small_files(1),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;
    assert!(
        content_file_exists(&content_path, &StoreKey::Digest(digest1)).await?,
        "digest1 should be on disk after its upload"
    );

    // Evict digest1, suspending its unref before the rename.
    let evicting_store = store.clone();
    let eviction = spawn!("stale_unref_eviction", async move {
        evicting_store
            .update_oneshot(digest2, other_value.into())
            .await
    });
    while store.has(digest1).await?.is_some() {
        tokio::task::yield_now().await;
    }
    assert!(
        content_file_exists(&content_path, &StoreKey::Digest(digest1)).await?,
        "digest1's file should outlive its map entry until unref runs"
    );

    // The client sees the blob as missing and re-uploads it.
    store.update_oneshot(digest1, VALUE1.into()).await?;
    assert_eq!(
        store.has(digest1).await?,
        Some(VALUE1.len() as u64),
        "the re-uploaded blob should be resident"
    );
    assert_eq!(
        store.get_part_unchunked(digest1, 0, None).await?,
        VALUE1.as_bytes(),
        "the re-uploaded blob should be readable"
    );

    // Let the evicted entry finish its unref.
    UNREF_GATE.add_permits(1);
    eviction
        .await
        .expect("eviction task panicked")
        .err_tip(|| "Failed to insert digest2")?;

    assert!(
        content_file_exists(&content_path, &StoreKey::Digest(digest1)).await?,
        "stale cleanup deleted the re-uploaded file for {digest1}"
    );
    assert_eq!(
        store.get_part_unchunked(digest1, 0, None).await?,
        VALUE1.as_bytes(),
        "the re-uploaded blob should still be readable after the stale unref"
    );
    Ok(())
}

/// Control for [`stale_unref_must_not_delete_reuploaded_file`]: the same
/// evict-then-reupload sequence, with a difference that `unref()` is allowed to
/// finish before the reupload rather than after it.
#[nativelink_test]
async fn reupload_after_completed_unref_is_readable() -> Result<(), Error> {
    static UNREF_GATE: Semaphore = Semaphore::const_new(0);

    struct GatedUnrefHooks;
    impl FileEntryHooks for GatedUnrefHooks {
        async fn on_unref_async<Fe: FileEntry>(entry: &Fe) {
            if entry.content_len() == VALUE1.len() as u64 {
                let _permit = UNREF_GATE
                    .acquire()
                    .await
                    .expect("unref gate closed unexpectedly");
            }
        }
    }

    let other_value = "y".repeat(64);
    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, other_value.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");

    let store = Arc::new(
        FilesystemStore::<TestFileEntry<GatedUnrefHooks>>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: holds_small_files(1),
            ..Default::default()
        })
        .await?,
    );
    store.update_oneshot(digest1, VALUE1.into()).await?;

    // Same eviction, drained fully before the client re-uploads.
    let evicting_store = store.clone();
    let eviction = spawn!("completed_unref_eviction", async move {
        evicting_store
            .update_oneshot(digest2, other_value.into())
            .await
    });
    while store.has(digest1).await?.is_some() {
        tokio::task::yield_now().await;
    }
    UNREF_GATE.add_permits(1);
    eviction
        .await
        .expect("eviction task panicked")
        .err_tip(|| "Failed to insert digest2")?;

    // No stale unref is outstanding by the time this lands.
    store.update_oneshot(digest1, VALUE1.into()).await?;
    assert!(
        content_file_exists(&content_path, &StoreKey::Digest(digest1)).await?,
        "the re-uploaded file should be on disk for {digest1}"
    );
    assert_eq!(
        store.get_part_unchunked(digest1, 0, None).await?,
        VALUE1.as_bytes(),
        "the re-uploaded blob should be readable"
    );
    Ok(())
}

/// Legacy `s/` entries, one per way `-` can appear in an arbitrary string key.
const LEGACY_STR_ENTRIES: [(&str, &str); 4] = [
    ("foo", "no hyphen"),
    ("foo-bar", "embedded hyphen"),
    ("foo-1", "numeric suffix"),
    ("foo-bar-12345", "hyphens and a numeric suffix"),
];

#[nativelink_test]
async fn upgrade_from_v1_folders_stamps_generation_on_all_keys() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(format!("{content_path}/{STR_FOLDER_V1}")).await?;
    fs::create_dir_all(format!("{content_path}/{DIGEST_FOLDER_V1}")).await?;

    for (key, value) in LEGACY_STR_ENTRIES {
        std::fs::write(format!("{content_path}/{STR_FOLDER_V1}/{key}"), value)
            .err_tip(|| format!("writing legacy string entry {key}"))?;
    }
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    std::fs::write(
        format!("{content_path}/{DIGEST_FOLDER_V1}/{digest}"),
        VALUE1,
    )?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;

    assert_entries_readable(&store).await?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        Bytes::from(VALUE1),
        "the legacy digest entry should survive the upgrade"
    );

    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?,
        vec!["foo-0", "foo-1-0", "foo-bar-0", "foo-bar-12345-0"],
    );
    assert_eq!(
        list_file_names(&format!("{content_path}/{DIGEST_FOLDER_V2}")).await?,
        vec![format!("{digest}-0")],
    );
    for legacy_folder in [STR_FOLDER_V1, DIGEST_FOLDER_V1] {
        assert_eq!(
            list_file_names(&format!("{content_path}/{legacy_folder}")).await?,
            Vec::<String>::new(),
            "{legacy_folder} should be drained by a successful migration"
        );
    }

    Ok(())
}

/// The pre-Dec-2024 layout kept every blob directly under `content_path`, so
/// both migrations must run, in order.
#[nativelink_test]
async fn upgrade_from_flat_layout_moves_digests_then_stamps_generation() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(&content_path).await?;

    let digest1 = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let digest2 = DigestInfo::try_new(HASH2, VALUE2.len())?;
    std::fs::write(format!("{content_path}/{digest1}"), VALUE1)?;
    std::fs::write(format!("{content_path}/{digest2}"), VALUE2)?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;

    assert_eq!(
        store.get_part_unchunked(digest1, 0, None).await?,
        Bytes::from(VALUE1),
    );
    assert_eq!(
        store.get_part_unchunked(digest2, 0, None).await?,
        Bytes::from(VALUE2),
    );

    let mut expected = vec![format!("{digest1}-0"), format!("{digest2}-0")];
    expected.sort();
    assert_eq!(
        list_file_names(&format!("{content_path}/{DIGEST_FOLDER_V2}")).await?,
        expected,
    );

    Ok(())
}

#[nativelink_test]
async fn upgraded_layout_is_not_migrated_again_on_restart() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(format!("{content_path}/{STR_FOLDER_V1}")).await?;
    fs::create_dir_all(format!("{content_path}/{DIGEST_FOLDER_V1}")).await?;

    for (key, value) in LEGACY_STR_ENTRIES {
        std::fs::write(format!("{content_path}/{STR_FOLDER_V1}/{key}"), value)?;
    }
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    std::fs::write(
        format!("{content_path}/{DIGEST_FOLDER_V1}/{digest}"),
        VALUE1,
    )?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    assert_entries_readable(&store).await?;
    let after_upgrade = list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?;
    // Another test may keep a file open throughout these restarts.
    // Restarting this store must not wait for the process-wide counter.
    let unrelated_permit = fs::get_permit().await;
    drop(store);

    for restart in 1..=2 {
        let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            ..Default::default()
        })
        .await?;
        assert_entries_readable(&store)
            .await
            .err_tip(|| format!("after restart {restart}"))?;
        assert_eq!(
            store.get_part_unchunked(digest, 0, None).await?,
            Bytes::from(VALUE1),
        );
        assert_eq!(
            list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?,
            after_upgrade,
            "restart {restart} renamed already-migrated files"
        );
        assert_eq!(
            list_file_names(&format!("{content_path}/{DIGEST_FOLDER_V2}")).await?,
            vec![format!("{digest}-0")],
        );
        drop(store);
    }

    drop(unrelated_permit);
    Ok(())
}

#[nativelink_test]
async fn generations_assigned_after_upgrade_survive_restart() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(format!("{content_path}/{STR_FOLDER_V1}")).await?;
    std::fs::write(format!("{content_path}/{STR_FOLDER_V1}/foo-1"), "legacy")?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    store
        .update_oneshot(StoreKey::new_str("foo-1"), VALUE1.into())
        .await?;
    store
        .update_oneshot(StoreKey::new_str("bar"), VALUE2.into())
        .await?;
    drop(store);
    wait_for_no_open_files().await?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    assert_eq!(
        store
            .get_part_unchunked(StoreKey::new_str("foo-1"), 0, None)
            .await?,
        Bytes::from(VALUE1),
        "the rewritten entry should replace the migrated legacy one"
    );
    assert_eq!(
        store
            .get_part_unchunked(StoreKey::new_str("bar"), 0, None)
            .await?,
        Bytes::from(VALUE2),
    );
    assert_eq!(
        store.has(StoreKey::new_str("foo")).await?,
        None,
        "`foo-1` must never be read back as key `foo` with generation 1"
    );

    Ok(())
}

#[nativelink_test]
async fn startup_keeps_newest_generation_and_advances_counter() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let dir = format!("{content_path}/{STR_FOLDER_V2}");
    fs::create_dir_all(&dir).await?;
    // Simulate a crash with multiple generations left on disk. Use creation
    // order opposite to generation order to avoid depending on directory order.
    std::fs::write(format!("{dir}/key-100"), VALUE2)?;
    std::fs::write(format!("{dir}/key-3"), VALUE1)?;
    let spec = FilesystemSpec {
        content_path,
        temp_path,
        ..Default::default()
    };
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_eq!(
        store.get_part_unchunked("key", 0, None).await?,
        VALUE2.as_bytes()
    );
    assert_eq!(list_file_names(&dir).await?, vec!["key-100"]);
    store.update_oneshot("key", VALUE1.into()).await?;
    // `key-100` is retired by the store's retirement drain, after the write
    // has returned.
    store.retirement_settled_for_test().await;
    assert_eq!(list_file_names(&dir).await?, vec!["key-101"]);
    drop(store);
    wait_for_no_open_files().await?;
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    assert_eq!(
        store.get_part_unchunked("key", 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

#[nativelink_test]
async fn failed_flat_migration_remains_readable() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    fs::create_dir_all(&content_path).await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    std::fs::write(format!("{content_path}/{digest}"), VALUE1)?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path,
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        |_, _| Err(std::io::Error::other("migration blocked by test")),
    )
    .await?;
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

#[nativelink_test]
async fn replacing_unmigrated_entry_retires_legacy_file() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let legacy_dir = format!("{content_path}/{STR_FOLDER_V1}");
    fs::create_dir_all(&legacy_dir).await?;
    let legacy_file = format!("{legacy_dir}/key");
    std::fs::write(&legacy_file, VALUE1)?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path,
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        |from, to| {
            if from.to_string_lossy().ends_with("/s/key") {
                return Err(std::io::Error::other("migration blocked by test"));
            }
            std::fs::rename(from, to)
        },
    )
    .await?;
    store.update_oneshot("key", VALUE2.into()).await?;
    assert_eq!(
        store.get_part_unchunked("key", 0, None).await?,
        VALUE2.as_bytes()
    );
    // The displaced entry is retired after the write returns (see
    // `displacing_write_returns_while_retirement_is_held`), so its file goes
    // shortly after, not at once.
    tokio::time::timeout(Duration::from_secs(60), async {
        while Path::new(&legacy_file).exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retired legacy content must not reappear after restart");
    Ok(())
}

#[nativelink_test]
async fn partial_migration_stays_readable_and_retries_next_startup() -> Result<(), Error> {
    const STUCK_KEY: &str = "stuck";
    const MOVED_KEY: &str = "moved";
    static BLOCK_MIGRATION: AtomicBool = AtomicBool::new(true);

    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        if BLOCK_MIGRATION.load(Ordering::Acquire)
            && from
                .to_string_lossy()
                .ends_with(&format!("/{STR_FOLDER_V1}/{STUCK_KEY}"))
        {
            return Err(std::io::Error::other("migration blocked by test"));
        }
        std::fs::rename(from, to)
    }

    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    fs::create_dir_all(format!("{content_path}/{STR_FOLDER_V1}")).await?;
    std::fs::write(
        format!("{content_path}/{STR_FOLDER_V1}/{STUCK_KEY}"),
        VALUE1,
    )?;
    std::fs::write(
        format!("{content_path}/{STR_FOLDER_V1}/{MOVED_KEY}"),
        VALUE2,
    )?;

    let spec = FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    };

    let store =
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(&spec, rename_fn).await?;
    assert_eq!(
        store
            .get_part_unchunked(StoreKey::new_str(STUCK_KEY), 0, None)
            .await?,
        Bytes::from(VALUE1),
        "a file that failed to migrate must still be served from where it sits"
    );
    assert_eq!(
        store
            .get_part_unchunked(StoreKey::new_str(MOVED_KEY), 0, None)
            .await?,
        Bytes::from(VALUE2),
    );
    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V1}")).await?,
        vec![STUCK_KEY.to_string()],
    );
    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?,
        vec![format!("{MOVED_KEY}-0")],
    );
    drop(store);
    wait_for_no_open_files().await?;

    BLOCK_MIGRATION.store(false, Ordering::Release);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(&spec, rename_fn).await?;
    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V1}")).await?,
        Vec::<String>::new(),
        "the retry should drain the legacy folder"
    );
    assert_eq!(
        list_file_names(&format!("{content_path}/{STR_FOLDER_V2}")).await?,
        vec![format!("{MOVED_KEY}-0"), format!("{STUCK_KEY}-0")],
    );
    assert_eq!(
        store
            .get_part_unchunked(StoreKey::new_str(STUCK_KEY), 0, None)
            .await?,
        Bytes::from(VALUE1),
    );

    Ok(())
}

/// Invalid declared sizes must fail before duplicate detection can accept the
/// existing identical blob, and before finalization can publish a replacement.
#[nativelink_test]
async fn invalid_stream_size_does_not_accept_duplicate_or_replace_blob() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("stream_integrity_content"),
        temp_path: make_temp_path("stream_integrity_temp"),
        max_concurrent_writes: 1,
        ..Default::default()
    })
    .await?;
    let key = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(key, VALUE1.into()).await?;

    for value in [VALUE1, VALUE2] {
        for declared in [
            UploadSizeInfo::ExactSize(value.len() as u64 + 1),
            UploadSizeInfo::MaxSize(value.len() as u64 - 1),
        ] {
            let (mut tx, rx) = make_buf_channel_pair();
            let (sent, updated) = tokio::join!(
                async move {
                    tx.send(value.into()).await?;
                    tx.send_eof()
                },
                store.update(key, rx, declared)
            );
            sent?;
            assert_eq!(updated.unwrap_err().code, Code::InvalidArgument);
            assert_eq!(
                store.get_part_unchunked(key, 0, None).await?,
                VALUE1.as_bytes()
            );
        }
    }
    // Rejections must not consume the sole write permit or poison later writes.
    store.update_oneshot(key, VALUE2.into()).await?;
    assert_eq!(
        store.get_part_unchunked(key, 0, None).await?,
        VALUE2.as_bytes()
    );
    Ok(())
}

#[nativelink_test]
async fn incomplete_whole_file_does_not_replace_existing_blob() -> Result<(), Error> {
    let temp_path = make_temp_path("whole_file_integrity");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("whole_file_integrity_content"),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    let key = DigestInfo::try_new(HASH1, 78)?;
    let good = Bytes::from(vec![7; 78]);
    store.update_oneshot(key, good.clone()).await?;
    let path = OsString::from(format!("{temp_path}/incomplete"));
    let file = fs::create_file(&path).await?;
    let error = store
        .update_with_whole_file(key, path, file, UploadSizeInfo::ExactSize(78))
        .await
        .unwrap_err();
    assert_eq!(error.code, Code::InvalidArgument);
    assert_eq!(store.get_part_unchunked(key, 0, None).await?, good);
    Ok(())
}

/// Writes `value` through the streaming `update` entry point.
#[cfg(target_family = "unix")]
async fn stream_update(
    store: &FilesystemStore<FileEntryImpl>,
    digest: DigestInfo,
    value: &'static str,
) -> Result<u64, Error> {
    let (mut tx, rx) = make_buf_channel_pair();
    let (sent, updated) = tokio::join!(
        async move {
            tx.send(value.into()).await?;
            tx.send_eof()
        },
        store.update(digest, rx, UploadSizeInfo::ExactSize(value.len() as u64))
    );
    sent?;
    updated
}

/// Waits until no temporary file is left in the content shards. A failed
/// write removes its temporary file from a background task, so this polls,
/// within a bound.
async fn wait_for_empty_temp_dir(content_path: &str) -> Result<(), Error> {
    for _ in 0..1_000 {
        if shard_temp_files(content_path)?.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_millis(10)).await;
    }
    Err(make_err!(
        Code::DeadlineExceeded,
        "Temporary files remain under {content_path}: {:?}",
        shard_temp_files(content_path)?
    ))
}

/// `max_concurrent_writes` bounds each write's fsync and rename, so with a
/// limit of one a second write must not reach its rename until the first
/// write's rename has really finished. The rename runs in a task that
/// outlives a cancelled caller, so when `cancel_first` is set the first
/// caller is cancelled while its rename is held: that task, not the caller,
/// must keep the write permit.
#[cfg(target_family = "unix")]
async fn check_write_limit_spans_rename(
    gate: &'static RenameGate,
    rename_fn: fn(&OsStr, &OsStr) -> Result<(), std::io::Error>,
    cancel_first: bool,
) -> Result<(), Error> {
    let _release = ReleaseAllOnDrop(gate);
    let temp_path = make_temp_path("temp_path");
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            max_concurrent_writes: 1,
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let first_digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let second_digest = DigestInfo::try_new(HASH2, VALUE2.len())?;

    // The first write streams its data, takes the only permit and holds in
    // its rename.
    let first = background_spawn!("write_limit_first", {
        let store = store.clone();
        async move { stream_update(&store, first_digest, VALUE1).await }
    });
    gate.wait_entered(1).await?;
    let first = if cancel_first {
        // Awaiting the aborted task proves its future has been dropped.
        first.abort();
        let cancelled = tokio::time::timeout(TASK_JOIN_LIMIT, first)
            .await
            .expect("cancelled task did not finish within TASK_JOIN_LIMIT");
        assert!(cancelled.is_err_and(|e| e.is_cancelled()));
        None
    } else {
        Some(first)
    };

    // While it waits for the permit, the second write holds an open temp
    // file, which tests that wait for every file in the process to close
    // count; keep the wait short.
    let mut second = background_spawn!("write_limit_second", {
        let store = store.clone();
        async move { store.update_oneshot(second_digest, VALUE2.into()).await }
    });
    if let Ok(early) = tokio::time::timeout(Duration::from_millis(500), &mut second).await {
        panic!("second write finished while the first held the write limit: {early:?}");
    }
    // A second write let through would by now have synced and reached its
    // own (held) rename.
    assert_eq!(
        gate.entered(),
        1,
        "a second write reached its rename while the first was still renaming"
    );

    gate.release(2);
    join_bounded(second).await?;
    if let Some(first) = first {
        assert_eq!(join_bounded(first).await?, VALUE1.len() as u64);
    }
    // The second write got the permit only after the first write's task had
    // finished, so the first blob, even a cancelled caller's, is published.
    assert_eq!(gate.entered(), 2);
    assert_eq!(
        store.get_part_unchunked(first_digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    assert_eq!(
        store.get_part_unchunked(second_digest, 0, None).await?,
        VALUE2.as_bytes()
    );
    wait_for_empty_temp_dir(&content_path).await
}

#[cfg(target_family = "unix")]
#[nativelink_test(flavor = "multi_thread", worker_threads = 4)]
async fn write_limit_spans_rename() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, 0, 0, 2);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    check_write_limit_spans_rename(&GATE, rename_fn, false).await
}

#[cfg(target_family = "unix")]
#[nativelink_test(flavor = "multi_thread", worker_threads = 4)]
async fn write_limit_survives_cancelled_writer() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, 0, 0, 2);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    check_write_limit_spans_rename(&GATE, rename_fn, true).await
}

/// A write whose rename fails must release the write permit and remove its
/// temporary file, so later writes through both entry points still succeed.
#[cfg(target_family = "unix")]
#[nativelink_test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_rename_releases_write_limit() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, u32::MAX, 0b1, 3);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);
    let temp_path = make_temp_path("temp_path");
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            max_concurrent_writes: 1,
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let first_digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let second_digest = DigestInfo::try_new(HASH2, VALUE2.len())?;

    let err = store
        .update_oneshot(first_digest, VALUE1.into())
        .await
        .expect_err("the first rename is made to fail");
    assert!(
        format!("{err:?}").contains("Failed to rename temp file to final path"),
        "unexpected error: {err:?}"
    );
    assert!(store.has(first_digest).await?.is_none());
    wait_for_empty_temp_dir(&content_path).await?;

    tokio::time::timeout(
        TASK_JOIN_LIMIT,
        store.update_oneshot(first_digest, VALUE1.into()),
    )
    .await
    .expect("a write after a failed rename did not get the write permit")?;
    let written = tokio::time::timeout(
        TASK_JOIN_LIMIT,
        stream_update(&store, second_digest, VALUE2),
    )
    .await
    .expect("a streamed write after a failed rename did not get the write permit")?;
    assert_eq!(written, VALUE2.len() as u64);
    assert_eq!(GATE.entered(), 3);
    assert_eq!(
        store.get_part_unchunked(first_digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    assert_eq!(
        store.get_part_unchunked(second_digest, 0, None).await?,
        VALUE2.as_bytes()
    );
    wait_for_empty_temp_dir(&content_path).await
}

/// A rename can block in the kernel for a long time (renames between two
/// directories on one filesystem are serialized). It must therefore not run
/// on a runtime thread: while one write's rename is held, other tasks on the
/// same runtime keep running. This runtime has a single thread, so a rename
/// run on it would block everything else, this test included; a
/// blocking-pool watchdog then releases the rename and the test fails.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn held_rename_does_not_block_other_tasks() -> Result<(), Error> {
    const WATCHDOG_LIMIT: Duration = Duration::from_secs(10);
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, 0, 0, 1);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);
    let watchdog = spawn_blocking!("held_rename_watchdog", || GATE
        .release_after(WATCHDOG_LIMIT, 1));
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;

    let write = background_spawn!("held_rename_write", {
        let store = store.clone();
        async move { store.update_oneshot(digest, VALUE1.into()).await }
    });
    GATE.wait_entered(1).await?;

    // While the rename is held, an unrelated task and a timer both complete.
    let unrelated = background_spawn!("held_rename_unrelated", async { 7 });
    assert_eq!(join_bounded(unrelated).await, 7);
    sleep(Duration::from_millis(1)).await;
    assert_eq!(
        GATE.released(),
        0,
        "other tasks ran only after the watchdog released the rename: \
         the held rename blocked the runtime thread"
    );

    GATE.release(1);
    let watchdog_fired = tokio::time::timeout(TASK_JOIN_LIMIT, watchdog)
        .await
        .expect("watchdog did not finish within TASK_JOIN_LIMIT")
        .expect("watchdog panicked");
    assert!(!watchdog_fired, "the watchdog had to release the rename");
    join_bounded(write).await?;
    assert_eq!(GATE.entered(), 1);
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

/// A remove callback that does not finish until it is released, as a real
/// callback doing filesystem work (`ExecutableVariantRemover`) may not.
/// Records whether its future was dropped before it finished.
#[derive(Debug, Default)]
struct HeldRemoveCallback {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    finished: AtomicBool,
    abandoned: AtomicBool,
}

impl HeldRemoveCallback {
    async fn wait_entered(&self) {
        tokio::time::timeout(TASK_JOIN_LIMIT, self.entered.notified())
            .await
            .expect("no remove callback started within TASK_JOIN_LIMIT");
    }

    async fn wait_finished(&self) {
        tokio::time::timeout(TASK_JOIN_LIMIT, async {
            while !self.finished.load(Ordering::Acquire) {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the remove callback did not finish within TASK_JOIN_LIMIT");
    }
}

impl RemoveItemCallback for HeldRemoveCallback {
    fn callback<'a>(
        &'a self,
        _store_key: StoreKey<'a>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        struct AbandonGuard<'a>(&'a HeldRemoveCallback);
        impl Drop for AbandonGuard<'_> {
            fn drop(&mut self) {
                if !self.0.finished.load(Ordering::Acquire) {
                    self.0.abandoned.store(true, Ordering::Release);
                }
            }
        }
        Box::pin(async move {
            let _guard = AbandonGuard(self);
            self.entered.notify_one();
            self.release.notified().await;
            self.finished.store(true, Ordering::Release);
        })
    }
}

/// Starts a write of `VALUE1` to `digest` that reaches the duplicate check
/// against the stored entry, waits until that check has removed the stored
/// entry from the map and is running its remove callback, then cancels the
/// writer. The removed entry must still be retired: its callback finishes
/// once released and no temporary file is left behind.
async fn cancel_upload_while_duplicate_check_removes_entry(
    store: &Arc<FilesystemStore>,
    content_path: &str,
    digest: DigestInfo,
    callback: &HeldRemoveCallback,
) -> Result<(), Error> {
    let upload = background_spawn!("cancelled_upload_during_duplicate_check", {
        let store = store.clone();
        async move { store.update_oneshot(digest, VALUE1.into()).await }
    });
    callback.wait_entered().await;
    assert_eq!(
        store.get_evicting_map().len_for_test(),
        0,
        "the duplicate check removed the stored entry before its callback"
    );
    upload.abort();
    assert!(
        upload
            .await
            .expect_err("the upload was waiting on the callback")
            .is_cancelled()
    );
    assert!(
        !callback.abandoned.load(Ordering::Acquire),
        "cancelling the writer abandoned the cleanup of the entry it removed"
    );
    callback.release.notify_one();
    callback.wait_finished().await;
    wait_for_empty_temp_dir(content_path).await
}

/// The duplicate check runs before the write permit is requested, and a
/// stored entry whose file has disappeared from disk is dropped from the map
/// when the check fails to open it. Cancelling the writer then must not
/// abandon that entry's remove callbacks and `unref()`.
#[nativelink_test]
async fn cancelled_upload_still_retires_stale_entry() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    std::fs::remove_file(content_file_path(&content_path, &digest.into()).await?)?;
    let callback = Arc::new(HeldRemoveCallback::default());
    store.clone().register_remove_callback(callback.clone())?;

    cancel_upload_while_duplicate_check_removes_entry(&store, &content_path, digest, &callback)
        .await?;
    assert!(!content_file_exists(&content_path, &digest.into()).await?);
    assert_eq!(store.get_evicting_map().len_for_test(), 0);
    Ok(())
}

/// An eviction retires its entries one at a time. Each `unref()` renames the
/// entry's file into the temp directory, and the kernel performs one rename
/// between two directories at a time per filesystem: unrefs run together (as
/// they did) retire nothing faster, but each held a blocking-pool thread, so
/// one eviction could take every thread from the process's other file work.
#[nativelink_test]
async fn eviction_unrefs_entries_one_at_a_time() -> Result<(), Error> {
    const EVICTED_ENTRIES: u64 = 32;
    static UNREFS_IN_PROGRESS: AtomicU64 = AtomicU64::new(0);
    static PEAK_UNREFS_IN_PROGRESS: AtomicU64 = AtomicU64::new(0);
    static UNREFS_FINISHED: AtomicU64 = AtomicU64::new(0);

    struct LocalHooks {}
    impl FileEntryHooks for LocalHooks {
        async fn on_unref_async<Fe: FileEntry>(_entry: &Fe) {
            let in_progress = UNREFS_IN_PROGRESS.fetch_add(1, Ordering::SeqCst) + 1;
            PEAK_UNREFS_IN_PROGRESS.fetch_max(in_progress, Ordering::SeqCst);
            // Waiting, as a rename waits for its blocking-pool thread, lets
            // any unref started together with this one start too.
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            UNREFS_IN_PROGRESS.fetch_sub(1, Ordering::SeqCst);
            UNREFS_FINISHED.fetch_add(1, Ordering::SeqCst);
        }
    }

    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    // The small entries (the floor each) plus the big one (32 floors)
    // reach the bound until every small entry is evicted.
    let probe = ScriptedProbe::lengths();
    probe.script(40, &[EVICTED_ENTRIES * MIN_FILE_DISK_BYTES]);
    let store = Box::pin(
        FilesystemStore::<TestFileEntry<LocalHooks>>::new_with_disk_probe_for_test(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                eviction_policy: disk_bound((EVICTED_ENTRIES + 1) * MIN_FILE_DISK_BYTES),
                ..Default::default()
            },
            probe,
        )
        .await?,
    );
    for i in 0..EVICTED_ENTRIES {
        let digest = DigestInfo::try_new(&format!("{i:064x}"), 1)?;
        store
            .update_oneshot(digest, Bytes::from_static(b"x"))
            .await?;
    }
    assert_eq!(UNREFS_FINISHED.load(Ordering::SeqCst), 0);

    let big_digest = DigestInfo::try_new(HASH1, 40)?;
    store
        .update_oneshot(big_digest, Bytes::from(vec![b'y'; 40]))
        .await?;
    // The write queued the evictions; the drain runs them, one at a time.
    store.retirement_settled_for_test().await;

    assert_eq!(UNREFS_FINISHED.load(Ordering::SeqCst), EVICTED_ENTRIES);
    assert_eq!(
        PEAK_UNREFS_IN_PROGRESS.load(Ordering::SeqCst),
        1,
        "an eviction must unref its entries one at a time",
    );
    assert!(store.has(big_digest).await?.is_some());
    // Every evicted file was renamed into the temp directory and deleted.
    check_temp_files_gone(&temp_path, &content_path).await
}

/// Remove callbacks and unrefs are two streams of a store's retirement: a
/// callback that does not finish (for the CAS, an executable variant's
/// unlink waiting for the one `content.exec` lane) holds back only the
/// callbacks after it, never the unrefs, so the evicted entries' own files
/// leave the content directory while it waits.
#[nativelink_test]
async fn a_held_remove_callback_does_not_hold_the_unrefs() -> Result<(), Error> {
    const ENTRIES: u64 = 4;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    // Each one-byte entry counts the floor; the last one written reaches the
    // bound and evicts the first.
    let probe = ScriptedProbe::lengths();
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            eviction_policy: disk_bound(ENTRIES * MIN_FILE_DISK_BYTES),
            ..Default::default()
        },
        probe,
    )
    .await?;
    let callback = Arc::new(HeldRemoveCallback::default());
    store.clone().register_remove_callback(callback.clone())?;
    let digests: Vec<DigestInfo> = (0..ENTRIES)
        .map(|i| DigestInfo::try_new(&format!("{i:064x}"), 1))
        .collect::<Result<_, _>>()?;
    for digest in &digests {
        store
            .update_oneshot(*digest, Bytes::from_static(b"x"))
            .await?;
    }
    let evicted = StoreKey::Digest(digests[0]);
    callback.wait_entered().await;
    assert!(!store.get_evicting_map().is_resident(&evicted));

    // The callback is held; the evicted entry's unref still runs.
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while content_file_exists(&content_path, &evicted).await? {
            sleep(Duration::from_millis(1)).await;
        }
        Ok::<(), Error>(())
    })
    .await
    .expect("the evicted entry's unref waited for a held remove callback")?;
    assert!(!callback.finished.load(Ordering::Acquire));

    callback.release.notify_one();
    callback.wait_finished().await;
    store.retirement_settled_for_test().await;
    assert!(!callback.abandoned.load(Ordering::Acquire));
    check_temp_files_gone(&temp_path, &content_path).await
}

/// Builds a current-thread runtime that counts the blocking-pool threads it
/// starts (its only threads besides the caller's).
fn runtime_counting_blocking_threads(
    started: &'static AtomicU64,
) -> Result<tokio::runtime::Runtime, Error> {
    #[expect(
        clippy::disallowed_methods,
        reason = "test needs to observe the blocking pool's threads"
    )]
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            started.fetch_add(1, Ordering::SeqCst);
        })
        .build()?;
    Ok(runtime)
}

/// Makes `count` temp-file entries, as a write in progress has before its
/// file is published. Dropping one retires it: its file is deleted.
async fn make_retirable_entries(
    store: &FilesystemStore<FileEntryImpl>,
    count: u64,
) -> Result<Vec<FileEntryImpl>, Error> {
    let mut entries = Vec::new();
    for i in 0..count {
        let key = StoreKey::Digest(DigestInfo::try_new(&format!("{i:064x}"), 1)?);
        let (entry, file, _path) = store.make_temp_file(make_temp_key(&key)).await?;
        drop(file);
        entries.push(entry);
    }
    Ok(entries)
}

async fn wait_until_retired_files_deleted(
    shared_context: &nativelink_store::filesystem_store::SharedContext,
) -> Result<(), Error> {
    tokio::time::timeout(Duration::from_secs(30), async {
        while shared_context.active_drop_spawns.load(Ordering::Acquire) > 0 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .map_err(|_| make_err!(Code::DeadlineExceeded, "retired files were not deleted"))
}

/// Files retired together in one lane are deleted one at a time by that lane's drain.
/// A file already gone is counted as deleted.
#[test]
fn retired_files_are_deleted_from_one_blocking_thread() -> Result<(), Error> {
    const RETIRED_FILES: u64 = 256;
    static BLOCKING_THREADS_STARTED: AtomicU64 = AtomicU64::new(0);
    let runtime = runtime_counting_blocking_threads(&BLOCKING_THREADS_STARTED)?;
    #[expect(clippy::disallowed_methods, reason = "test drives its own runtime")]
    runtime.block_on(async {
        let content_path = make_temp_path("content_path");
        let temp_path = make_temp_path("temp_path");
        // Counted at write: no settle pass takes a blocking thread.
        let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                ..Default::default()
            },
            ScriptedProbe::lengths(),
        )
        .await?;
        let mut entries = make_retirable_entries(&store, RETIRED_FILES).await?;
        let shared_context = entries[0].get_shared_context_for_test();
        let gone = entries[0]
            .get_file_path_locked(|path| async move { Ok(path) })
            .await?;
        fs::remove_file(&gone).await?;

        let started_before = BLOCKING_THREADS_STARTED.load(Ordering::SeqCst);
        drop(entries);
        wait_until_retired_files_deleted(&shared_context).await?;
        let started = BLOCKING_THREADS_STARTED.load(Ordering::SeqCst) - started_before;
        assert!(
            started <= 1,
            "deleting {RETIRED_FILES} retired files started {started} blocking threads",
        );
        check_temp_files_gone(&temp_path, &content_path).await
    })
}

/// A blocked retirement lane leaves its own temporary file queued while a
/// different shard can finish deleting its file.
#[nativelink_test]
async fn shard_deletions_share_rename_admission() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content"),
        temp_path: make_temp_path("temp"),
        ..Default::default()
    })
    .await?;
    let first = DigestInfo::new([0; 32], 1);
    let lane = store.retirement_lane_of_digest_for_test(&first);
    let other = (1..=u8::MAX)
        .map(|shard| DigestInfo::new([shard; 32], 1))
        .find(|key| store.retirement_lane_of_digest_for_test(key) != lane)
        .expect("at least two retirement lanes");
    let (mut first_entry, first_file, first_path) = store
        .make_temp_file(make_temp_key(&StoreKey::Digest(first)))
        .await?;
    let (other_entry, other_file, other_path) = store
        .make_temp_file(make_temp_key(&StoreKey::Digest(other)))
        .await?;
    drop((first_file, other_file));
    let mut permits = store.hold_retirement_admission_for_test().await;
    let held = permits.swap_remove(lane);
    drop(permits);
    let context = first_entry.get_shared_context_for_test();
    drop(first_entry);
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.waiting_retirements_for_test() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unlink did not wait for its shard");
    drop(other_entry);
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::fs::try_exists(&other_path).await? {
            tokio::task::yield_now().await;
        }
        Ok::<_, std::io::Error>(())
    })
    .await
    .expect("another shard's unlink waited for the held shard")?;
    assert!(tokio::fs::try_exists(&first_path).await?);
    drop(held);
    wait_until_retired_files_deleted(&context).await?;
    assert!(!tokio::fs::try_exists(first_path).await?);
    Ok(())
}

/// A drain that never ran (its runtime shut down before the blocking pool
/// started it) must not stop later retirements from deleting files: the next
/// one starts a new drain, which deletes the files the lost drain left too.
#[test]
fn retirement_after_a_lost_drain_deletes_the_files_it_left() -> Result<(), Error> {
    static UNUSED_THREADS_STARTED: AtomicU64 = AtomicU64::new(0);
    let first_runtime = runtime_counting_blocking_threads(&UNUSED_THREADS_STARTED)?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    #[expect(clippy::disallowed_methods, reason = "test drives its own runtime")]
    let (store, mut entries) = first_runtime.block_on(async {
        let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: temp_path.clone(),
            ..Default::default()
        })
        .await?;
        let first = DigestInfo::new([0; 32], 1);
        let first_lane = store.retirement_lane_of_digest_for_test(&first);
        let other = (1..=u8::MAX)
            .map(|shard| DigestInfo::new([shard; 32], 1))
            .find(|key| store.retirement_lane_of_digest_for_test(key) != first_lane)
            .expect("the next retirement should be in another lane");
        let mut entries = Vec::new();
        for digest in [first, other] {
            let (entry, file, _) = store
                .make_temp_file(make_temp_key(&StoreKey::Digest(digest)))
                .await?;
            drop(file);
            entries.push(entry);
        }
        Ok::<_, Error>((store, entries))
    })?;
    let shared_context = entries[0].get_shared_context_for_test();
    let first_handle = first_runtime.handle().clone();
    drop(first_runtime);
    {
        // The drain this starts is dropped unrun: its runtime has shut down.
        let _runtime = first_handle.enter();
        drop(entries.remove(0));
    }
    assert_eq!(shared_context.active_drop_spawns.load(Ordering::Acquire), 1);

    let second_runtime = runtime_counting_blocking_threads(&UNUSED_THREADS_STARTED)?;
    #[expect(clippy::disallowed_methods, reason = "test drives its own runtime")]
    second_runtime.block_on(async {
        drop(entries);
        wait_until_retired_files_deleted(&shared_context).await?;
        drop(store);
        check_temp_files_gone(&temp_path, &content_path).await
    })
}

/// Overlapping cleanups in a single lane share that lane's retirement admission and deletion drain.
///
/// The bound is measured as the store's closures on the blocking pool at
/// once, from submission to the end of the closure, not as threads the
/// runtime started: a closure that has just finished can still be on its
/// way to the idle list when its successor is submitted, so the pool may
/// start a thread without any more closures occupying threads at once.
#[test]
fn overlapping_retirements_hold_at_most_two_blocking_threads() -> Result<(), Error> {
    static BLOCKING_THREADS_STARTED: AtomicU64 = AtomicU64::new(0);
    check_overlapping_retirements(&BLOCKING_THREADS_STARTED, false)
}

/// The same bound holds when every removed digest also has an executable
/// variant, whose cleanup waits for its digest's variant lease and then for
/// retirement admission.
#[test]
fn overlapping_variant_retirements_hold_at_most_two_blocking_threads() -> Result<(), Error> {
    static BLOCKING_THREADS_STARTED: AtomicU64 = AtomicU64::new(0);
    check_overlapping_retirements(&BLOCKING_THREADS_STARTED, true)
}

fn check_overlapping_retirements(
    blocking_threads_started: &'static AtomicU64,
    with_executable_variants: bool,
) -> Result<(), Error> {
    const RETIRING_ENTRIES: u64 = 64;
    let runtime = runtime_counting_blocking_threads(blocking_threads_started)?;
    #[expect(clippy::disallowed_methods, reason = "test drives its own runtime")]
    runtime.block_on(async {
        let content_path = make_temp_path("content_path");
        let temp_path = make_temp_path("temp_path");
        let store = FilesystemStore::<FileEntryImpl>::new_with_retirement_lanes_for_test(
            &FilesystemSpec {
                content_path: content_path.clone(),
                temp_path: temp_path.clone(),
                ..Default::default()
            },
            1,
            ScriptedProbe::lengths(),
        )
        .await?;
        let keys = (0..RETIRING_ENTRIES)
            .map(|i| DigestInfo::try_new(&format!("{i:064x}"), 1).map(StoreKey::Digest))
            .collect::<Result<Vec<_>, _>>()?;
        for key in &keys {
            store
                .update_oneshot(key.borrow(), Bytes::from_static(b"x"))
                .await?;
        }
        let mut variants = Vec::new();
        if with_executable_variants {
            for key in &keys {
                let StoreKey::Digest(digest) = key else {
                    unreachable!("keys are digests");
                };
                variants.push(store.get_executable_source(digest).await.map(ExecutableSource::into_path)?);
            }
        }
        let evicting_map = store.get_evicting_map();

        let removed =
            futures::future::join_all(keys.iter().map(|key| evicting_map.remove(key))).await;
        assert!(removed.iter().all(|removed| *removed));
        // Read the shards without the blocking pool, so that waiting starts no
        // thread of its own. Retired files wait in their shards.
        tokio::time::timeout(Duration::from_secs(30), async {
            while !shard_temp_files(&content_path)?.is_empty() {
                sleep(Duration::from_millis(1)).await;
            }
            Ok::<_, Error>(())
        })
        .await
        .map_err(|_| make_err!(Code::DeadlineExceeded, "retired files were not deleted"))??;
        let peak = store.peak_blocking_retirement_for_test();
        assert_eq!(
            peak,
            BlockingRetirementPeak {
                operations: 1,
                file_deletions: 1,
            },
            "{RETIRING_ENTRIES} overlapping retirements occupied more than one \
             blocking-pool closure of a kind at once (threads started: {})",
            blocking_threads_started.load(Ordering::SeqCst),
        );
        for key in &keys {
            assert!(!content_file_exists(&content_path, key).await?);
        }
        for variant in &variants {
            assert!(
                !Path::new(variant).exists(),
                "retired variant {} remains",
                variant.display()
            );
        }
        Ok(())
    })
}

/// How many of this test's log lines contain `part`.
#[cfg(target_family = "unix")]
fn count_log_lines(
    logs_assert: impl Fn(&dyn Fn(&[&str]) -> Result<(), String>),
    part: &str,
) -> usize {
    let count = core::cell::Cell::new(0);
    logs_assert(&|lines: &[&str]| {
        count.set(lines.iter().filter(|line| line.contains(part)).count());
        Ok(())
    });
    count.get()
}

/// Waits until `count` of this test's log lines contain `part`.
#[cfg(target_family = "unix")]
async fn wait_for_log_lines(
    logs_assert: impl Fn(&dyn Fn(&[&str]) -> Result<(), String>) + Copy + Send + Sync,
    part: &str,
    count: usize,
) -> Result<(), Error> {
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while count_log_lines(logs_assert, part) < count {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .map_err(|_| {
        make_err!(
            Code::DeadlineExceeded,
            "never logged {count} lines with {part}"
        )
    })
}

/// A write whose caller is dropped while it waits for a
/// `max_concurrent_writes` permit is in no detached stage: it is reported so,
/// with nothing inserted, it never reports an end, and nothing is stored. A
/// write whose caller got its result is never reported as dropped.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn write_dropped_before_its_write_permit_reports_no_detached_stage() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, 0, 0, 1);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            max_concurrent_writes: 1,
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let held = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let dropped = DigestInfo::try_new(HASH2, VALUE2.len())?;
    let held_key = StoreKey::Digest(held).as_str().into_owned();
    let dropped_key = StoreKey::Digest(dropped).as_str().into_owned();
    let logs = |check: &dyn Fn(&[&str]) -> Result<(), String>| logs_assert(check);

    // The held write keeps the only write permit inside its rename.
    let holder = background_spawn!("held_write", {
        let store = store.clone();
        async move { store.update_oneshot(held, VALUE1.into()).await }
    });
    GATE.wait_entered(1).await?;
    let waiter = background_spawn!("write_permit_waiter", {
        let store = store.clone();
        async move { store.update_oneshot(dropped, VALUE2.into()).await }
    });
    wait_for_log_lines(logs, &format!("key={dropped_key} phase=write_permit"), 1).await?;

    waiter.abort();
    assert!(waiter.await.is_err_and(|err| err.is_cancelled()));
    assert_eq!(
        count_log_lines(
            logs,
            &format!(
                "Caller stopped waiting for a filesystem store write key={dropped_key} \
                 phase=write_permit detached_stage=false inserted=false"
            )
        ),
        1
    );

    GATE.release(1);
    join_bounded(holder).await?;
    assert_eq!(
        store.has(dropped).await?,
        None,
        "the dropped write stored nothing"
    );
    assert_eq!(
        count_log_lines(
            logs,
            &format!("ended after its caller stopped waiting key={dropped_key}")
        ),
        0,
        "a write that started no detached work never ends on its own"
    );
    assert_eq!(
        count_log_lines(
            logs,
            &format!("Caller stopped waiting for a filesystem store write key={held_key}")
        ),
        0,
        "the held write's caller got its result"
    );
    Ok(())
}

/// A write whose caller is dropped while its detached finalizer is renaming
/// the file goes on: it is reported as in a detached stage with nothing
/// inserted yet, and once the rename ends it reports that it inserted its
/// file, which is then stored.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn write_dropped_during_publication_reports_its_detached_end() -> Result<(), Error> {
    static GATE: RenameGate = RenameGate::new(GatedRenames::ContentPublishes, 0, 0, 1);
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        GATE.rename(from, to)
    }
    let _release = ReleaseAllOnDrop(&GATE);
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: make_temp_path("content_path"),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let key = StoreKey::Digest(digest).as_str().into_owned();
    let logs = |check: &dyn Fn(&[&str]) -> Result<(), String>| logs_assert(check);

    let writer = background_spawn!("publishing_write", {
        let store = store.clone();
        async move { store.update_oneshot(digest, VALUE1.into()).await }
    });
    GATE.wait_entered(1).await?;
    writer.abort();
    assert!(writer.await.is_err_and(|err| err.is_cancelled()));
    assert_eq!(
        count_log_lines(
            logs,
            &format!(
                "Caller stopped waiting for a filesystem store write key={key} \
                 phase=publish detached_stage=true inserted=false"
            )
        ),
        1
    );
    let ended = format!("Filesystem store write ended after its caller stopped waiting key={key}");
    assert_eq!(count_log_lines(logs, &ended), 0, "the rename is still held");

    GATE.release(1);
    wait_for_log_lines(logs, &ended, 1).await?;
    logs_assert(|lines: &[&str]| {
        let line = lines.iter().find(|line| line.contains(&ended)).unwrap();
        if line.contains("inserted=true outcome=inserted") {
            Ok(())
        } else {
            Err(format!("unexpected end: {line}"))
        }
    });
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

/// A write whose caller is dropped after its publication inserted its file,
/// while it retires the generation it displaced, is reported as in a
/// detached stage with its file inserted: its blob is already readable. It
/// reports its end once retirement is admitted.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn displacing_write_returns_while_retirement_is_held() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let key = StoreKey::Digest(digest).as_str().into_owned();
    let logs = |check: &dyn Fn(&[&str]) -> Result<(), String>| logs_assert(check);
    let retiring = format!("key={key} phase=retire");

    // The first generation; publishing it displaces nothing.
    store.update_oneshot(digest, VALUE1.into()).await?;
    assert_eq!(count_log_lines(logs, &retiring), 1);

    // Different content of the same size is no duplicate, so its publication
    // displaces the first generation. Its retirement is only queued: the
    // write returns although every retirement of the store is held.
    let admission = store.hold_retirement_admission_for_test().await;
    tokio::time::timeout(
        Duration::from_secs(5),
        store.update_oneshot(digest, VALUE2.into()),
    )
    .await
    .expect("the displacing write waited for the retirement admission")?;
    assert_eq!(count_log_lines(logs, &retiring), 2);
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE2.as_bytes(),
    );
    assert!(store.retirement_accounting().queued_bytes > 0);
    drop(admission);
    tokio::time::timeout(Duration::from_secs(5), store.retirement_settled_for_test())
        .await
        .expect("retirement did not finish");
    assert_eq!(store.retirement_accounting().queued_bytes, 0);
    Ok(())
}

/// Polls `write`, a write's caller, until its duplicate check has started,
/// and returns at once, before yielding: on this test's single-threaded
/// runtime the check's own task cannot have run yet. Only this test polls the
/// caller; the duplicate check runs in its own task.
#[cfg(target_family = "unix")]
async fn poll_until_duplicate_check_starts(
    logs_assert: impl Fn(&dyn Fn(&[&str]) -> Result<(), String>) + Copy + Send + Sync,
    key: &str,
    write: &mut Pin<Box<impl Future<Output = Result<(), Error>> + Send>>,
) -> Result<(), Error> {
    let started = format!("key={key} phase=duplicate_check write_id");
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        loop {
            assert!(
                poll!(write.as_mut()).is_pending(),
                "the write returned before its duplicate check started"
            );
            if count_log_lines(logs_assert, &started) != 0 {
                return;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .map_err(|_| make_err!(Code::DeadlineExceeded, "the duplicate check never started"))
}

/// A caller dropped after its write's duplicate check has finished, but
/// before the caller took up the answer, still gets the write an end: the
/// caller-drop report carries it, and nothing was inserted.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn write_dropped_with_an_untaken_duplicate_check_answer_reports_its_end() -> Result<(), Error>
{
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let key = StoreKey::Digest(digest).as_str().into_owned();
    let logs = |check: &dyn Fn(&[&str]) -> Result<(), String>| logs_assert(check);

    let mut write = Box::pin(store.update_oneshot(digest, VALUE1.into()));
    poll_until_duplicate_check_starts(logs, &key, &mut write).await?;
    // The check finishes in its own task while the caller is not polled.
    wait_for_log_lines(
        logs,
        &format!("key={key} phase=duplicate_checked write_id"),
        1,
    )
    .await?;
    drop(write);

    assert_eq!(
        count_log_lines(
            logs,
            &format!(
                "Caller stopped waiting for a filesystem store write key={key} \
                 phase=duplicate_checked detached_stage=false inserted=false"
            )
        ),
        1
    );
    assert_eq!(
        count_log_lines(
            logs,
            "outcome=Some(\"not inserted: its caller stopped waiting in duplicate_checked\")"
        ),
        1,
        "the caller-drop report must carry the write's end"
    );
    assert_eq!(store.has(digest).await?, None, "nothing was inserted");
    Ok(())
}

/// A caller dropped while its write's duplicate check is still running: the
/// check goes on in its own task, and when it finishes it ends the write,
/// as nobody will take up its answer.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn write_dropped_during_its_duplicate_check_reports_the_checks_end() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let key = StoreKey::Digest(digest).as_str().into_owned();
    let logs = |check: &dyn Fn(&[&str]) -> Result<(), String>| logs_assert(check);

    let mut write = Box::pin(store.update_oneshot(digest, VALUE1.into()));
    poll_until_duplicate_check_starts(logs, &key, &mut write).await?;
    assert_eq!(
        count_log_lines(logs, &format!("key={key} phase=duplicate_checked write_id")),
        0,
        "the check must still be running when the caller is dropped"
    );
    drop(write);
    assert_eq!(
        count_log_lines(
            logs,
            &format!(
                "Caller stopped waiting for a filesystem store write key={key} \
                 phase=duplicate_check detached_stage=true inserted=false"
            )
        ),
        1
    );

    let ended = format!("Filesystem store write ended after its caller stopped waiting key={key}");
    wait_for_log_lines(logs, &ended, 1).await?;
    assert_eq!(
        count_log_lines(
            logs,
            "outcome=not inserted: no caller took up the duplicate check"
        ),
        1
    );
    assert_eq!(store.has(digest).await?, None, "nothing was inserted");
    Ok(())
}

// PANIC-COV-01 (review t_f5445900): an *unref* unit whose future panics. The
// drain abandons it and goes on to the units behind it; its bytes are
// released exactly once, so a write waiting for space under the cap gets it;
// the rest of its batch and a second, later eviction batch still retire; and
// its file stays where the panic left it, in the content directory (the panic
// comes before its rename).
#[nativelink_test]
async fn a_panicking_unref_unit_is_released_once_and_the_drain_continues() -> Result<(), Error> {
    const N: u64 = 40;
    // Above the floor, so each blob counts its length under the length probe.
    const SIZE: u64 = 2 * MIN_FILE_DISK_BYTES;
    const WAIT: Duration = Duration::from_secs(10);
    static PANICKED: AtomicBool = AtomicBool::new(false);
    static PANICKED_PATH: LazyLock<Mutex<Option<OsString>>> = LazyLock::new(|| Mutex::new(None));
    static PANIC_NOW: tokio::sync::Notify = tokio::sync::Notify::const_new();
    struct PanicsOnFirstUnref;
    impl FileEntryHooks for PanicsOnFirstUnref {
        async fn on_unref_async<Fe: FileEntry>(entry: &Fe) {
            if PANICKED.swap(true, Ordering::SeqCst) {
                return;
            }
            let path = entry
                .get_file_path_locked(|path| async move { Ok(path) })
                .await
                .expect("the entry's path");
            *PANICKED_PATH.lock() = Some(path);
            // Suspended until the test lets it panic, in a resumed poll.
            PANIC_NOW.notified().await;
            panic!("test unref panics once");
        }
    }
    fn blob(index: u64) -> (DigestInfo, Bytes) {
        let mut data = format!("panicking-unref-blob-{index}-").into_bytes();
        data.resize(usize::try_from(SIZE).unwrap(), b'x');
        let hash: [u8; 32] = Sha256::digest(&data).into();
        (DigestInfo::new(hash, SIZE), Bytes::from(data))
    }
    async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while !condition() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            sleep(Duration::from_millis(5)).await;
        }
    }
    async fn content_files_of(content_path: &str, digest: DigestInfo) -> usize {
        let prefix = format!("{digest}-");
        let mut count = 0;
        let mut entries = tokio::fs::read_dir(digest_content_dir(content_path, &digest))
            .await
            .expect("content directory");
        while let Some(entry) = entries.next_entry().await.expect("read content directory") {
            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                count += 1;
            }
        }
        count
    }

    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<TestFileEntry<PanicsOnFirstUnref>>::new_with_disk_probe_for_test(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: Some(FilesystemEvictionPolicy {
                max_disk_bytes: N * SIZE,
                evict_disk_bytes: N * SIZE / 2,
            }),
            ..Default::default()
        },
        ScriptedProbe::lengths(),
    )
    .await?;
    let mut digests = Vec::new();
    for index in 0..N - 1 {
        let (digest, data) = blob(index);
        store.update_oneshot(digest, data).await?;
        digests.push(digest);
    }
    tokio::time::timeout(WAIT, store.retirement_settled_for_test())
        .await
        .expect("filled store settles");
    assert!(!PANICKED.load(Ordering::SeqCst), "nothing evicted yet");

    // An eviction batch. The drain runs its units one at a time; its first
    // unref is suspended in the hook, before it asks for the retirement
    // admission, so the queue stands still with that unit's bytes still
    // counted. The test then takes the admission, so every unit behind the
    // panicking one waits for it, and lets the unit panic. The bytes still
    // queued then are those less the panicked unit's: released once, not
    // twice, not never.
    let (digest, data) = blob(N);
    store.update_oneshot(digest, data).await?;
    eventually("the first unref to start", || {
        PANICKED.load(Ordering::SeqCst)
    })
    .await;
    let admission = store.hold_retirement_admission_for_test().await;
    let queued = store.retirement_accounting();
    assert!(queued.queued_bytes > 2 * SIZE, "{queued:?}");
    assert_eq!(queued.panicked_units_total, 0, "{queued:?}");
    let batch_bytes = queued.queued_bytes;
    PANIC_NOW.notify_one();
    eventually("the first unref to panic", || {
        store.retirement_accounting().panicked_units_total == 1
    })
    .await;
    sleep(Duration::from_millis(100)).await;
    let after_panic = store.retirement_accounting();
    assert_eq!(after_panic.panicked_units_total, 1, "{after_panic:?}");
    assert_eq!(
        after_panic.queued_bytes,
        batch_bytes - SIZE,
        "the panicked unit's bytes are released exactly once: {after_panic:?}"
    );
    assert!(after_panic.draining, "{after_panic:?}");

    // A write waiting for space under the cap gets it once the rest runs.
    store.set_retirement_reservation_cap(Some(SIZE));
    let waiter = background_spawn!("waiting_write", {
        let store = store.clone();
        async move {
            let (digest, data) = blob(N + 1);
            store.update_oneshot(digest, data).await.map(|()| digest)
        }
    });
    eventually("the write to wait", || {
        store.retirement_accounting().waiting_reservations == 1
    })
    .await;
    drop(admission);
    let written = tokio::time::timeout(WAIT, waiter)
        .await
        .expect("the waiting write never got its space")
        .expect("join")?;
    store.set_retirement_reservation_cap(None);

    assert_eq!(
        store.get_part_unchunked(written, 0, None).await?,
        blob(N + 1).1
    );
    tokio::time::timeout(WAIT, store.retirement_settled_for_test())
        .await
        .expect("the first batch settles after the panic");
    let panicked_path = PANICKED_PATH.lock().clone().expect("the panicked path");
    let panicked_name = Path::new(&panicked_path)
        .file_name()
        .expect("a file name")
        .to_string_lossy()
        .into_owned();
    let is_panicked = |digest: &DigestInfo| panicked_name.starts_with(&format!("{digest}-"));

    // The first batch left about half the store resident. Enough later writes
    // fill it again past `max_bytes`, so a second batch evicts the oldest
    // residents: every original blob the first batch spared.
    let mut spared = Vec::new();
    for digest in &digests {
        if !is_panicked(digest) && content_files_of(&content_path, *digest).await == 1 {
            spared.push(*digest);
        }
    }
    assert!(!spared.is_empty(), "the first batch spared some blobs");
    for index in N + 2..=N + 22 {
        let (digest, data) = blob(index);
        store.update_oneshot(digest, data).await?;
    }
    tokio::time::timeout(WAIT, store.retirement_settled_for_test())
        .await
        .expect("retirement settles after the second batch");
    for digest in &spared {
        assert_eq!(
            content_files_of(&content_path, *digest).await,
            0,
            "the second batch retired spared blob {digest}"
        );
    }
    let settled = store.retirement_accounting();
    assert_eq!(
        (
            settled.queued_units,
            settled.queued_bytes,
            settled.waiting_reservations,
            settled.panicked_units_total
        ),
        (0, 0, 0, 1),
        "{settled:?}"
    );

    // The panicked unit's entry was retiring when the drain abandoned and
    // dropped it, so its drop deleted the file (`cas-disk-bound/design.md`,
    // R3); every other original blob was retired by one batch or the other.
    eventually("the panicked unit's file to be deleted at its drop", || {
        !Path::new(&panicked_path).exists()
    })
    .await;
    for digest in &digests {
        assert_eq!(
            content_files_of(&content_path, *digest).await,
            0,
            "content files left of original blob {digest}"
        );
    }
    Ok(())
}

const RELOAD_HASH_A: &str = "a000000000000000000000000000000000000000000000000000000000000000";
const RELOAD_HASH_B: &str = "b000000000000000000000000000000000000000000000000000000000000000";
const RELOAD_HASH_C: &str = "c000000000000000000000000000000000000000000000000000000000000000";

/// Puts a content file into the `d2` folder as a previous run would have left
/// it, with the given last access and last write times.
fn write_reload_file(
    content_path: &str,
    digest: DigestInfo,
    generation: u64,
    data: &[u8],
    accessed: SystemTime,
    modified: SystemTime,
) -> Result<(), Error> {
    let dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    std::fs::create_dir_all(&dir).err_tip(|| format!("creating {dir}"))?;
    let path = format!("{dir}/{digest}-{generation}");
    std::fs::write(&path, data).err_tip(|| format!("writing {path}"))?;
    fs_set_times::set_times(&path, Some(accessed.into()), Some(modified.into()))?;
    Ok(())
}

const fn hours(count: u64) -> Duration {
    Duration::from_secs(count * 3600)
}

// After a restart the evicting map is rebuilt from the files on disk. The
// least recently ACCESSED file must be the first evicted, even when it was
// written after a file that has been read since.
#[nativelink_test]
async fn reload_evicts_least_recently_accessed_first() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let now = SystemTime::now();

    // Written twenty days ago (the lower generation), read an hour ago.
    let read_recently = DigestInfo::try_new(RELOAD_HASH_A, 4)?;
    write_reload_file(
        &content_path,
        read_recently,
        1,
        b"aaaa",
        now - hours(1),
        now - hours(24 * 20),
    )?;
    // Written ten days ago (the higher generation), never read since.
    let unread = DigestInfo::try_new(RELOAD_HASH_B, 4)?;
    write_reload_file(
        &content_path,
        unread,
        2,
        b"bbbb",
        now - hours(24 * 10),
        now - hours(24 * 10),
    )?;

    // Room for exactly two of the 4-byte blobs.
    let store = Store::new(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path,
            temp_path,
            eviction_policy: holds_small_files(2),
            ..Default::default()
        })
        .await?,
    );

    // A third blob forces exactly one eviction.
    let newcomer = DigestInfo::try_new(RELOAD_HASH_C, 4)?;
    store
        .update_oneshot(newcomer, Bytes::from_static(b"cccc"))
        .await?;

    assert_eq!(
        store.has(unread).await?,
        None,
        "the file unread for ten days must be evicted first"
    );
    assert_eq!(
        store.has(read_recently).await?,
        Some(4),
        "the file read an hour ago must survive, though it was written first"
    );
    assert_eq!(store.has(newcomer).await?, Some(4));
    Ok(())
}

// A startup entry's age is on the same scale as a runtime access: seconds
// after the anchor (the store's start), so an access before it is negative.
#[nativelink_test]
async fn startup_age_is_negative_before_the_anchor() -> Result<(), Error> {
    let anchor = SystemTime::now();
    assert_eq!(
        seconds_since_anchor_for_atime("f", anchor - Duration::from_secs(90), anchor)?,
        -90
    );
    assert_eq!(seconds_since_anchor_for_atime("f", anchor, anchor)?, 0);
    // An access after the start is clamped to the anchor.
    assert_eq!(
        seconds_since_anchor_for_atime("f", anchor + Duration::from_secs(90), anchor)?,
        0
    );
    Ok(())
}

// Loading by access time must not let an older generation of a key replace
// the newer one, even when the older file was read more recently. The older
// file is retired at startup.
#[nativelink_test]
async fn reload_retires_older_generation_read_more_recently() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let now = SystemTime::now();

    let digest = DigestInfo::try_new(RELOAD_HASH_A, 4)?;
    write_reload_file(
        &content_path,
        digest,
        1,
        b"old!",
        now - hours(1),
        now - hours(48),
    )?;
    write_reload_file(
        &content_path,
        digest,
        2,
        b"new!",
        now - hours(24),
        now - hours(24),
    )?;

    let store = Store::new(
        FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
            content_path: content_path.clone(),
            temp_path,
            ..Default::default()
        })
        .await?,
    );

    assert_eq!(
        store
            .get_part_unchunked(StoreKey::Digest(digest), 0, None)
            .await?,
        Bytes::from_static(b"new!")
    );
    let names = list_file_names(&format!("{content_path}/{DIGEST_FOLDER_V2}")).await?;
    assert_eq!(names, vec![format!("{digest}-2")]);
    Ok(())
}

const ATIME_TOUCH_HASH_D: &str = "d000000000000000000000000000000000000000000000000000000000000000";

/// The content file of `digest`: in its shard, or in the flat `d2` folder.
fn content_file_of(content_path: &str, digest: DigestInfo) -> Result<std::path::PathBuf, Error> {
    let prefix = format!("{digest}-");
    for dir in [
        digest_content_dir(content_path, &digest),
        format!("{content_path}/{DIGEST_FOLDER_V2}"),
    ] {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(Error::from(err).append(format!("listing {dir}"))),
        };
        for dir_entry in entries {
            let dir_entry = dir_entry?;
            if dir_entry.file_name().to_string_lossy().starts_with(&prefix) {
                return Ok(dir_entry.path());
            }
        }
    }
    Err(make_err!(
        Code::NotFound,
        "no content file for {digest} under {content_path}"
    ))
}

fn file_atime(path: &Path) -> Result<SystemTime, Error> {
    Ok(std::fs::metadata(path)?.accessed()?)
}

/// Waits for the background access-time write of `path` to move its access
/// time past `after`, and returns whether it did within a few seconds.
async fn wait_for_atime_after(path: &Path, after: SystemTime) -> Result<bool, Error> {
    for _ in 0..500 {
        if file_atime(path)? > after {
            return Ok(true);
        }
        sleep(Duration::from_millis(10)).await;
    }
    Ok(false)
}

fn atime_touch_spec(
    content_path: &str,
    temp_path: &str,
    eviction_policy: Option<FilesystemEvictionPolicy>,
) -> FilesystemSpec {
    FilesystemSpec {
        content_path: content_path.to_string(),
        temp_path: temp_path.to_string(),
        eviction_policy,
        ..Default::default()
    }
}

// A blob a worker serves only from its fast tier is never read from the
// server's CAS: the worker's slow-tier touch reaches the server's
// `FilesystemStore` as a `has` (`FindMissingBlobs`). That `has` must write
// the file's disk access time, or the blob keeps its old access time and is
// the first evicted after the next restart, ahead of older untouched blobs.
#[nativelink_test]
async fn blob_touched_only_by_has_is_not_evicted_first_after_restart() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let now = SystemTime::now();

    // Write three blobs through the store.
    let touched = DigestInfo::try_new(RELOAD_HASH_A, 4)?;
    let untouched = DigestInfo::try_new(RELOAD_HASH_B, 4)?;
    let recent = DigestInfo::try_new(RELOAD_HASH_C, 4)?;
    {
        let store = Store::new(
            FilesystemStore::<FileEntryImpl>::new(&atime_touch_spec(&content_path, &temp_path, None))
                .await?,
        );
        store
            .update_oneshot(touched, Bytes::from_static(b"aaaa"))
            .await?;
        store
            .update_oneshot(untouched, Bytes::from_static(b"bbbb"))
            .await?;
        store
            .update_oneshot(recent, Bytes::from_static(b"cccc"))
            .await?;
    }
    // Age them as if written a month ago: `touched` last accessed twenty days
    // ago, `untouched` ten days ago and `recent` an hour ago.
    let written = now - hours(24 * 30);
    let touched_path = content_file_of(&content_path, touched)?;
    for (digest, accessed) in [
        (touched, now - hours(24 * 20)),
        (untouched, now - hours(24 * 10)),
        (recent, now - hours(1)),
    ] {
        fs_set_times::set_times(
            content_file_of(&content_path, digest)?,
            Some(accessed.into()),
            Some(written.into()),
        )?;
    }

    // First restart. The blob's only use is the touch path: a `has`.
    {
        let store = Store::new(
            FilesystemStore::<FileEntryImpl>::new(&atime_touch_spec(&content_path, &temp_path, None))
                .await?,
        );
        assert_eq!(store.has(touched).await?, Some(4));
        let written_back = wait_for_atime_after(&touched_path, now - hours(2)).await?;
        info!(
            written_back,
            "access time of the touched blob after its has"
        );
    }

    // Second restart, with room for three of the 4-byte blobs: a fourth
    // forces exactly one eviction.
    let store = Store::new(
        FilesystemStore::<FileEntryImpl>::new(&atime_touch_spec(&content_path, &temp_path, holds_small_files(3)))
            .await?,
    );
    let newcomer = DigestInfo::try_new(ATIME_TOUCH_HASH_D, 4)?;
    store
        .update_oneshot(newcomer, Bytes::from_static(b"dddd"))
        .await?;

    assert_eq!(
        store.has(touched).await?,
        Some(4),
        "the blob touched by a has before the restart must not be evicted first"
    );
    assert_eq!(
        store.has(untouched).await?,
        None,
        "the older untouched blob must be evicted first"
    );
    assert_eq!(store.has(recent).await?, Some(4));
    assert_eq!(store.has(newcomer).await?, Some(4));
    Ok(())
}

// A `has` writes a file's access time at most once per
// `FILESYSTEM_ATIME_TOUCH_INTERVAL`, so repeated `has` calls cost no syscalls.
#[nativelink_test]
async fn has_writes_access_time_at_most_once_per_interval() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let now = SystemTime::now();
    let old = now - hours(24 * 20);
    let digest = DigestInfo::try_new(RELOAD_HASH_A, 4)?;
    write_reload_file(&content_path, digest, 1, b"aaaa", old, old)?;
    let path = content_file_of(&content_path, digest)?;

    let store = Store::new(
        FilesystemStore::<FileEntryImpl>::new(&atime_touch_spec(&content_path, &temp_path, None))
            .await?,
    );
    assert_eq!(store.has(digest).await?, Some(4));
    assert!(
        wait_for_atime_after(&path, now - hours(1)).await?,
        "the first has must write the access time"
    );

    // Put the access time back; a second `has` within the interval must
    // leave it there.
    fs_set_times::set_atime(&path, old.into())?;
    assert_eq!(store.has(digest).await?, Some(4));
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        file_atime(&path)?,
        old,
        "a second has within the interval must not write the access time"
    );
    Ok(())
}

// Right after a restart every loaded entry is due an access-time write, so
// every `has` batch offers one. However many batches arrive, one task writes
// them, one blocking round at a time, and the batches past the queue's
// capacity are dropped and counted.
#[nativelink_test]
async fn has_batches_after_a_restart_share_one_bounded_atime_writer() -> Result<(), Error> {
    const EXTRA: usize = 3;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let old = SystemTime::now() - hours(24 * 20);
    // One file the writer's first round takes, a queue's worth, and EXTRA.
    let count = 1 + ATIME_TOUCH_QUEUE_CAPACITY + EXTRA;
    let digests = (0..count)
        .map(|i| DigestInfo::try_new(&format!("{:064x}", i + 1), 4))
        .collect::<Result<Vec<_>, _>>()?;
    for (generation, digest) in (1..).zip(&digests) {
        write_reload_file(&content_path, *digest, generation, b"abcd", old, old)?;
    }
    let fs_store =
        FilesystemStore::<FileEntryImpl>::new(&atime_touch_spec(&content_path, &temp_path, None))
            .await?;
    let store = Store::new(fs_store.clone());

    // Hold the writer in its first blocking round, and record how many
    // rounds ever run at once.
    let rounds = Arc::new(AtomicU32::new(0));
    let running = Arc::new(AtomicU32::new(0));
    let peak = Arc::new(AtomicU32::new(0));
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    fs_store.set_before_atime_write_hook_for_test(Some(Arc::new({
        let (rounds, running, peak) = (rounds.clone(), running.clone(), peak.clone());
        move || {
            let now_running = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now_running, Ordering::SeqCst);
            if rounds.fetch_add(1, Ordering::SeqCst) == 0 {
                released.lock().recv().ok();
            }
            running.fetch_sub(1, Ordering::SeqCst);
        }
    })));

    // One `has` batch per file.
    assert_eq!(store.has(digests[0]).await?, Some(4));
    for _ in 0..500 {
        if rounds.load(Ordering::SeqCst) > 0 {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        rounds.load(Ordering::SeqCst),
        1,
        "the writer took the first batch"
    );
    for digest in &digests[1..] {
        assert_eq!(store.has(*digest).await?, Some(4));
    }
    let stats = fs_store.atime_touch_stats();
    assert_eq!(
        stats.dropped.load(Ordering::Relaxed),
        EXTRA as u64,
        "the batches past the queue's capacity must be dropped and counted"
    );
    assert_eq!(
        stats.blocking_runs.load(Ordering::Relaxed),
        1,
        "{count} has batches must not start more than the one blocking round"
    );

    release
        .send(())
        .map_err(|_| make_err!(Code::Internal, "the writer stopped waiting"))?;
    let expected_written = (count - EXTRA) as u64;
    for _ in 0..500 {
        if stats.written.load(Ordering::Relaxed) >= expected_written {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stats.written.load(Ordering::Relaxed), expected_written);
    assert_eq!(
        stats.blocking_runs.load(Ordering::Relaxed),
        2,
        "the queued batches must be written in one more round"
    );
    assert_eq!(peak.load(Ordering::SeqCst), 1, "one round at a time");
    Ok(())
}

/// A digest whose hash is `byte` repeated, so its shard is `byte` in hex.
const fn digest_in_shard(byte: u8, value: &str) -> DigestInfo {
    DigestInfo::new([byte; 32], value.len() as u64)
}

/// A cold start makes all 256 shard folders under the content `d2`, and none
/// under the temp `d2`, which stays flat.
#[nativelink_test]
async fn cold_start_makes_every_content_shard() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let _store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        ..Default::default()
    })
    .await?;
    for byte in 0..=u8::MAX {
        let shard = format!("{content_path}/{DIGEST_FOLDER_V2}/{byte:02x}");
        assert!(Path::new(&shard).is_dir(), "{shard} should exist");
    }
    let temp_entries = std::fs::read_dir(format!("{temp_path}/{DIGEST_FOLDER_V2}"))?.count();
    assert_eq!(temp_entries, 0, "the temp d2 folder stays flat");
    Ok(())
}

/// A new digest is published into its shard, not the flat `d2` folder, and is
/// read back from there.
#[nativelink_test]
async fn write_lands_in_its_shard() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = digest_in_shard(0xab, VALUE1);
    store.update_oneshot(digest, VALUE1.into()).await?;

    let shard_dir = digest_content_dir(&content_path, &digest);
    assert!(shard_dir.ends_with("/d2/ab"), "{shard_dir}");
    let names = list_file_names(&shard_dir).await?;
    assert_eq!(names.len(), 1, "{names:?}");
    assert!(names[0].starts_with(&format!("{digest}-")), "{names:?}");
    assert_eq!(
        list_file_names(&format!("{content_path}/{DIGEST_FOLDER_V2}")).await?,
        Vec::<String>::new(),
        "nothing is written to the flat d2 folder"
    );
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

/// A blob left in the flat `d2` folder by an older build is found, read and,
/// once evicted, deleted from the flat folder. It is not moved into a shard.
#[nativelink_test]
async fn flat_layout_blob_is_found_read_and_evicted() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let flat_dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    fs::create_dir_all(&flat_dir).await?;
    let flat_digest = digest_in_shard(0x11, VALUE1);
    let flat_file = format!("{flat_dir}/{flat_digest}-5");
    std::fs::write(&flat_file, VALUE1)?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: holds_small_files(1),
        ..Default::default()
    })
    .await?;
    assert_eq!(
        store.has(flat_digest).await?,
        Some(VALUE1.len() as u64),
        "the flat blob is resident"
    );
    assert_eq!(
        store.get_part_unchunked(flat_digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    assert!(
        Path::new(&flat_file).is_file(),
        "a read leaves the flat blob where it is"
    );

    // A second blob evicts the first (max_count 1).
    let new_digest = digest_in_shard(0x22, VALUE2);
    store.update_oneshot(new_digest, VALUE2.into()).await?;
    store.retirement_settled_for_test().await;
    assert_eq!(
        store.has(flat_digest).await?,
        None,
        "the flat blob is evicted"
    );
    assert!(
        !Path::new(&flat_file).exists(),
        "eviction deletes the flat file"
    );
    assert_eq!(
        list_file_names(&digest_content_dir(&content_path, &new_digest))
            .await?
            .len(),
        1
    );
    Ok(())
}

/// A start over a mixed layout loads the flat and the sharded blobs, keeps
/// only the newest generation of a key found in both, and orders eviction by
/// access time across the two layouts.
#[nativelink_test]
async fn startup_over_mixed_layout_loads_both() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let flat_dir = format!("{content_path}/{DIGEST_FOLDER_V2}");

    // `old_sharded`: sharded, least recently read. `recent_flat`: flat, read
    // more recently. `both`: generation 3 flat, generation 7 sharded.
    let old_sharded = digest_in_shard(0x33, VALUE1);
    let recent_flat = digest_in_shard(0x44, VALUE2);
    let both = digest_in_shard(0x55, VALUE1);
    let old_sharded_dir = digest_content_dir(&content_path, &old_sharded);
    let both_dir = digest_content_dir(&content_path, &both);
    std::fs::create_dir_all(&old_sharded_dir)?;
    std::fs::create_dir_all(&both_dir)?;
    let old_sharded_file = format!("{old_sharded_dir}/{old_sharded}-1");
    let recent_flat_file = format!("{flat_dir}/{recent_flat}-2");
    let both_flat_file = format!("{flat_dir}/{both}-3");
    let both_sharded_file = format!("{both_dir}/{both}-7");
    std::fs::write(&old_sharded_file, VALUE1)?;
    std::fs::write(&recent_flat_file, VALUE2)?;
    std::fs::write(&both_flat_file, VALUE2)?;
    std::fs::write(&both_sharded_file, VALUE1)?;
    let now = SystemTime::now();
    for (file, seconds_ago) in [
        (&old_sharded_file, 3000),
        (&recent_flat_file, 2000),
        (&both_flat_file, 1000),
        (&both_sharded_file, 1000),
    ] {
        std::fs::File::open(file)?.set_times(
            std::fs::FileTimes::new().set_accessed(now - Duration::from_secs(seconds_ago)),
        )?;
    }

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path,
        eviction_policy: holds_small_files(3),
        ..Default::default()
    })
    .await?;
    store.retirement_settled_for_test().await;

    assert_eq!(
        store.get_part_unchunked(old_sharded, 0, None).await?,
        VALUE1.as_bytes()
    );
    assert_eq!(
        store.get_part_unchunked(recent_flat, 0, None).await?,
        VALUE2.as_bytes()
    );
    assert_eq!(
        store.get_part_unchunked(both, 0, None).await?,
        VALUE1.as_bytes(),
        "the sharded generation 7 wins over the flat generation 3"
    );
    assert!(
        !Path::new(&both_flat_file).exists(),
        "the superseded flat generation is retired"
    );

    // The counter continues after the newest generation found in either
    // layout: the next write is generation 8.
    let fresh = digest_in_shard(0x66, VALUE2);
    store.update_oneshot(fresh, VALUE2.into()).await?;
    assert_eq!(
        list_file_names(&digest_content_dir(&content_path, &fresh)).await?,
        vec![format!("{fresh}-8")]
    );
    Ok(())
}

/// Eviction order after a start follows access time, not layout: the least
/// recently read blob goes first whether it is flat or sharded.
#[nativelink_test]
async fn startup_eviction_order_follows_atime_across_layouts() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let flat_dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    let old_sharded = digest_in_shard(0x77, VALUE1);
    let recent_flat = digest_in_shard(0x88, VALUE2);
    let old_sharded_dir = digest_content_dir(&content_path, &old_sharded);
    std::fs::create_dir_all(&old_sharded_dir)?;
    let old_sharded_file = format!("{old_sharded_dir}/{old_sharded}-1");
    let recent_flat_file = format!("{flat_dir}/{recent_flat}-2");
    std::fs::write(&old_sharded_file, VALUE1)?;
    std::fs::write(&recent_flat_file, VALUE2)?;
    let now = SystemTime::now();
    for (file, seconds_ago) in [(&old_sharded_file, 2000), (&recent_flat_file, 1000)] {
        std::fs::File::open(file)?.set_times(
            std::fs::FileTimes::new().set_accessed(now - Duration::from_secs(seconds_ago)),
        )?;
    }

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: holds_small_files(2),
        ..Default::default()
    })
    .await?;
    let fresh = digest_in_shard(0x99, VALUE1);
    store.update_oneshot(fresh, VALUE1.into()).await?;
    store.retirement_settled_for_test().await;

    assert_eq!(
        store.has(old_sharded).await?,
        None,
        "least recently read goes first"
    );
    assert!(!Path::new(&old_sharded_file).exists());
    assert_eq!(store.has(recent_flat).await?, Some(VALUE2.len() as u64));
    assert!(Path::new(&recent_flat_file).is_file());
    Ok(())
}

/// The (from, to) pairs of every publish rename of the stores built by
/// `publish_renames_within_one_directory`.
static RECORDED_PUBLISH_RENAMES: LazyLock<std::sync::Mutex<Vec<(OsString, OsString)>>> =
    LazyLock::new(|| std::sync::Mutex::new(Vec::new()));

/// A publish renames the temporary file to its content name inside one shard
/// directory, so the rename never takes the filesystem-wide rename mutex that
/// a rename between two directories takes.
#[nativelink_test]
async fn publish_renames_within_one_directory() -> Result<(), Error> {
    fn recording_rename(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        RECORDED_PUBLISH_RENAMES
            .lock()
            .unwrap()
            .push((from.to_os_string(), to.to_os_string()));
        std::fs::rename(from, to)
    }
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            ..Default::default()
        },
        recording_rename,
    )
    .await?;
    let oneshot = digest_in_shard(0xc1, VALUE1);
    store.update_oneshot(oneshot, VALUE1.into()).await?;
    let streamed = digest_in_shard(0xc2, VALUE2);
    let (mut tx, rx) = make_buf_channel_pair();
    let (sent, updated) = tokio::join!(
        async move {
            tx.send(VALUE2.into()).await?;
            tx.send_eof()
        },
        store.update(streamed, rx, UploadSizeInfo::ExactSize(VALUE2.len() as u64))
    );
    sent?;
    updated?;

    let renames: Vec<_> = RECORDED_PUBLISH_RENAMES
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, to)| to.to_string_lossy().starts_with(&content_path))
        .cloned()
        .collect();
    assert_eq!(renames.len(), 2, "{renames:?}");
    for (from, to) in &renames {
        let (from, to) = (Path::new(from), Path::new(to));
        assert_eq!(from.parent(), to.parent(), "{from:?} -> {to:?}");
        assert!(
            from.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(SHARD_TEMP_PREFIX),
            "{from:?}"
        );
    }
    Ok(())
}

/// An evicted sharded file that a reader still holds is retired to a
/// temporary name in its own shard, never into the temp directory. (One that
/// nothing holds is deleted where it is; see `retirement_drain_test.rs`.)
#[nativelink_test]
async fn eviction_retires_within_the_shard() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        eviction_policy: holds_small_files(1),
        ..Default::default()
    })
    .await?;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    store.set_after_retire_file_hook_for_test(Some(Arc::new({
        let (seen, content_path, temp_path) =
            (seen.clone(), content_path.clone(), temp_path.clone());
        move || {
            let in_temp_dir = std::fs::read_dir(format!("{temp_path}/{DIGEST_FOLDER_V2}"))
                .map_or(0, Iterator::count);
            let in_shards = shard_temp_files(&content_path).map_or(0, |files| files.len());
            seen.lock().unwrap().push((in_shards, in_temp_dir));
        }
    })));
    let evicted = digest_in_shard(0xd1, VALUE1);
    store.update_oneshot(evicted, VALUE1.into()).await?;
    let held = store.get_file_entry_for_digest(&evicted).await?;
    store
        .update_oneshot(digest_in_shard(0xd2, VALUE2), VALUE2.into())
        .await?;
    store.retirement_settled_for_test().await;
    assert_eq!(store.has(evicted).await?, None);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(1, 0)],
        "the retired file was in its shard, and nothing went to the temp dir"
    );
    drop(held);
    Ok(())
}

/// A temporary file a crash left in a shard, and a file in the wrong shard,
/// are deleted by store construction and never loaded.
#[nativelink_test]
async fn startup_deletes_shard_temps_and_wrong_shard_files() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let good = digest_in_shard(0xe1, VALUE1);
    let misplaced = digest_in_shard(0xe2, VALUE2);
    let shard = digest_content_dir(&content_path, &good);
    std::fs::create_dir_all(&shard)?;
    let good_file = format!("{shard}/{good}-1");
    let temp_file = format!("{shard}/{SHARD_TEMP_PREFIX}{good}-2");
    let misplaced_file = format!("{shard}/{misplaced}-3");
    std::fs::write(&good_file, VALUE1)?;
    std::fs::write(&temp_file, VALUE2)?;
    std::fs::write(&misplaced_file, VALUE2)?;

    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    // Construction has returned: the sweep is done before any write.
    assert!(!Path::new(&temp_file).exists(), "leftover temp deleted");
    assert!(
        !Path::new(&misplaced_file).exists(),
        "wrong-shard file deleted"
    );
    assert!(Path::new(&good_file).is_file());
    assert_eq!(store.has(good).await?, Some(VALUE1.len() as u64));
    assert_eq!(store.has(misplaced).await?, None);
    assert_eq!(
        store.get_evicting_map().len_for_test(),
        1,
        "only the good file is loaded"
    );
    Ok(())
}

/// A shard directory removed while the store runs is made again by the next
/// write into it.
#[nativelink_test]
async fn write_recreates_a_missing_shard() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = digest_in_shard(0xf1, VALUE1);
    let shard = digest_content_dir(&content_path, &digest);
    std::fs::remove_dir(&shard)?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    assert_eq!(list_file_names(&shard).await?.len(), 1);
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

#[nativelink_test]
async fn shutdown_cuts_upload_waiting_for_first_byte() -> Result<(), Error> {
    let fs = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("peek-content"),
        temp_path: make_temp_path("peek-temp"),
        ..Default::default()
    })
    .await?;
    let store = Store::new(fs.clone());
    let (_writer, reader) = make_buf_channel_pair();
    let update = store.update("no-data", reader, UploadSizeInfo::ExactSize(1));
    tokio::pin!(update);
    assert!(poll!(&mut update).is_pending());
    tokio::task::yield_now().await;
    assert_eq!(fs.retirement_accounting().reserved_bytes, 0);
    fs.stop_mutations();
    assert_eq!(
        tokio::time::timeout(TASK_JOIN_LIMIT, update)
            .await
            .unwrap()
            .unwrap_err()
            .code,
        Code::Unavailable
    );
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn shutdown_cuts_upload_waiting_for_space() -> Result<(), Error> {
    let fs = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("reserve-content"),
        temp_path: make_temp_path("reserve-temp"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    fs.update_oneshot(digest, VALUE1.into()).await?;
    let hold = fs.hold_retirement_admission_for_test().await;
    fs.update_oneshot(digest, VALUE2.into()).await?;
    assert!(fs.retirement_accounting().queued_bytes > 0);
    fs.set_retirement_reservation_cap(Some(1));
    let store = Store::new(fs.clone());
    let (mut other_tx, rx) = make_buf_channel_pair();
    other_tx.send(Bytes::from_static(b"b")).await?;
    let other = store.update("waiting", rx, UploadSizeInfo::ExactSize(1));
    tokio::pin!(other);
    assert!(poll!(&mut other).is_pending());
    tokio::time::timeout(TASK_JOIN_LIMIT, async {
        while fs.retirement_accounting().waiting_reservations != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The first byte is in peek; fill both channel slots while reserve is blocked.
    other_tx.send(Bytes::from_static(b"c")).await?;
    other_tx.send(Bytes::from_static(b"d")).await?;
    let stalled_send = other_tx.send(Bytes::from_static(b"e"));
    tokio::pin!(stalled_send);
    assert!(poll!(&mut stalled_send).is_pending());
    // The stop waits for nothing: not for the held retirement, nor for the
    // waiting upload.
    fs.stop_mutations();
    assert_eq!(
        tokio::time::timeout(TASK_JOIN_LIMIT, other)
            .await
            .unwrap()
            .unwrap_err()
            .code,
        Code::Unavailable
    );
    assert!(
        tokio::time::timeout(TASK_JOIN_LIMIT, stalled_send)
            .await
            .unwrap()
            .is_err()
    );
    drop(hold);
    assert_eq!(fs.retirement_accounting().reserved_bytes, 0);
    assert_eq!(fs.retirement_accounting().waiting_reservations, 0);
    Ok(())
}

#[nativelink_test]
async fn shutdown_cuts_download_with_a_stalled_reader() -> Result<(), Error> {
    let fs = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("download-content"),
        temp_path: make_temp_path("download-temp"),
        read_buffer_size: 1,
        ..Default::default()
    })
    .await?;
    let store = Store::new(fs.clone());
    store
        .update_oneshot("slow", Bytes::from_static(b"abcdefgh"))
        .await?;
    let (mut writer, mut reader) = make_buf_channel_pair();
    let download = store.get_part("slow", &mut writer, 0, None);
    tokio::pin!(download);
    tokio::select! {
        chunk = reader.recv() => assert_eq!(chunk?, Bytes::from_static(b"a")),
        result = &mut download => panic!("download finished before the slow reader: {result:?}"),
    }
    // The two-slot channel cannot hold the remaining seven chunks.
    fs.stop_mutations();
    let cut = tokio::time::timeout(TASK_JOIN_LIMIT, download).await.unwrap();
    assert_eq!(cut.unwrap_err().code, Code::Unavailable);
    Ok(())
}


/// Every start scans: a store reopened over a content path finds every blob
/// the last process published, with no index written at its stop, and
/// removes the index checkpoint an earlier build left there. It prints the
/// scan's duration for a store of a known size, the cost a start pays.
#[nativelink_test]
async fn every_start_scans_and_removes_a_leftover_checkpoint() -> Result<(), Error> {
    const BLOBS: usize = 20_000;
    let spec = FilesystemSpec {
        content_path: make_temp_path("scan-content"),
        temp_path: make_temp_path("scan-temp"),
        ..Default::default()
    };
    let store = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    let mut digests = Vec::with_capacity(BLOBS);
    for index in 0..BLOBS {
        let data = Bytes::from(format!("blob {index}"));
        let digest = DigestInfo::new(Sha256::digest(&data).into(), data.len() as u64);
        store.update_oneshot(digest, data).await?;
        digests.push(digest);
    }
    drop(store);
    let leftover = Path::new(&spec.content_path).join(".nativelink-index");
    std::fs::create_dir_all(&leftover)?;
    std::fs::write(leftover.join("clean"), b"")?;

    let started = Instant::now();
    let reopened = FilesystemStore::<FileEntryImpl>::new(&spec).await?;
    let elapsed = started.elapsed();
    println!("start-up scan of {BLOBS} blobs took {elapsed:?}");
    assert!(!leftover.exists());
    let keys: Vec<StoreKey<'_>> = digests.iter().map(|digest| (*digest).into()).collect();
    let found = Store::new(reopened.clone()).has_many(&keys).await?;
    assert_eq!(found.len(), BLOBS);
    assert!(found.iter().all(Option::is_some));
    Ok(())
}

/// A content census counts every file in the content folders against the
/// map: indexed blobs, temporary files apart, and each file the map does not
/// index by why, with its path in the sample. It changes nothing.
#[nativelink_test]
async fn content_census_counts_files_against_entries() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let first = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let second = DigestInfo::try_new(HASH2, VALUE2.len())?;
    store.update_oneshot(first, VALUE1.into()).await?;
    store.update_oneshot(second, VALUE2.into()).await?;

    let census = store.content_census().await?;
    assert_eq!(
        (
            census.files,
            census.temp_files,
            census.unindexed_files,
            census.superseded_files,
            census.entries,
        ),
        (2, 0, 0, 0, 2),
    );
    assert_eq!(census.sample, Vec::<ExtraContentFile>::new());

    // A file of the first digest's shard for a key the map lacks, another
    // generation of the first digest, a name that is no key, and a
    // temporary file.
    let shard = Path::new(&content_path)
        .join(DIGEST_FOLDER_V2)
        .join(digest_shard(&first));
    let absent = DigestInfo::try_new(VALID_HASH, 3)?;
    let resident = store.get_file_entry_for_digest(&first).await?.generation();
    let stale = Generation::new(resident.inner() + 100);
    let no_entry = shard.join(format!("{absent}-1"));
    let other_generation = shard.join(format!("{first}-{stale}"));
    let unparsable = shard.join("not-a-key");
    for path in [&no_entry, &other_generation, &unparsable] {
        std::fs::write(path, b"x")?;
    }
    std::fs::write(shard.join(format!("{SHARD_TEMP_PREFIX}upload")), b"x")?;

    let mut census = store.content_census().await?;
    assert_eq!(
        (
            census.files,
            census.temp_files,
            census.unindexed_files,
            census.superseded_files,
            census.entries,
        ),
        (5, 1, 2, 1, 2),
    );
    census.sample.sort_by(|a, b| a.path.cmp(&b.path));
    let mut expected = vec![
        ExtraContentFile {
            path: no_entry,
            reason: ExtraContentReason::NoEntry,
        },
        ExtraContentFile {
            path: other_generation,
            reason: ExtraContentReason::OtherGeneration { resident },
        },
        ExtraContentFile {
            path: unparsable,
            reason: ExtraContentReason::UnparsableName,
        },
    ];
    expected.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(census.sample, expected);

    // The census neither removed the extra files nor changed the map.
    assert_eq!(store.content_census().await?.files, 5);
    assert_eq!(
        store.get_part_unchunked(first, 0, None).await?,
        VALUE1.as_bytes()
    );
    Ok(())
}

/// The retirement backlog counts an entry that left the map while its
/// retirement waits, and then a retired file while its deletion waits, each
/// with the bytes its entry counted in the map, and both fall to zero once
/// the retirement admission is released.
#[cfg(target_family = "unix")]
#[nativelink_test]
async fn retirement_backlog_counts_queued_retirements_and_deletions() -> Result<(), Error> {
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: make_temp_path("content_path"),
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let entry = store.get_file_entry_for_digest(&digest).await?;
    let entry_bytes = entry.len();
    let lane = store.retirement_lane_of_digest_for_test(&digest);

    let idle = store.retirement_backlog();
    assert_eq!(
        (idle.queued_units, idle.queued_bytes, idle.deletion_files()),
        (0, 0, 0)
    );

    // Displacing the first generation queues its retirement, held here.
    let admission = store.hold_retirement_admission_for_test().await;
    store.update_oneshot(digest, VALUE2.into()).await?;
    // The drain may already have taken the unit, which leaves the queue's
    // unit count but not its bytes until the retirement finishes.
    let queued = store.retirement_backlog();
    assert_eq!(queued.queued_bytes, entry_bytes);
    assert_eq!(queued.deletion_files(), 0);
    drop(admission);
    tokio::time::timeout(Duration::from_secs(60), store.retirement_settled_for_test())
        .await
        .expect("retirement did not finish");

    // This test holds the entry, so its file was renamed rather than
    // deleted; dropping the last hold queues the file's deletion.
    let admission = store.hold_retirement_admission_for_test().await;
    drop(entry);
    let deleting = store.retirement_backlog();
    assert_eq!((deleting.queued_units, deleting.queued_bytes), (0, 0));
    assert_eq!(deleting.deletion_files(), 1);
    assert_eq!(deleting.deletion_bytes(), entry_bytes);
    assert_eq!(deleting.deletion_lanes[lane].files, 1);
    assert_eq!(deleting.deletion_lanes[lane].bytes, entry_bytes);
    assert_eq!(store.content_census().await?.temp_files, 1);

    drop(admission);
    tokio::time::timeout(Duration::from_secs(60), async {
        while store.retirement_backlog().deletion_files() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the retired file was not deleted");
    assert_eq!(store.retirement_backlog().deletion_bytes(), 0);
    assert_eq!(store.content_census().await?.temp_files, 0);
    Ok(())
}

// The retired state (`cas-disk-bound/design.md`, R3, and its tests "The
// leak", "The unlink report" and "Generation-unique names"): every entry that
// leaves the map, or is refused entry, is retiring until its file is
// unlinked, so the names in the content folders are always the resident
// entries plus the retiring ones, and a retirement abandoned on any path ends
// with the file deleted when the entry's last reference drops.

/// How long the retired-state tests wait for background retirement and
/// deletion. Generous: they finish in milliseconds unless something is wrong.
const RETIRED_STATE_WAIT: Duration = Duration::from_secs(60);

/// A blob of `size` bytes whose content names the test, and its digest.
fn retired_state_blob(name: &str, size: usize) -> (DigestInfo, Bytes) {
    let mut data = format!("retired-state-{name}-").into_bytes();
    data.resize(size, b'x');
    let hash: [u8; 32] = Sha256::digest(&data).into();
    (DigestInfo::new(hash, size as u64), Bytes::from(data))
}

/// Every name in a store's content folders: the flat `d2` and `s2` folders
/// and each shard of `d2`, shard directories themselves excepted. Content
/// files, retired files renamed to temporary names, and anything planted in a
/// file's place all count.
fn content_names(content_path: &str) -> Result<u64, Error> {
    let mut count = 0;
    let mut folders = vec![
        Path::new(content_path).join(DIGEST_FOLDER_V2),
        Path::new(content_path).join(STR_FOLDER_V2),
    ];
    let mut index = 0;
    while let Some(folder) = folders.get(index).cloned() {
        index += 1;
        let entries = match std::fs::read_dir(&folder) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(Error::from(err)),
        };
        let is_shard_root = folder == Path::new(content_path).join(DIGEST_FOLDER_V2);
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let is_shard = is_shard_root
                && entry.file_type()?.is_dir()
                && name.len() == 2
                && name.bytes().all(|byte| byte.is_ascii_hexdigit());
            if is_shard {
                folders.push(entry.path());
            } else {
                count += 1;
            }
        }
    }
    Ok(count)
}

/// Names in the content folders starting with `digest`, at any generation.
fn names_of(content_path: &str, digest: &DigestInfo) -> Result<Vec<String>, Error> {
    let prefix = format!("{digest}-");
    let mut names = Vec::new();
    for entry in std::fs::read_dir(digest_content_dir(content_path, digest))? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.starts_with(&prefix) {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

/// The design's invariant: the names on disk are the resident entries plus
/// the retiring ones.
fn assert_disk_is_resident_plus_retiring<Fe: FileEntry>(
    store: &FilesystemStore<Fe>,
    content_path: &str,
    when: &str,
) -> Result<(), Error> {
    let map = store.get_evicting_map();
    let resident = map.entry_count() as u64;
    let retiring = map.retiring();
    assert_eq!(
        content_names(content_path)?,
        resident + retiring.files,
        "{when}: names on disk against {resident} resident and {retiring:?} retiring"
    );
    Ok(())
}

async fn eventually(what: &str, mut condition: impl FnMut() -> Result<bool, Error>) -> Result<(), Error> {
    let deadline = tokio::time::Instant::now() + RETIRED_STATE_WAIT;
    while !condition()? {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

/// A rename that fails (its destination directory is gone) leaves the entry
/// at its content name, retiring and counted; the file is deleted when the
/// last reference drops.
#[nativelink_test]
async fn retired_state_a_failed_rename_is_deleted_at_the_last_drop() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let temp_path = make_temp_path("temp_path");
    // Only a file of the flat layout is retired through the temp directory.
    let flat_dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    std::fs::create_dir_all(&flat_dir)?;
    std::fs::write(format!("{flat_dir}/{digest}-1"), VALUE1)?;
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: temp_path.clone(),
        eviction_policy: None,
        ..Default::default()
    })
    .await?;
    let held = store.get_file_entry_for_digest(&digest).await?;
    fs::remove_dir_all(format!("{temp_path}/{DIGEST_FOLDER_V2}")).await?;

    assert!(
        store
            .get_evicting_map()
            .remove(&StoreKey::Digest(digest))
            .await
    );
    assert!(logs_contain("Failed to rename file"));
    let retiring = store.get_evicting_map().retiring();
    assert_eq!((retiring.files, retiring.bytes), (1, MIN_FILE_DISK_BYTES));
    assert_disk_is_resident_plus_retiring(&store, &content_path, "after the failed rename")?;
    assert!(content_file_exists(&content_path, &StoreKey::Digest(digest)).await?);

    drop(held);
    // The unlink is reported just after it returns.
    eventually("the file to be deleted and its unlink reported", || {
        Ok(content_names(&content_path)? == 0
            && store.get_evicting_map().retiring().files == 0)
    })
    .await?;
    let backlog = store.retirement_backlog();
    assert_eq!((backlog.retiring.files, backlog.retiring.bytes), (0, 0));
    assert_eq!(backlog.unlink_failures, 0);
    Ok(())
}

/// A delete that fails (a directory sits at the file's name) keeps the
/// entry retiring and its bytes counted, is counted as a failed unlink, and
/// is tried again when the last reference drops.
#[nativelink_test]
async fn retired_state_a_failed_delete_stays_retiring_and_counted() -> Result<(), Error> {
    const SIZE: usize = 64;
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: holds_small_files(1),
        ..Default::default()
    })
    .await?;
    let (evicted, evicted_data) = retired_state_blob("failed-delete-evicted", SIZE);
    let (kept, kept_data) = retired_state_blob("failed-delete-kept", SIZE);
    store.update_oneshot(evicted, evicted_data).await?;
    let evicted_path = content_file_path(&content_path, &StoreKey::Digest(evicted)).await?;
    std::fs::remove_file(&evicted_path)?;
    std::fs::create_dir(&evicted_path)?;

    // Fills the store, evicting the first blob.
    store.update_oneshot(kept, kept_data).await?;
    tokio::time::timeout(RETIRED_STATE_WAIT, store.retirement_settled_for_test())
        .await
        .expect("retirement settles");
    // The drain's delete failed, then the last reference's drop tried again.
    eventually("both unlinks to fail", || {
        Ok(store.retirement_backlog().unlink_failures == 2)
    })
    .await?;
    let backlog = store.retirement_backlog();
    assert_eq!(
        (backlog.retiring.files, backlog.retiring.bytes),
        (1, MIN_FILE_DISK_BYTES),
        "a failed unlink keeps its bytes retiring"
    );
    assert_disk_is_resident_plus_retiring(&store, &content_path, "after the failed deletes")?;
    std::fs::remove_dir(&evicted_path)?;
    Ok(())
}

/// A retirement unit that panics is abandoned by the drain, which drops its
/// entry at its content name; the drop deletes the file.
#[nativelink_test]
async fn retired_state_a_panicked_unit_is_deleted_when_dropped() -> Result<(), Error> {
    const SIZE: usize = 64;
    static PANICKED: AtomicBool = AtomicBool::new(false);
    struct PanicsOnce;
    impl FileEntryHooks for PanicsOnce {
        async fn on_unref_async<Fe: FileEntry>(_entry: &Fe) {
            assert!(
                PANICKED.swap(true, Ordering::SeqCst),
                "the retired-state test's unref panics once"
            );
        }
    }
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<TestFileEntry<PanicsOnce>>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: holds_small_files(1),
        ..Default::default()
    })
    .await?;
    let (evicted, evicted_data) = retired_state_blob("panicked-unit-evicted", SIZE);
    let (kept, kept_data) = retired_state_blob("panicked-unit-kept", SIZE);
    store.update_oneshot(evicted, evicted_data).await?;
    store.update_oneshot(kept, kept_data).await?;
    tokio::time::timeout(RETIRED_STATE_WAIT, store.retirement_settled_for_test())
        .await
        .expect("retirement settles");
    assert!(PANICKED.load(Ordering::SeqCst));
    assert_eq!(store.retirement_accounting().panicked_units_total, 1);
    eventually("the abandoned file to be deleted and its unlink reported", || {
        Ok(names_of(&content_path, &evicted)?.is_empty()
            && store.get_evicting_map().retiring().files == 0)
    })
    .await?;
    let retiring = store.get_evicting_map().retiring();
    assert_eq!((retiring.files, retiring.bytes), (0, 0));
    assert_disk_is_resident_plus_retiring(&store, &content_path, "after the drop")?;
    assert_eq!(names_of(&content_path, &kept)?.len(), 1);
    Ok(())
}

/// A `remove_if` cancelled after it took the entry out of the map but before
/// its unref ran drops the entry at its content name (the drop that deleted
/// nothing before, `fs.rs:1969-1973` at 30528c31); the drop deletes it.
#[nativelink_test]
async fn retired_state_a_cancelled_remove_if_deletes_at_the_drop() -> Result<(), Error> {
    const SIZE: usize = 64;
    struct UnrefNeverFinishes;
    impl FileEntryHooks for UnrefNeverFinishes {
        async fn on_unref_async<Fe: FileEntry>(_entry: &Fe) {
            core::future::pending::<()>().await;
        }
    }
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<TestFileEntry<UnrefNeverFinishes>>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: None,
        ..Default::default()
    })
    .await?;
    let (digest, data) = retired_state_blob("cancelled-remove-if", SIZE);
    store.update_oneshot(digest, data).await?;
    let map = store.get_evicting_map();
    let key = StoreKey::Digest(digest);
    let mut removal = Box::pin(map.remove_if(&key, |_| true));
    assert_eq!(poll!(&mut removal), Poll::Pending);
    assert_eq!(map.entry_count(), 0);
    let retiring = map.retiring();
    assert_eq!((retiring.files, retiring.bytes), (1, MIN_FILE_DISK_BYTES));
    assert_disk_is_resident_plus_retiring(&store, &content_path, "while the unref waits")?;

    drop(removal);
    eventually("the file to be deleted and its unlink reported", || {
        Ok(names_of(&content_path, &digest)?.is_empty() && map.retiring().files == 0)
    })
    .await?;
    let retiring = map.retiring();
    assert_eq!((retiring.files, retiring.bytes), (0, 0));
    Ok(())
}

/// A publication that loses to a newer generation of its key is refused by
/// the map, retiring from that step, and its file is deleted.
#[nativelink_test]
async fn retired_state_a_superseded_publication_is_retired() -> Result<(), Error> {
    const SIZE: usize = 64;
    static SUPERSEDED: LazyLock<DigestInfo> =
        LazyLock::new(|| retired_state_blob("superseded-publication", SIZE).0);
    static HELD: AtomicBool = AtomicBool::new(false);
    static RELEASED: AtomicBool = AtomicBool::new(false);
    /// Holds the first publication of the digest until the test releases it.
    fn rename_fn(from: &OsStr, to: &OsStr) -> Result<(), std::io::Error> {
        let publishes_digest = to
            .to_string_lossy()
            .contains(&format!("/{}-", *SUPERSEDED));
        if publishes_digest && !HELD.swap(true, Ordering::SeqCst) {
            while !RELEASED.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        std::fs::rename(from, to)
    }
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let (digest, data) = retired_state_blob("superseded-publication", SIZE);
    let older = {
        let store = store.clone();
        let data = data.clone();
        tokio::spawn(async move { store.update_oneshot(digest, data).await })
    };
    eventually("the older publication to reach its rename", || {
        Ok(HELD.load(Ordering::SeqCst))
    })
    .await?;
    store.update_oneshot(digest, data).await?;
    let newer = names_of(&content_path, &digest)?;
    assert_eq!(newer.len(), 1, "{newer:?}");
    RELEASED.store(true, Ordering::SeqCst);
    older.await.expect("the older publication's task")?;
    assert!(logs_contain("Newer generation already emplaced"));

    tokio::time::timeout(RETIRED_STATE_WAIT, store.retirement_settled_for_test())
        .await
        .expect("retirement settles");
    eventually("the superseded file to be deleted and its unlink reported", || {
        Ok(names_of(&content_path, &digest)? == newer
            && store.get_evicting_map().retiring().files == 0)
    })
    .await?;
    let retiring = store.get_evicting_map().retiring();
    assert_eq!((retiring.files, retiring.bytes), (0, 0));
    assert_disk_is_resident_plus_retiring(&store, &content_path, "after the retirement")?;
    Ok(())
}

/// A scanned file older than another generation of its key on disk is
/// refused through the map at load, retiring, and deleted.
#[nativelink_test]
async fn retired_state_a_file_refused_at_load_is_retired() -> Result<(), Error> {
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let shard_dir = digest_content_dir(&content_path, &digest);
    std::fs::create_dir_all(&shard_dir)?;
    std::fs::write(format!("{shard_dir}/{digest}-1"), VALUE1)?;
    std::fs::write(format!("{shard_dir}/{digest}-2"), VALUE2)?;
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: None,
        ..Default::default()
    })
    .await?;
    // The older generation's file is deleted by its lane's drain, which may
    // still be running when `new` returns, and that drain reports each unlink
    // only after it. Between the two the disk holds one name fewer than the
    // map counts, so equality is checked once the report has caught up. A
    // name the map does not count is never legitimate: the map is read
    // before the disk, and its retiring count only falls after an unlink, so
    // every sample must have no more names than resident plus retiring.
    eventually("the names on disk to equal resident plus retiring after the scan", || {
        let map = store.get_evicting_map();
        let resident = map.entry_count() as u64;
        let retiring = map.retiring();
        let names = content_names(&content_path)?;
        assert!(
            names <= resident + retiring.files,
            "after the scan: {names} names on disk against {resident} resident and {retiring:?} retiring"
        );
        Ok(names == resident + retiring.files)
    })
    .await?;
    eventually("the older generation to be deleted and its unlink reported", || {
        Ok(content_names(&content_path)? == 1
            && store.get_evicting_map().retiring().files == 0)
    })
    .await?;
    assert_eq!(names_of(&content_path, &digest)?, vec![format!("{digest}-2")]);
    let retiring = store.get_evicting_map().retiring();
    assert_eq!((retiring.files, retiring.bytes), (0, 0));
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        Bytes::from(VALUE2)
    );
    Ok(())
}

/// Generation-unique names (design R3): a replaced entry whose retirement is
/// abandoned is dropped at its content name after a newer generation of its
/// key is published; the drop deletes the old generation's file and leaves
/// the newer one in place.
#[nativelink_test]
async fn retired_state_a_retired_drop_leaves_the_newer_generation() -> Result<(), Error> {
    static PANICKED: AtomicBool = AtomicBool::new(false);
    struct PanicsOnce;
    impl FileEntryHooks for PanicsOnce {
        async fn on_unref_async<Fe: FileEntry>(_entry: &Fe) {
            assert!(
                PANICKED.swap(true, Ordering::SeqCst),
                "the retired-state test's unref panics once"
            );
        }
    }
    let digest = DigestInfo::try_new(HASH2, VALUE1.len())?;
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<TestFileEntry<PanicsOnce>>::new(&FilesystemSpec {
        content_path: content_path.clone(),
        temp_path: make_temp_path("temp_path"),
        eviction_policy: None,
        ..Default::default()
    })
    .await?;
    store.update_oneshot(digest, VALUE1.into()).await?;
    let older = names_of(&content_path, &digest)?;
    store.update_oneshot(digest, VALUE2.into()).await?;
    tokio::time::timeout(RETIRED_STATE_WAIT, store.retirement_settled_for_test())
        .await
        .expect("retirement settles");
    assert!(PANICKED.load(Ordering::SeqCst));
    eventually("the older generation to be deleted and its unlink reported", || {
        Ok(names_of(&content_path, &digest)?.len() == 1
            && store.get_evicting_map().retiring().files == 0)
    })
    .await?;
    let remaining = names_of(&content_path, &digest)?;
    assert_ne!(remaining, older, "the newer generation is the one kept");
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        Bytes::from(VALUE2)
    );
    let retiring = store.get_evicting_map().retiring();
    assert_eq!((retiring.files, retiring.bytes), (0, 0));
    Ok(())
}

/// The unlink report (design R1, point 1): a failed publication's temporary
/// file was never an entry, so its unlink lowers nothing and the retiring
/// count stays at zero.
#[nativelink_test]
async fn retired_state_a_failed_publication_reports_nothing() -> Result<(), Error> {
    fn rename_fn(_from: &OsStr, _to: &OsStr) -> Result<(), std::io::Error> {
        Err(std::io::Error::other("publication refused by test"))
    }
    let content_path = make_temp_path("content_path");
    let store = FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
        &FilesystemSpec {
            content_path: content_path.clone(),
            temp_path: make_temp_path("temp_path"),
            eviction_policy: None,
            ..Default::default()
        },
        rename_fn,
    )
    .await?;
    let (digest, data) = retired_state_blob("failed-publication", 64);
    assert!(store.update_oneshot(digest, data).await.is_err());
    eventually("the temporary file to be deleted", || {
        Ok(shard_temp_files(&content_path)?.is_empty())
    })
    .await?;
    let backlog = store.retirement_backlog();
    assert_eq!((backlog.retiring.files, backlog.retiring.bytes), (0, 0));
    assert_eq!(backlog.unlink_failures, 0);
    assert_eq!(content_names(&content_path)?, 0);
    Ok(())
}

/// A file shorter than its digest left on disk before a restart (an older
/// version's truncated write) is indexed at its own length. Handing it out
/// for that digest would give an action a short input.
#[nativelink_test]
async fn a_file_left_short_of_its_digest_is_dropped_on_first_use() -> Result<(), Error> {
    let content_path = make_temp_path("content_path");
    let dir = format!("{content_path}/{DIGEST_FOLDER_V2}");
    fs::create_dir_all(&dir).await?;
    let digest = DigestInfo::try_new(HASH1, VALUE1.len())?;
    std::fs::write(format!("{dir}/{digest}-1"), &VALUE1[..5])?;
    let store = FilesystemStore::<FileEntryImpl>::new(&FilesystemSpec {
        content_path,
        temp_path: make_temp_path("temp_path"),
        ..Default::default()
    })
    .await?;

    let batch = [digest];
    let pins = store.pin_inputs(&batch)?;
    let entries = store.get_pinned(&batch)?;
    assert!(entries[0].is_none());
    let err = store.get_file_entry_for_digest(&digest).await.unwrap_err();
    assert_eq!(err.code, Code::NotFound, "{err:?}");
    drop(pins);
    assert_eq!(store.has(digest).await?, None);
    assert!(list_file_names(&dir).await?.is_empty());
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_round_trip_preserves_logical_and_disk_sizes_and_eviction() -> Result<(), Error> {
    let spec = store_spec(None);
    let digest = DigestInfo::try_new(HASH1, 91)?;
    let probe = ScriptedProbe::lengths();
    probe.script(5, &[8192]);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe).await?;
    store.update_oneshot(digest, "first".into()).await?;
    store
        .update_oneshot(StoreKey::new_str("action"), "second".into())
        .await?;
    store.checkpoint_for_test().await?;
    store.stop_mutations();
    drop(store);

    let probe = ScriptedProbe::lengths();
    let mut bounded = spec;
    bounded.eviction_policy = disk_bound(4 * MIN_FILE_DISK_BYTES);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&bounded, probe.clone())
            .await?;
    assert_eq!(probe.readings_of(5), 0);
    assert_eq!(probe.readings_of(6), 0);
    assert_eq!(store.resident_bytes(), 8192 + MIN_FILE_DISK_BYTES);
    assert_eq!(store.has(digest).await?, Some(5));
    store
        .update_oneshot(StoreKey::new_str("third"), "3".into())
        .await?;
    assert_eq!(store.has(StoreKey::new_str("action")).await?, None);
    assert_eq!(store.has(digest).await?, Some(5));
    assert_eq!(store.resident_bytes(), 8192 + MIN_FILE_DISK_BYTES);
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_crash_keeps_new_publications_and_forgets_removed_names() -> Result<(), Error> {
    let spec = store_spec(None);
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &spec,
        ScriptedProbe::lengths(),
    )
    .await?;
    let key = StoreKey::new_str("action");
    store.update_oneshot(key.borrow(), "v1".into()).await?;
    store
        .update_oneshot(StoreKey::new_str("lost"), "gone".into())
        .await?;
    store.checkpoint_for_test().await?;
    store
        .update_oneshot(key.borrow(), "new-value".into())
        .await?;
    drop(store);
    let dir = Path::new(&spec.content_path).join(STR_FOLDER_V2);
    let lost = std::fs::read_dir(&dir)?
        .flatten()
        .find(|e| e.file_name().to_string_lossy().starts_with("lost-"))
        .unwrap();
    std::fs::remove_file(lost.path())?;
    std::fs::write(
        format!("{}.nativelink-snapshot/writing", spec.content_path),
        b"torn",
    )?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &spec,
        ScriptedProbe::lengths(),
    )
    .await?;
    assert_eq!(store.has(key).await?, Some(9));
    assert_eq!(store.has(StoreKey::new_str("lost")).await?, None);
    assert_eq!(store.resident_bytes(), MIN_FILE_DISK_BYTES);
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_corruption_and_replaced_directory_fall_back_to_metadata() -> Result<(), Error> {
    for mode in ["identity", "manifest", "truncated", "checksum"] {
        let spec = store_spec(None);
        let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
            &spec,
            ScriptedProbe::lengths(),
        )
        .await?;
        store
            .update_oneshot(StoreKey::new_str("action"), "first".into())
            .await?;
        store.checkpoint_for_test().await?;
        drop(store);
        let root = Path::new(&spec.content_path);
        let dir = std::path::PathBuf::from(format!("{}.nativelink-snapshot", spec.content_path));
        match mode {
            "identity" => {
                let old = root.with_extension("old");
                std::fs::rename(root, &old)?;
                std::fs::create_dir(root)?;
                std::fs::rename(old.join(STR_FOLDER_V2), root.join(STR_FOLDER_V2))?;
            }
            "manifest" => std::fs::write(dir.join("current"), b"truncated")?,
            "truncated" => std::fs::write(dir.join("entries.1"), b"corrupt")?,
            _ => {
                let path = dir.join("entries.1");
                let mut bytes = std::fs::read(&path)?;
                let last = bytes.len() - 1;
                bytes[last] ^= 1;
                std::fs::write(path, bytes)?;
            }
        }
        let probe = ScriptedProbe::lengths();
        let store =
            FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
                .await?;
        assert_eq!(probe.readings_of(5), 1, "{mode}");
        assert_eq!(store.has(StoreKey::new_str("action")).await?, Some(5));
    }
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_only_reuses_final_zfs_charges() -> Result<(), Error> {
    let spec = store_spec(None);
    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(10));
    probe.script(5, &[1024, 8192]);
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
            .await?;
    let digest = DigestInfo::try_new(HASH1, 5)?;
    store.update_oneshot(digest, "first".into()).await?;
    probe.set_groups(groups(12));
    let now = Instant::now();
    store.settle_pass_for_test(now).await?;
    store.settle_pass_for_test(now + REREAD_AFTER).await?;
    store
        .update_oneshot(StoreKey::new_str("pending"), "second".into())
        .await?;
    store.checkpoint_for_test().await?;
    drop(store);

    let probe = ScriptedProbe::new(AllocationTiming::AtGroupSync);
    probe.set_groups(groups(13));
    let store =
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
            .await?;
    assert_eq!(store.resident_bytes(), 8192 + MIN_FILE_DISK_BYTES);
    assert_eq!(probe.readings_of(5), 0);
    assert_eq!(probe.readings_of(6), 1);
    assert_eq!(store.settle_accounting().unsettled_files, 1);
    assert_eq!(store.settle_accounting().unsettled_logical_bytes, 6);
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_generation_floor_survives_retirement_and_torn_publication() -> Result<(), Error> {
    let spec = store_spec(None);
    let digest = DigestInfo::try_new(HASH1, 5)?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &spec,
        ScriptedProbe::lengths(),
    )
    .await?;
    store.update_oneshot(digest, "first".into()).await?;
    let old = store.get_file_entry_for_digest(&digest).await?.generation();
    store.checkpoint_for_test().await?;
    drop(store);
    let root = Path::new(&spec.content_path);
    let shard = root.join(DIGEST_FOLDER_V2).join(digest_shard(&digest));
    std::fs::remove_file(shard.join(format!("{digest}-{old}")))?;
    std::fs::write(
        format!("{}.nativelink-snapshot/sealing", spec.content_path),
        b"torn",
    )?;
    let store = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
        &spec,
        ScriptedProbe::lengths(),
    )
    .await?;
    assert_eq!(store.has(digest).await?, None);
    store.update_oneshot(digest, "again".into()).await?;
    assert!(store.get_file_entry_for_digest(&digest).await?.generation() > old);
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_fallback_fences_old_manifest_before_reusing_generations() -> Result<(), Error> {
    let spec = store_spec(None);
    let key = DigestInfo::try_new(HASH1, 5)?;
    let boot = || {
        FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(
            &spec,
            ScriptedProbe::lengths(),
        )
    };
    let first = boot().await?;
    first.update_oneshot(key, "first".into()).await?;
    let old = first.get_file_entry_for_digest(&key).await?.generation();
    first.checkpoint_for_test().await?;
    drop(first);

    let root = Path::new(&spec.content_path);
    let shard = root.join(DIGEST_FOLDER_V2).join(digest_shard(&key));
    std::fs::remove_file(shard.join(format!("{key}-{old}")))?;
    let dir = std::path::PathBuf::from(format!("{}.nativelink-snapshot", spec.content_path));
    let slot = dir.join("entries.1");
    let hidden = dir.join("unavailable");
    std::fs::rename(&slot, &hidden)?;
    let fallback = boot().await?;
    assert!(!dir.join("current").try_exists()?);
    fallback.update_oneshot(key, "again".into()).await?;
    drop(fallback);

    std::fs::rename(hidden, slot)?;
    let probe = ScriptedProbe::lengths();
    let last = FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
        .await?;
    assert_eq!(probe.readings_of(5), 1);
    assert_eq!(last.get_part_unchunked(key, 0, None).await?, "again");
    Ok(())
}

#[cfg(unix)]
#[nativelink_test]
async fn snapshot_checks_restored_files_before_serving_or_linking() -> Result<(), Error> {
    for mode in ["read", "worker", "has", "replace"] {
        let spec = store_spec(None);
        let digest = DigestInfo::try_new(HASH1, 5)?;
        let initial = ScriptedProbe::lengths();
        initial.script(5, &[8192]);
        let first =
            FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, initial).await?;
        first.update_oneshot(digest, "first".into()).await?;
        first.checkpoint_for_test().await?;
        drop(first);

        let path = content_file_of(&spec.content_path, digest)?;
        if mode != "replace" {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
            std::fs::write(&path, b"ab")?;
        }
        let probe = ScriptedProbe::lengths();
        let store =
            FilesystemStore::<FileEntryImpl>::new_with_disk_probe_for_test(&spec, probe.clone())
                .await?;
        assert_eq!(probe.readings_of(5), 0);
        assert_eq!(store.resident_bytes(), 8192);
        if mode == "replace" {
            let replacement = path.with_extension("new");
            std::fs::write(&replacement, b"other")?;
            std::fs::rename(replacement, &path)?;
        }
        match mode {
            "worker" => {
                let batch = [digest];
                let _pins = store.pin_inputs(&batch)?;
                assert!(store.get_pinned(&batch)?[0].is_none());
                assert_eq!(
                    store
                        .get_file_entry_for_digest(&digest)
                        .await
                        .unwrap_err()
                        .code,
                    Code::NotFound
                );
            }
            "has" => assert_eq!(store.has(digest).await?, None),
            _ => assert_eq!(
                store
                    .get_part_unchunked(digest, 0, None)
                    .await
                    .unwrap_err()
                    .code,
                Code::NotFound
            ),
        }
        assert_eq!(store.resident_bytes(), 0, "{mode}");
        assert_eq!(store.has(digest).await?, None);
    }
    Ok(())
}

/// Reads `length` bytes of `digest` from `offset` through `get_part`, and
/// returns each chunk's size and all the bytes, or the read's error.
async fn get_part_chunks(
    store: &Arc<FilesystemStore<FileEntryImpl>>,
    digest: DigestInfo,
    offset: u64,
    length: Option<u64>,
) -> Result<(Vec<usize>, Vec<u8>), Error> {
    let (mut writer, mut reader) = make_buf_channel_pair();
    let store = store.clone();
    let read = spawn!("get_part_chunks", async move {
        store.get_part(digest, &mut writer, offset, length).await
    });
    let mut sizes = Vec::new();
    let mut data = Vec::new();
    loop {
        match reader.recv().await {
            Ok(chunk) if chunk.is_empty() => break,
            Ok(chunk) => {
                sizes.push(chunk.len());
                data.extend_from_slice(&chunk);
            }
            Err(_) => break,
        }
    }
    read.await
        .map_err(|err| make_err!(Code::Internal, "get_part task failed: {err:?}"))??;
    Ok((sizes, data))
}

/// `get_part` reads a part in blocking pieces of whole chunks and still sends
/// it on in chunks of the read buffer's size, only the last shorter, even
/// across pieces, with the bytes of the
/// requested range; a file found shorter than its entry fails with
/// "Unexpected EOF" as `NotFound` and leaves the map, as before.
#[cfg(unix)]
#[nativelink_test]
async fn get_part_sends_read_buffer_sized_chunks_of_the_range() -> Result<(), Error> {
    const READ_BUFFER: usize = 1000;
    // More than two pieces, so chunks cross piece boundaries.
    let value = make_random_data(2 * 1024 * 1024 + 17);
    let digest = DigestInfo::new(Sha256::digest(&value).into(), value.len() as u64);
    let store = Arc::new(
        FilesystemStore::<FileEntryImpl>::new_with_timeout_and_rename_fn(
            &FilesystemSpec {
                content_path: make_temp_path("content_path"),
                temp_path: make_temp_path("temp_path"),
                read_buffer_size: READ_BUFFER as u32,
                ..Default::default()
            },
            |from, to| std::fs::rename(from, to),
        )
        .await?,
    );
    store
        .update_oneshot(digest, Bytes::from(value.clone()))
        .await?;
    let size = value.len() as u64;
    for (offset, length) in [
        (0, None),
        (0, Some(size)),
        (10, Some(2500)),
        (999, None),
        (size, None),
        (500, Some(0)),
        (5, Some(size * 2)),
        (1_048_000 - 3, None),
        (7, Some(1_048_000 + 2_000)),
    ] {
        let (sizes, data) = get_part_chunks(&store, digest, offset, length).await?;
        let start = usize::try_from(offset).unwrap();
        let end = length.map_or(value.len(), |length| {
            value.len().min(start + usize::try_from(length).unwrap())
        });
        assert_eq!(
            data,
            &value[start..end],
            "offset {offset}, length {length:?}"
        );
        let (last, full) = sizes.split_last().unwrap_or((&0, &[]));
        assert!(
            full.iter().all(|&chunk| chunk == READ_BUFFER),
            "offset {offset}, length {length:?}: {sizes:?}"
        );
        assert!(*last <= READ_BUFFER, "offset {offset}, length {length:?}");
    }

    let path = store
        .get_file_entry_for_digest(&digest)
        .await?
        .get_file_path_locked(|path| async move { Ok(path) })
        .await?;
    // Published blobs are read-only.
    std::fs::set_permissions(
        &path,
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o644),
    )?;
    let file = std::fs::OpenOptions::new().write(true).open(&path)?;
    file.set_len(size - 5)?;
    drop(file);
    let err = get_part_chunks(&store, digest, 0, None).await.unwrap_err();
    assert_eq!(err.code, Code::NotFound, "{err:?}");
    assert!(
        err.messages
            .iter()
            .any(|message| message.contains("Unexpected EOF")),
        "{err:?}"
    );
    assert_eq!(store.has(digest).await?, None);
    Ok(())
}
