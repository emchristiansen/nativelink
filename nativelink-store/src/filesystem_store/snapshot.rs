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

//! A checkpoint is a cache of metadata for immutable generations, never a
//! membership list. Directory entries remain authoritative even on a warm
//! start. In particular an old checkpoint cannot resurrect a retired entry
//! or hide a publication made after it was written.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::{DirEntryExt, FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::{
    AllocationTiming, DIGEST_FOLDER_V2, FileEntry, FileType, FilesystemStore, HashMap, PathType,
    STR_FOLDER_V2, Version, all_digest_shards, key_and_generation_from_file_v2,
};

const FORMAT: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Block {
    offset: u64,
    bytes: u64,
    count: u64,
    hash: [u8; 32],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    format: u32,
    directory: (u64, u64),
    next_generation: u64,
    slot: bool,
    blocks: HashMap<String, Block>,
}

fn identity(root: &Path) -> io::Result<(u64, u64)> {
    let meta = fs::metadata(root)?;
    Ok((meta.dev(), meta.ino()))
}

fn directory(root: &Path) -> PathBuf {
    let mut path = root.file_name().unwrap_or_default().to_owned();
    path.push(".nativelink-snapshot");
    root.with_file_name(path)
}

fn data(dir: &Path, slot: bool) -> PathBuf {
    dir.join(if slot { "entries.1" } else { "entries.0" })
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid filesystem snapshot")
}

fn temporary(dir: &Path, name: &str) -> io::Result<File> {
    let path = dir.join(name);
    match fs::remove_file(&path) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    File::create_new(path)
}

// The manifest is the commit point. Neither a torn data file nor a crash
// between the two renames can change the previously published slot.
fn sync_directory(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn publish(
    dir: &Path,
    manifest: Manifest,
    current: &mut Option<Arc<Manifest>>,
    sync: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let bytes = serde_json::to_vec(&manifest)?;
    let mut out = temporary(dir, "sealing")?;
    out.write_all(blake3::hash(&bytes).as_bytes())?;
    out.write_all(&bytes)?;
    out.sync_all()?;
    fs::rename(dir.join("sealing"), dir.join("current"))?;
    // The rename is visible even if the durability barrier fails.
    *current = Some(Arc::new(manifest));
    sync(dir)
}

#[derive(Debug)]
pub(super) struct Snapshot {
    manifest: Arc<Manifest>,
    file: File,
}

#[derive(Debug)]
pub(super) struct Hint {
    pub(super) inode: u64,
    accessed: SystemTime,
    size: u64,
    allocated: u64,
    settled: bool,
}

impl Hint {
    pub(super) fn restore(&self, file_name: String) -> super::ScannedFile {
        super::ScannedFile {
            file_name,
            atime: self.accessed,
            data_size: self.size,
            allocated_bytes: self.allocated,
            is_file: true,
            snapshot_inode: Some(self.inode),
        }
    }
}

impl Snapshot {
    // A scan can reuse generations absent from the surviving names.
    // Fence the old manifest durably before admitting any such writes.
    pub(super) fn load(root: &Path, eligible: bool) -> io::Result<Option<Self>> {
        if eligible {
            match Self::open(root) {
                Ok(snapshot) => return Ok(Some(snapshot)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => (),
                Err(err) => warn!(?err, "Cannot load filesystem snapshot; scanning metadata"),
            }
        }
        let dir = directory(root);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => (),
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Ok(_) => return Err(invalid()),
            Err(err) => return Err(err),
        }
        match fs::remove_file(dir.join("current")) {
            Ok(()) => (),
            Err(err) if err.kind() == io::ErrorKind::NotFound => (),
            Err(err) => return Err(err),
        }
        // Also finish a previous attempt whose unlink succeeded but sync failed.
        File::open(dir)?.sync_all()?;
        Ok(None)
    }

    pub(super) fn open(root: &Path) -> io::Result<Self> {
        let dir = directory(root);
        if !fs::symlink_metadata(&dir)?.is_dir() {
            return Err(invalid());
        }
        let path = dir.join("current");
        if fs::metadata(&path)?.len() > 1024 * 1024 {
            return Err(invalid());
        }
        let bytes = fs::read(path)?;
        let (hash, body) = bytes.split_at_checked(32).ok_or_else(invalid)?;
        if blake3::hash(body).as_bytes() != hash {
            return Err(invalid());
        }
        let manifest: Manifest = serde_json::from_slice(body)?;
        if manifest.format != FORMAT
            || manifest.directory != identity(root)?
            || manifest.next_generation == 0
        {
            return Err(invalid());
        }
        let file = File::open(data(&dir, manifest.slot))?;
        let len = file.metadata()?.len();
        for block in manifest.blocks.values() {
            if block
                .offset
                .checked_add(block.bytes)
                .is_none_or(|end| end > len)
            {
                return Err(invalid());
            }
        }
        Ok(Self {
            manifest: Arc::new(manifest),
            file,
        })
    }

    pub(super) fn next_generation(&self) -> u64 {
        self.manifest.next_generation
    }

    // Read one folder at a time. A bad block costs a scan of that folder;
    // check its bytes before interpreting any records.
    pub(super) fn folder(&self, name: &str) -> HashMap<String, Hint> {
        self.read_folder(name).unwrap_or_else(|err| {
            warn!(name, ?err, "Invalid snapshot block; scanning folder metadata");
            HashMap::new()
        })
    }

    fn read_folder(&self, name: &str) -> io::Result<HashMap<String, Hint>> {
        let Some(block) = self.manifest.blocks.get(name) else {
            return Ok(HashMap::new());
        };
        let mut bytes = Vec::new();
        let len = usize::try_from(block.bytes).map_err(|_| invalid())?;
        bytes.try_reserve_exact(len).map_err(|_| invalid())?;
        bytes.resize(len, 0);
        self.file.read_exact_at(&mut bytes, block.offset)?;
        if *blake3::hash(&bytes).as_bytes() != block.hash {
            return Err(invalid());
        }
        let mut entries = HashMap::new();
        let count = usize::try_from(block.count).map_err(|_| invalid())?;
        if count > len / 34 {
            return Err(invalid());
        }
        entries.try_reserve(count).map_err(|_| invalid())?;
        // Each entry is a byte-length-prefixed UTF-8 V2 name (including
        // generation), four little-endian u64s and a settlement flag.
        let mut input = bytes.as_slice();
        while !input.is_empty() {
            let len = usize::from(input[0]);
            let (name, rest) = input[1..].split_at_checked(len).ok_or_else(invalid)?;
            let name = std::str::from_utf8(name).map_err(|_| invalid())?;
            if super::v2_key_and_generation(name).1 >= self.manifest.next_generation {
                return Err(invalid());
            }
            let (fields, rest) = rest.split_at_checked(33).ok_or_else(invalid)?;
            let number =
                |i| u64::from_le_bytes(fields[i..i + 8].try_into().expect("checked record"));
            let accessed = SystemTime::UNIX_EPOCH
                .checked_add(std::time::Duration::from_secs(number(8)))
                .ok_or_else(invalid)?;
            if fields[32] > 1 {
                return Err(invalid());
            }
            entries.insert(
                name.to_owned(),
                Hint {
                    inode: number(0),
                    accessed,
                    size: number(16),
                    allocated: number(24),
                    settled: fields[32] == 1,
                },
            );
            input = rest;
        }
        if entries.len() as u64 != block.count {
            return Err(invalid());
        }
        // A crash can leave an initial ZFS reading behind for a file
        // whose allocation has changed. Discover those files afresh.
        entries.retain(|_, hint| hint.settled);
        Ok(entries)
    }
}

#[derive(Debug, Default)]
pub(super) struct Publisher {
    // Shutdown needs only the current manifest, never the writer lock.
    current: Mutex<Option<Arc<Manifest>>>,
    writer: Mutex<()>,
}

impl Publisher {
    pub(super) fn new(snapshot: Option<&Snapshot>) -> Self {
        Self {
            current: Mutex::new(snapshot.map(|s| s.manifest.clone())),
            writer: Mutex::new(()),
        }
    }

    fn inactive_slot(&self, dir: &Path) -> io::Result<bool> {
        // Finish any ambiguous commit before recycling the old durable slot.
        sync_directory(dir)?;
        Ok(!self.current.lock().as_ref().is_some_and(|m| m.slot))
    }

    pub(super) fn checkpoint<Fe: FileEntry>(&self, store: &FilesystemStore<Fe>) -> io::Result<()> {
        let _writer = self.writer.lock();
        let root = Path::new(&store.shared_context.content_path);
        let dir = directory(root);
        fs::create_dir_all(&dir)?;
        if !fs::symlink_metadata(&dir)?.is_dir() {
            return Err(invalid());
        }
        let slot = self.inactive_slot(&dir)?;
        let mut manifest = Manifest {
            format: FORMAT,
            directory: identity(root)?,
            next_generation: 0,
            slot,
            blocks: HashMap::new(),
        };
        let mut writer = BufWriter::new(temporary(&dir, "writing")?);
        let mut offset = 0;
        let mut total = 0;
        for folder in [DIGEST_FOLDER_V2.to_owned(), STR_FOLDER_V2.to_owned()]
            .into_iter()
            .chain(all_digest_shards().map(|s| format!("{DIGEST_FOLDER_V2}/{s}")))
        {
            let (ty, version) = match folder.as_str() {
                STR_FOLDER_V2 => (FileType::String, Version::V2),
                DIGEST_FOLDER_V2 => (FileType::Digest, Version::V2),
                _ => (FileType::Digest, Version::V2Sharded),
            };
            let mut hash = blake3::Hasher::new();
            let mut count = 0;
            let start = offset;
            for item in fs::read_dir(root.join(&folder))? {
                if store.stopping.is_cancelled() {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let item = item?;
                let Ok(name) = item.file_name().into_string() else {
                    continue;
                };
                let Ok((key, generation)) = key_and_generation_from_file_v2(&name, ty) else {
                    continue;
                };
                // Migration can reuse generation zero for a legacy name.
                if generation.inner() == 0 || !item.file_type()?.is_file() {
                    continue;
                }
                let Ok(len) = u8::try_from(name.len()) else {
                    continue;
                };
                let key = key.into_owned();
                // Never take the path lock blocking under the map lock.
                // Busy, unpublished and retiring paths just miss the hint.
                let Some((size, allocated, settled, seconds)) = store
                    .evicting_map
                    .peek_with_age(&key, |entry, seconds| {
                        let path = entry.get_encoded_file_path().try_read()?;
                        if !matches!(path.path_type, PathType::Content)
                            || path.version != version
                            || entry.generation() != generation
                        {
                            return None;
                        }
                        let settled = store.disk_probe.allocation_timing()
                            == AllocationTiming::AtWrite
                            || path.settled.load(Ordering::Acquire);
                        Some((
                            entry.data_size(),
                            entry.residence().stored_size(),
                            settled,
                            seconds,
                        ))
                    })
                    .flatten()
                else {
                    continue;
                };
                let atime = store
                    .anchor_seconds
                    .saturating_add_signed(i64::from(seconds));
                for part in [
                    &[len][..],
                    name.as_bytes(),
                    &item.ino().to_le_bytes(),
                    &atime.to_le_bytes(),
                    &size.to_le_bytes(),
                    &allocated.to_le_bytes(),
                    &[u8::from(settled)],
                ] {
                    writer.write_all(part)?;
                    hash.update(part);
                    offset += part.len() as u64;
                }
                count += 1;
            }
            if count > 0 {
                total += count;
                manifest.blocks.insert(
                    folder,
                    Block {
                        offset: start,
                        count,
                        bytes: offset - start,
                        hash: *hash.finalize().as_bytes(),
                    },
                );
            }
        }
        writer.flush()?;
        writer.get_ref().sync_all()?;
        // Publish the allocation floor after sampling the last generation.
        // A subsequent boot must reserve even the IDs of absent records.
        let mut current = self.current.lock();
        if store.stopping.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        fs::rename(dir.join("writing"), data(&dir, slot))?;
        File::open(&dir)?.sync_all()?;
        manifest.next_generation = store.next_generation.load(Ordering::Acquire);
        publish(&dir, manifest, &mut current, sync_directory)?;
        tracing::info!(?root, total, "Published filesystem snapshot");
        Ok(())
    }

    pub(super) fn stop(&self, root: &Path, next: u64) {
        let Some(mut current) = self.current.try_lock() else {
            return;
        };
        if let Some(manifest) = current.as_ref() {
            let mut stopped = (**manifest).clone();
            stopped.next_generation = next;
            if let Err(err) = publish(&directory(root), stopped, &mut current, sync_directory) {
                warn!(?root, ?err, "Could not seal filesystem snapshot");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_failed_manifest_sync_protects_visible_slot_on_retry() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("content");
        fs::create_dir(&root)?;
        let dir = directory(&root);
        fs::create_dir(&dir)?;
        let publisher = Publisher::default();
        let slot = publisher.inactive_slot(&dir)?;
        fs::write(data(&dir, slot), b"committed")?;
        let manifest = Manifest {
            format: FORMAT,
            directory: identity(&root)?,
            next_generation: 17,
            slot,
            blocks: HashMap::new(),
        };
        let failed = publish(&dir, manifest, &mut publisher.current.lock(), |_| {
            Err(io::Error::other("injected directory sync failure"))
        });
        assert!(failed.is_err());
        let retry = publisher.inactive_slot(&dir)?;
        assert_ne!(slot, retry);
        fs::write(dir.join("writing"), b"uncommitted")?;
        fs::rename(dir.join("writing"), data(&dir, retry))?;
        // Crash before the retry can replace the manifest.
        let visible = Snapshot::open(&root)?;
        assert_eq!(visible.next_generation(), 17);
        assert_eq!(fs::read(data(&dir, visible.manifest.slot))?, b"committed");
        Snapshot::load(&root, false)?;
        assert!(Snapshot::load(&root, true)?.is_none());
        Ok(())
    }
}
