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

//! Binary checkpoint of the filesystem store's resident index.
//! Version 1 starts with a little-endian version, entry count, payload length and BLAKE3 of the payload.
//! The payload begins with the identity, LRU clock anchor and next generation, followed by entries oldest first.
//! The checksum detects corruption.
//! A future loader must separately establish clean shutdown and exclusive store ownership.

use std::collections::HashSet;
use std::io::{self, Read};

use nativelink_util::common::DigestInfo;
use nativelink_util::store_trait::StoreKey;

use crate::filesystem_store::{Generation, Version};

pub(crate) const DIRECTORY: &str = ".nativelink-index";

fn open_directory(path: &std::path::Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // FlushFileBuffers requires write access to a directory handle.
        options.write(true).custom_flags(0x0200_0000); // FILE_FLAG_BACKUP_SEMANTICS
    }
    options.open(path)
}

/// Complete the unlink durably even if an earlier startup already unlinked the marker.
pub(crate) fn invalidate(content: &std::path::Path) -> io::Result<()> {
    let directory = content.join(DIRECTORY);
    match std::fs::symlink_metadata(&directory) {
        Ok(metadata) if metadata.is_dir() => (),
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Checkpoint metadata path must be a directory",
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    let parent = open_directory(&directory)?;
    match std::fs::remove_file(directory.join("clean")) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    parent.sync_all()
}

/// A marker on an immutable content volume still describes its stored files.
pub(crate) fn invalidate_on_startup(content: &std::path::Path) -> io::Result<()> {
    invalidate(content).or_else(|err| {
        if matches!(
            err.kind(),
            io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
        ) {
            // Permission to unlink the marker can differ from permission to write the CAS.
            #[cfg(unix)]
            if rustix::fs::statvfs(content)?
                .f_flag
                .contains(rustix::fs::StatVfsMountFlags::RDONLY)
            {
                return Ok(());
            }
            #[cfg(windows)]
            if volume_is_read_only(content)? {
                return Ok(());
            }
            #[cfg(not(any(unix, windows)))]
            if err.kind() == io::ErrorKind::ReadOnlyFilesystem {
                return Ok(());
            }
        }
        Err(err)
    })
}

#[cfg(windows)]
fn volume_is_read_only(content: &std::path::Path) -> io::Result<bool> {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use std::ptr::null_mut;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, GetVolumeInformationByHandleW,
    };
    use windows_sys::Win32::System::SystemServices::FILE_READ_ONLY_VOLUME;

    let directory = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(content)?;
    let mut flags = 0;
    // The directory handle stays open and the only requested output points to flags.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            directory.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            &mut flags,
            null_mut(),
            0,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(flags & FILE_READ_ONLY_VOLUME != 0)
    }
}

pub(crate) fn publish(checkpoint: &Checkpoint) -> Result<(), nativelink_error::Error> {
    use std::fs::{self, File};
    use std::io::Write;
    let content = std::path::Path::new(&checkpoint.identity.content_path);
    let dir = content.join(DIRECTORY);
    invalidate(content)?;
    let bytes = checkpoint.encode().map_err(|why| {
        nativelink_error::make_err!(
            nativelink_error::Code::DataLoss,
            "Invalid filesystem index: {why:?}"
        )
    })?;
    fs::create_dir_all(&dir)?;
    open_directory(content)?.sync_all()?;
    let parent = open_directory(&dir)?;
    let temp = dir.join("index.tmp");
    // A crash can leave an unpublished temporary file behind.
    match fs::remove_file(&temp) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    let mut file = File::create_new(&temp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp, dir.join("index"))?;
    parent.sync_all()?;
    let marker = dir.join("clean");
    let clean = File::create_new(&marker)?;
    if let Err(failed) = clean.sync_all().and_then(|()| parent.sync_all()) {
        drop(clean);
        invalidate(content)?;
        return Err(failed.into());
    }
    Ok(())
}

const FORMAT_VERSION: u32 = 1;
// Version, entry count, payload length, and payload hash on the wire.
const HEADER_LEN: usize = 4 + 8 + 8 + blake3::OUT_LEN;

#[derive(Debug, PartialEq, Eq)]
pub struct StoreIdentity {
    /// Exact configured content directory.
    pub content_path: String,
    /// Naming layout for newly published digest entries.
    pub digest_layout: Version,
}

#[derive(Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub key: StoreKey<'static>,
    pub layout: Version,
    pub generation: Generation,
    /// Payload bytes on disk, independent of the digest key's size.
    pub actual_length: u64,
    /// Signed eviction-map timestamp relative to the saved anchor.
    pub seconds_since_anchor: i32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub identity: StoreIdentity,
    /// Wall time at the original eviction map's origin, in Unix seconds.
    pub anchor_unix_seconds: u64,
    /// First generation available for allocation, including generations absent from the index.
    pub next_generation: Generation,
    /// Oldest to newest, preserving the order even for identical timestamps.
    pub entries: Vec<IndexEntry>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    MissingMarker,
    InvalidMarker,
    InvalidAnchor,
    MissingContent,
    VersionMismatch(u32),
    CountMismatch { declared: u64, decoded: u64 },
    HashMismatch,
    IdentityMismatch,
    Truncated,
    Unreadable(io::ErrorKind),
    InvalidUtf8,
    InvalidLayout(u8),
    InvalidKey,
    InvalidGeneration,
    DuplicateKey,
    TrailingData,
}

// These tags belong to the wire format independently of Rust's discriminants.
fn layout_tag(layout: Version) -> u8 {
    match layout {
        Version::Flat => 0,
        Version::V1 => 1,
        Version::V2 => 2,
        Version::V2Sharded => 3,
    }
}

fn read_layout(input: &mut &[u8]) -> Result<Version, Refusal> {
    match take::<1>(input)?[0] {
        0 => Ok(Version::Flat),
        1 => Ok(Version::V1),
        2 => Ok(Version::V2),
        3 => Ok(Version::V2Sharded),
        tag => Err(Refusal::InvalidLayout(tag)),
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Refusal> {
    input
        .split_off(..N)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(Refusal::Truncated)
}

fn write_text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u64).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
}

fn read_text<'a>(input: &mut &'a [u8]) -> Result<&'a str, Refusal> {
    let len = usize::try_from(u64::from_le_bytes(take(input)?)).map_err(|_| Refusal::Truncated)?;
    let bytes = input.split_off(..len).ok_or(Refusal::Truncated)?;
    std::str::from_utf8(bytes).map_err(|_| Refusal::InvalidUtf8)
}

pub(crate) fn read_clean(expected: &StoreIdentity) -> Result<Checkpoint, Refusal> {
    let dir = std::path::Path::new(&expected.content_path).join(DIRECTORY);
    let marker = std::fs::symlink_metadata(dir.join("clean")).map_err(|err| match err.kind() {
        io::ErrorKind::NotFound => Refusal::MissingMarker,
        kind => Refusal::Unreadable(kind),
    })?;
    if !marker.is_file() || marker.len() != 0 {
        return Err(Refusal::InvalidMarker);
    }
    let path = dir.join("index");
    let metadata = std::fs::symlink_metadata(&path).map_err(|e| Refusal::Unreadable(e.kind()))?;
    if !metadata.is_file() {
        return Err(Refusal::Unreadable(io::ErrorKind::InvalidData));
    }
    let index = std::fs::File::open(path).map_err(|e| Refusal::Unreadable(e.kind()))?;
    Checkpoint::read(index, expected)
}

impl Checkpoint {
    fn validate(&self) -> Result<(), Refusal> {
        let mut keys = HashSet::with_capacity(self.entries.len());
        if self.next_generation.inner() == 0 {
            return Err(Refusal::InvalidGeneration);
        }
        for entry in &self.entries {
            if let StoreKey::Digest(key) = &entry.key
                && i64::try_from(key.size_bytes()).is_err()
            {
                return Err(Refusal::InvalidKey);
            }
            if entry.generation >= self.next_generation
                || (matches!(entry.layout, Version::Flat | Version::V1)
                    && entry.generation.inner() != 0)
            {
                return Err(Refusal::InvalidGeneration);
            }
            if let StoreKey::Str(key) = &entry.key
                && (matches!(entry.layout, Version::Flat | Version::V2Sharded)
                    || key.contains(['/', '\0'])
                    || (entry.layout == Version::V1 && matches!(key.as_ref(), "" | "." | "..")))
            {
                return Err(Refusal::InvalidKey);
            }
            if !keys.insert(&entry.key) {
                return Err(Refusal::DuplicateKey);
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, Refusal> {
        self.validate()?;
        let mut out = Vec::new();
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&(self.entries.len() as u64).to_le_bytes());
        let length_at = out.len();
        out.extend_from_slice(&0u64.to_le_bytes());
        let hash_at = out.len();
        out.extend_from_slice(&[0; blake3::OUT_LEN]);
        let payload_at = out.len();
        write_text(&mut out, &self.identity.content_path);
        out.push(layout_tag(self.identity.digest_layout));
        out.extend_from_slice(&self.anchor_unix_seconds.to_le_bytes());
        out.extend_from_slice(&self.next_generation.inner().to_le_bytes());
        for entry in &self.entries {
            match &entry.key {
                StoreKey::Digest(key) => {
                    out.push(0);
                    out.extend_from_slice(&key.packed_hash()[..]);
                    out.extend_from_slice(&key.size_bytes().to_le_bytes());
                }
                StoreKey::Str(key) => {
                    out.push(1);
                    write_text(&mut out, key);
                }
            }
            out.push(layout_tag(entry.layout));
            out.extend_from_slice(&entry.generation.inner().to_le_bytes());
            out.extend_from_slice(&entry.actual_length.to_le_bytes());
            out.extend_from_slice(&entry.seconds_since_anchor.to_le_bytes());
        }
        let payload_len = (out.len() - payload_at) as u64;
        let hash = blake3::hash(&out[payload_at..]);
        out[length_at..hash_at].copy_from_slice(&payload_len.to_le_bytes());
        out[hash_at..payload_at].copy_from_slice(hash.as_bytes());
        Ok(out)
    }

    pub fn read(mut reader: impl Read, expected: &StoreIdentity) -> Result<Self, Refusal> {
        let read_error = |e: io::Error| match e.kind() {
            io::ErrorKind::UnexpectedEof => Refusal::Truncated,
            kind => Refusal::Unreadable(kind),
        };
        let mut header = [0; HEADER_LEN];
        reader.read_exact(&mut header).map_err(read_error)?;
        let mut input = header.as_slice();
        let version = u32::from_le_bytes(take(&mut input)?);
        if version != FORMAT_VERSION {
            return Err(Refusal::VersionMismatch(version));
        }
        let declared = u64::from_le_bytes(take(&mut input)?);
        let payload_len = u64::from_le_bytes(take(&mut input)?);
        let hash = take::<{ blake3::OUT_LEN }>(&mut input)?;
        let mut data = Vec::new();
        reader
            .take(payload_len.saturating_add(1))
            .read_to_end(&mut data)
            .map_err(read_error)?;
        let mut input = data.as_slice();
        match (input.len() as u64).cmp(&payload_len) {
            std::cmp::Ordering::Less => return Err(Refusal::Truncated),
            std::cmp::Ordering::Greater => return Err(Refusal::TrailingData),
            std::cmp::Ordering::Equal => {}
        }
        if blake3::hash(input).as_bytes() != &hash {
            return Err(Refusal::HashMismatch);
        }
        let identity = StoreIdentity {
            content_path: read_text(&mut input)?.to_owned(),
            digest_layout: read_layout(&mut input)?,
        };
        if &identity != expected {
            return Err(Refusal::IdentityMismatch);
        }
        let anchor_unix_seconds = u64::from_le_bytes(take(&mut input)?);
        let next_generation = Generation::new(u64::from_le_bytes(take(&mut input)?));
        // Never allocate from an unchecked count or length supplied by the file.
        let mut entries = Vec::new();
        while !input.is_empty() {
            let key = match take::<1>(&mut input)?[0] {
                0 => StoreKey::Digest(DigestInfo::new(
                    take(&mut input)?,
                    u64::from_le_bytes(take(&mut input)?),
                )),
                1 => StoreKey::Str(read_text(&mut input)?.to_owned().into()),
                _ => return Err(Refusal::InvalidKey),
            };
            entries.push(IndexEntry {
                key,
                layout: read_layout(&mut input)?,
                generation: Generation::new(u64::from_le_bytes(take(&mut input)?)),
                actual_length: u64::from_le_bytes(take(&mut input)?),
                seconds_since_anchor: i32::from_le_bytes(take(&mut input)?),
            });
        }
        let decoded = entries.len() as u64;
        if declared != decoded {
            return Err(Refusal::CountMismatch { declared, decoded });
        }
        let checkpoint = Self {
            identity,
            anchor_unix_seconds,
            next_generation,
            entries,
        };
        checkpoint.validate()?;
        Ok(checkpoint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Checkpoint {
        Checkpoint {
            identity: StoreIdentity {
                content_path: "/store/cas".into(),
                digest_layout: Version::V2Sharded,
            },
            anchor_unix_seconds: 1_795_000_000,
            next_generation: Generation::new(99),
            entries: vec![
                IndexEntry {
                    key: StoreKey::new_str("action"),
                    layout: Version::V1,
                    generation: Generation::new(0),
                    actual_length: 12,
                    seconds_since_anchor: -13,
                },
                IndexEntry {
                    key: StoreKey::Digest(DigestInfo::new([0x77; 32], 340)),
                    layout: Version::V2Sharded,
                    generation: Generation::new(88),
                    actual_length: 1024,
                    seconds_since_anchor: -13,
                },
            ],
        }
    }

    #[test]
    fn mixed_index_round_trip() {
        let checkpoint = fixture();
        let bytes = checkpoint.encode().unwrap();
        assert_eq!(
            Checkpoint::read(bytes.as_slice(), &checkpoint.identity).unwrap(),
            checkpoint
        );
    }

    #[test]
    fn validates_header_and_payload() {
        let ck = fixture();
        let bytes = ck.encode().unwrap();
        let read = |input: &[u8]| Checkpoint::read(input, &ck.identity);
        let mut changed = bytes.clone();
        changed[..4].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(read(&changed), Err(Refusal::VersionMismatch(2)));
        changed.clone_from(&bytes);
        changed[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(
            read(&changed),
            Err(Refusal::CountMismatch {
                declared: u64::MAX,
                decoded: 2
            })
        );
        changed.clone_from(&bytes);
        *changed.last_mut().unwrap() ^= 1;
        assert_eq!(read(&changed), Err(Refusal::HashMismatch));
        for end in 0..bytes.len() {
            assert_eq!(read(&bytes[..end]), Err(Refusal::Truncated));
        }
        changed = bytes;
        changed.push(0);
        assert_eq!(read(&changed), Err(Refusal::TrailingData));
    }

    #[test]
    fn identity_includes_content_path_and_layout() {
        let ck = fixture();
        let bytes = ck.encode().unwrap();
        for wrong in [
            StoreIdentity {
                content_path: "/store/ac".into(),
                digest_layout: Version::V2Sharded,
            },
            StoreIdentity {
                content_path: ck.identity.content_path.clone(),
                digest_layout: Version::V2,
            },
        ] {
            assert_eq!(
                Checkpoint::read(bytes.as_slice(), &wrong),
                Err(Refusal::IdentityMismatch)
            );
        }
    }

    #[test]
    fn preserves_read_failure() {
        struct Denied;
        impl Read for Denied {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::ErrorKind::PermissionDenied.into())
            }
        }
        assert_eq!(
            Checkpoint::read(Denied, &fixture().identity),
            Err(Refusal::Unreadable(io::ErrorKind::PermissionDenied))
        );
    }

    #[test]
    fn rejects_duplicate_winners_and_reused_generation() {
        let mut ck = fixture();
        ck.entries[1].key = StoreKey::new_str("action");
        ck.entries[1].layout = Version::V2;
        assert_eq!(ck.encode(), Err(Refusal::DuplicateKey));
        ck.next_generation = Generation::new(88);
        assert_eq!(ck.encode(), Err(Refusal::InvalidGeneration));
    }

    #[test]
    fn checksum_alone_does_not_validate_a_record() {
        let mut ck = fixture();
        ck.entries.clear();
        let entry_at = ck.encode().unwrap().len();
        ck.entries.push(IndexEntry {
            key: StoreKey::new_str("key"),
            layout: Version::V2,
            generation: Generation::new(11),
            actual_length: 0,
            seconds_since_anchor: 0,
        });
        let bytes = ck.encode().unwrap();
        // A string key has a one-byte tag and an eight-byte length.
        let name_at = entry_at + 1 + 8;
        let layout_at = name_at + 3;
        for (byte, value, why) in [
            (entry_at, 7, Refusal::InvalidKey),
            (name_at, b'/', Refusal::InvalidKey),
            (layout_at, 7, Refusal::InvalidLayout(7)),
            (layout_at + 1, 99, Refusal::InvalidGeneration),
        ] {
            let mut invalid = bytes.clone();
            invalid[byte] = value;
            reframe(&mut invalid);
            assert_eq!(Checkpoint::read(invalid.as_slice(), &ck.identity), Err(why));
        }
    }

    // Reframe an edited payload so semantic tests reach the decoder past length and checksum.
    fn reframe(bytes: &mut [u8]) {
        let (header, payload) = bytes.split_at_mut(HEADER_LEN);
        header[12..20].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        header[20..].copy_from_slice(blake3::hash(payload).as_bytes());
    }

    fn entries_offset() -> usize {
        let mut ck = fixture();
        ck.entries.clear();
        ck.encode().unwrap().len()
    }

    #[test]
    fn reads_only_the_header_or_declared_frame_and_one_extra_byte() {
        let ck = fixture();
        let mut bytes = ck.encode().unwrap();
        let frame_len = bytes.len();
        bytes.extend_from_slice(&[0; 100]);
        let mut input = io::Cursor::new(&bytes);
        assert_eq!(
            Checkpoint::read(&mut input, &ck.identity),
            Err(Refusal::TrailingData)
        );
        assert_eq!(input.position(), frame_len as u64 + 1);

        bytes[..4].copy_from_slice(&2u32.to_le_bytes());
        let mut input = io::Cursor::new(&bytes);
        assert_eq!(
            Checkpoint::read(&mut input, &ck.identity),
            Err(Refusal::VersionMismatch(2))
        );
        assert_eq!(input.position(), HEADER_LEN as u64);
    }

    #[test]
    fn rejects_a_short_entry_inside_a_complete_frame() {
        let ck = fixture();
        let mut bytes = ck.encode().unwrap();
        bytes.pop();
        reframe(&mut bytes);
        assert_eq!(
            Checkpoint::read(bytes.as_slice(), &ck.identity),
            Err(Refusal::Truncated)
        );
    }

    #[test]
    fn rejects_invalid_text_and_duplicate_winners_on_read() {
        let mut ck = fixture();
        ck.entries.truncate(1);
        let mut bytes = ck.encode().unwrap();
        let start = entries_offset();
        let mut bad_text = bytes.clone();
        bad_text[start + 1 + 8] = 0xff;
        reframe(&mut bad_text);
        assert_eq!(
            Checkpoint::read(bad_text.as_slice(), &ck.identity),
            Err(Refusal::InvalidUtf8)
        );

        bytes.extend_from_within(start..);
        bytes[4..12].copy_from_slice(&2u64.to_le_bytes());
        reframe(&mut bytes);
        assert_eq!(
            Checkpoint::read(bytes.as_slice(), &ck.identity),
            Err(Refusal::DuplicateKey)
        );
    }

    #[test]
    fn digest_key_size_must_fit_the_proto_on_write_and_read() {
        let mut ck = fixture();
        ck.entries.remove(0);
        let max = i64::MAX as u64;
        ck.entries[0].key = StoreKey::Digest(DigestInfo::new([7; 32], max));
        let mut bytes = ck.encode().unwrap();
        assert_eq!(
            Checkpoint::read(bytes.as_slice(), &ck.identity).unwrap(),
            ck
        );
        ck.entries[0].key = StoreKey::Digest(DigestInfo::new([7; 32], max + 1));
        assert_eq!(ck.encode(), Err(Refusal::InvalidKey));

        let size_at = entries_offset() + 1 + 32;
        bytes[size_at..size_at + 8].copy_from_slice(&(max + 1).to_le_bytes());
        reframe(&mut bytes);
        assert_eq!(
            Checkpoint::read(bytes.as_slice(), &ck.identity),
            Err(Refusal::InvalidKey)
        );
    }

    #[test]
    fn rejects_string_keys_in_digest_only_layouts_and_invalid_v1_names() {
        let mut ck = fixture();
        ck.entries.truncate(1);
        let bytes = ck.encode().unwrap();
        let length_at = entries_offset() + 1;
        let name_at = length_at + 8;
        let layout_at = name_at + "action".len();
        for layout in [Version::Flat, Version::V2Sharded] {
            let mut invalid = bytes.clone();
            invalid[layout_at] = layout_tag(layout);
            reframe(&mut invalid);
            assert_eq!(
                Checkpoint::read(invalid.as_slice(), &ck.identity),
                Err(Refusal::InvalidKey)
            );
        }
        for name in ["", ".", ".."] {
            let mut invalid = bytes.clone();
            invalid[length_at..name_at].copy_from_slice(&(name.len() as u64).to_le_bytes());
            invalid.splice(name_at..layout_at, name.bytes());
            reframe(&mut invalid);
            assert_eq!(
                Checkpoint::read(invalid.as_slice(), &ck.identity),
                Err(Refusal::InvalidKey)
            );
        }
    }

    #[test]
    fn rejects_legacy_generations_and_a_zero_allocator() {
        let mut ck = fixture();
        ck.entries.remove(0);
        let bytes = ck.encode().unwrap();
        let start = entries_offset();
        let layout_at = start + 1 + 32 + 8;
        for layout in [Version::Flat, Version::V1] {
            let mut invalid = bytes.clone();
            invalid[layout_at] = layout_tag(layout);
            reframe(&mut invalid);
            assert_eq!(
                Checkpoint::read(invalid.as_slice(), &ck.identity),
                Err(Refusal::InvalidGeneration)
            );
        }
        // An empty index isolates the allocator check from the winning-generation check.
        ck.entries.clear();
        let mut invalid = ck.encode().unwrap();
        invalid[start - 8..start].fill(0);
        reframe(&mut invalid);
        assert_eq!(
            Checkpoint::read(invalid.as_slice(), &ck.identity),
            Err(Refusal::InvalidGeneration)
        );
    }

    #[test]
    fn large_index_round_trip() {
        let mut ck = fixture();
        ck.entries = (0..100_000u64)
            .map(|n| IndexEntry {
                key: StoreKey::Digest(DigestInfo::new([0xab; 32], n)),
                generation: Generation::new(n),
                layout: Version::V2Sharded,
                actual_length: n + 1,
                seconds_since_anchor: -7,
            })
            .collect();
        ck.next_generation = Generation::new(100_000);
        let start = std::time::Instant::now();
        let bytes = ck.encode().unwrap();
        let encoded = start.elapsed();
        let start = std::time::Instant::now();
        let decoded = Checkpoint::read(bytes.as_slice(), &ck.identity).unwrap();
        let elapsed = start.elapsed();
        println!(
            "{} entries, {} bytes, encode {encoded:?}, validated decode {elapsed:?}",
            ck.entries.len(),
            bytes.len()
        );
        assert_eq!(ck, decoded);
    }
}
