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

use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use bytes::Bytes;
use mock_instant::thread_local::MockClock;
use nativelink_config::stores::EvictionPolicy;
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_util::common::DigestInfo;
use nativelink_util::evicting_map::{
    EvictingMap, LenEntry, RemoveItemCallback, Residence, ResidenceState, RetiringCount,
    UnlinkReport,
};
use nativelink_util::instant_wrapper::MockInstantWrapped;
use pretty_assertions::assert_eq;

#[derive(Clone, Debug)]
pub struct BytesWrapper(Bytes, Arc<Residence>);

impl PartialEq for BytesWrapper {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for BytesWrapper {}

impl LenEntry for BytesWrapper {
    #[inline]
    fn len(&self) -> u64 {
        Bytes::len(&self.0) as u64
    }

    fn residence(&self) -> &Residence {
        &self.1
    }

    #[inline]
    fn is_empty(&self) -> bool {
        Bytes::is_empty(&self.0)
    }
}

impl From<Bytes> for BytesWrapper {
    #[inline]
    fn from(bytes: Bytes) -> Self {
        let len = bytes.len() as u64;
        Self(bytes, Arc::new(Residence::new(UnlinkReport::AtDrop, len)))
    }
}

const HASH1: &str = "0123456789abcdef000000000000000000000000000000000123456789abcdef";
const HASH2: &str = "123456789abcdef000000000000000000000000000000000123456789abcdef1";
const HASH3: &str = "23456789abcdef000000000000000000000000000000000123456789abcdef12";
const HASH4: &str = "3456789abcdef000000000000000000000000000000000123456789abcdef012";

#[nativelink_test]
async fn insert_purges_at_max_count() -> Result<(), Error> {
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 3,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::new().into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::new().into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::new().into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH4, 0)?, Bytes::new().into())
        .await;

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        Some(0),
        "Expected map to have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        Some(0),
        "Expected map to have item 3"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH4, 0)?)
            .await,
        Some(0),
        "Expected map to have item 4"
    );

    Ok(())
}

#[nativelink_test]
async fn insert_purges_at_max_bytes() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 17,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH4, 0)?, Bytes::from(DATA).into())
        .await;

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        None,
        "Expected map to not have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 3"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH4, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 4"
    );

    Ok(())
}

#[nativelink_test]
async fn size_queries_report_content_len_while_eviction_charges_len() -> Result<(), Error> {
    #[derive(Clone, Debug)]
    struct BlockEntry {
        content: u64,
        on_disk: u64,
        residence: Arc<Residence>,
    }
    impl LenEntry for BlockEntry {
        fn len(&self) -> u64 {
            self.on_disk
        }
        fn content_len(&self) -> u64 {
            self.content
        }
        fn residence(&self) -> &Residence {
            &self.residence
        }
        fn is_empty(&self) -> bool {
            self.content == 0
        }
    }
    let block = |content| BlockEntry {
        content,
        on_disk: 4096,
        residence: Arc::new(Residence::new(UnlinkReport::AtDrop, 4096)),
    };

    let evicting_map = EvictingMap::<String, String, BlockEntry, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 3 * 4096,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    evicting_map.insert("a".to_string(), block(100)).await;
    evicting_map.insert("b".to_string(), block(200)).await;
    assert_eq!(evicting_map.size_for_key(&"a".to_string()).await, Some(100));
    assert_eq!(evicting_map.size_for_key(&"b".to_string()).await, Some(200));

    // Three blocks reach max_bytes, so the least recently used entry goes;
    // charged by content (600 bytes) nothing would be evicted.
    evicting_map.insert("c".to_string(), block(300)).await;
    let keys = ["a".to_string(), "b".to_string(), "c".to_string()];
    let mut results = [None, None, None];
    evicting_map
        .sizes_for_keys(keys.iter(), &mut results[..], true /* peek */)
        .await;
    assert_eq!(results, [None, Some(200), Some(300)]);
    Ok(())
}

#[nativelink_test]
async fn leased_key_survives_fast_tier_pressure_until_released() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 1,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let leased_key = DigestInfo::try_new(HASH1, 0)?;
    let other_key = DigestInfo::try_new(HASH2, 0)?;

    // Reserve the key before it is populated. This is the ordering used by an
    // action input lease and is the race the regression test protects.
    evicting_map.lease_key(leased_key);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(other_key, Bytes::from(DATA).into())
        .await;

    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        Some(DATA.len() as u64),
        "leased input must remain available while another blob is inserted",
    );
    assert_eq!(
        evicting_map.size_for_key(&other_key).await,
        None,
        "unleased blob should be the eviction candidate",
    );

    evicting_map.release_key(&leased_key).await;
    evicting_map
        .insert(other_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        None,
        "released input may be evicted after its action completes",
    );

    Ok(())
}

#[nativelink_test]
async fn all_leased_entries_can_temporarily_exceed_capacity() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 1,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let first_key = DigestInfo::try_new(HASH1, 0)?;
    let second_key = DigestInfo::try_new(HASH2, 0)?;

    // With no evictable victim, pressure insertion must not evict active
    // inputs just to satisfy max_count.
    evicting_map.lease_key(first_key);
    evicting_map.lease_key(second_key);
    evicting_map
        .insert(first_key, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(second_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(evicting_map.len_for_test(), 2);
    assert!(logs_contain(
        "Eviction requested, but every resident entry is leased"
    ));

    // Releasing one lease makes the retained entry an ordinary victim again.
    evicting_map.release_key(&first_key).await;
    assert_eq!(
        evicting_map.size_for_key(&first_key).await,
        None,
        "released entry should be trimmed once an unleased victim exists",
    );
    assert_eq!(
        evicting_map.size_for_key(&second_key).await,
        Some(DATA.len() as u64),
        "the still-leased entry must remain available",
    );

    Ok(())
}

#[nativelink_test]
async fn removing_leased_key_preserves_lease_until_release() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 1,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let leased_key = DigestInfo::try_new(HASH1, 0)?;
    let other_key = DigestInfo::try_new(HASH2, 0)?;

    // Explicit removal deletes the resident value but intentionally leaves
    // the lease active so a subsequent population cannot race with eviction.
    evicting_map.lease_key(leased_key);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    assert!(evicting_map.remove(&leased_key).await);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        Some(DATA.len() as u64),
        "reinserted leased value must remain resident",
    );

    // The final release must clear the lease even when the key was removed
    // and repopulated while the lease was active.
    evicting_map.release_key(&leased_key).await;
    evicting_map
        .insert(other_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        None,
        "reinserted value should become evictable after release",
    );
    assert_eq!(
        evicting_map.size_for_key(&other_key).await,
        Some(DATA.len() as u64),
    );

    Ok(())
}

#[nativelink_test]
async fn evictable_lru_tracks_unleased_access() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 3,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let first_key = DigestInfo::try_new(HASH1, 0)?;
    let leased_key = DigestInfo::try_new(HASH2, 0)?;
    let third_key = DigestInfo::try_new(HASH3, 0)?;
    let fourth_key = DigestInfo::try_new(HASH4, 0)?;

    evicting_map
        .insert(first_key, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(third_key, Bytes::from(DATA).into())
        .await;

    // Removing a key from the evictable index must not make the next
    // unleased insertion scan or evict the active input.
    evicting_map.lease_key(leased_key);
    // A normal read promotes both indexes. If only the resident LRU were
    // updated, `first_key` would be selected instead of `third_key`.
    assert_eq!(
        evicting_map.get(&first_key).await,
        Some(Bytes::from(DATA).into())
    );
    evicting_map
        .insert(fourth_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&first_key).await,
        Some(DATA.len() as u64),
        "an unleased read must promote the evictable LRU as well",
    );
    assert_eq!(
        evicting_map.size_for_key(&third_key).await,
        None,
        "the least-recently used unleased entry should be evicted",
    );
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        Some(DATA.len() as u64),
        "leased entries are never eviction candidates",
    );

    Ok(())
}

#[nativelink_test]
async fn remove_if_tracks_unleased_access() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 3,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let first_key = DigestInfo::try_new(HASH1, 0)?;
    let second_key = DigestInfo::try_new(HASH2, 0)?;
    let third_key = DigestInfo::try_new(HASH3, 0)?;
    let fourth_key = DigestInfo::try_new(HASH4, 0)?;

    for key in [first_key, second_key, third_key] {
        evicting_map.insert(key, Bytes::from(DATA).into()).await;
    }
    assert!(
        !evicting_map.remove_if(&first_key, |_| false).await,
        "the conditional removal should leave the entry resident",
    );
    evicting_map
        .insert(fourth_key, Bytes::from(DATA).into())
        .await;

    assert_eq!(
        evicting_map.size_for_key(&first_key).await,
        Some(DATA.len() as u64),
        "remove_if must promote the evictable LRU with the resident LRU",
    );
    assert_eq!(
        evicting_map.size_for_key(&second_key).await,
        None,
        "the least-recently used unleased entry should be evicted",
    );

    Ok(())
}

#[nativelink_test]
async fn released_lease_reenters_evictable_lru_as_mru() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 2,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let older_key = DigestInfo::try_new(HASH1, 0)?;
    let leased_key = DigestInfo::try_new(HASH2, 0)?;
    let resident_key = DigestInfo::try_new(HASH3, 0)?;

    evicting_map
        .insert(older_key, Bytes::from(DATA).into())
        .await;
    evicting_map.lease_key(leased_key);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(resident_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&older_key).await,
        None,
        "the ordinary unleased entry should be evicted while the lease is active",
    );

    // Releasing a resident key re-enters the candidate index as MRU. The
    // existing unleased `resident_key` is therefore evicted before the just-released
    // key when another item creates pressure.
    evicting_map.release_key(&leased_key).await;
    evicting_map
        .insert(older_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        Some(DATA.len() as u64),
        "a released key should re-enter as MRU",
    );
    assert_eq!(
        evicting_map.size_for_key(&resident_key).await,
        None,
        "older unleased entries should be evicted before a just-released key",
    );

    Ok(())
}

#[nativelink_test]
async fn leased_key_batch_release_preserves_reference_counts() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 1,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let leased_key = DigestInfo::try_new(HASH1, 0)?;
    let other_key = DigestInfo::try_new(HASH2, 0)?;

    // Three references let the batch release exercise both duplicate keys and
    // the remaining reference-counted lease.
    evicting_map.lease_key(leased_key);
    evicting_map.lease_key(leased_key);
    evicting_map.lease_key(leased_key);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    evicting_map.release_keys([&leased_key, &leased_key]).await;

    evicting_map
        .insert(other_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        Some(DATA.len() as u64),
        "one remaining lease must keep the input available",
    );
    assert_eq!(
        evicting_map.size_for_key(&other_key).await,
        None,
        "unleased pressure entry should be evicted first",
    );

    evicting_map.release_keys([&leased_key]).await;
    evicting_map
        .insert(other_key, Bytes::from(DATA).into())
        .await;
    assert_eq!(
        evicting_map.size_for_key(&leased_key).await,
        None,
        "the final release must re-enable normal eviction",
    );

    Ok(())
}

#[nativelink_test]
async fn batch_pins_preserve_order_and_refresh_leased_entries() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_seconds: 5,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let hit = DigestInfo::try_new(HASH1, 0)?;
    let miss = DigestInfo::try_new(HASH2, 0)?;
    let value = BytesWrapper::from(Bytes::from_static(b"resident"));
    map.insert(hit, value.clone()).await;
    MockClock::advance(Duration::from_secs(10));

    let mut keys = [hit; 66];
    keys[63] = miss;
    map.lease_keys(&keys);
    let entries = map.get_leased(&keys);
    assert_eq!(entries.len(), keys.len());
    for (key, entry) in keys.iter().zip(entries) {
        assert_eq!(entry.as_ref(), (*key == hit).then_some(&value));
    }
    map.insert(miss, Bytes::new().into()).await;
    map.release_keys(keys.iter()).await;
    assert_eq!(map.get(&hit).await, Some(value));
    MockClock::advance(Duration::from_secs(10));
    assert_eq!(map.get(&hit).await, None);
    assert_eq!(map.get(&miss).await, None);
    Ok(())
}

#[nativelink_test]
async fn leased_key_survives_ttl_until_released() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 5,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let leased_key = DigestInfo::try_new(HASH1, 0)?;

    evicting_map.lease_key(leased_key);
    evicting_map
        .insert(leased_key, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(10));

    let mut result = [None];
    evicting_map
        .sizes_for_keys([&leased_key], &mut result, true)
        .await;
    assert_eq!(
        result[0],
        Some(DATA.len() as u64),
        "TTL expiry must not remove a leased input",
    );

    evicting_map.release_key(&leased_key).await;
    result[0] = None;
    evicting_map
        .sizes_for_keys([&leased_key], &mut result, true)
        .await;
    assert_eq!(
        result[0], None,
        "expired input may be reaped after its lease is released",
    );

    Ok(())
}

#[nativelink_test]
async fn insert_purges_to_low_watermark_at_max_bytes() -> Result<(), Error> {
    const DATA: &str = "12345678";
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 17,
            evict_bytes: 9,
        },
        MockInstantWrapped::default(),
    );
    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::from(DATA).into())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH4, 0)?, Bytes::from(DATA).into())
        .await;

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        None,
        "Expected map to not have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        None,
        "Expected map to not have item 3"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH4, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 4"
    );

    Ok(())
}

#[nativelink_test]
async fn insert_purges_at_max_seconds() -> Result<(), Error> {
    const DATA: &str = "12345678";

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 5,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH4, 0)?, Bytes::from(DATA).into())
        .await;

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 3"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH4, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 4"
    );

    Ok(())
}

#[nativelink_test]
async fn get_refreshes_time() -> Result<(), Error> {
    const DATA: &str = "12345678";

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 3,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map.get(&DigestInfo::try_new(HASH1, 0)?).await; // HASH1 should now be last to be evicted.
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::from(DATA).into())
        .await; // This will trigger an eviction.

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        None,
        "Expected map to not have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        Some(DATA.len() as u64),
        "Expected map to have item 3"
    );

    Ok(())
}

#[nativelink_test]
async fn unref_called_on_replace() -> Result<(), Error> {
    #[derive(Debug)]
    struct MockEntry {
        data: Bytes,
        unref_called: AtomicBool,
        residence: Residence,
    }

    impl LenEntry for MockEntry {
        fn len(&self) -> u64 {
            // Note: We are not testing this functionality.
            0
        }

        fn residence(&self) -> &Residence {
            &self.residence
        }

        fn is_empty(&self) -> bool {
            unreachable!("We are not testing this functionality");
        }

        async fn unref(&self) {
            self.unref_called.store(true, Ordering::Relaxed);
        }
    }

    const DATA1: &str = "12345678";
    const DATA2: &str = "87654321";

    let evicting_map =
        EvictingMap::<DigestInfo, DigestInfo, Arc<MockEntry>, MockInstantWrapped>::new(
            &EvictionPolicy {
                max_count: 1,
                max_seconds: 0,
                max_bytes: 0,
                evict_bytes: 0,
            },
            MockInstantWrapped::default(),
        );

    let (entry1, entry2) = {
        let entry1 = Arc::new(MockEntry {
            data: Bytes::from(DATA1),
            unref_called: AtomicBool::new(false),
            residence: Residence::new(UnlinkReport::AtDrop, 0),
        });
        evicting_map
            .insert(DigestInfo::try_new(HASH1, 0)?, entry1.clone())
            .await;

        let entry2 = Arc::new(MockEntry {
            data: Bytes::from(DATA2),
            unref_called: AtomicBool::new(false),
            residence: Residence::new(UnlinkReport::AtDrop, 0),
        });
        evicting_map
            .insert(DigestInfo::try_new(HASH1, 0)?, entry2.clone())
            .await;
        (entry1, entry2)
    };

    let existing_entry = evicting_map
        .get(&DigestInfo::try_new(HASH1, 0)?)
        .await
        .unwrap();
    assert_eq!(existing_entry.data, DATA2);

    assert!(entry1.unref_called.load(Ordering::Relaxed));
    assert!(!entry2.unref_called.load(Ordering::Relaxed));

    Ok(())
}

#[nativelink_test]
async fn contains_key_refreshes_time() -> Result<(), Error> {
    const DATA: &str = "12345678";

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 3,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH2, 0)?, Bytes::from(DATA).into())
        .await;
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
        .await; // HASH1 should now be last to be evicted.
    MockClock::advance(Duration::from_secs(2));
    evicting_map
        .insert(DigestInfo::try_new(HASH3, 0)?, Bytes::from(DATA).into())
        .await; // This will trigger an eviction.

    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        None,
        "Expected map to not have item 1"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH2, 0)?)
            .await,
        None,
        "Expected map to not have item 2"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH3, 0)?)
            .await,
        Some(8),
        "Expected map to have item 3"
    );

    Ok(())
}

#[nativelink_test]
async fn hashes_equal_sizes_different_doesnt_override() -> Result<(), Error> {
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    let value1 = BytesWrapper::from(Bytes::from_static(b"12345678"));
    let value2 = BytesWrapper::from(Bytes::from_static(b"87654321"));
    evicting_map
        .insert(DigestInfo::try_new(HASH1, 0)?, value1.clone())
        .await;
    evicting_map
        .insert(DigestInfo::try_new(HASH1, 1)?, value2.clone())
        .await;
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 0)?)
            .await,
        Some(value1.len()),
        "HASH1/0 should exist"
    );
    assert_eq!(
        evicting_map
            .size_for_key(&DigestInfo::try_new(HASH1, 1)?)
            .await,
        Some(value2.len()),
        "HASH1/1 should exist"
    );

    assert_eq!(
        evicting_map
            .get(&DigestInfo::try_new(HASH1, 0)?)
            .await
            .unwrap(),
        value1
    );
    assert_eq!(
        evicting_map
            .get(&DigestInfo::try_new(HASH1, 1)?)
            .await
            .unwrap(),
        value2
    );

    Ok(())
}

#[nativelink_test]
async fn get_evicts_on_time() -> Result<(), Error> {
    const DATA: &str = "12345678";

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 5,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    let digest_info1: DigestInfo = DigestInfo::try_new(HASH1, 0)?;
    evicting_map
        .insert(digest_info1, Bytes::from(DATA).into())
        .await;

    // Getting from map before time has expired should return the value.
    assert_eq!(
        evicting_map.get(&digest_info1).await,
        Some(Bytes::from(DATA).into())
    );

    MockClock::advance(Duration::from_secs(10));

    // Getting from map after time has expired should return None.
    assert_eq!(evicting_map.get(&digest_info1).await, None);

    Ok(())
}

#[nativelink_test]
async fn remove_evicts_on_time() -> Result<(), Error> {
    const DATA: &str = "12345678";

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 5,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    let digest_info1: DigestInfo = DigestInfo::try_new(HASH1, 0)?;
    evicting_map
        .insert(digest_info1, Bytes::from(DATA).into())
        .await;

    let digest_info2: DigestInfo = DigestInfo::try_new(HASH2, 0)?;
    evicting_map
        .insert(digest_info2, Bytes::from(DATA).into())
        .await;

    // Removing digest before time has expired should return true.
    assert!(evicting_map.remove(&digest_info2).await);

    MockClock::advance(Duration::from_secs(10));

    // Removing digest after time has expired should return false.
    assert!(!evicting_map.remove(&digest_info1).await);

    Ok(())
}

#[nativelink_test]
async fn range_multiple_items_test() -> Result<(), Error> {
    async fn get_map_range(
        evicting_map: &EvictingMap<String, String, BytesWrapper, MockInstantWrapped>,
        range: impl core::ops::RangeBounds<String> + Send,
    ) -> Vec<(String, Bytes)> {
        let mut found_values = Vec::new();
        evicting_map.range(range, |k, v: &BytesWrapper| {
            found_values.push((k.clone(), v.0.clone()));
            true
        });
        found_values
    }

    const KEY1: &str = "key-123";
    const DATA1: &str = "123";

    const KEY2: &str = "key-234";
    const DATA2: &str = "234";

    const KEY3: &str = "key-345";
    const DATA3: &str = "345";

    let evicting_map = EvictingMap::<String, String, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    evicting_map
        .insert(KEY1.into(), Bytes::from(DATA1).into())
        .await;

    evicting_map
        .insert(KEY2.into(), Bytes::from(DATA2).into())
        .await;

    evicting_map
        .insert(KEY3.into(), Bytes::from(DATA3).into())
        .await;

    {
        // Ensure all range works.
        let expected_values = vec![
            (KEY1.to_string(), Bytes::from(DATA1)),
            (KEY2.to_string(), Bytes::from(DATA2)),
            (KEY3.to_string(), Bytes::from(DATA3)),
        ];
        let found_values = get_map_range(&evicting_map, ..).await;
        assert_eq!(expected_values, found_values);
    }
    {
        // Ensure prefix but everything range works.
        let expected_values = vec![
            (KEY1.to_string(), Bytes::from(DATA1)),
            (KEY2.to_string(), Bytes::from(DATA2)),
            (KEY3.to_string(), Bytes::from(DATA3)),
        ];
        let found_values = get_map_range(&evicting_map, "key-".to_string()..).await;
        assert_eq!(expected_values, found_values);
    }
    {
        // Ensure prefix range with everything after "key-2" works.
        let expected_values = vec![
            (KEY2.to_string(), Bytes::from(DATA2)),
            (KEY3.to_string(), Bytes::from(DATA3)),
        ];
        let found_values = get_map_range(&evicting_map, "key-2".to_string()..).await;
        assert_eq!(expected_values, found_values);
    }
    {
        // Ensure prefix range with only KEY2.
        let expected_values = vec![(KEY2.to_string(), Bytes::from(DATA2))];
        let found_values = get_map_range(&evicting_map, KEY2.to_string()..KEY3.to_string()).await;
        assert_eq!(expected_values, found_values);
    }

    Ok(())
}

#[nativelink_test]
async fn replacing_entry_keeps_filter_index_consistent() -> Result<(), Error> {
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let first_value = BytesWrapper::from(Bytes::from_static(b"first"));
    let second_value = BytesWrapper::from(Bytes::from_static(b"second"));

    evicting_map.enable_filtering();
    evicting_map.insert(key, first_value).await;
    evicting_map.insert(key, second_value.clone()).await;

    let mut values = Vec::new();
    evicting_map.range(.., |_, value| {
        values.push(value.clone());
        true
    });
    assert_eq!(values, vec![second_value]);

    Ok(())
}

// `LenEntry` impl that records every `unref()` invocation so tests can
// observe whether reads or writes call into eviction paths.
#[derive(Clone, Debug)]
struct CountedUnref {
    size: u64,
    unref_count: Arc<AtomicU64>,
    residence: Arc<Residence>,
}

impl LenEntry for CountedUnref {
    #[inline]
    fn len(&self) -> u64 {
        self.size
    }

    fn residence(&self) -> &Residence {
        &self.residence
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.size == 0
    }

    async fn unref(&self) {
        self.unref_count.fetch_add(1, Ordering::SeqCst);
    }
}

#[nativelink_test]
async fn conditional_insert_preserves_resident_and_cleans_up_replaced_entry() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, CountedUnref, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let unrefs = Arc::new(AtomicU64::new(0));
    let entry = |size| CountedUnref {
        size,
        unref_count: unrefs.clone(),
        residence: Arc::new(Residence::new(UnlinkReport::AtDrop, size)),
    };
    let (inserted, _) = map
        .insert_if(key, entry(2), |old, new| old.size < new.size)
        .await;
    assert!(inserted);
    let (inserted, _) = map
        .insert_if(key, entry(1), |old, new| old.size < new.size)
        .await;
    assert!(!inserted);
    assert_eq!(map.size_for_key(&key).await, Some(2));
    assert_eq!(unrefs.load(Ordering::SeqCst), 0);

    let (inserted, replaced) = map
        .insert_if(key, entry(3), |old, new| old.size < new.size)
        .await;
    assert!(inserted);
    assert_eq!(replaced.unwrap().size, 2);
    assert_eq!(map.size_for_key(&key).await, Some(3));
    assert_eq!(unrefs.load(Ordering::SeqCst), 1);
    assert!(map.remove(&key).await);
    assert_eq!(unrefs.load(Ordering::SeqCst), 2);
    Ok(())
}

#[nativelink_test]
async fn insert_many_if_inserts_only_when_the_condition_holds() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key1 = DigestInfo::try_new(HASH1, 0)?;
    let key2 = DigestInfo::try_new(HASH2, 0)?;
    let value = || BytesWrapper::from(Bytes::from_static(b"1234"));

    let replaced = map
        .insert_many_if([(key1, value()), (key2, value())], || false)
        .await;
    assert!(replaced.is_empty());
    assert_eq!(map.size_for_key(&key1).await, None);
    assert_eq!(map.size_for_key(&key2).await, None);

    let replaced = map
        .insert_many_if([(key1, value()), (key2, value())], || true)
        .await;
    assert!(replaced.is_empty());
    assert_eq!(map.size_for_key(&key1).await, Some(4));
    assert_eq!(map.size_for_key(&key2).await, Some(4));
    Ok(())
}

// Contract: a read of a fresh, present key must not call `unref()` on
// any other entry. Regression guard against an earlier implementation
// that ran the full eviction loop inside `get()` when `should_evict`
// fired at read time, cascading through expired LRU neighbors and
// billing the reader for their cleanup.
#[nativelink_test]
async fn get_does_not_cascade_evict_expired_neighbors() -> Result<(), Error> {
    let unref_count = Arc::new(AtomicU64::new(0));
    let entry = || CountedUnref {
        size: 1,
        unref_count: unref_count.clone(),
        residence: Arc::new(Residence::new(UnlinkReport::AtDrop, 1)),
    };

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, CountedUnref, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 10,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    let key_fresh = DigestInfo::try_new(HASH1, 0)?;
    let key_old1 = DigestInfo::try_new(HASH2, 0)?;
    let key_old2 = DigestInfo::try_new(HASH3, 0)?;
    let key_old3 = DigestInfo::try_new(HASH4, 0)?;

    // T=0: insert K_fresh first so it's the LRU position, then three more.
    evicting_map.insert(key_fresh, entry()).await;
    evicting_map.insert(key_old1, entry()).await;
    evicting_map.insert(key_old2, entry()).await;
    evicting_map.insert(key_old3, entry()).await;

    // T=5: touch K_fresh — its atime becomes 5 and it moves to MRU.
    // K_old1..K_old3 stay at atime=0 and shift to the LRU side.
    MockClock::advance(Duration::from_secs(5));
    assert!(evicting_map.get(&key_fresh).await.is_some());

    // T=15: evict_older_than = 15 - 10 = 5.
    //   K_old*.atime = 0 < 5 → expired-eligible.
    //   K_fresh.atime = 5; 5 < 5 is false → NOT expired-eligible.
    MockClock::advance(Duration::from_secs(10));

    let unrefs_before = unref_count.load(Ordering::SeqCst);
    let result = evicting_map.get(&key_fresh).await;
    let unrefs_after = unref_count.load(Ordering::SeqCst);

    assert!(result.is_some(), "K_fresh should still be present");
    assert_eq!(
        unrefs_after - unrefs_before,
        0,
        "get(K_fresh) should not call unref() on any item; got {} unrefs \
         (cascading eviction of expired neighbors during a read)",
        unrefs_after - unrefs_before,
    );

    Ok(())
}

// Contract: a read of a TTL-expired key reaps exactly that one entry
// and returns None — no neighbors are touched, even if they are also
// expired. Pairs with `get_does_not_cascade_evict_expired_neighbors`.
#[nativelink_test]
async fn get_of_expired_key_reaps_only_that_key() -> Result<(), Error> {
    let unref_count = Arc::new(AtomicU64::new(0));
    let entry = || CountedUnref {
        size: 1,
        unref_count: unref_count.clone(),
        residence: Arc::new(Residence::new(UnlinkReport::AtDrop, 1)),
    };

    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, CountedUnref, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 10,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    let key_target = DigestInfo::try_new(HASH1, 0)?;
    let key_neighbor1 = DigestInfo::try_new(HASH2, 0)?;
    let key_neighbor2 = DigestInfo::try_new(HASH3, 0)?;

    // T=0: insert all three. atime=0 for each.
    evicting_map.insert(key_target, entry()).await;
    evicting_map.insert(key_neighbor1, entry()).await;
    evicting_map.insert(key_neighbor2, entry()).await;

    // T=5: refresh both neighbors so K_target is the only one expired at T=15.
    MockClock::advance(Duration::from_secs(5));
    assert!(evicting_map.get(&key_neighbor1).await.is_some());
    assert!(evicting_map.get(&key_neighbor2).await.is_some());

    // T=15: evict_older_than = 5. K_target.atime=0 < 5 → expired.
    //       K_neighbor*.atime=5; 5 < 5 is false → fresh.
    MockClock::advance(Duration::from_secs(10));

    let unrefs_before = unref_count.load(Ordering::SeqCst);
    let result = evicting_map.get(&key_target).await;
    let unrefs_after = unref_count.load(Ordering::SeqCst);

    assert!(result.is_none(), "K_target should be reaped as expired");
    assert_eq!(
        unrefs_after - unrefs_before,
        1,
        "get of an expired key should reap exactly that one entry; got {} unrefs",
        unrefs_after - unrefs_before,
    );

    // The fresh neighbors must still be present.
    assert!(evicting_map.get(&key_neighbor1).await.is_some());
    assert!(evicting_map.get(&key_neighbor2).await.is_some());

    Ok(())
}

#[nativelink_test]
async fn snapshot_display_empty() -> Result<(), Error> {
    let policies = vec![
        (
            EvictionPolicy {
                max_count: 3,
                max_seconds: 0,
                max_bytes: 0,
                evict_bytes: 0,
            },
            "Bytes: 0 of unlimited; Items: 0 of 3 (0.000%); Timeout: unlimited",
        ),
        (
            EvictionPolicy {
                max_count: 0,
                max_seconds: 0,
                max_bytes: 100,
                evict_bytes: 0,
            },
            "Bytes: 0 of 100 (0.000%); Items: 0 of unlimited; Timeout: unlimited",
        ),
        (
            EvictionPolicy {
                max_count: 0,
                max_seconds: 20,
                max_bytes: 0,
                evict_bytes: 0,
            },
            "Bytes: 0 of unlimited; Items: 0 of unlimited; Timeout: 20s",
        ),
    ];
    for (policy, display) in policies {
        let evicting_map =
            EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
                &policy,
                MockInstantWrapped::default(),
            );
        let snapshot = evicting_map.get_snapshot();
        assert_eq!(format!("{snapshot}"), display);
    }
    Ok(())
}

#[nativelink_test]
async fn snapshot_display_info() -> Result<(), Error> {
    const KEY1: &str = "key-123";
    const DATA1: &str = "123";

    let evicting_map = EvictingMap::<String, String, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 6,
            max_seconds: 0,
            max_bytes: 11,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );

    evicting_map
        .insert(KEY1.into(), Bytes::from(DATA1).into())
        .await;

    let snapshot = evicting_map.get_snapshot();
    assert_eq!(
        format!("{snapshot}"),
        "Bytes: 3 of 11 (27.273%); Items: 1 of 6 (16.667%); Timeout: unlimited"
    );
    Ok(())
}

/// Tracks how many cleanup operations (remove callbacks or `unref()`s) are in
/// progress at once, and the most that ever were. Each operation yields to
/// the scheduler a few times before finishing, as a filesystem store's
/// cleanup does while it waits for a blocking-pool thread, so operations
/// that are started together are observed together.
#[derive(Debug, Default)]
struct CleanupConcurrency {
    in_progress: AtomicU64,
    peak: AtomicU64,
    finished: AtomicU64,
}

impl CleanupConcurrency {
    async fn run(&self) {
        let in_progress = self.in_progress.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(in_progress, Ordering::SeqCst);
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        self.in_progress.fetch_sub(1, Ordering::SeqCst);
        self.finished.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Debug)]
struct TrackedUnref {
    size: u64,
    residence: Arc<Residence>,
    unrefs: Arc<CleanupConcurrency>,
    callbacks: Arc<CleanupConcurrency>,
    unref_saw_unfinished_callback: Arc<AtomicBool>,
    expected_callbacks: u64,
}

impl LenEntry for TrackedUnref {
    fn len(&self) -> u64 {
        self.size
    }

    fn residence(&self) -> &Residence {
        &self.residence
    }

    fn is_empty(&self) -> bool {
        self.size == 0
    }

    async fn unref(&self) {
        if self.callbacks.finished.load(Ordering::SeqCst) < self.expected_callbacks {
            self.unref_saw_unfinished_callback
                .store(true, Ordering::SeqCst);
        }
        self.unrefs.run().await;
    }
}

#[derive(Debug)]
struct TrackedCallback(Arc<CleanupConcurrency>);

impl RemoveItemCallback<DigestInfo> for TrackedCallback {
    fn callback(&self, _store_key: &DigestInfo) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let callbacks = self.0.clone();
        Box::pin(async move { callbacks.run().await })
    }
}

const RETIRED_ENTRIES: u64 = 64;

/// The cleanup of every entry that leaves the map at once (here one eviction
/// of `RETIRED_ENTRIES` entries) must run one operation at a time: all remove
/// callbacks, then all `unref()`s, each finished before the next starts. A
/// filesystem store's cleanup is a rename or unlink that the kernel performs
/// one at a time anyway, and running the operations of an eviction together
/// held one blocking-pool thread per evicted entry until none was left for
/// any other file operation.
async fn assert_retires_one_at_a_time<F, Fut>(retire: F) -> Result<(), Error>
where
    F: FnOnce(
        EvictingMap<DigestInfo, DigestInfo, TrackedUnref, MockInstantWrapped, TrackedCallback>,
        Box<dyn Fn(u64) -> TrackedUnref + Send>,
        Vec<DigestInfo>,
    ) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    let unrefs = Arc::new(CleanupConcurrency::default());
    let callbacks = Arc::new(CleanupConcurrency::default());
    let unref_saw_unfinished_callback = Arc::new(AtomicBool::new(false));
    let evicting_map = EvictingMap::<_, _, _, _, TrackedCallback>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 0,
            max_bytes: 1000,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    evicting_map.add_remove_callback(TrackedCallback(callbacks.clone()));
    let make_entry = {
        let (unrefs, callbacks, unref_saw_unfinished_callback) = (
            unrefs.clone(),
            callbacks.clone(),
            unref_saw_unfinished_callback.clone(),
        );
        Box::new(move |size| TrackedUnref {
            size,
            residence: Arc::new(Residence::new(UnlinkReport::AtDrop, size)),
            unrefs: unrefs.clone(),
            callbacks: callbacks.clone(),
            unref_saw_unfinished_callback: unref_saw_unfinished_callback.clone(),
            expected_callbacks: RETIRED_ENTRIES,
        })
    };
    let keys = (0..RETIRED_ENTRIES)
        .map(|i| DigestInfo::try_new(&format!("{i:064x}"), 1))
        .collect::<Result<Vec<_>, _>>()?;
    for key in &keys {
        evicting_map.insert(*key, make_entry(1)).await;
    }
    assert_eq!(unrefs.finished.load(Ordering::SeqCst), 0);

    retire(evicting_map, make_entry, keys).await?;

    assert_eq!(callbacks.finished.load(Ordering::SeqCst), RETIRED_ENTRIES);
    assert_eq!(unrefs.finished.load(Ordering::SeqCst), RETIRED_ENTRIES);
    assert_eq!(
        callbacks.peak.load(Ordering::SeqCst),
        1,
        "remove callbacks of one eviction must run one at a time",
    );
    assert_eq!(
        unrefs.peak.load(Ordering::SeqCst),
        1,
        "unrefs of one eviction must run one at a time",
    );
    assert!(
        !unref_saw_unfinished_callback.load(Ordering::SeqCst),
        "every remove callback must finish before the first unref",
    );
    Ok(())
}

#[nativelink_test]
async fn insert_eviction_retires_entries_one_at_a_time() -> Result<(), Error> {
    assert_retires_one_at_a_time(|evicting_map, make_entry, _keys| async move {
        // 64 resident bytes + 999 reach max_bytes (1000); eviction removes
        // the 64 older entries and stops below it.
        let big_key = DigestInfo::try_new(HASH1, 999)?;
        evicting_map.insert(big_key, make_entry(999)).await;
        assert_eq!(evicting_map.size_for_key(&big_key).await, Some(999));
        Ok(())
    })
    .await
}

#[nativelink_test]
async fn insert_many_eviction_retires_entries_one_at_a_time() -> Result<(), Error> {
    assert_retires_one_at_a_time(|evicting_map, make_entry, _keys| async move {
        let big_key = DigestInfo::try_new(HASH1, 999)?;
        let displaced = evicting_map.insert_many([(big_key, make_entry(999))]).await;
        assert_eq!(displaced.len() as u64, RETIRED_ENTRIES);
        Ok(())
    })
    .await
}

#[nativelink_test]
async fn lease_release_eviction_retires_entries_one_at_a_time() -> Result<(), Error> {
    assert_retires_one_at_a_time(|evicting_map, make_entry, keys| async move {
        // While every entry is leased the map may exceed max_bytes; releasing
        // the leases trims it, as an action's input leases do at teardown.
        for key in &keys {
            evicting_map.lease_key(*key);
        }
        let big_key = DigestInfo::try_new(HASH1, 999)?;
        evicting_map.lease_key(big_key);
        evicting_map.insert(big_key, make_entry(999)).await;
        assert_eq!(evicting_map.size_for_key(&keys[0]).await, Some(1));
        evicting_map.release_keys(keys.iter()).await;
        assert_eq!(evicting_map.size_for_key(&big_key).await, Some(999));
        Ok(())
    })
    .await
}

/// `is_resident` reports an entry, even an expired one, without reaping it:
/// it removes nothing, so it never runs a remove callback or an `unref()`.
#[nativelink_test]
async fn is_resident_does_not_reap_expired_entry() -> Result<(), Error> {
    let evicting_map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_count: 0,
            max_seconds: 5,
            max_bytes: 0,
            evict_bytes: 0,
        },
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let absent = DigestInfo::try_new(HASH2, 0)?;
    evicting_map
        .insert(key, Bytes::from("12345678").into())
        .await;
    MockClock::advance(Duration::from_secs(10));

    assert!(evicting_map.is_resident(&key));
    assert!(!evicting_map.is_resident(&absent));
    assert_eq!(evicting_map.len_for_test(), 1, "is_resident must not reap");

    assert!(
        evicting_map.get(&key).await.is_none(),
        "get reaps the expired entry"
    );
    assert!(!evicting_map.is_resident(&key));
    Ok(())
}

/// A projected peek copies out only what its projection returns: no value is
/// cloned, so an `Arc` value's strong count, which a filesystem store's
/// retirement reads to choose between deleting and renaming a file, is the
/// same while the peek runs as before and after it.
#[nativelink_test]
async fn peek_projections_hold_no_reference_to_a_value() -> Result<(), Error> {
    let evicting_map =
        EvictingMap::<DigestInfo, DigestInfo, Arc<BytesWrapper>, MockInstantWrapped>::new(
            &EvictionPolicy::default(),
            MockInstantWrapped::default(),
        );
    let resident = DigestInfo::try_new(HASH1, 0)?;
    let absent = DigestInfo::try_new(HASH2, 0)?;
    let value = Arc::new(BytesWrapper::from(Bytes::from_static(b"data")));
    evicting_map.insert(resident, value.clone()).await;
    // The map's reference and this test's.
    assert_eq!(Arc::strong_count(&value), 2);

    let counts = evicting_map.peek_projections([&resident, &absent], Arc::strong_count);
    assert_eq!(counts, vec![Some(2), None]);
    assert_eq!(Arc::strong_count(&value), 2);
    Ok(())
}

/// An entry standing for a file: its store, not its drop, reports its
/// unlink.
#[derive(Clone, Debug)]
struct FileLike {
    size: u64,
    residence: Arc<Residence>,
}

impl FileLike {
    fn new(size: u64) -> Self {
        Self {
            size,
            residence: Arc::new(Residence::new(UnlinkReport::ByStore, size)),
        }
    }
}

impl LenEntry for FileLike {
    fn len(&self) -> u64 {
        self.size
    }

    fn residence(&self) -> &Residence {
        &self.residence
    }

    fn is_empty(&self) -> bool {
        self.size == 0
    }
}

const fn retiring(files: u64, bytes: u64) -> RetiringCount {
    RetiringCount { files, bytes }
}

/// The unlink report (design R1, point 1, and R3): an entry that leaves the
/// map is retiring, counted by its stored size, until its unlink is
/// reported; a second report for it changes nothing, and a cell that was
/// never an entry of the map (a failed publication's temporary file) reports
/// nothing.
#[nativelink_test]
async fn retiring_count_falls_only_at_the_unlink_report_and_only_once() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let removed_key = DigestInfo::try_new(HASH1, 0)?;
    let replaced_key = DigestInfo::try_new(HASH2, 0)?;
    let removed = FileLike::new(10);
    let replaced = FileLike::new(20);
    map.insert(removed_key, removed.clone()).await;
    map.insert(replaced_key, replaced.clone()).await;
    assert_eq!(removed.residence.state(), ResidenceState::Resident);
    assert_eq!(map.retiring(), retiring(0, 0));

    assert!(map.remove(&removed_key).await);
    assert_eq!(removed.residence.state(), ResidenceState::Retiring);
    assert_eq!(map.retiring(), retiring(1, 10));
    // Dropping a file entry is not its unlink.
    drop(removed.clone());
    assert_eq!(map.retiring(), retiring(1, 10));

    removed.residence.report_unlinked();
    assert_eq!(removed.residence.state(), ResidenceState::Unlinked);
    assert_eq!(map.retiring(), retiring(0, 0));
    removed.residence.report_unlinked();
    assert_eq!(map.retiring(), retiring(0, 0), "a second report is a no-op");

    map.insert(replaced_key, FileLike::new(5)).await;
    assert_eq!(replaced.residence.state(), ResidenceState::Retiring);
    assert_eq!(map.retiring(), retiring(1, 20));
    replaced.residence.report_unlinked();
    assert_eq!(map.retiring(), retiring(0, 0));

    let never_an_entry = FileLike::new(7);
    never_an_entry.residence.report_unlinked();
    assert_eq!(never_an_entry.residence.state(), ResidenceState::InFlight);
    assert_eq!(map.retiring(), retiring(0, 0));
    Ok(())
}

/// An insert whose condition refuses it, and an entry the store refuses
/// itself through `refuse`, are retiring from that step (design R3).
#[nativelink_test]
async fn refused_entries_are_retiring_until_their_unlink() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let resident = FileLike::new(10);
    map.insert(key, resident.clone()).await;

    let superseded = FileLike::new(20);
    let (inserted, _) = map.insert_if(key, superseded.clone(), |_, _| false).await;
    assert!(!inserted);
    assert_eq!(superseded.residence.state(), ResidenceState::Retiring);
    assert_eq!(resident.residence.state(), ResidenceState::Resident);
    assert_eq!(map.retiring(), retiring(1, 20));

    let refused_at_load = FileLike::new(30);
    map.refuse(&refused_at_load);
    assert_eq!(refused_at_load.residence.state(), ResidenceState::Retiring);
    assert_eq!(map.retiring(), retiring(2, 50));

    superseded.residence.report_unlinked();
    refused_at_load.residence.report_unlinked();
    assert_eq!(map.retiring(), retiring(0, 0));
    assert_eq!(map.entry_count(), 1);
    Ok(())
}

/// Every step that takes entries out of the map marks them retiring: eviction
/// for space, and the expiry reap of a `get`.
#[nativelink_test]
async fn evicted_and_expired_entries_are_retiring() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_bytes: 25,
            max_seconds: 10,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let first = FileLike::new(10);
    let second = FileLike::new(10);
    map.insert(DigestInfo::try_new(HASH1, 0)?, first.clone())
        .await;
    map.insert(DigestInfo::try_new(HASH2, 0)?, second.clone())
        .await;
    map.insert(DigestInfo::try_new(HASH3, 0)?, FileLike::new(10))
        .await;
    assert_eq!(first.residence.state(), ResidenceState::Retiring);
    assert_eq!(second.residence.state(), ResidenceState::Resident);
    assert_eq!(map.retiring(), retiring(1, 10));

    MockClock::advance(Duration::from_secs(11));
    assert!(map.get(&DigestInfo::try_new(HASH2, 0)?).await.is_none());
    assert_eq!(second.residence.state(), ResidenceState::Retiring);
    assert_eq!(map.retiring(), retiring(2, 20));
    Ok(())
}

/// An entry without a file put back while it is retiring is resident again
/// and leaves the retiring count (a client's entry the scheduler re-inserts
/// on a keep-alive).
#[nativelink_test]
async fn a_retiring_entry_without_a_file_inserted_again_is_resident() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let entry = BytesWrapper::from(Bytes::from_static(b"0123456789"));
    map.insert(key, entry.clone()).await;
    assert!(map.remove(&key).await);
    assert_eq!(map.retiring(), retiring(1, 10));
    map.insert(key, entry.clone()).await;
    assert_eq!(entry.1.state(), ResidenceState::Resident);
    assert_eq!(map.retiring(), retiring(0, 0));
    // Replaced by itself: it ends resident, counted once.
    map.insert(key, entry.clone()).await;
    assert_eq!(entry.1.state(), ResidenceState::Resident);
    assert_eq!(map.retiring(), retiring(0, 0));
    assert_eq!(map.entry_count(), 1);
    Ok(())
}

/// A file entry never becomes resident again once it has left the map: its
/// file may already be renamed or queued for deletion. Inserting it again, by
/// `insert` or `insert_if`, is refused and leaves it retiring and counted
/// once; inserting it over itself while it is resident changes nothing.
#[nativelink_test]
async fn a_retired_file_entry_is_never_resident_again() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let entry = FileLike::new(10);
    map.insert(key, entry.clone()).await;
    map.insert(key, entry.clone()).await;
    assert_eq!(entry.residence.state(), ResidenceState::Resident);
    assert_eq!((map.entry_count(), map.retiring()), (1, retiring(0, 0)));

    assert!(map.remove(&key).await);
    assert_eq!(map.retiring(), retiring(1, 10));
    assert!(map.insert(key, entry.clone()).await.is_none());
    let (inserted, _) = map.insert_if(key, entry.clone(), |_, _| true).await;
    assert!(!inserted);
    assert_eq!(entry.residence.state(), ResidenceState::Retiring);
    assert_eq!((map.entry_count(), map.retiring()), (0, retiring(1, 10)));

    entry.residence.report_unlinked();
    assert!(map.insert(key, entry.clone()).await.is_none());
    assert_eq!(entry.residence.state(), ResidenceState::Unlinked);
    assert_eq!((map.entry_count(), map.retiring()), (0, retiring(0, 0)));
    Ok(())
}

/// A store whose entries hold no file (design R1, point 4), and the
/// invariant of `UnlinkReport::AtDrop`: the last copy of such a value never
/// drops while its map's lock is held, because its drop reports its unlink
/// under that lock. The values here are driven out of the map by every path
/// that removes one (replacement, `remove`, `remove_if`, a refused insert,
/// eviction for space, the expiry reaps of `get` and of a size query) and the
/// retiring count must return to zero once they have dropped. The map is
/// driven on its own thread: if any path broke the invariant, that thread
/// would deadlock on the map's lock and this test fails at the deadline
/// instead of hanging.
#[nativelink_test]
async fn entries_without_files_release_their_retiring_count_when_dropped() -> Result<(), Error> {
    /// Long enough for a few map operations on a loaded test machine; a
    /// deadlock never finishes.
    const DEADLINE: Duration = Duration::from_secs(60);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime for the map");
        let outcome = runtime.block_on(async {
            let map =
                EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
                    &EvictionPolicy {
                        max_bytes: 25,
                        max_seconds: 100,
                        ..Default::default()
                    },
                    MockInstantWrapped::default(),
                );
            let keys = [HASH1, HASH2, HASH3, HASH4]
                .map(|hash| DigestInfo::try_new(hash, 0).expect("a digest"));
            let value = |text: &'static str| BytesWrapper::from(Bytes::from_static(text.as_bytes()));
            let mut steps = Vec::new();
            map.insert(keys[0], value("0123456789")).await;
            map.insert(keys[1], value("0123456789")).await;
            // Replaced.
            map.insert(keys[1], value("abcdefghij")).await;
            steps.push(("replace", map.retiring()));
            // Removed.
            assert!(map.remove(&keys[1]).await);
            steps.push(("remove", map.retiring()));
            // Removed on a condition.
            assert!(map.remove_if(&keys[0], |_| true).await);
            steps.push(("remove_if", map.retiring()));
            // Refused.
            map.insert(keys[0], value("0123456789")).await;
            let (inserted, _) = map
                .insert_if(keys[0], value("klmnopqrst"), |_, _| false)
                .await;
            assert!(!inserted);
            steps.push(("refused insert", map.retiring()));
            // Evicted for space: 10 + 10 + 10 is over 25.
            map.insert(keys[1], value("0123456789")).await;
            map.insert(keys[2], value("0123456789")).await;
            steps.push(("eviction", map.retiring()));
            // A removed value still held elsewhere is retiring until it drops.
            let held = map.get(&keys[2]).await.expect("resident");
            assert!(map.remove(&keys[2]).await);
            let while_held = map.retiring();
            drop(held);
            steps.push(("held copy dropped", map.retiring()));
            // The expiry reaps of a `get` and of a size query.
            map.insert(keys[2], value("0123456789")).await;
            MockClock::advance(Duration::from_secs(101));
            assert!(map.get(&keys[1]).await.is_none());
            steps.push(("get reap", map.retiring()));
            assert_eq!(map.size_for_key(&keys[2]).await, None);
            steps.push(("size query reap", map.retiring()));
            (steps, while_held, map.entry_count())
        });
        done_tx.send(outcome).expect("the test waits for the outcome");
    });
    let (steps, while_held, entries) = done_rx
        .recv_timeout(DEADLINE)
        .expect("the map's operations finished: no unlink report waited on its caller's lock");
    for (step, count) in steps {
        assert_eq!(count, retiring(0, 0), "after {step}");
    }
    assert_eq!(while_held, retiring(1, 10), "a removed value still held is retiring");
    assert_eq!(entries, 0);
    Ok(())
}

/// A correction is one map operation per state (design R1, point 0 and 1):
/// held in the cell of an entry in flight and counted by its insert, or by
/// its refusal; moved with the resident sum, evicting when it grows; moved
/// with the retiring sums; and nothing once unlinked. Removal subtracts the
/// stored size, so every sum ends at zero.
#[nativelink_test]
async fn corrections_move_the_stored_size_and_its_state_sum_together() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_bytes: 100,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let other_key = DigestInfo::try_new(HASH2, 0)?;

    // In flight: only the stored size moves, and the insert counts it.
    let first = FileLike::new(10);
    assert!(map.correct_size(&key, &first, 30).is_empty());
    assert_eq!(map.resident_bytes(), 0);
    map.insert(key, first.clone()).await;
    assert_eq!(map.resident_bytes(), 30);

    // In flight, then refused: the refusal counts the corrected size.
    let refused = FileLike::new(10);
    assert!(map.correct_size(&key, &refused, 15).is_empty());
    let (inserted, _) = map.insert_if(key, refused.clone(), |_, _| false).await;
    assert!(!inserted);
    assert_eq!(map.retiring(), retiring(1, 15));
    refused.residence.report_unlinked();
    assert_eq!(map.retiring(), retiring(0, 0));

    // Resident: the resident sum moves with it.
    let second = FileLike::new(40);
    map.insert(other_key, second.clone()).await;
    assert_eq!(map.resident_bytes(), 70);
    assert!(map.correct_size(&key, &first, 20).is_empty());
    assert_eq!(map.resident_bytes(), 60);
    assert_eq!(first.residence.stored_size(), 20);

    // A correction that grows the sum to the bound evicts, oldest first, and
    // returns the cleanup the eviction owes.
    let cleanup = map.correct_size(&other_key, &second, 85);
    assert!(!cleanup.is_empty());
    assert_eq!(map.resident_bytes(), 85);
    assert_eq!(first.residence.state(), ResidenceState::Retiring);
    assert_eq!(map.retiring(), retiring(1, 20));
    drop(cleanup);

    // Retiring: the retiring bytes move with it, and its unlink subtracts
    // the corrected size.
    assert!(map.correct_size(&key, &first, 25).is_empty());
    assert_eq!(map.retiring(), retiring(1, 25));
    first.residence.report_unlinked();
    assert_eq!(map.retiring(), retiring(0, 0));

    // Unlinked: nothing changes.
    assert!(map.correct_size(&key, &first, 99).is_empty());
    assert_eq!(map.retiring(), retiring(0, 0));
    assert_eq!(first.residence.stored_size(), 25);

    assert!(map.remove(&other_key).await);
    second.residence.report_unlinked();
    assert_eq!(map.resident_bytes(), 0);
    assert_eq!(map.retiring(), retiring(0, 0));
    Ok(())
}

/// The companion term (design R1, point 3): an entry with a companion counts
/// both, and every companion is counted in exactly one sum until its unlink
/// is recorded: the resident sum while its key is resident, the retiring sums
/// while it is not. So the removal leaves the resident sum at zero and puts
/// the entry and its companion in the retiring sums, the key's return takes
/// the companion back into the resident sum, and a companion correction that
/// arrives after the companion's unlink was recorded counts nothing.
#[nativelink_test]
async fn an_entry_with_a_companion_leaves_the_resident_sum_at_zero() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    let entry = FileLike::new(40);
    map.insert(key, entry.clone()).await;
    drop(map.set_companion_size(key, Some(10)));
    assert_eq!(map.resident_bytes(), 50);
    drop(map.correct_companion_size(key, 12));
    assert_eq!(map.resident_bytes(), 52);

    assert!(map.remove(&key).await);
    assert_eq!(map.resident_bytes(), 0);
    assert_eq!(map.retiring(), retiring(2, 52));
    // A correction while the key is not resident moves the retiring sums.
    drop(map.correct_companion_size(key, 14));
    assert_eq!(map.retiring(), retiring(2, 54));

    // The key returns: its companion is resident again, the old entry still
    // retiring.
    let second = FileLike::new(20);
    map.insert(key, second.clone()).await;
    assert_eq!(map.resident_bytes(), 34);
    assert_eq!(map.retiring(), retiring(1, 40));

    // Replaced: the companion stays resident with the new value.
    let third = FileLike::new(30);
    map.insert(key, third.clone()).await;
    assert_eq!(map.resident_bytes(), 44);
    assert_eq!(map.retiring(), retiring(2, 60));
    second.residence.report_unlinked();

    assert!(map.remove(&key).await);
    assert_eq!(map.retiring(), retiring(3, 84));
    drop(map.set_companion_size(key, None));
    assert_eq!(map.retiring(), retiring(2, 70));
    drop(map.correct_companion_size(key, 30));
    assert!(!map.has_companion(&key));
    assert_eq!(map.retiring(), retiring(2, 70));
    entry.residence.report_unlinked();
    third.residence.report_unlinked();
    assert_eq!(map.resident_bytes(), 0);
    assert_eq!(map.retiring(), retiring(0, 0));
    Ok(())
}

/// A companion recorded while its key is not resident (a variant published
/// for a digest that has just been evicted) is on disk outside the resident
/// bound: it is counted in the retiring sums until its unlink is recorded.
#[nativelink_test]
async fn a_companion_of_a_key_not_resident_is_retiring() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, FileLike, MockInstantWrapped>::new(
        &EvictionPolicy::default(),
        MockInstantWrapped::default(),
    );
    let key = DigestInfo::try_new(HASH1, 0)?;
    drop(map.set_companion_size(key, Some(10)));
    assert_eq!(map.resident_bytes(), 0);
    assert_eq!(map.retiring(), retiring(1, 10));
    drop(map.set_companion_size(key, None));
    assert_eq!(map.retiring(), retiring(0, 0));
    Ok(())
}

#[nativelink_test]
async fn batch_pins_expire_a_refilled_hit_while_the_first_miss_waits() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_seconds: 5,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let mut keys = [DigestInfo::try_new(HASH2, 0)?; 65];
    keys[0] = DigestInfo::try_new(HASH1, 0)?;
    keys[64] = DigestInfo::try_new(HASH3, 0)?;
    let value = BytesWrapper::from(Bytes::from_static(b"resident"));
    map.insert(keys[1], value.clone()).await;
    map.insert(keys[64], value.clone()).await;
    map.lease_keys(&keys);
    let batch = map.get_leased(&keys[..64]);
    assert!(batch[0].is_none());
    assert!(batch[1..].iter().all(Option::is_some));
    // A hit frees a slot for file 65 before the first download finishes.
    assert_eq!(map.get_leased(&keys[64..]), vec![Some(value.clone())]);
    MockClock::advance(Duration::from_secs(10));
    map.insert(keys[0], value.clone()).await;
    assert!(map.is_resident(&keys[64]));
    map.release_keys(keys.iter()).await;
    // A fresh entry at the front can defer physical removal until the next lookup.
    assert_eq!(map.get(&keys[64]).await, None);
    assert_eq!(map.get(&keys[0]).await, Some(value));
    Ok(())
}

#[nativelink_test]
async fn batch_pins_refresh_the_65th_file_after_delayed_resolution() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_seconds: 5,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let mut keys = [DigestInfo::try_new(HASH1, 0)?; 65];
    keys[64] = DigestInfo::try_new(HASH2, 0)?;
    let value = BytesWrapper::from(Bytes::from_static(b"resident"));
    map.insert(keys[64], value.clone()).await;
    map.lease_keys(&keys);
    assert!(map.get_leased(&keys[..64]).iter().all(Option::is_none));
    MockClock::advance(Duration::from_secs(10));
    assert_eq!(map.get_leased(&keys[64..]), vec![Some(value.clone())]);
    map.release_keys(keys.iter()).await;
    assert_eq!(map.get(&keys[64]).await, Some(value));
    Ok(())
}

#[nativelink_test]
async fn batch_pins_do_not_refresh_unreached_executable_on_plain_failure() -> Result<(), Error> {
    let map = EvictingMap::<DigestInfo, DigestInfo, BytesWrapper, MockInstantWrapped>::new(
        &EvictionPolicy {
            max_seconds: 5,
            ..Default::default()
        },
        MockInstantWrapped::default(),
    );
    let plain = DigestInfo::try_new(HASH1, 0)?;
    let tool = DigestInfo::try_new(HASH2, 0)?;
    map.insert(tool, Bytes::from_static(b"tool").into()).await;
    MockClock::advance(Duration::from_secs(10));
    map.lease_keys(&[plain, tool]);
    assert_eq!(map.get_leased(&[plain]), vec![None]);
    // The missing plain input aborts the action before executable resolution.
    map.release_keys([&plain, &tool]).await;
    assert_eq!(map.get(&tool).await, None);
    Ok(())
}
