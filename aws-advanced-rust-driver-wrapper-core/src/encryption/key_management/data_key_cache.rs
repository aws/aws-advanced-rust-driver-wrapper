// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A bounded, in-memory cache of plaintext data keys, so reading an encrypted
//! column does not need a KMS decrypt per statement.
//!
//! This is deliberately not the shared storage service: data keys need a bounded
//! size with oldest-first eviction, their bytes have to be zeroed when they leave
//! the cache, and every entry is handed out as a copy so a caller wiping its own
//! copy cannot corrupt the cached one. Zeroing is automatic through [`Zeroizing`],
//! which wipes on drop; a replaced, evicted, expired, removed, or cleared entry is
//! dropped and thus wiped.

use std::collections::HashMap;
use std::fmt;

use jiff::{Span, Timestamp};
use zeroize::Zeroizing;

/// A cached plaintext data key with the time it was stored. The byte buffer is
/// wiped when the entry drops.
struct CacheEntry {
    data_key: Zeroizing<Vec<u8>>,
    created_at: Timestamp,
    /// A monotonically increasing sequence number recording insertion order, used
    /// to pick the oldest entry to evict without relying on wall-clock ties.
    sequence: u64,
}

impl CacheEntry {
    /// Whether this entry has reached or passed its time-to-live as of `now`.
    fn expired(&self, ttl: Span, now: Timestamp) -> bool {
        match self.created_at.checked_add(ttl) {
            Ok(expiry) => now >= expiry,
            // A TTL so large it overflows the timestamp never expires.
            Err(_) => false,
        }
    }
}

/// A point-in-time snapshot of the cache counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// The number of entries currently held.
    pub size: usize,
    /// The number of lookups served from the cache.
    pub hits: u64,
    /// The number of lookups that were not served from the cache.
    pub misses: u64,
    /// The number of entries dropped to stay within the size limit.
    pub evictions: u64,
}

impl CacheStats {
    /// The percentage of lookups served from the cache, or zero before any
    /// lookup has been made.
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            (self.hits as f64 / total as f64) * 100.0
        }
    }
}

impl fmt::Display for CacheStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CacheStats{{size={}, hits={}, misses={}, evictions={}, hit_rate={:.2}%}}",
            self.size,
            self.hits,
            self.misses,
            self.evictions,
            self.hit_rate()
        )
    }
}

/// A bounded LRU-by-age cache of plaintext data keys with a time-to-live.
///
/// Expiry is driven by a `now` timestamp passed to [`DataKeyCache::get`] and
/// [`DataKeyCache::remove_expired`], so tests stay deterministic without sleeping.
/// The convenience wrappers [`DataKeyCache::get_now`] and
/// [`DataKeyCache::put_now`] read the clock for production callers.
pub struct DataKeyCache {
    cache: HashMap<String, CacheEntry>,
    max_size: usize,
    ttl: Span,
    enabled: bool,
    next_sequence: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl DataKeyCache {
    /// Builds an enabled cache holding at most `max_size` keys, each for `ttl`.
    pub fn new(max_size: usize, ttl: Span) -> Self {
        Self::with_enabled(max_size, ttl, true)
    }

    /// Builds a cache that can be constructed disabled. A disabled cache never
    /// stores anything, always misses, and does not count its lookups.
    pub fn with_enabled(max_size: usize, ttl: Span, enabled: bool) -> Self {
        Self {
            cache: HashMap::new(),
            max_size,
            ttl,
            enabled,
            next_sequence: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    /// Whether this cache stores and serves entries.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Looks up `key` as of `now`, returning a copy of the cached data key.
    ///
    /// A fresh hit is counted and the copy returned. An expired entry is removed
    /// (and wiped), counted as a miss, and `None` returned. An absent key is a
    /// miss. A disabled cache always returns `None` without counting.
    pub fn get(&mut self, key: &str, now: Timestamp) -> Option<Zeroizing<Vec<u8>>> {
        if !self.enabled {
            return None;
        }

        match self.cache.get(key) {
            None => {
                self.misses += 1;
                None
            }
            Some(entry) if entry.expired(self.ttl, now) => {
                self.cache.remove(key);
                self.misses += 1;
                None
            }
            Some(entry) => {
                self.hits += 1;
                Some(entry.data_key.clone())
            }
        }
    }

    /// [`DataKeyCache::get`] using the current time.
    pub fn get_now(&mut self, key: &str) -> Option<Zeroizing<Vec<u8>>> {
        self.get(key, Timestamp::now())
    }

    /// Stores a copy of `data_key` under `key` as of `now`, evicting the oldest
    /// entry first when the cache is full. A disabled cache stores nothing.
    pub fn put(&mut self, key: String, data_key: Zeroizing<Vec<u8>>, now: Timestamp) {
        if !self.enabled {
            return;
        }

        // Replacing an existing entry drops (wipes) the old one and frees its slot
        // before the size check, so a replace never triggers an eviction.
        self.cache.remove(&key);

        if self.cache.len() >= self.max_size {
            self.evict_oldest();
        }

        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.cache.insert(
            key,
            CacheEntry {
                data_key,
                created_at: now,
                sequence,
            },
        );
    }

    /// [`DataKeyCache::put`] using the current time.
    pub fn put_now(&mut self, key: String, data_key: Zeroizing<Vec<u8>>) {
        self.put(key, data_key, Timestamp::now());
    }

    /// Drops (and wipes) the entry for `key` if present. Removing an absent key is
    /// tolerated.
    pub fn remove(&mut self, key: &str) {
        self.cache.remove(key);
    }

    /// Drops (and wipes) every cached entry.
    pub fn clear(&mut self) {
        self.cache.clear();
    }

    /// Drops (and wipes) every entry expired as of `now`, returning how many were
    /// removed.
    pub fn remove_expired(&mut self, now: Timestamp) -> usize {
        let ttl = self.ttl;
        let before = self.cache.len();
        self.cache.retain(|_, entry| !entry.expired(ttl, now));
        before - self.cache.len()
    }

    /// The number of entries currently held.
    pub fn size(&self) -> usize {
        self.cache.len()
    }

    /// A snapshot of the current counters.
    pub fn stats(&self) -> CacheStats {
        CacheStats {
            size: self.cache.len(),
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
        }
    }

    /// Removes the entry inserted longest ago, counting an eviction. The caller
    /// has already confirmed the cache is non-empty and full.
    fn evict_oldest(&mut self) {
        if let Some(oldest_key) = self
            .cache
            .iter()
            .min_by_key(|(_, entry)| entry.sequence)
            .map(|(key, _)| key.clone())
        {
            self.cache.remove(&oldest_key);
            self.evictions += 1;
        }
    }
}

/// Hand-written so a cache can be logged without ever printing key bytes: only
/// the size and counters are shown.
impl fmt::Debug for DataKeyCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataKeyCache")
            .field("size", &self.cache.len())
            .field("max_size", &self.max_size)
            .field("enabled", &self.enabled)
            .field("hits", &self.hits)
            .field("misses", &self.misses)
            .field("evictions", &self.evictions)
            .finish()
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;

    /// A fixed epoch the deterministic tests advance from, so expiry is driven by
    /// an explicit `now` rather than wall-clock time.
    fn base_time() -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn hour_ttl() -> Span {
        Span::new().hours(1)
    }

    fn data_key() -> Zeroizing<Vec<u8>> {
        Zeroizing::new(vec![b'a'; 32])
    }

    fn enabled_cache() -> DataKeyCache {
        DataKeyCache::new(10, hour_ttl())
    }

    #[test]
    fn an_enabled_cache_says_so() {
        assert!(enabled_cache().enabled());
    }

    #[test]
    fn returns_a_stored_data_key() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);
        assert_eq!(
            cache.get("datakey_abc", now).unwrap().to_vec(),
            vec![b'a'; 32]
        );
    }

    #[test]
    fn misses_on_a_key_it_does_not_hold() {
        let mut cache = enabled_cache();
        assert!(cache.get("datakey_missing", base_time()).is_none());
    }

    #[test]
    fn hands_out_a_copy_so_wiping_it_does_not_empty_the_cache() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);

        let mut borrowed = cache.get("datakey_abc", now).unwrap();
        borrowed.iter_mut().for_each(|b| *b = 0);
        drop(borrowed);

        assert_eq!(
            cache.get("datakey_abc", now).unwrap().to_vec(),
            vec![b'a'; 32]
        );
    }

    #[test]
    fn stores_a_copy_so_wiping_the_source_does_not_empty_the_cache() {
        let mut cache = enabled_cache();
        let now = base_time();
        let mut source = data_key();
        cache.put("datakey_abc".to_string(), source.clone(), now);
        source.iter_mut().for_each(|b| *b = 0);

        assert_eq!(
            cache.get("datakey_abc", now).unwrap().to_vec(),
            vec![b'a'; 32]
        );
    }

    #[test]
    fn replaces_an_entry_that_is_put_twice() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);
        cache.put(
            "datakey_abc".to_string(),
            Zeroizing::new(vec![b'b'; 32]),
            now,
        );

        assert_eq!(
            cache.get("datakey_abc", now).unwrap().to_vec(),
            vec![b'b'; 32]
        );
        assert_eq!(cache.size(), 1);
    }

    #[test]
    fn stores_an_empty_data_key() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_empty".to_string(), Zeroizing::new(Vec::new()), now);
        assert_eq!(
            cache.get("datakey_empty", now).unwrap().to_vec(),
            Vec::<u8>::new()
        );
        assert_eq!(cache.size(), 1);
    }

    #[test]
    fn drops_a_single_entry_on_request() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);
        cache.remove("datakey_abc");
        assert!(cache.get("datakey_abc", now).is_none());
    }

    #[test]
    fn tolerates_removing_a_key_it_does_not_hold() {
        let mut cache = enabled_cache();
        cache.remove("datakey_missing");
    }

    #[test]
    fn drops_everything_on_clear() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_a".to_string(), data_key(), now);
        cache.put("datakey_b".to_string(), data_key(), now);
        cache.clear();
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn a_disabled_cache_says_so() {
        assert!(!DataKeyCache::with_enabled(10, hour_ttl(), false).enabled());
    }

    #[test]
    fn a_disabled_cache_stores_nothing_and_misses() {
        let mut cache = DataKeyCache::with_enabled(10, hour_ttl(), false);
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);
        assert!(cache.get("datakey_abc", now).is_none());
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn a_disabled_cache_does_not_count_lookups() {
        let mut cache = DataKeyCache::with_enabled(10, hour_ttl(), false);
        cache.get("datakey_abc", base_time());
        assert_eq!(cache.stats().misses, 0);
    }

    #[test]
    fn misses_an_entry_that_has_outlived_its_ttl() {
        let mut cache = DataKeyCache::new(10, Span::new().seconds(10));
        let created = base_time();
        cache.put("datakey_abc".to_string(), data_key(), created);

        let later = created.checked_add(Span::new().seconds(10)).unwrap();
        assert!(cache.get("datakey_abc", later).is_none());
        assert_eq!(cache.stats().misses, 1);
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn keeps_an_entry_that_is_still_fresh() {
        let mut cache = DataKeyCache::new(10, Span::new().seconds(10));
        let created = base_time();
        cache.put("datakey_abc".to_string(), data_key(), created);

        let within = created.checked_add(Span::new().seconds(9)).unwrap();
        assert_eq!(cache.remove_expired(within), 0);
        assert_eq!(
            cache.get("datakey_abc", within).unwrap().to_vec(),
            vec![b'a'; 32]
        );
    }

    #[test]
    fn an_entry_expires_once_the_ttl_has_passed() {
        let entry = CacheEntry {
            data_key: data_key(),
            created_at: base_time(),
            sequence: 0,
        };
        let ttl = Span::new().seconds(10);
        let just_before = base_time()
            .checked_add(Span::new().milliseconds(9_900))
            .unwrap();
        let at_ttl = base_time().checked_add(Span::new().seconds(10)).unwrap();
        assert!(!entry.expired(ttl, just_before));
        assert!(entry.expired(ttl, at_ttl));
    }

    #[test]
    fn sweeps_every_expired_entry() {
        let mut cache = DataKeyCache::new(10, Span::new().seconds(10));
        let created = base_time();
        cache.put("datakey_a".to_string(), data_key(), created);
        cache.put("datakey_b".to_string(), data_key(), created);

        let later = created.checked_add(Span::new().seconds(10)).unwrap();
        assert_eq!(cache.remove_expired(later), 2);
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn evicts_the_oldest_key_to_stay_within_its_size_limit() {
        let mut cache = DataKeyCache::new(2, hour_ttl());
        let now = base_time();
        cache.put("datakey_a".to_string(), Zeroizing::new(vec![b'a'; 32]), now);
        cache.put("datakey_b".to_string(), Zeroizing::new(vec![b'b'; 32]), now);
        cache.put("datakey_c".to_string(), Zeroizing::new(vec![b'c'; 32]), now);

        assert_eq!(cache.size(), 2);
        assert!(cache.get("datakey_a", now).is_none());
        assert_eq!(
            cache.get("datakey_b", now).unwrap().to_vec(),
            vec![b'b'; 32]
        );
        assert_eq!(
            cache.get("datakey_c", now).unwrap().to_vec(),
            vec![b'c'; 32]
        );
    }

    #[test]
    fn counts_the_evictions() {
        let mut cache = DataKeyCache::new(1, hour_ttl());
        let now = base_time();
        cache.put("datakey_a".to_string(), Zeroizing::new(vec![b'a'; 32]), now);
        cache.put("datakey_b".to_string(), Zeroizing::new(vec![b'b'; 32]), now);
        assert_eq!(cache.stats().evictions, 1);
    }

    #[test]
    fn counts_hits_and_misses_with_hit_rate() {
        let mut cache = enabled_cache();
        let now = base_time();
        cache.put("datakey_abc".to_string(), data_key(), now);
        cache.get("datakey_abc", now);
        cache.get("datakey_missing", now);

        let stats = cache.stats();
        assert_eq!(stats.size, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.hit_rate(), 50.0);
    }

    #[test]
    fn reports_a_zero_hit_rate_before_anything_is_looked_up() {
        assert_eq!(enabled_cache().stats().hit_rate(), 0.0);
    }

    #[test]
    fn renders_the_counters_for_the_log() {
        let stats = CacheStats {
            size: 1,
            hits: 3,
            misses: 1,
            evictions: 0,
        };
        assert_eq!(
            stats.to_string(),
            "CacheStats{size=1, hits=3, misses=1, evictions=0, hit_rate=75.00%}"
        );
    }

    #[test]
    fn debug_never_prints_key_bytes() {
        let mut cache = enabled_cache();
        cache.put(
            "datakey_abc".to_string(),
            Zeroizing::new(vec![0xAB; 32]),
            base_time(),
        );
        let rendered = format!("{cache:?}");
        // The byte 0xAB must not appear in any rendered form (171 decimal, ab hex,
        // or the datakey_abc key itself).
        assert!(!rendered.contains("171"));
        assert!(!rendered.contains("datakey_abc"));
        assert!(rendered.contains("size: 1"));
    }

    #[test]
    fn clear_empties_the_cache() {
        let mut cache = enabled_cache();
        cache.put("datakey_abc".to_string(), data_key(), base_time());
        cache.clear();
        assert_eq!(cache.size(), 0);
    }
}
