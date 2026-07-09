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

use crate::storage::cache_item::CacheItem;
use dashmap::{DashMap, Entry};
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct SlidingExpirationCache<K, V> {
    cache: DashMap<K, CacheItem<V>>,
    cleanup_interval_ns: AtomicU64,
    next_cleanup_ns: AtomicU64,
    reference_time: Instant,
    should_dispose_func: fn(&V) -> bool,
}

impl<K, V> SlidingExpirationCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new() -> Self {
        let cleanup_interval_ns = Duration::from_secs(10 * 60).as_nanos() as u64;
        Self {
            cache: DashMap::new(),
            cleanup_interval_ns: AtomicU64::new(cleanup_interval_ns),
            next_cleanup_ns: AtomicU64::new(cleanup_interval_ns),
            reference_time: Instant::now(),
            should_dispose_func: |_| true,
        }
    }

    pub fn with_dispose_func(should_dispose_func: fn(&V) -> bool) -> Self {
        let cleanup_interval_ns = Duration::from_secs(10 * 60).as_nanos() as u64;
        Self {
            cache: DashMap::new(),
            cleanup_interval_ns: AtomicU64::new(cleanup_interval_ns),
            next_cleanup_ns: AtomicU64::new(cleanup_interval_ns),
            reference_time: Instant::now(),
            should_dispose_func,
        }
    }

    pub fn compute_if_absent(
        &self,
        key: &K,
        mapping_func: impl FnOnce() -> V,
        time_to_live: Duration,
    ) -> V {
        match self.cache.entry(key.clone()) {
            Entry::Occupied(mut occ) => {
                occ.get_mut().extend_expiration(time_to_live);
                occ.get().item.clone()
            }
            Entry::Vacant(vac) => {
                let item = mapping_func();
                let expiration_time = Instant::now() + time_to_live;
                vac.insert(CacheItem::with_dispose_func(
                    item.clone(),
                    expiration_time,
                    self.should_dispose_func,
                ));
                item
            }
        }
    }

    pub fn put(&self, key: K, value: V, ttl: Duration) {
        let expiration = Instant::now() + ttl;
        self.cache.insert(
            key,
            CacheItem::with_dispose_func(value, expiration, self.should_dispose_func),
        );
        self.cleanup()
    }

    pub fn get(&self, key: &K, ttl: Duration) -> Option<V> {
        let mut item = self.cache.get_mut(key)?;
        item.extend_expiration(ttl);
        Some(item.item.clone())
    }

    /// Extend the expiration of the entry at `key` without returning the value.
    /// No-op if the key does not exist.
    pub fn extend_expiration(&self, key: &K, ttl: Duration) {
        if let Some(mut item) = self.cache.get_mut(key) {
            item.extend_expiration(ttl);
        }
    }

    pub fn remove(&self, key: &K) {
        self.cache.remove(key);
        self.cleanup()
    }

    /// Atomically remove the entry at `key` and return the value, or `None` if absent.
    pub fn remove_and_get(&self, key: &K) -> Option<V> {
        let removed = self.cache.remove(key);
        self.cleanup();
        removed.map(|(_, cache_item)| cache_item.item)
    }

    pub fn clear(&self) {
        self.cache.clear()
    }

    pub fn get_entries(&self) -> HashMap<K, V> {
        self.cache
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().item.clone()))
            .collect()
    }

    pub fn size(&self) -> usize {
        self.cache.len()
    }

    fn cleanup(&self) {
        let now = self.reference_time.elapsed().as_nanos() as u64;
        let next = self.next_cleanup_ns.load(Ordering::Relaxed);
        if now > next {
            self.next_cleanup_ns.store(
                now + self.cleanup_interval_ns.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            self.cache.retain(|_, item| !item.should_cleanup());
        }
    }

    /// Like [`compute_if_absent`](Self::compute_if_absent), but the mapping function is fallible.
    /// If the key exists, extends its TTL and returns the existing value.
    /// If absent, calls `mapping_func`; on `Ok`, inserts and returns the value;
    /// on `Err`, returns the error without modifying the cache.
    pub fn try_compute_if_absent<E>(
        &self,
        key: &K,
        mapping_func: impl FnOnce() -> Result<V, E>,
        time_to_live: Duration,
    ) -> Result<V, E> {
        match self.cache.entry(key.clone()) {
            Entry::Occupied(mut occ) => {
                occ.get_mut().extend_expiration(time_to_live);
                Ok(occ.get().item.clone())
            }
            Entry::Vacant(vac) => {
                let item = mapping_func()?;
                let expiration_time = Instant::now() + time_to_live;
                vac.insert(CacheItem::with_dispose_func(
                    item.clone(),
                    expiration_time,
                    self.should_dispose_func,
                ));
                Ok(item)
            }
        }
    }

    /// Atomically remove the entry at `key` only if `predicate` returns true
    /// for the current value. Returns the removed value, or `None` if the key
    /// was absent or the predicate returned false.
    pub fn remove_if(&self, key: &K, predicate: impl FnOnce(&V) -> bool) -> Option<V> {
        if let Entry::Occupied(entry) = self.cache.entry(key.clone()) {
            if predicate(&entry.get().item) {
                let (_, cache_item) = entry.remove_entry();
                return Some(cache_item.item);
            }
        }
        None
    }

    /// Atomically remove the entry at `key` only if it is expired AND `predicate`
    /// returns true for the current value. Returns the removed value, or `None`.
    pub fn remove_expired_if(&self, key: &K, predicate: impl FnOnce(&V) -> bool) -> Option<V> {
        if let Entry::Occupied(entry) = self.cache.entry(key.clone()) {
            if entry.get().is_expired() && predicate(&entry.get().item) {
                let (_, cache_item) = entry.remove_entry();
                return Some(cache_item.item);
            }
        }
        None
    }

    /// Force eviction of all expired items whose `should_dispose_func` returns true.
    /// Call this periodically from external cleanup threads to ensure expired items
    /// are removed even when no `put`/`remove` operations trigger automatic cleanup.
    pub fn force_cleanup(&self) {
        self.cache.retain(|_, item| !item.should_cleanup());
    }

    pub fn set_cleanup_interval_ns(&self, ns: u64) {
        self.cleanup_interval_ns.store(ns, Ordering::Relaxed);
        self.next_cleanup_ns.store(
            self.reference_time.elapsed().as_nanos() as u64 + ns,
            Ordering::Relaxed,
        );
    }
}

impl<K, V> Default for SlidingExpirationCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn put_and_get_returns_value() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );

        let result = cache.get(&"key1".to_owned(), Duration::from_secs(60));
        assert_eq!(result, Some("value1".to_owned()));
    }

    #[test]
    fn get_returns_none_for_missing_key() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();

        assert_eq!(
            cache.get(&"nonexistent".to_owned(), Duration::from_secs(60)),
            None
        );
    }

    #[test]
    fn get_extends_expiration() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_millis(50),
        );

        thread::sleep(Duration::from_millis(30));

        // This get should extend the expiration by another 100ms.
        let result = cache.get(&"key1".to_owned(), Duration::from_millis(100));
        assert_eq!(result, Some("value1".to_owned()));

        // Sleep past the original expiration but within the extended one.
        thread::sleep(Duration::from_millis(30));

        let result = cache.get(&"key1".to_owned(), Duration::from_millis(100));
        assert_eq!(result, Some("value1".to_owned()));
    }

    #[test]
    fn put_overwrites_existing_value() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "first".to_owned(),
            Duration::from_secs(60),
        );
        cache.put(
            "key1".to_owned(),
            "second".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(
            cache.get(&"key1".to_owned(), Duration::from_secs(60)),
            Some("second".to_owned())
        );
    }

    #[test]
    fn compute_if_absent_returns_existing_and_extends_ttl() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "existing".to_owned(),
            Duration::from_millis(50),
        );

        thread::sleep(Duration::from_millis(30));

        let result = cache.compute_if_absent(
            &"key1".to_owned(),
            || "computed".to_owned(),
            Duration::from_millis(100),
        );

        assert_eq!(result, "existing".to_owned());

        // The TTL was extended, so item should still be accessible.
        thread::sleep(Duration::from_millis(30));
        assert_eq!(
            cache.get(&"key1".to_owned(), Duration::from_millis(100)),
            Some("existing".to_owned())
        );
    }

    #[test]
    fn compute_if_absent_inserts_when_missing() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();

        let result = cache.compute_if_absent(
            &"key1".to_owned(),
            || "computed".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(result, "computed".to_owned());
        assert_eq!(
            cache.get(&"key1".to_owned(), Duration::from_secs(60)),
            Some("computed".to_owned())
        );
    }

    #[test]
    fn remove_deletes_entry() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );
        cache.remove(&"key1".to_owned());

        assert_eq!(cache.get(&"key1".to_owned(), Duration::from_secs(60)), None);
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn remove_no_op_for_missing_key() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.remove(&"nonexistent".to_owned());

        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn clear_removes_all_entries() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );
        cache.put(
            "key2".to_owned(),
            "value2".to_owned(),
            Duration::from_secs(60),
        );
        cache.put(
            "key3".to_owned(),
            "value3".to_owned(),
            Duration::from_secs(60),
        );

        cache.clear();

        assert_eq!(cache.size(), 0);
        assert_eq!(cache.get(&"key1".to_owned(), Duration::from_secs(60)), None);
    }

    #[test]
    fn size_reflects_current_entries() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();

        assert_eq!(cache.size(), 0);

        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );
        assert_eq!(cache.size(), 1);

        cache.put(
            "key2".to_owned(),
            "value2".to_owned(),
            Duration::from_secs(60),
        );
        assert_eq!(cache.size(), 2);

        cache.remove(&"key1".to_owned());
        assert_eq!(cache.size(), 1);
    }

    #[test]
    fn get_entries_returns_all_items() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );
        cache.put(
            "key2".to_owned(),
            "value2".to_owned(),
            Duration::from_secs(60),
        );

        let entries = cache.get_entries();

        assert_eq!(entries.len(), 2);
        assert_eq!(entries.get("key1"), Some(&"value1".to_owned()));
        assert_eq!(entries.get("key2"), Some(&"value2".to_owned()));
    }

    #[test]
    fn with_dispose_func_controls_cleanup() {
        // should_dispose returns false — items should NOT be cleaned up even when expired.
        let cache: SlidingExpirationCache<String, i32> =
            SlidingExpirationCache::with_dispose_func(|val| *val > 5);

        cache.put("keep".to_owned(), 3, Duration::from_millis(1));
        cache.put("discard".to_owned(), 10, Duration::from_millis(1));

        thread::sleep(Duration::from_millis(10));

        // Trigger cleanup by setting interval to 0 and doing a put.
        cache.set_cleanup_interval_ns(0);
        cache.put("trigger".to_owned(), 1, Duration::from_secs(60));

        // "keep" (value=3) should survive cleanup because should_dispose returns false for it.
        // "discard" (value=10) should be cleaned up because should_dispose returns true.
        assert_eq!(cache.size(), 2); // "keep" + "trigger"
    }

    #[test]
    fn set_cleanup_interval_ns_changes_interval() {
        let cache: SlidingExpirationCache<String, String> = SlidingExpirationCache::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_millis(1),
        );

        thread::sleep(Duration::from_millis(10));

        // Set cleanup interval to 0 so next operation triggers cleanup.
        cache.set_cleanup_interval_ns(0);
        cache.put(
            "key2".to_owned(),
            "value2".to_owned(),
            Duration::from_secs(60),
        );

        // key1 should have been cleaned up.
        assert_eq!(cache.size(), 1);
    }

    #[test]
    fn default_creates_empty_cache() {
        let cache: SlidingExpirationCache<String, i32> = SlidingExpirationCache::default();

        assert_eq!(cache.size(), 0);
        assert_eq!(cache.get(&"any".to_owned(), Duration::from_secs(60)), None);
    }
}
