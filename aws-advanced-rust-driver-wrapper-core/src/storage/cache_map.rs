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

pub struct CacheMap<K, V> {
    cache: DashMap<K, CacheItem<V>>,
    cleanup_interval_ns: u64,
    next_cleanup_ns: AtomicU64,
    reference_time: Instant,
}

impl<K, V> CacheMap<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new() -> Self {
        let cleanup_interval_ns = Duration::from_secs(10 * 60).as_nanos() as u64;
        Self {
            cache: DashMap::new(),
            cleanup_interval_ns,
            next_cleanup_ns: AtomicU64::new(cleanup_interval_ns),
            reference_time: Instant::now(),
        }
    }

    fn now_as_ns(&self) -> u64 {
        self.reference_time.elapsed().as_nanos() as u64
    }

    pub fn get(&self, key: &K) -> Option<V> {
        match self.cache.entry(key.clone()) {
            Entry::Occupied(occ) => {
                if occ.get().is_expired() {
                    occ.remove();
                    None
                } else {
                    Some(occ.get().item.clone())
                }
            }
            Entry::Vacant(_) => None,
        }
    }

    pub fn get_or_insert(&self, key: &K, default: V, ttl: Duration) -> V {
        let expiration_time = Instant::now() + ttl;

        match self.cache.entry(key.clone()) {
            Entry::Occupied(mut occ) => {
                if !occ.get().is_expired() {
                    occ.get().item.clone()
                } else {
                    occ.insert(CacheItem::new(default.clone(), expiration_time));
                    default
                }
            }
            Entry::Vacant(vac) => {
                vac.insert(CacheItem::new(default.clone(), expiration_time));
                default
            }
        }
    }

    pub fn put(&self, key: K, item: V, ttl: Duration) {
        let expiration_time = Instant::now() + ttl;
        self.cache
            .insert(key, CacheItem::new(item, expiration_time));
        self.cleanup();
    }

    pub fn put_if_absent(&self, key: K, item: V, ttl: Duration) {
        let expiration_time = Instant::now() + ttl;
        match self.cache.entry(key) {
            Entry::Occupied(mut occ) => {
                if occ.get().is_expired() {
                    occ.insert(CacheItem::new(item, expiration_time));
                }
            }
            Entry::Vacant(vac) => {
                vac.insert(CacheItem::new(item, expiration_time));
            }
        }
        self.cleanup();
    }

    pub fn extend_expiration(&self, key: &K, ttl: Duration) {
        if let Some(mut item) = self.cache.get_mut(key) {
            item.extend_expiration(ttl);
        }
    }

    pub fn remove(&self, key: &K) {
        self.cache.remove(key);
        self.cleanup();
    }

    pub fn clear(&self) {
        self.cache.clear();
    }

    pub fn size(&self) -> usize {
        self.cache.len()
    }

    pub fn get_entries(&self) -> HashMap<K, V> {
        self.cache
            .iter()
            .filter(|entry| !entry.value().is_expired())
            .map(|entry| (entry.key().clone(), entry.value().item.clone()))
            .collect()
    }

    fn cleanup(&self) {
        let now = self.now_as_ns();
        let next = self.next_cleanup_ns.load(Ordering::Relaxed);
        if now > next {
            self.next_cleanup_ns
                .store(now + self.cleanup_interval_ns, Ordering::Relaxed);
            self.cache.retain(|_, item| !item.should_cleanup());
        }
    }
}

impl<K, V> Default for CacheMap<K, V>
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
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(cache.get(&"key1".to_owned()), Some("value1".to_owned()));
    }

    #[test]
    fn get_returns_none_for_missing_key() {
        let cache: CacheMap<String, String> = CacheMap::new();

        assert_eq!(cache.get(&"nonexistent".to_owned()), None);
    }

    #[test]
    fn get_returns_none_for_expired_item() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_millis(1),
        );

        thread::sleep(Duration::from_millis(10));

        assert_eq!(cache.get(&"key1".to_owned()), None);
    }

    #[test]
    fn put_overwrites_existing_value() {
        let cache: CacheMap<String, String> = CacheMap::new();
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

        assert_eq!(cache.get(&"key1".to_owned()), Some("second".to_owned()));
    }

    #[test]
    fn put_if_absent_does_not_overwrite_existing() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "first".to_owned(),
            Duration::from_secs(60),
        );
        cache.put_if_absent(
            "key1".to_owned(),
            "second".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(cache.get(&"key1".to_owned()), Some("first".to_owned()));
    }

    #[test]
    fn put_if_absent_inserts_when_missing() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put_if_absent(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(cache.get(&"key1".to_owned()), Some("value1".to_owned()));
    }

    #[test]
    fn put_if_absent_inserts_when_expired() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "first".to_owned(),
            Duration::from_millis(1),
        );

        thread::sleep(Duration::from_millis(10));

        cache.put_if_absent(
            "key1".to_owned(),
            "second".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(cache.get(&"key1".to_owned()), Some("second".to_owned()));
    }

    #[test]
    fn get_or_insert_returns_existing_value() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "existing".to_owned(),
            Duration::from_secs(60),
        );

        let result = cache.get_or_insert(
            &"key1".to_owned(),
            "default".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(result, "existing".to_owned());
    }

    #[test]
    fn get_or_insert_inserts_default_when_missing() {
        let cache: CacheMap<String, String> = CacheMap::new();

        let result = cache.get_or_insert(
            &"key1".to_owned(),
            "default".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(result, "default".to_owned());
        assert_eq!(cache.get(&"key1".to_owned()), Some("default".to_owned()));
    }

    #[test]
    fn get_or_insert_inserts_default_when_expired() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "old".to_owned(),
            Duration::from_millis(1),
        );

        thread::sleep(Duration::from_millis(10));

        let result = cache.get_or_insert(
            &"key1".to_owned(),
            "new".to_owned(),
            Duration::from_secs(60),
        );

        assert_eq!(result, "new".to_owned());
    }

    #[test]
    fn extend_expiration_keeps_item_alive() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_millis(50),
        );

        thread::sleep(Duration::from_millis(30));
        cache.extend_expiration(&"key1".to_owned(), Duration::from_millis(100));

        thread::sleep(Duration::from_millis(30));
        assert_eq!(cache.get(&"key1".to_owned()), Some("value1".to_owned()));
    }

    #[test]
    fn extend_expiration_no_op_for_missing_key() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.extend_expiration(&"nonexistent".to_owned(), Duration::from_secs(60));

        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn remove_deletes_entry() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "key1".to_owned(),
            "value1".to_owned(),
            Duration::from_secs(60),
        );
        cache.remove(&"key1".to_owned());

        assert_eq!(cache.get(&"key1".to_owned()), None);
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn remove_no_op_for_missing_key() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.remove(&"nonexistent".to_owned());

        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn clear_removes_all_entries() {
        let cache: CacheMap<String, String> = CacheMap::new();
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
        assert_eq!(cache.get(&"key1".to_owned()), None);
    }

    #[test]
    fn size_reflects_current_entries() {
        let cache: CacheMap<String, String> = CacheMap::new();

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
    fn get_entries_returns_only_non_expired() {
        let cache: CacheMap<String, String> = CacheMap::new();
        cache.put(
            "alive".to_owned(),
            "yes".to_owned(),
            Duration::from_secs(60),
        );
        cache.put(
            "dying".to_owned(),
            "no".to_owned(),
            Duration::from_millis(1),
        );

        thread::sleep(Duration::from_millis(10));

        let entries = cache.get_entries();

        assert_eq!(entries.len(), 1);
        assert_eq!(entries.get("alive"), Some(&"yes".to_owned()));
        assert_eq!(entries.get("dying"), None);
    }

    #[test]
    fn default_creates_empty_cache() {
        let cache: CacheMap<String, i32> = CacheMap::default();

        assert_eq!(cache.size(), 0);
        assert_eq!(cache.get(&"any".to_owned()), None);
    }
}
