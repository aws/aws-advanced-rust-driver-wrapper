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

//! Storage service — typed key-value cache with TTL and lifecycle hooks.
//!
//! Currently a no-op stub. Will be replaced with a real TTL-based cache in TICKET-018.

use std::time::Duration;

/// Value types that can be stored in the [`StorageService`].
///
/// This is a closed, non-exhaustive enum rather than `Box<dyn Any>` so that consumers
/// can pattern-match without downcasting (see rust-best-practices rules #1, #3).
/// Variants will be uncommented as the corresponding types are implemented.
#[non_exhaustive]
pub enum StorageValue {
    // TODO: Uncomment as types are implemented.
    // Topology(Topology),
    // AllowedAndBlockedHosts(AllowedAndBlockedHosts),
    // BlueGreenStatus(BlueGreenStatus),
    // Secret(Secret),
    // TokenInfo(TokenInfo),
    // LimitlessRouters(LimitlessRouters),
    // ResponseTimeHolder(ResponseTimeHolder),
}

/// Determines whether an expired item should be cleaned up.
/// Returns `true` if the item should be disposed.
pub type ShouldDisposeFunc = Box<dyn Fn(&StorageValue) -> bool + Send + Sync>;

/// Performs cleanup when an item is removed from the cache.
pub type ItemDisposalFunc = Box<dyn Fn(StorageValue) + Send + Sync>;

/// Configuration for a registered item class.
pub struct ItemClassConfig {
    /// Whether the item's TTL should be renewed on access.
    pub is_renewable_expiration: bool,

    /// How long an item lives before being considered expired.
    pub time_to_live: Duration,

    /// Optional predicate controlling whether an expired item is actually disposed.
    /// If `None`, expired items are always disposed.
    pub should_dispose_func: Option<ShouldDisposeFunc>,

    /// Optional callback invoked when an item is removed/disposed.
    /// If `None`, the item is simply dropped.
    pub item_disposal_func: Option<ItemDisposalFunc>,
}

/// A diagnostic snapshot of service state.
pub type StateSnapshot = Vec<(String, StorageValue)>;

/// Typed key-value cache with TTL, shared across connections.
///
/// Items are stored under a two-level key: `(item_class, key)` where `item_class`
/// identifies the type of data and `key` is the specific instance identifier.
///
/// Currently a no-op stub — all operations are silent no-ops and `get` always
/// returns `None`. Will be replaced with a `DashMap`-backed TTL cache in TICKET-018.
#[derive(Default)]
pub struct StorageService;

impl StorageService {
    pub fn new() -> Self {
        Self
    }

    /// Register a new item class. Must be called before storing items of that class.
    /// No-op if already registered.
    pub fn register_item_class_if_absent(&self, _item_class: &str, _config: ItemClassConfig) {}

    /// Store an item. Starts or resets the item's expiration timer.
    
    pub fn set(&self, _item_class: &str, _key: &str, _item: StorageValue) {}

    /// Retrieve an item. Returns `None` if missing or disposed.
    /// If `register_data_access` is true and the class has renewable expiration,
    /// the TTL is renewed on this access.
    pub fn get(
        &self,
        _item_class: &str,
        _key: &str,
        _register_data_access: bool,
    ) -> Option<&StorageValue> {
        None
    }

    /// Check whether an item exists under the given class and key.
    pub fn exists(&self, _item_class: &str, _key: &str) -> bool {
        false
    }

    /// Remove an item. Calls the disposal function if configured.
    pub fn remove(&self, _item_class: &str, _key: &str) {}

    /// Remove all items of the given class.
    pub fn clear(&self, _item_class: &str) {}

    /// Remove all items from all classes.
    pub fn clear_all(&self) {}

    /// Number of items stored under the given class.
    pub fn size(&self, _item_class: &str) -> usize {
        0
    }

    /// Return a diagnostic snapshot of current state.
    pub fn snapshot_state(&self) -> Option<StateSnapshot> {
        None
    }
}
