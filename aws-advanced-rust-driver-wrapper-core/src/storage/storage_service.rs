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

//! Storage service trait and supporting types.

use std::any::Any;
use std::time::Duration;

/// Determines whether an expired item should be cleaned up.
/// Returns `true` if the item should be disposed.
pub type ShouldDisposeFunc = Box<dyn Fn(&dyn Any) -> bool + Send + Sync>;

/// Performs cleanup when an item is removed from the cache.
pub type ItemDisposalFunc = Box<dyn Fn(Box<dyn Any + Send + Sync>) + Send + Sync>;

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
pub type StateSnapshot = Vec<(String, Box<dyn Any + Send + Sync>)>;

/// Typed key-value cache with TTL, shared across connections.
///
/// Items are stored under a two-level key: `(item_class, key)` where `item_class`
/// identifies the type of data and `key` is the specific instance identifier.
pub trait StorageService: Send + Sync {
    /// Register a new item class. Must be called before storing items of that class.
    /// No-op if already registered.
    fn register_item_class_if_absent(&self, item_class: &str, config: ItemClassConfig);

    /// Store an item. Starts or resets the item's expiration timer.
    fn set(&self, item_class: &str, key: &str, item: Box<dyn Any + Send + Sync>);

    /// Retrieve an item. Returns `None` if missing or disposed.
    /// If `register_data_access` is true and the class has renewable expiration,
    /// the TTL is renewed on this access.
    fn get(&self, item_class: &str, key: &str, register_data_access: bool) -> Option<Box<dyn Any + Send + Sync>>;

    /// Check whether an item exists under the given class and key.
    fn exists(&self, item_class: &str, key: &str) -> bool;

    /// Remove an item. Calls the disposal function if configured.
    fn remove(&self, item_class: &str, key: &str);

    /// Remove all items of the given class.
    fn clear(&self, item_class: &str);

    /// Remove all items from all classes.
    fn clear_all(&self);

    /// Number of items stored under the given class.
    fn size(&self, item_class: &str) -> usize;

    /// Return a diagnostic snapshot of current state.
    fn snapshot_state(&self) -> Option<StateSnapshot>;
}
