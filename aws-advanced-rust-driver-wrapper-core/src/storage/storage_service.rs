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

use crate::events::{DataClass, Event, EventPublisher};

// These imports are used by the `define_cache_ops!` macro invocations
// that are currently commented out. They will be needed as item types
// are implemented.
use crate::events::DataAccessEvent;
use crate::storage::CacheMap;
use crate::storage::SlidingExpirationCache;
use paste::paste;
use std::time::Duration;

// ─── Diagnostic snapshot ────────────────────────────────────────────────────

/// A diagnostic snapshot: list of (item_class, key, debug_string) entries.
/// Values are rendered to their `Debug` representation at snapshot time.
pub type StateSnapshot = Vec<(DataClass, String, String)>;

// ─── Accessor macros ────────────────────────────────────────────────────────

/// Generates typed accessor methods for a `CacheMap`-backed field.
///
/// Produces: `get_<name>`, `set_<name>`, `remove_<name>`, `clear_<name>`, `size_<name>`.
macro_rules! define_cache_ops {
    (map: $name:ident, $type:ty, $class:expr) => {
        paste! {
            pub fn [<get_ $name>](&self, key: &str, register_data_access: bool) -> Option<$type> {
                let value = self.$name.get(&key.to_owned())?;
                if register_data_access {
                    self.publisher.publish(DataAccessEvent::new($class, key));
                }
                Some(value)
            }

            pub fn [<set_ $name>](&self, key: String, value: $type, ttl: Duration) {
                self.$name.put(key, value, ttl);
            }

            pub fn [<remove_ $name>](&self, key: &str) {
                self.$name.remove(&key.to_owned());
            }

            pub fn [<clear_ $name>](&self) {
                self.$name.clear();
            }

            pub fn [<size_ $name>](&self) -> usize {
                self.$name.size()
            }
        }
    };
    (sliding: $name:ident, $type:ty, $class:expr) => {
        paste! {
            pub fn [<get_ $name>](&self, key: &str, sliding_ttl: Duration, register_data_access: bool) -> Option<$type> {
                let value = self.$name.get(&key.to_owned(), sliding_ttl)?;
                if register_data_access {
                    self.publisher.publish(DataAccessEvent::new($class, key));
                }
                Some(value)
            }

            pub fn [<set_ $name>](&self, key: String, value: $type, ttl: Duration) {
                self.$name.put(key, value, ttl);
            }

            pub fn [<remove_ $name>](&self, key: &str) {
                self.$name.remove(&key.to_owned());
            }

            pub fn [<clear_ $name>](&self) {
                self.$name.clear();
            }

            pub fn [<size_ $name>](&self) -> usize {
                self.$name.size()
            }
        }
    };
}

// ─── StorageService ─────────────────────────────────────────────────────────

/// Typed key-value cache with TTL, shared across connections.
///
/// Each item class has its own cache field. Access is through generated
/// per-type methods (`get_topology`, `set_topology`, etc.) which handle
/// event publishing for data access tracking.
pub struct StorageService {
    // cluster_topology: CacheMap<String, ClusterTopology>,
    // allowed_and_blocked_hosts: CacheMap<String, AllowedAndBlockedHosts>,
    // blue_green_status: CacheMap<String, BlueGreenStatus>,
    // secrets: CacheMap<String, Secret>,
    // token_info: CacheMap<String, TokenInfo>,
    // limitless_routers: SlidingExpirationCache<String, LimitlessRouters>,
    // response_times: SlidingExpirationCache<String, ResponseTimeHolder>,
    publisher: EventPublisher,
}

impl StorageService {
    pub fn new(publisher: EventPublisher) -> Self {
        Self {
            // cluster_topology: CacheMap::new(),
            // allowed_and_blocked_hosts: CacheMap::new(),
            // blue_green_status: CacheMap::new(),
            // secrets: CacheMap::new(),
            // token_info: CacheMap::new(),
            // limitless_routers: SlidingExpirationCache::new(),
            // response_times: SlidingExpirationCache::new(),
            publisher,
        }
    }

    // define_cache_ops!(map: cluster_topology, ClusterTopology, DataClass::ClusterTopology);
    // define_cache_ops!(map: allowed_and_blocked_hosts, AllowedAndBlockedHosts, DataClass::AllowedAndBlockedHosts);
    // define_cache_ops!(map: blue_green_status, BlueGreenStatus, DataClass::BlueGreenStatus);
    // define_cache_ops!(map: secrets, Secret, DataClass::Secret);
    // define_cache_ops!(map: token_info, TokenInfo, DataClass::TokenInfo);
    // define_cache_ops!(sliding: limitless_routers, LimitlessRouters, DataClass::LimitlessRouters);
    // define_cache_ops!(sliding: response_times, ResponseTimeHolder, DataClass::ResponseTimeHolder);

    /// Remove all items from all classes.
    pub fn clear_all(&self) {
        // self.cluster_topology.clear();
        // self.allowed_and_blocked_hosts.clear();
        // self.blue_green_status.clear();
        // self.secrets.clear();
        // self.token_info.clear();
        // self.limitless_routers.clear();
        // self.response_times.clear();
    }

    /// Return a diagnostic snapshot of all cached entries across all classes.
    /// Values are rendered to their `Debug` string representation.
    pub fn snapshot_state(&self) -> StateSnapshot {
        let state = Vec::new();

        // for (key, value) in self.cluster_topology.get_entries() {
        //     state.push((DataClass::ClusterTopology, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.allowed_and_blocked_hosts.get_entries() {
        //     state.push((DataClass::AllowedAndBlockedHosts, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.blue_green_status.get_entries() {
        //     state.push((DataClass::BlueGreenStatus, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.secrets.get_entries() {
        //     state.push((DataClass::Secret, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.token_info.get_entries() {
        //     state.push((DataClass::TokenInfo, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.limitless_routers.get_entries() {
        //     state.push((DataClass::LimitlessRouters, key, format!("{:?}", value)));
        // }
        // for (key, value) in self.response_times.get_entries() {
        //     state.push((DataClass::ResponseTimeHolder, key, format!("{:?}", value)));
        // }

        state
    }
}

impl Default for StorageService {
    fn default() -> Self {
        Self::new(EventPublisher::new())
    }
}
