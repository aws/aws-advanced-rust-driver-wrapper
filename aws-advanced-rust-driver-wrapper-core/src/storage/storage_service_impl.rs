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

//! Concrete storage service implementation.
//!
//! Currently a no-op stub. Will be replaced with a real TTL-based cache in TICKET-018.

use std::any::Any;

use super::storage_service::{ItemClassConfig, StateSnapshot, StorageService};

/// Concrete storage service implementation.
///
/// Currently a no-op stub — all operations are silent no-ops and `get` always
/// returns `None`. Will be replaced with a `DashMap`-backed TTL cache in TICKET-018.
pub struct StorageServiceImpl;

impl StorageServiceImpl {
    pub fn new() -> Self {
        Self
    }
}

impl Default for StorageServiceImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageService for StorageServiceImpl {
    fn register_item_class_if_absent(&self, _item_class: &str, _config: ItemClassConfig) {}

    fn set(&self, _item_class: &str, _key: &str, _item: Box<dyn Any + Send + Sync>) {}

    fn get(
        &self,
        _item_class: &str,
        _key: &str,
        _register_data_access: bool,
    ) -> Option<Box<dyn Any + Send + Sync>> {
        None
    }

    fn exists(&self, _item_class: &str, _key: &str) -> bool {
        false
    }

    fn remove(&self, _item_class: &str, _key: &str) {}

    fn clear(&self, _item_class: &str) {}

    fn clear_all(&self) {}

    fn size(&self, _item_class: &str) -> usize {
        0
    }

    fn snapshot_state(&self) -> Option<StateSnapshot> {
        None
    }
}
