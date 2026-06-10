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

//! Default no-op service implementations.
//!
//! Placeholders used until real implementations are provided.
//! They satisfy the trait bounds so downstream crates can construct
//! `FullServiceContainer` instances without implementing real services.

use crate::connection_provider::ConnectionProvider;
use crate::events::{Event, EventPublisher, EventSubscriber};
use crate::monitoring::{
    Monitor, MonitorInitContext, MonitorInitializer, MonitorService, MonitorServiceError,
    MonitorTypeConfig,
};
use crate::storage::{ItemClassConfig, StateSnapshot, StorageService};
use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// No-op StorageService
// ---------------------------------------------------------------------------

/// No-op storage service — returns `None` for all lookups, discards all writes.
pub struct NoOpStorageService;

impl StorageService for NoOpStorageService {
    fn register_item_class_if_absent(&self, _item_class: &str, _config: ItemClassConfig) {}

    fn set(&self, _item_class: &str, _key: &str, _item: Box<dyn Any + Send + Sync>) {}

    fn get(&self, _item_class: &str, _key: &str, _register_data_access: bool) -> Option<Box<dyn Any + Send + Sync>> {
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

// ---------------------------------------------------------------------------
// No-op MonitorService
// ---------------------------------------------------------------------------

/// No-op monitor service — does nothing.
pub struct NoOpMonitorService;

impl MonitorService for NoOpMonitorService {
    fn register_monitor_type_if_absent(&self, _monitor_type: &str, _config: MonitorTypeConfig) {}

    fn run_if_absent(
        &self,
        _monitor_type: &str,
        _key: &str,
        _init_context: MonitorInitContext,
        _initializer: MonitorInitializer,
    ) -> Result<Arc<dyn Monitor>, MonitorServiceError> {
        Err(MonitorServiceError::Internal("no-op monitor service".to_string()))
    }

    fn get(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    fn remove(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    fn stop_and_remove(&self, _monitor_type: &str, _key: &str) {}

    fn stop_and_remove_monitors(&self, _monitor_type: &str) {}

    fn stop_and_remove_all(&self) {}

    fn release_resources(&self) {}

    fn snapshot_state(&self) -> Option<StateSnapshot> {
        None
    }
}

// ---------------------------------------------------------------------------
// No-op EventPublisher
// ---------------------------------------------------------------------------

/// No-op event publisher — discards all events, ignores subscriptions.
pub struct NoOpEventPublisher;

impl EventPublisher for NoOpEventPublisher {
    fn subscribe(&self, _subscriber: Box<dyn EventSubscriber>, _event_types: HashSet<String>) {}

    fn unsubscribe(&self, _subscriber_id: u64, _event_types: HashSet<String>) {}

    fn publish(&self, _event: Box<dyn Event>) {}
}

// ---------------------------------------------------------------------------
// No-op ConnectionProvider
// ---------------------------------------------------------------------------

/// No-op connection provider — stub that accepts nothing.
pub struct NoOpConnectionProvider;

impl ConnectionProvider for NoOpConnectionProvider {}

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

/// Tuple of default global services returned by [`default_global_services`].
pub type GlobalServices = (
    Arc<dyn StorageService>,
    Arc<dyn MonitorService>,
    Arc<dyn EventPublisher>,
    Arc<dyn ConnectionProvider>,
);

/// Create a set of default no-op global services.
pub fn default_global_services() -> GlobalServices {
    (
        Arc::new(NoOpStorageService),
        Arc::new(NoOpMonitorService),
        Arc::new(NoOpEventPublisher),
        Arc::new(NoOpConnectionProvider),
    )
}
