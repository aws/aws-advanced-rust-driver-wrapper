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
//! These are placeholders used until `CoreServicesContainer` (TICKET-025) provides
//! real implementations. They satisfy the trait bounds so that downstream crates
//! can create `FullServiceContainer` instances without implementing real services.

use crate::connection_provider::ConnectionProvider;
use crate::event_publisher::EventPublisher;
use crate::monitor_service::MonitorService;
use crate::storage_service::StorageService;
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

/// No-op storage service — returns `None` for all lookups.
pub struct NoOpStorageService;

impl StorageService for NoOpStorageService {
    fn put(&self, _key: &str, _value: Box<dyn Any + Send + Sync>, _ttl: Duration) {}
    fn get(&self, _key: &str) -> Option<Box<dyn Any + Send + Sync>> {
        None
    }
    fn remove(&self, _key: &str) {}
    fn contains(&self, _key: &str) -> bool {
        false
    }
}

/// No-op monitor service — does nothing.
pub struct NoOpMonitorService;

impl MonitorService for NoOpMonitorService {
    fn shutdown(&self) {}
}

/// No-op event publisher — discards all events.
pub struct NoOpEventPublisher;

impl EventPublisher for NoOpEventPublisher {
    fn publish(&self, _event_type: &str, _payload: Box<dyn Any + Send + Sync>) {}
    fn subscribe(&self, _event_type: &str, _handler: Box<dyn Fn(&dyn Any) + Send + Sync>) -> u64 {
        0
    }
    fn unsubscribe(&self, _subscription_id: u64) {}
}

/// No-op connection provider — stub that accepts nothing.
pub struct NoOpConnectionProvider;

impl ConnectionProvider for NoOpConnectionProvider {}

/// Create a set of default no-op global services.
///
/// Returns `(StorageService, MonitorService, EventPublisher, ConnectionProvider)` as `Arc<dyn Trait>`.
/// Use this until `CoreServicesContainer` is implemented.
pub fn default_global_services() -> (
    Arc<dyn StorageService>,
    Arc<dyn MonitorService>,
    Arc<dyn EventPublisher>,
    Arc<dyn ConnectionProvider>,
) {
    (
        Arc::new(NoOpStorageService),
        Arc::new(NoOpMonitorService),
        Arc::new(NoOpEventPublisher),
        Arc::new(NoOpConnectionProvider),
    )
}
