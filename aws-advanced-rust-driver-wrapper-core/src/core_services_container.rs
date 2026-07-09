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

//! Global container for services shared across all connections.
//!
//! Holds concrete `StorageService`, `MonitorService`, and
//! `EventPublisher` instances shared by every `FullServiceContainer`
//! (per-connection).
//!
//! Uses concrete types — the compiler can inline service method calls and
//! there's no vtable overhead.
//!
//! # Implementation status
//!
//! Currently uses no-op stub implementations. Real implementations will be
//! added by:
//! - TICKET-018: StorageService (shared caching with TTL)
//! - TICKET-019: MonitorService (background monitor lifecycle)
//! - TICKET-026: EventPublisher (pub/sub event bus)

use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::storage::StorageService;
use std::sync::OnceLock;

/// Global container holding services shared across all connections.
///
/// Owns `StorageService`, `MonitorService`, and `EventPublisher`.
/// These are cluster-scoped services that multiple connections coordinate through.
///
/// Initialized lazily on first access via [`get_core_services()`].
/// In test builds, callers may construct their own instance via
/// `CoreServicesContainer::new()` for isolated testing.
pub struct CoreServicesContainer {
    pub storage_service: StorageService,
    pub monitor_service: MonitorService,
    pub event_publisher: EventPublisher,
}

static INSTANCE: OnceLock<CoreServicesContainer> = OnceLock::new();

impl Default for CoreServicesContainer {
    fn default() -> Self {
        let event_publisher = EventPublisher::new();
        let monitor_service = MonitorService::with_publisher(&event_publisher);
        Self {
            storage_service: StorageService::default(),
            monitor_service,
            event_publisher,
        }
    }
}

/// Get the lazily-initialized global `CoreServicesContainer` instance.
///
/// The container is created on first access and lives for the duration of
/// the program. Returns a `&'static` reference that can be freely shared
/// across threads and async tasks.
pub fn get_core_services() -> &'static CoreServicesContainer {
    INSTANCE.get_or_init(CoreServicesContainer::default)
}

#[cfg(test)]
impl CoreServicesContainer {
    /// Create a new `CoreServicesContainer` with default service implementations.
    ///
    /// Only available in test builds. For production use, prefer
    /// [`get_core_services()`] which returns the lazily-initialized global
    /// singleton.
    pub fn new() -> Self {
        Self::default()
    }
}
