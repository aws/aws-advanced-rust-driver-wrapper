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
//! Holds concrete `StorageServiceImpl`, `MonitorServiceImpl`, and
//! `EventPublisherImpl` instances shared by every `FullServiceContainer`
//! (per-connection).
//!
//! Uses concrete types instead of trait objects — the compiler can inline
//! service method calls and there's no vtable overhead. Plugins still
//! receive `&dyn StorageService` etc. at the API boundary via coercion.
//!
//! # Implementation status
//!
//! Currently uses no-op stub implementations. Real implementations will be
//! added by:
//! - TICKET-018: StorageServiceImpl (shared caching with TTL)
//! - TICKET-019: MonitorServiceImpl (background monitor lifecycle)
//! - TICKET-026: EventPublisherImpl (pub/sub event bus)

use crate::events::EventPublisherImpl;
use crate::monitoring::MonitorServiceImpl;
use crate::storage::StorageServiceImpl;
use std::sync::OnceLock;

/// Global container holding services shared across all connections.
///
/// Owns concrete implementations of `StorageService`, `MonitorService`, and
/// `EventPublisher`. These are cluster-scoped services that multiple
/// connections coordinate through.
///
/// `default_connection_provider` is intentionally **not** owned here — it is
/// per-connection and lives on `FullServiceContainer`.
///
/// Initialized lazily on first access via [`get_core_services()`].
/// Callers may also construct their own instance via `CoreServicesContainer::new()`
/// for testing or custom configurations.
pub struct CoreServicesContainer {
    pub storage_service: StorageServiceImpl,
    pub monitor_service: MonitorServiceImpl,
    pub event_publisher: EventPublisherImpl,
}

static INSTANCE: OnceLock<CoreServicesContainer> = OnceLock::new();

/// Get the lazily-initialized global `CoreServicesContainer` instance.
///
/// The container is created on first access and lives for the duration of
/// the program. Returns a `&'static` reference that can be freely shared
/// across threads and async tasks.
pub fn get_core_services() -> &'static CoreServicesContainer {
    INSTANCE.get_or_init(CoreServicesContainer::new)
}

impl CoreServicesContainer {
    /// Create a new `CoreServicesContainer` with default service implementations.
    ///
    /// For production use, prefer [`get_core_services()`] which returns the
    /// lazily-initialized global singleton. Use `new()` for testing or custom
    /// configurations where an independent instance is needed.
    pub fn new() -> Self {
        Self {
            storage_service: StorageServiceImpl::new(),
            monitor_service: MonitorServiceImpl::new(),
            event_publisher: EventPublisherImpl::new(),
        }
    }
}

impl Default for CoreServicesContainer {
    fn default() -> Self {
        Self::new()
    }
}
