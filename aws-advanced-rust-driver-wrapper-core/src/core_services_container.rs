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

//! Container for services shared across all connections.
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

#[cfg(feature = "aws-secrets-manager")]
use std::sync::Arc;

#[cfg(feature = "aws-secrets-manager")]
use dashmap::DashSet;

use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::storage::StorageService;

/// Container holding services shared across all connections.
///
/// Owns `StorageService`, `MonitorService`, and `EventPublisher`.
/// These are cluster-scoped services that multiple connections coordinate through.
///
/// Constructed via [`CoreServicesContainer::new()`] (or `default()`) and shared
/// via `Arc` — typically owned by `App` and injected into each container.
pub struct CoreServicesContainer {
    pub storage_service: StorageService,
    pub monitor_service: MonitorService,
    pub event_publisher: EventPublisher,
    /// Cache keys with an in-flight background secret refresh.
    ///
    /// Shared across all connections so the SWR AWS Secrets Manager plugin can
    /// guarantee at most one concurrent background refresh per secret key, even
    /// though a fresh plugin core is built on every open. Mirrors the dedup role
    /// of Java's per-key async-refresh guard in `triggerAsyncRefresh`.
    #[cfg(feature = "aws-secrets-manager")]
    pub secrets_refresh_in_flight: Arc<DashSet<String>>,
}

impl CoreServicesContainer {
    /// Create a new `CoreServicesContainer` with default service implementations.
    ///
    /// Crate-private: `App` is the sole owner/constructor, so external code
    /// cannot build a container directly — it must go through `App`.
    pub(crate) fn new() -> Self {
        let event_publisher = EventPublisher::new();
        let monitor_service = MonitorService::with_publisher(&event_publisher);
        Self {
            storage_service: StorageService::default(),
            monitor_service,
            event_publisher,
            #[cfg(feature = "aws-secrets-manager")]
            secrets_refresh_in_flight: Arc::new(DashSet::new()),
        }
    }
}
