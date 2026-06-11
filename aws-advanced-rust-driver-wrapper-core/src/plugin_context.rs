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

//! Plugin context — bundles all services that plugin factories need at construction time.
//!
//! This replaces the Java pattern of passing `FullServicesContainer` to plugins.
//! Instead of giving plugins a mutable reference to a god-object, we give them
//! an immutable snapshot of services they can borrow from.
//!
//! Plugins that need long-lived access to global services (e.g., for background
//! tasks) should clone the `Arc<CoreServicesContainer>` from the context.

use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::plugin_service::PluginService;
use crate::properties::Properties;
use crate::storage::StorageService;
use std::sync::Arc;

/// Context passed to plugin factories during chain construction.
///
/// Contains references to all services a plugin might need. Plugins can:
/// - Borrow service references for immediate use during `create_plugin`
/// - Clone the `core_services` Arc if they need long-lived access (e.g., monitors)
/// - Use `driver_dialect` to create connections (it *is* the connection provider)
///
/// This struct is constructed once per service container creation and passed
/// by reference to each plugin factory's `create_plugin` method.
pub struct PluginContext<'a, D: DriverDialect> {
    /// Per-connection plugin state (hosts, connection, topology).
    pub plugin_service: &'a PluginService<D>,

    /// Connection properties (driver-agnostic key-value config).
    pub props: &'a Properties,

    /// Driver dialect for creating connections. This is the connection provider —
    /// call `driver_dialect.create_client_wrapper(props)` to open a connection.
    pub driver_dialect: Arc<D>,

    /// Global services container (storage, monitor, event publisher).
    /// Clone this Arc if you need long-lived access from a background task.
    pub core_services: Arc<CoreServicesContainer>,
}

impl<'a, D: DriverDialect> PluginContext<'a, D> {
    /// Create a new plugin context with all services.
    pub fn new(
        plugin_service: &'a PluginService<D>,
        props: &'a Properties,
        driver_dialect: Arc<D>,
        core_services: Arc<CoreServicesContainer>,
    ) -> Self {
        Self {
            plugin_service,
            props,
            driver_dialect,
            core_services,
        }
    }

    // -- Convenience accessors (trait-object borrows from concrete types) --

    /// Access the storage service.
    pub fn storage_service(&self) -> &dyn StorageService {
        &self.core_services.storage_service
    }

    /// Access the monitor service.
    pub fn monitor_service(&self) -> &dyn MonitorService {
        &self.core_services.monitor_service
    }

    /// Access the event publisher.
    pub fn event_publisher(&self) -> &dyn EventPublisher {
        &self.core_services.event_publisher
    }
}
