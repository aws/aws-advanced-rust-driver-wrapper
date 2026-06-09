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
//! an immutable snapshot of services they can clone `Arc`s from.
//!
//! New services are added here as fields — the factory trait signature stays stable.

use crate::connection_provider::ConnectionProvider;
use crate::driver_dialect::DriverDialect;
use crate::event_publisher::EventPublisher;
use crate::monitor_service::MonitorService;
use crate::plugin_service::PluginService;
use crate::properties::Properties;
use crate::storage_service::StorageService;
use std::sync::Arc;

/// Context passed to plugin factories during chain construction.
///
/// Contains references to all services a plugin might need. Plugins clone
/// the `Arc`s for services they use and ignore the rest.
///
/// This struct is constructed once per service container creation and passed
/// by reference to each plugin factory's `create_plugin` method.
pub struct PluginContext<D: DriverDialect + std::fmt::Debug + 'static> {
    /// Per-connection plugin state (hosts, connection, topology).
    /// Plugins that need background-task access can clone this Arc.
    pub plugin_service: Arc<PluginService<D>>,

    /// Connection properties (driver-agnostic key-value config).
    pub props: Properties,

    /// Driver dialect for creating connections.
    pub driver_dialect: Arc<D>,

    /// Global storage service (topology cache, host availability, etc.).
    pub storage_service: Arc<dyn StorageService>,

    /// Global monitor service (background topology monitors, EFM, etc.).
    pub monitor_service: Arc<dyn MonitorService>,

    /// Global event publisher (cross-component pub/sub).
    pub event_publisher: Arc<dyn EventPublisher>,

    /// Default connection provider for establishing raw connections.
    pub default_connection_provider: Arc<dyn ConnectionProvider>,
}

impl<D: DriverDialect + std::fmt::Debug + 'static> PluginContext<D> {
    /// Create a new plugin context with all services.
    pub fn new(
        plugin_service: Arc<PluginService<D>>,
        props: Properties,
        driver_dialect: Arc<D>,
        storage_service: Arc<dyn StorageService>,
        monitor_service: Arc<dyn MonitorService>,
        event_publisher: Arc<dyn EventPublisher>,
        default_connection_provider: Arc<dyn ConnectionProvider>,
    ) -> Self {
        Self {
            plugin_service,
            props,
            driver_dialect,
            storage_service,
            monitor_service,
            event_publisher,
            default_connection_provider,
        }
    }
}
