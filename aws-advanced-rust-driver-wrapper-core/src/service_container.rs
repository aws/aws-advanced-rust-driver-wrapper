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

//! Full service container — per-connection service locator.
//!
//! Owns per-connection services (plugin chain, plugin service, driver dialect,
//! parser) and holds a `&'static CoreServicesContainer` for global shared
//! services (storage, monitor, event publisher).
//!
//! Pipeline execution (`run_open`, `run_execute`) lives in `plugin_manager` as
//! free functions. Driver-level clients call those directly, building a
//! `PipelineContext` from this container's fields.

use crate::configuration_profile::ConfigurationProfile;
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::events::EventPublisher;
use crate::monitoring::MonitorService;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::PluginChain;
use crate::plugin_service::PluginService;
use crate::plugin_service_ref::AsPluginServiceRef;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::storage::StorageService;

/// Per-connection container holding the plugin chain, plugin service (state),
/// driver dialect, parser, and references to global services.
///
/// Global services (`StorageService`, `MonitorService`, `EventPublisher`) are
/// accessed through the `core_services` field — a `&'static CoreServicesContainer`
/// reference to the lazily-initialized global singleton.
///
/// Use [`pipeline_context()`](Self::pipeline_context) to build a `PipelineContext`
/// for pipeline invocations.
///
/// Generic over the plugin service type `S`, defaulting to the full
/// [`PluginService`]. Monitors use `S = PartialPluginService`, mirroring JDBC's
/// `createMinimalServiceContainer`, where the monitor reuses the same container
/// type with a partial plugin service in the plugin-service slot.
pub struct FullServiceContainer<D: DriverDialect, P, S = PluginService<D>> {
    // -- Per-connection --
    plugins: PluginChain,
    plugin_service: S,
    driver_dialect: D,
    parser: P,

    // -- Global (shared via &'static reference) --
    core_services: &'static CoreServicesContainer,

    // -- Per-connection (optional/configurable) --
    configuration_profile: Option<ConfigurationProfile>,
    connection_provider_manager: ConnectionProviderManager<D>,
}

impl<D, P, S> std::fmt::Debug for FullServiceContainer<D, P, S>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
    S: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullServiceContainer")
            .field("plugin_count", &self.plugins.len())
            .field("plugin_service", &self.plugin_service)
            .field(
                "has_configuration_profile",
                &self.configuration_profile.is_some(),
            )
            .finish()
    }
}

impl<D, P, S> FullServiceContainer<D, P, S>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
    S: PluginServiceTrait<D> + AsPluginServiceRef<D>,
{
    /// Create a service container with all services provided.
    ///
    /// The plugin service may be the full [`PluginService`] (standard
    /// connections) or a `PartialPluginService` (monitors).
    pub fn new(
        plugins: PluginChain,
        plugin_service: S,
        driver_dialect: D,
        parser: P,
        core_services: &'static CoreServicesContainer,
        configuration_profile: Option<ConfigurationProfile>,
        connection_provider_manager: ConnectionProviderManager<D>,
    ) -> Self {
        Self {
            plugins,
            plugin_service,
            driver_dialect,
            parser,
            core_services,
            configuration_profile,
            connection_provider_manager,
        }
    }

    // -- Pipeline context builder --

    /// Build a `PipelineContext` from this container's services.
    ///
    /// Clones the current properties from `plugin_service` into the context.
    /// This snapshot is used for the duration of the pipeline call.
    pub fn pipeline_context(&self) -> PipelineContext<'_, D, P> {
        PipelineContext::new(
            self.plugin_service.props(),
            &self.driver_dialect,
            &self.parser,
            self.plugin_service.as_plugin_service_ref(),
            self.core_services,
            &self.connection_provider_manager,
        )
    }

    /// Get the connection provider manager.
    pub fn connection_provider_manager(&self) -> &ConnectionProviderManager<D> {
        &self.connection_provider_manager
    }

    // -- Accessors: per-connection services --

    /// Get the plugin chain.
    pub fn plugins(&self) -> &PluginChain {
        &self.plugins
    }

    pub fn plugin_service(&self) -> &S {
        &self.plugin_service
    }

    pub fn driver_dialect(&self) -> &D {
        &self.driver_dialect
    }

    pub fn parser(&self) -> &P {
        &self.parser
    }

    // -- Accessors: global services (via CoreServicesContainer) --

    /// Get the core services container.
    pub fn core_services(&self) -> &'static CoreServicesContainer {
        self.core_services
    }

    pub fn storage_service(&self) -> &StorageService {
        &self.core_services.storage_service
    }

    pub fn monitor_service(&self) -> &MonitorService {
        &self.core_services.monitor_service
    }

    pub fn event_publisher(&self) -> &EventPublisher {
        &self.core_services.event_publisher
    }

    // -- Accessors: per-connection optional services --

    pub fn configuration_profile(&self) -> Option<&ConfigurationProfile> {
        self.configuration_profile.as_ref()
    }

    // -- Setters for late initialization --

    pub fn set_configuration_profile(&mut self, profile: Option<ConfigurationProfile>) {
        self.configuration_profile = profile;
    }
}
