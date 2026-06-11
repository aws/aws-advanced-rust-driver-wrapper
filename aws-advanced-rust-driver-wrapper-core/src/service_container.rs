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
//! Owns per-connection services (plugin chain, plugin service, connection provider)
//! and holds an `Arc<CoreServicesContainer>` for global shared services (storage,
//! monitor, event publisher).

use crate::configuration_profile::ConfigurationProfile;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::events::EventPublisher;
use crate::host_list_provider::HostListProviderService;
use crate::monitoring::MonitorService;
use crate::plugin_manager::{PluginChain, run_open, run_execute, host_spec_from_props};
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::PluginError;
use crate::storage::StorageService;
use std::future::Future;
use std::sync::Arc;

/// Per-connection container holding the plugin chain, plugin service (state),
/// and references to all global and per-connection services.
///
/// Global services (`StorageService`, `MonitorService`, `EventPublisher`) are
/// accessed through the `core_services` field — an `Arc<CoreServicesContainer>`
/// shared across connections.
///
/// Connections are obtained via the `DriverDialect` (available through the
/// plugin service), which *is* the connection provider.
pub struct FullServiceContainer<D: DriverDialect + std::fmt::Debug + 'static> {
    // -- Per-connection --
    plugins: PluginChain<D>,
    plugin_service: PluginService<D>,

    // -- Global (shared via Arc<CoreServicesContainer>) --
    core_services: Arc<CoreServicesContainer>,

    // -- Per-connection (optional/configurable) --
    configuration_profile: Option<ConfigurationProfile>,
}

impl<D> std::fmt::Debug for FullServiceContainer<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullServiceContainer")
            .field("plugin_count", &self.plugins.len())
            .field("plugin_service", &self.plugin_service)
            .field("has_configuration_profile", &self.configuration_profile.is_some())
            .finish()
    }
}

impl<D> FullServiceContainer<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    /// Create a full service container with all services provided.
    pub fn new(
        plugins: PluginChain<D>,
        plugin_service: PluginService<D>,
        core_services: Arc<CoreServicesContainer>,
        configuration_profile: Option<ConfigurationProfile>,
    ) -> Self {
        Self {
            plugins,
            plugin_service,
            core_services,
            configuration_profile,
        }
    }

    // -- Accessors: per-connection services --

    /// Get the plugin chain. Clone the `Arc` to share with background tasks.
    pub fn plugins(&self) -> &PluginChain<D> {
        &self.plugins
    }

    pub fn plugin_service(&self) -> &PluginService<D> {
        &self.plugin_service
    }

    // -- Accessors: global services (via CoreServicesContainer) --

    /// Get the core services container.
    pub fn core_services(&self) -> &Arc<CoreServicesContainer> {
        &self.core_services
    }

    pub fn storage_service(&self) -> &dyn StorageService {
        &self.core_services.storage_service
    }

    pub fn monitor_service(&self) -> &dyn MonitorService {
        &self.core_services.monitor_service
    }

    pub fn event_publisher(&self) -> &dyn EventPublisher {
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

    // -- Pipelines --

    /// Run the open pipeline and store the resulting connection + host.
    pub async fn open(&self) -> Result<(), PluginError> {
        log::debug!("[FullServiceContainer] open() - running open pipeline");
        let props = self.plugin_service.props();
        let host_spec = self.plugin_service.initial_connection_host_spec()
            .unwrap_or_else(|| host_spec_from_props(&props));

        let wrapper = run_open::<D>(&self.plugins, &host_spec, &props).await?;
        let host = self.plugin_service.initial_connection_host_spec()
            .or_else(|| self.plugin_service.current_host());
        self.plugin_service.set_client_wrapper(wrapper);
        if let Some(ref host) = host {
            log::debug!("[FullServiceContainer] open() - setting current host: {}:{}", host.host, host.port);
            self.plugin_service.set_current_host(host.clone());
        }
        log::debug!("[FullServiceContainer] open() completed");
        Ok(())
    }

    /// Run the execute pipeline.
    pub fn execute<'a, F, Fut, R>(
        &'a self,
        method_name: &'a str,
        f: F,
    ) -> impl Future<Output = Result<R, PluginError>> + 'a
    where
        F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
        R: Send + 'static,
    {
        log::debug!("[FullServiceContainer] execute() called for method=\"{}\"", method_name);
        async move {
            let result = run_execute(&self.plugins, &self.plugin_service, method_name, f).await;
            match &result {
                Ok(_) => log::debug!("[FullServiceContainer] execute() method=\"{}\" completed OK", method_name),
                Err(e) => log::debug!("[FullServiceContainer] execute() method=\"{}\" failed: {}", method_name, e),
            }
            result
        }
    }
}
