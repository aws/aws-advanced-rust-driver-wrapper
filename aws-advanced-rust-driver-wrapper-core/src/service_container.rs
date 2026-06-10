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
//! Owns both per-connection services (plugin chain, plugin service) and holds
//! shared references to global services (storage, monitor, event publisher).
//! Mirrors Java's `FullServicesContainerImpl`.

use crate::configuration_profile::ConfigurationProfile;
use crate::connection_provider::ConnectionProvider;
use crate::driver_dialect::DriverDialect;
use crate::event_publisher::EventPublisher;
use crate::host_list_provider::HostListProviderService;
use crate::monitor_service::MonitorService;
use crate::plugin_manager::{PluginChain, run_open, run_execute, host_spec_from_props};
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::PluginError;
use crate::storage_service::StorageService;
use std::future::Future;
use std::sync::Arc;

/// Per-connection container holding the plugin chain, plugin service (state),
/// and references to all global and per-connection services.
///
/// The plugin chain is stored as `PluginChain<D>` (an `Arc<Vec<...>>`) which
/// can be cheaply cloned and passed to background tasks that need to open
/// connections (e.g. topology monitors).
///
/// Pipeline execution uses free functions (`run_open`, `run_execute`) that
/// accept the chain as a parameter — no back-references needed.
pub struct FullServiceContainer<D: DriverDialect + std::fmt::Debug + 'static> {
    // -- Per-connection --
    plugins: PluginChain<D>,
    plugin_service: PluginService<D>,

    // -- Global (shared via Arc from CoreServicesContainer) --
    storage_service: Arc<dyn StorageService>,
    monitor_service: Arc<dyn MonitorService>,
    event_publisher: Arc<dyn EventPublisher>,

    // -- Per-connection (optional/configurable) --
    configuration_profile: Option<ConfigurationProfile>,
    default_connection_provider: Arc<dyn ConnectionProvider>,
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
        storage_service: Arc<dyn StorageService>,
        monitor_service: Arc<dyn MonitorService>,
        event_publisher: Arc<dyn EventPublisher>,
        default_connection_provider: Arc<dyn ConnectionProvider>,
        configuration_profile: Option<ConfigurationProfile>,
    ) -> Self {
        Self {
            plugins,
            plugin_service,
            storage_service,
            monitor_service,
            event_publisher,
            configuration_profile,
            default_connection_provider,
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

    // -- Accessors: global services --

    pub fn storage_service(&self) -> &Arc<dyn StorageService> {
        &self.storage_service
    }

    pub fn monitor_service(&self) -> &Arc<dyn MonitorService> {
        &self.monitor_service
    }

    pub fn event_publisher(&self) -> &Arc<dyn EventPublisher> {
        &self.event_publisher
    }

    // -- Accessors: per-connection optional services --

    pub fn configuration_profile(&self) -> Option<&ConfigurationProfile> {
        self.configuration_profile.as_ref()
    }

    pub fn default_connection_provider(&self) -> &Arc<dyn ConnectionProvider> {
        &self.default_connection_provider
    }

    // -- Setters for late initialization --

    pub fn set_storage_service(&mut self, service: Arc<dyn StorageService>) {
        self.storage_service = service;
    }

    pub fn set_monitor_service(&mut self, service: Arc<dyn MonitorService>) {
        self.monitor_service = service;
    }

    pub fn set_event_publisher(&mut self, publisher: Arc<dyn EventPublisher>) {
        self.event_publisher = publisher;
    }

    pub fn set_configuration_profile(&mut self, profile: Option<ConfigurationProfile>) {
        self.configuration_profile = profile;
    }

    pub fn set_default_connection_provider(&mut self, provider: Arc<dyn ConnectionProvider>) {
        self.default_connection_provider = provider;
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
