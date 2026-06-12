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

//! Service utility - factory functions to instantiate a FullServiceContainer
//! with the standard plugin chain.

use crate::configuration_profile::ConfigurationProfile;
use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpecBuilder;
use crate::host_list_provider::HostListProviderService;
use crate::plugin_context::PluginContext;
use crate::plugin_manager::{build_plugin_chain, run_open};
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::PluginError;
use crate::service_container::FullServiceContainer;
use std::sync::Arc;

/// Configuration for creating a standard service container.
///
/// Bundles the global `CoreServicesContainer` reference and per-connection
/// settings needed by [`create_standard_service_container`].
pub struct ServiceContainerConfig {
    /// Global services (storage, monitor, event publisher).
    pub core_services: Arc<CoreServicesContainer>,
    /// Optional named configuration profile.
    pub configuration_profile: Option<ConfigurationProfile>,
}

/// Create a standard service container with the default plugin chain.
/// Parses the connection string into Properties, then runs the open pipeline.
///
/// Connections are created via the `driver_dialect` — it *is* the connection
/// provider. There is no separate `ConnectionProvider` abstraction.
#[allow(clippy::too_many_arguments)]
pub async fn create_standard_service_container<D>(
    driver_dialect: Arc<D>,
    parser: impl ConnectionStringParser + 'static,
    conn_str: &str,
    config: ServiceContainerConfig,
) -> Result<FullServiceContainer<D>, PluginError>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    log::debug!("[ServiceUtility] create_standard_service_container() called");
    log::debug!("[ServiceUtility] parsing connection string into Properties");
    let props = parser.parse(conn_str)?;
    let plugin_service = PluginService::new(props.clone(), conn_str.to_string());

    log::debug!("[ServiceUtility] building plugin chain");
    let ctx = PluginContext::new(
        &plugin_service,
        &props,
        Arc::clone(&driver_dialect),
        Arc::clone(&config.core_services),
    );
    let plugins = build_plugin_chain(&ctx, parser)?;

    log::debug!("[ServiceUtility] initializing host list provider");
    plugin_service.init_host_list_provider(driver_dialect);

    // TODO: run initHostProvider pipeline through plugins

    log::debug!("[ServiceUtility] refreshing host list (topology discovery)");
    plugin_service
        .refresh_host_list()
        .await
        .map_err(|e| -> PluginError { e })?;

    // Resolve the initial host to connect to: prefer writer from topology,
    // fall back to HOST/PORT from the original connection string.
    let initial_host = plugin_service
        .writer()
        .or_else(|| plugin_service.hosts().into_iter().next())
        .unwrap_or_else(|| HostSpecBuilder::from_properties(&props).build().unwrap());
    log::debug!("[ServiceUtility] resolved initial host: {}:{} role={:?}", initial_host.host, initial_host.port, initial_host.role);
    plugin_service.set_initial_connection_host_spec(initial_host.clone());

    log::debug!("[ServiceUtility] running open pipeline");
    let wrapper = run_open::<D>(&plugins, &initial_host, &props).await?;

    // Post-connect: set both the connection and current host together.
    log::debug!("[ServiceUtility] post-connect: storing wrapper and setting current host");
    plugin_service.set_client_wrapper(wrapper);
    plugin_service.set_current_host(initial_host);
    // TODO: notifyConnectionChanged(INITIAL_CONNECTION) through plugin chain

    log::debug!("[ServiceUtility] refreshing host list (post-connect topology update)");
    plugin_service
        .refresh_host_list()
        .await
        .map_err(|e| -> PluginError { e })?;

    log::debug!("[ServiceUtility] create_standard_service_container() completed");
    Ok(FullServiceContainer::new(
        plugins,
        plugin_service,
        config.core_services,
        config.configuration_profile,
    ))
}
