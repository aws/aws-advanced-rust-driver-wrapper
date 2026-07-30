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
//!
//! Physical connections are obtained through the `ConnectionProvider` abstraction
//! in the terminal `DefaultConnectionPlugin`. The default provider delegates to
//! the `driver_dialect`; pool-based providers can intercept without changing the
//! open pipeline.

use crate::configuration_profile::ConfigurationProfile;
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::{ConnectionProvider, ConnectionProviderManager};
use crate::core_services_container::get_core_services;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_list_provider::{self, HostListProviderService};
use crate::partial_plugin_service::PartialPluginService;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{PluginChain, build_plugin_chain, run_open};
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::properties::Properties;
use crate::service_container::FullServiceContainer;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Create a standard service container with the default plugin chain.
/// Parses the connection string into Properties, then runs the open pipeline.
///
/// Connections flow through the `ConnectionProvider` abstraction in the terminal
/// `DefaultConnectionPlugin`; the default provider delegates to the `driver_dialect`.
pub async fn create_standard_service_container<D, P>(
    driver_dialect: D,
    parser: P,
    conn_str: &str,
    configuration_profile: Option<ConfigurationProfile>,
    connection_provider: Option<Box<dyn ConnectionProvider<D>>>,
) -> Result<FullServiceContainer<D, P>, PluginError>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser + 'static,
{
    log::debug!("[ServiceUtility] create_standard_service_container() called");
    let core_services = get_core_services();

    log::debug!("[ServiceUtility] parsing connection string into Properties");
    let props = parser.parse(conn_str)?;
    let plugin_service = PluginService::<D>::new(
        props.clone(),
        conn_str.to_string(),
        driver_dialect.database_family(),
    )?;

    log::debug!("[ServiceUtility] building plugin chain");
    let plugins = build_plugin_chain(&props)?;

    // Creates the provider, registers it on the service, and sets the initial
    // connection host spec (the first host parsed from the connection URL).
    let dialect_enum = PluginServiceTrait::dialect(&plugin_service);
    host_list_provider::init_host_list_provider(
        &plugin_service,
        dialect_enum,
        &props,
        conn_str,
        plugin_service.dialect_confirmed_flag(),
    )?;

    log::debug!("[ServiceUtility] refreshing host list (topology discovery)");
    plugin_service.refresh_host_list(&plugins, &props).await?;

    // The initial host to connect to is the initial connection host spec.
    let initial_host = plugin_service
        .initial_connection_host_spec()
        .expect("initial connection host spec set by init_host_list_provider");
    log::debug!(
        "[ServiceUtility] initial connection host spec: {}:{} role={:?}",
        initial_host.host,
        initial_host.port,
        initial_host.role
    );

    let connection_provider_manager = match connection_provider {
        Some(provider) => ConnectionProviderManager::<D>::with_connection_provider(provider),
        None => ConnectionProviderManager::<D>::new(),
    };

    // Build the pipeline context for the open call.
    let ctx = PipelineContext::new(
        props.clone(),
        &driver_dialect,
        &parser,
        &plugin_service,
        core_services,
        &connection_provider_manager,
    );

    log::debug!("[ServiceUtility] running open pipeline");
    let wrapper = run_open::<D, P>(&plugins, &initial_host, &ctx).await?;

    // Post-connect: set both the connection and current host together.
    log::debug!("[ServiceUtility] post-connect: storing wrapper and setting current host");
    plugin_service.set_client_wrapper(wrapper);
    plugin_service.set_current_host(initial_host);

    log::debug!("[ServiceUtility] refreshing host list (post-connect topology update)");
    plugin_service.refresh_host_list(&plugins, &props).await?;

    log::debug!("[ServiceUtility] create_standard_service_container() completed");
    Ok(FullServiceContainer::new(
        plugins,
        plugin_service,
        driver_dialect,
        parser,
        core_services,
        configuration_profile,
        connection_provider_manager,
    ))
}

/// Create a PartialPluginService and independent plugin chain for monitors.
///
/// Monitors hold these directly — no container wrapper needed.
/// The PartialPluginService provides topology, availability, and error
/// classification without access to the user's connection.
///
/// Returns `(PartialPluginService, PluginChain)` — the monitor owns both.
pub fn create_monitor_plugin_service(
    props: Properties,
    original_url: &str,
    dialect: DatabaseDialect,
) -> Result<(PartialPluginService, PluginChain), PluginError> {
    log::debug!("[ServiceUtility] create_monitor_plugin_service() called");

    let partial = PartialPluginService::new(props.clone(), original_url.to_string(), dialect);

    let dialect_confirmed = Arc::new(AtomicBool::new(true));
    host_list_provider::init_host_list_provider(
        &partial,
        dialect,
        &props,
        original_url,
        dialect_confirmed,
    )?;

    let plugins = build_plugin_chain(&props)?;

    log::debug!("[ServiceUtility] create_monitor_plugin_service() completed");
    Ok((partial, plugins))
}
