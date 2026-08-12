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

use crate::connection_plugin_service::traits::PluginServiceTrait;
use crate::connection_plugin_service::{PartialPluginService, PluginService, PluginServiceHolder};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::{ConnectionProvider, ConnectionProviderManager};
use crate::core_services_container::get_core_services;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpecBuilder;
use crate::host_list_provider::{self, HostListProviderService};
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{build_plugin_chain, run_open};
use crate::profile::ConfigurationProfile;
use crate::properties::Properties;
use crate::service_container::FullServiceContainer;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Create a standard service container with the default plugin chain.
/// Parses the connection string into Properties, then runs the open pipeline.
///
/// Connections are created via the `driver_dialect` — it *is* the connection
/// provider. There is no separate `ConnectionProvider` abstraction.
pub async fn create_standard_service_container<D, P>(
    driver_dialect: D,
    parser: P,
    conn_str: &str,
    configuration_profile: Option<ConfigurationProfile>,
    connection_provider: Option<Box<dyn ConnectionProvider>>,
) -> Result<FullServiceContainer<D, P>, PluginError>
where
    D: DriverDialect + std::fmt::Debug + Clone + 'static,
    P: ConnectionStringParser + Clone + 'static,
{
    log::debug!("[ServiceUtility] create_standard_service_container() called");
    let core_services = get_core_services();

    log::debug!("[ServiceUtility] parsing connection string into Properties");

    let mut props = parser.parse(conn_str)?;
    if let Some(profile) = &configuration_profile
        && let Some(presets) = &profile.property_presets
    {
        for (k, v) in presets.iter() {
            props.set(k, v);
        }
    }

    let plugin_service = PluginService::new(
        props.clone(),
        conn_str.to_string(),
        driver_dialect.database_family(),
    )?;

    log::debug!("[ServiceUtility] building plugin chain");
    let plugins = build_plugin_chain(&props, configuration_profile.as_ref())?;

    // Set up the host list provider.
    let dialect_enum = PluginServiceTrait::dialect(&plugin_service);
    let dialect_arc = Arc::new(driver_dialect.clone());
    let parser_arc = Arc::new(parser.clone());

    // An explicit provider wins; otherwise build one from the profile's factory
    // (invoked per connection, so stateful providers stay isolated per scope).
    let connection_provider = match connection_provider {
        Some(provider) => Some(provider),
        None => match configuration_profile
            .as_ref()
            .and_then(|p| p.connection_provider_factory.as_ref())
        {
            Some(factory) => Some(factory()?),
            None => None,
        },
    };
    let connection_provider_manager = match connection_provider {
        Some(provider) => ConnectionProviderManager::with_connection_provider(provider),
        None => ConnectionProviderManager::new(),
    };
    let config_profile_arc = configuration_profile.map(Arc::new);
    let connect_fn = host_list_provider::build_monitoring_connect_fn(
        dialect_arc,
        parser_arc,
        conn_str.to_string(),
        dialect_enum,
        config_profile_arc.clone(),
    );
    let provider = host_list_provider::create_host_list_provider(
        dialect_enum,
        &props,
        conn_str,
        plugin_service.dialect_confirmed_flag(),
        Some(connect_fn.clone()),
    );
    plugin_service.set_host_list_provider(provider);
    plugin_service.set_monitoring_connect_fn(connect_fn);

    log::debug!("[ServiceUtility] refreshing host list (topology discovery)");
    plugin_service.refresh_host_list(&plugins, &props).await?;

    // Resolve the initial host to connect to: prefer writer from topology,
    // fall back to HOST/PORT from the original connection string.
    let initial_host = plugin_service
        .writer()
        .or_else(|| plugin_service.hosts().into_iter().next())
        .unwrap_or_else(|| HostSpecBuilder::from_properties(&props).build().unwrap());
    log::debug!(
        "[ServiceUtility] resolved initial host: {}:{} role={:?}",
        initial_host.host,
        initial_host.port,
        initial_host.role
    );
    plugin_service.set_initial_connection_host_spec(initial_host.clone());

    // Wrap the full service in a holder so it can be borrowed by the pipeline
    // context and later moved into the container.
    let holder = PluginServiceHolder::Full(plugin_service);

    // Build the pipeline context for the open call.
    let ctx = PipelineContext::new(
        props.clone(),
        &driver_dialect,
        &parser,
        &holder,
        core_services,
        &connection_provider_manager,
    );

    log::debug!("[ServiceUtility] running open pipeline");
    let wrapper = run_open::<D, P>(&plugins, &initial_host, &ctx, None).await?;
    drop(ctx);

    log::debug!("[ServiceUtility] post-connect: registering initial connection");
    let plugin_service = holder.expect_full();
    let _switch = plugin_service.set_current_connection(&plugins, wrapper, initial_host, None);

    log::debug!("[ServiceUtility] refreshing host list (post-connect topology update)");
    plugin_service.refresh_host_list(&plugins, &props).await?;

    log::debug!("[ServiceUtility] create_standard_service_container() completed");
    Ok(FullServiceContainer::new(
        plugins,
        holder,
        driver_dialect,
        parser,
        core_services,
        config_profile_arc,
        connection_provider_manager,
    ))
}

/// Create a minimal service container for monitors.
///
/// Unlike [`create_standard_service_container`], this does not run the open
/// pipeline — monitors open their own connections on demand via `force_connect`.
pub fn create_monitor_service_container<D, P>(
    driver_dialect: D,
    parser: P,
    props: Properties,
    original_url: &str,
    dialect: DatabaseDialect,
    connection_provider: Option<Box<dyn ConnectionProvider>>,
    configuration_profile: Option<ConfigurationProfile>,
) -> Result<FullServiceContainer<D, P>, PluginError>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser + 'static,
{
    log::debug!("[ServiceUtility] create_monitor_service_container() called");
    let core_services = get_core_services();

    let partial = PartialPluginService::new(props.clone(), original_url.to_string(), dialect);

    let dialect_confirmed = Arc::new(AtomicBool::new(true));
    let provider = host_list_provider::create_host_list_provider(
        dialect,
        &props,
        original_url,
        dialect_confirmed,
        None,
    );
    partial.set_host_list_provider(provider);

    let plugins = build_plugin_chain(&props, configuration_profile.as_ref())?;

    // An explicit provider wins; otherwise build one from the profile's factory.
    let connection_provider = match connection_provider {
        Some(provider) => Some(provider),
        None => match configuration_profile
            .as_ref()
            .and_then(|p| p.connection_provider_factory.as_ref())
        {
            Some(factory) => Some(factory()?),
            None => None,
        },
    };
    let connection_provider_manager = match connection_provider {
        Some(provider) => ConnectionProviderManager::with_connection_provider(provider),
        None => ConnectionProviderManager::new(),
    };

    log::debug!("[ServiceUtility] create_monitor_service_container() completed");
    Ok(FullServiceContainer::new(
        plugins,
        PluginServiceHolder::Partial(partial),
        driver_dialect,
        parser,
        core_services,
        configuration_profile.map(Arc::new),
        connection_provider_manager,
    ))
}
