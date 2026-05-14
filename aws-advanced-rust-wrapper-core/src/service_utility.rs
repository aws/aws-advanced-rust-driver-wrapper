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

//! Service utility — atomic singleton that creates service containers.
//!
//! Mirrors Java's ServiceUtility. Provides factory methods to instantiate
//! a FullServiceContainer with the standard plugin chain.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::plugin_manager::ConnectionPluginManager;
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::PluginError;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::property_definition;
use crate::service_container::FullServiceContainer;
use std::sync::Arc;

/// Atomic singleton for creating service containers.
/// Use `ServiceUtility::instance()` to get the global instance.
pub struct ServiceUtility {
    _private: (),
}

static INSTANCE: ServiceUtility = ServiceUtility { _private: () };

impl ServiceUtility {
    /// Get the global ServiceUtility instance.
    pub fn instance() -> &'static ServiceUtility {
        &INSTANCE
    }

    /// Create a standard service container with the default plugin chain.
    /// Parses the connection string into Properties, then runs the open pipeline.
    pub async fn create_standard_service_container<D>(
        &self,
        driver_dialect: Arc<D>,
        parser: Arc<dyn ConnectionStringParser>,
        conn_str: &str,
    ) -> Result<FullServiceContainer<D>, PluginError>
    where
        D: DriverDialect + std::fmt::Debug + 'static,
    {
        log::debug!("[ServiceUtility] create_standard_service_container() called");
        log::debug!("[ServiceUtility] parsing connection string into Properties");
        let props = parser.parse(conn_str)?;
        let mut plugin_manager = ConnectionPluginManager::new();
        let plugin_service = PluginService::new(props.clone(), conn_str.to_string());

        log::debug!("[ServiceUtility] initializing plugin chain");
        plugin_manager.init_plugins(driver_dialect.clone(), parser, &plugin_service)?;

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
            .unwrap_or_else(|| {
                let host = property_definition::HOST
                    .get_string(&props)
                    .unwrap_or("localhost")
                    .to_string();
                let port = property_definition::PORT
                    .get_i64(&props)
                    .map(|p| p as u16)
                    .unwrap_or(5432);
                HostSpec::new(host.clone(), host, port, HostRole::Writer, 0)
            });
        log::debug!("[ServiceUtility] resolved initial host: {}:{} role={:?}", initial_host.host, initial_host.port, initial_host.role);
        plugin_service.set_initial_connection_host_spec(initial_host.clone());

        log::debug!("[ServiceUtility] running open pipeline");
        let wrapper = plugin_manager.open(&plugin_service).await?;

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
        Ok(FullServiceContainer::new(plugin_manager, plugin_service))
    }
}
