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

//! Full service container — owns the plugin manager and plugin service as siblings.
//!
//! This is the per-connection container that holds all services needed by the
//! plugin chain. Mirrors Java's FullServicesContainer.

use crate::driver_dialect::DriverDialect;
use crate::host_list_provider::HostListProviderService;
use crate::plugin_manager::{ConnectionPluginManager, ExecuteError};
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::PluginError;
use std::future::Future;

/// Per-connection container holding the plugin manager (chain) and plugin service (state).
pub struct FullServiceContainer<D: DriverDialect> {
    plugin_manager: ConnectionPluginManager<D>,
    plugin_service: PluginService<D>,
}

impl<D> std::fmt::Debug for FullServiceContainer<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullServiceContainer")
            .field("plugin_manager", &self.plugin_manager)
            .field("plugin_service", &self.plugin_service)
            .finish()
    }
}

impl<D> FullServiceContainer<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    pub(crate) fn new(
        plugin_manager: ConnectionPluginManager<D>,
        plugin_service: PluginService<D>,
    ) -> Self {
        Self {
            plugin_manager,
            plugin_service,
        }
    }

    pub fn plugin_manager(&self) -> &ConnectionPluginManager<D> {
        &self.plugin_manager
    }

    pub fn plugin_service(&self) -> &PluginService<D> {
        &self.plugin_service
    }

    /// Run the open pipeline and store the resulting connection + host.
    /// Mirrors the post-connect flow in ServiceUtility: sets both the
    /// client wrapper and current host atomically.
    pub async fn open(&self) -> Result<(), PluginError> {
        log::debug!("[FullServiceContainer] open() - running open pipeline");
        let wrapper = self.plugin_manager.open(&self.plugin_service).await?;
        let host = self
            .plugin_service
            .initial_connection_host_spec()
            .or_else(|| self.plugin_service.current_host());
        self.plugin_service.set_client_wrapper(wrapper);
        if let Some(ref host) = host {
            log::debug!(
                "[FullServiceContainer] open() - setting current host: {}:{}",
                host.host,
                host.port
            );
            self.plugin_service.set_current_host(host.clone());
        }
        log::debug!("[FullServiceContainer] open() completed");
        Ok(())
    }

    pub fn execute<'a, F, Fut, R>(
        &'a self,
        method_name: &'a str,
        f: F,
    ) -> impl Future<Output = Result<R, ExecuteError>> + 'a
    where
        F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
        R: Send + 'static,
    {
        log::debug!(
            "[FullServiceContainer] execute() called for method=\"{}\"",
            method_name
        );
        let fut = self
            .plugin_manager
            .execute(&self.plugin_service, method_name, f);
        async move {
            let result = fut.await;
            match &result {
                Ok(_) => log::debug!(
                    "[FullServiceContainer] execute() method=\"{}\" completed OK",
                    method_name
                ),
                Err(e) => log::debug!(
                    "[FullServiceContainer] execute() method=\"{}\" failed: {}",
                    method_name,
                    e
                ),
            }
            result
        }
    }
}
