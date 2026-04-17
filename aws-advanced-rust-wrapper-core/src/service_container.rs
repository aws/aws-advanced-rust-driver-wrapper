//! Full service container — owns the plugin manager and plugin service as siblings.
//!
//! This is the per-connection container that holds all services needed by the
//! plugin chain. Mirrors Java's FullServicesContainer.

use crate::connection_props::ConnectionProps;
use crate::dialect::DriverDialect;
use crate::plugin_manager::{ConnectionPluginManager, ExecuteError};
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::PluginError;
use std::future::Future;

/// Per-connection container holding the plugin manager (chain) and plugin service (state).
pub struct FullServiceContainer<D: DriverDialect> {
    plugin_manager: ConnectionPluginManager<D>,
    plugin_service: PluginService<D>,
}

impl<D> std::fmt::Debug for FullServiceContainer<D>
where
    D: DriverDialect,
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
    D::Props: ConnectionProps,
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

    pub async fn open(&self) -> Result<(), PluginError> {
        self.plugin_manager.open(&self.plugin_service).await
    }

    pub fn execute<'a, F, Fut, R>(
        &'a self,
        method_name: &'a str,
        f: F,
    ) -> impl Future<Output = Result<R, ExecuteError>> + 'a
    where
        F: FnOnce(&'a mut D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = R> + Send + 'a,
        R: Send + 'static,
    {
        self.plugin_manager
            .execute(&self.plugin_service, method_name, f)
    }
}
