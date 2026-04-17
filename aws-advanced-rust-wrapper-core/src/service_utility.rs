//! Service utility — atomic singleton that creates service containers.
//!
//! Mirrors Java's ServiceUtility. Provides factory methods to instantiate
//! a FullServiceContainer with the standard plugin chain.

use crate::connection_props::ConnectionProps;
use crate::dialect::DriverDialect;
use crate::plugin_manager::ConnectionPluginManager;
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::PluginError;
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
    /// Runs the open pipeline to establish the initial connection.
    pub async fn create_standard_service_container<D>(
        &self,
        driver_dialect: Arc<D>,
        props: D::Props,
    ) -> Result<FullServiceContainer<D>, PluginError>
    where
        D: DriverDialect + std::fmt::Debug + 'static,
        D::Props: ConnectionProps,
    {
        let plugin_manager = ConnectionPluginManager::new(driver_dialect);
        let plugin_service = PluginService::new(props);

        plugin_manager.open(&plugin_service).await?;

        Ok(FullServiceContainer::new(plugin_manager, plugin_service))
    }
}
