//! Service utility — atomic singleton that creates service containers.
//!
//! Mirrors Java's ServiceUtility. Provides factory methods to instantiate
//! a FullServiceContainer with the standard plugin chain.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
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
        let props = parser.parse(conn_str)?;
        let mut plugin_manager = ConnectionPluginManager::new();
        let plugin_service = PluginService::new(props);

        plugin_manager.init_plugins(driver_dialect, parser, &plugin_service)?;
        plugin_manager.open(&plugin_service).await?;

        Ok(FullServiceContainer::new(plugin_manager, plugin_service))
    }
}
