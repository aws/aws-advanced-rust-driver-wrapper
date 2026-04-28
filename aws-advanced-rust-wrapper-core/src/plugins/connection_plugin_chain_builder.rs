//! Plugin chain builder — resolves plugin codes to plugin instances and sorts by weight.
//!
//! Mirrors Java's `ConnectionPluginChainBuilder`. Reads `wrapperPlugins` from Properties,
//! resolves plugin codes to factories, optionally sorts by weight, and always appends
//! `DefaultConnectionPlugin` as the terminal plugin.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::ConnectionPlugin;
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::properties::Properties;
use std::sync::Arc;

pub struct ConnectionPluginChainBuilder;

impl ConnectionPluginChainBuilder {
    // TODO: read `wrapperPlugins` from props and resolve plugin codes against a registry
    // TODO: sort plugins by weight if `autoSortWrapperPluginOrder` is true
    // TODO: instantiate user-requested plugins from resolved factories
    pub fn get_plugins<D>(
        _props: &Properties,
        driver_dialect: Arc<D>,
        parser: Arc<dyn ConnectionStringParser>,
        plugin_service: &PluginService<D>,
    ) -> Result<Vec<Box<dyn ConnectionPlugin<D>>>, Box<dyn std::error::Error + Send + Sync>>
    where
        D: DriverDialect + std::fmt::Debug + 'static,
    {
        let dialect = Arc::clone(plugin_service.dialect());
        let default_plugin = DefaultConnectionPlugin::new(driver_dialect, dialect, parser);

        Ok(vec![Box::new(default_plugin)])
    }
}
