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

//! Plugin chain builder — resolves plugin codes to plugin instances and sorts by weight.
//!
//! Mirrors Java's `ConnectionPluginChainBuilder`. Reads `wrapperPlugins` from Properties,
//! resolves plugin codes to factories via the [`PluginRegistry`], optionally sorts by
//! weight using [`PluginWeightMap`], and always appends [`DefaultConnectionPlugin`] as
//! the terminal plugin.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::plugin_context::PluginContext;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};
use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::plugins::plugin_registry::PluginRegistry;
use crate::plugins::plugin_weight_map::PluginWeightMap;
use crate::properties::Properties;
use crate::property_definition;
use std::sync::Arc;

/// Owns the [`PluginRegistry`] and [`PluginWeightMap`], removing the need to pass
/// the registry as a parameter through the call chain.
pub struct ConnectionPluginChainBuilder<D: DriverDialect> {
    registry: PluginRegistry<D>,
    weight_map: PluginWeightMap,
}

impl<D: DriverDialect + std::fmt::Debug + 'static> ConnectionPluginChainBuilder<D> {
    /// Default plugin codes used when `wrapperPlugins` is not specified.
    pub const DEFAULT_PLUGINS: &'static str = "initialConnection,failover";

    /// Create a new chain builder with the default registry and weight map.
    pub fn new() -> Self {
        Self {
            registry: PluginRegistry::new(),
            weight_map: PluginWeightMap::new(),
        }
    }

    /// Allow external code to register additional plugin factories.
    pub fn register_plugin(&mut self, code: impl Into<String>, factory: Box<dyn ConnectionPluginFactory<D>>) {
        self.registry.register(code, factory);
    }

    /// Build the plugin chain from configuration.
    ///
    /// Reads plugin codes from properties, optionally sorts by weight, resolves
    /// each code against the registry, instantiates plugins, and appends
    /// `DefaultConnectionPlugin` as the terminal element.
    pub fn get_plugins(
        &self,
        ctx: &PluginContext<D>,
        parser: Arc<dyn ConnectionStringParser>,
    ) -> Result<Vec<Box<dyn ConnectionPlugin<D>>>, PluginError> {
        let mut codes = Self::get_plugin_codes(&ctx.props);

        if property_definition::AUTO_SORT_PLUGIN_ORDER.get_bool(&ctx.props) {
            codes = self.sort_plugin_codes(codes);
        }

        let mut plugins: Vec<Box<dyn ConnectionPlugin<D>>> = Vec::with_capacity(codes.len() + 1);

        for code in &codes {
            let factory = self.registry.get(code).ok_or_else(|| {
                let valid = self.registry.codes().join(", ");
                format!("Unknown plugin code \"{}\". Valid codes: {}", code, valid)
            })?;

            let plugin = factory
                .create_plugin(ctx)
                .map_err(|e| format!("Failed to create plugin \"{}\": {}", code, e))?;

            plugins.push(plugin);
        }

        let default_plugin = DefaultConnectionPlugin::new(Arc::clone(&ctx.driver_dialect), parser);
        plugins.push(Box::new(default_plugin));

        Ok(plugins)
    }

    /// Parse plugin codes from the `wrapperPlugins` property.
    ///
    /// - If the property is **not set**, falls back to [`DEFAULT_PLUGINS`].
    /// - If the property is set to an **empty string** (or whitespace only),
    ///   returns an empty list — meaning no plugins will be loaded (only
    ///   `DefaultConnectionPlugin` is appended by the caller).
    /// - Otherwise, splits by comma and trims each code.
    pub(crate) fn get_plugin_codes(props: &Properties) -> Vec<String> {
        // `get_string` returns `None` when the property is absent (PLUGINS has
        // default_value = None), and `Some(value)` when explicitly set.
        let raw = props.get(property_definition::PLUGINS.name);

        match raw {
            None => {
                // Property not set → use default plugins
                Self::DEFAULT_PLUGINS
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect()
            }
            Some(s) if s.trim().is_empty() => {
                // Explicitly set to empty → no plugins
                Vec::new()
            }
            Some(s) => {
                // Explicit plugin list
                s.split(',')
                    .map(|s| s.trim().to_string())
                    .collect()
            }
        }
    }

    /// Sort plugin codes by weight (stable sort, ascending).
    ///
    /// For each code:
    /// - If the weight map has a value, use it and update `last_weight`.
    /// - Otherwise, assign `last_weight + 1` and update `last_weight`.
    pub(crate) fn sort_plugin_codes(&self, codes: Vec<String>) -> Vec<String> {
        let mut last_weight: i32 = 0;
        let mut weighted: Vec<(String, i32)> = Vec::with_capacity(codes.len());

        for code in codes {
            let assigned = match self.weight_map.get(&code) {
                Some(w) => {
                    last_weight = w;
                    w
                }
                None => {
                    last_weight += 1;
                    last_weight
                }
            };
            weighted.push((code, assigned));
        }

        weighted.sort_by_key(|(_, w)| *w);
        weighted.into_iter().map(|(code, _)| code).collect()
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static> Default for ConnectionPluginChainBuilder<D> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin_service::PluginService;
    use crate::plugin_context::PluginContext;
    use crate::tests::mock::{
        MockDialect, MockParser, MockStorageService, MockMonitorService,
        MockEventPublisher, MockConnectionProvider,
    };

    /// Helper to create a PluginContext for tests.
    fn make_test_context(
        plugin_service: Arc<PluginService<MockDialect>>,
        props: Properties,
    ) -> PluginContext<MockDialect> {
        PluginContext::new(
            plugin_service,
            props,
            Arc::new(MockDialect),
            Arc::new(MockStorageService),
            Arc::new(MockMonitorService),
            Arc::new(MockEventPublisher),
            Arc::new(MockConnectionProvider),
        )
    }

    #[test]
    fn test_default_plugins_constant() {
        assert_eq!(
            ConnectionPluginChainBuilder::<MockDialect>::DEFAULT_PLUGINS,
            "initialConnection,failover"
        );
    }

    #[test]
    fn test_get_plugin_codes_uses_default_when_absent() {
        let props = Properties::new();
        let codes = ConnectionPluginChainBuilder::<MockDialect>::get_plugin_codes(&props);
        assert_eq!(codes, vec!["initialConnection", "failover"]);
    }

    #[test]
    fn test_get_plugin_codes_returns_empty_when_explicitly_empty() {
        let mut props = Properties::new();
        props.set("wrapperPlugins", "");
        let codes = ConnectionPluginChainBuilder::<MockDialect>::get_plugin_codes(&props);
        assert!(codes.is_empty(), "Empty string should mean no plugins");

        // Also test whitespace-only
        props.set("wrapperPlugins", "   ");
        let codes = ConnectionPluginChainBuilder::<MockDialect>::get_plugin_codes(&props);
        assert!(codes.is_empty(), "Whitespace-only should mean no plugins");
    }

    #[test]
    fn test_get_plugin_codes_splits_and_trims() {
        let mut props = Properties::new();
        props.set("wrapperPlugins", " failover , initialConnection ");
        let codes = ConnectionPluginChainBuilder::<MockDialect>::get_plugin_codes(&props);
        assert_eq!(codes, vec!["failover", "initialConnection"]);
    }

    #[test]
    fn test_sort_plugin_codes_ascending() {
        let codes = vec!["failover".to_string(), "initialConnection".to_string()];
        let builder = ConnectionPluginChainBuilder::<MockDialect>::new();
        let sorted = builder.sort_plugin_codes(codes);
        // initialConnection=500, failover=900 → initialConnection first
        assert_eq!(sorted, vec!["initialConnection", "failover"]);
    }

    #[test]
    fn test_sort_preserves_order_for_unknown_codes() {
        let codes = vec![
            "failover".to_string(),
            "unknownA".to_string(),
            "unknownB".to_string(),
        ];
        let builder = ConnectionPluginChainBuilder::<MockDialect>::new();
        let sorted = builder.sort_plugin_codes(codes);
        // failover=900, unknownA=901, unknownB=902
        assert_eq!(sorted, vec!["failover", "unknownA", "unknownB"]);
    }

    #[test]
    fn test_get_plugins_returns_correct_chain_length() {
        let props = Properties::new();
        let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
        let plugin_service = Arc::new(PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string()));
        let ctx = make_test_context(plugin_service, props);
        let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

        let plugins = builder.get_plugins(&ctx, parser).unwrap();

        // initialConnection + failover + DefaultConnectionPlugin = 3
        assert_eq!(plugins.len(), 3);
    }

    #[test]
    fn test_get_plugins_unknown_code_returns_error() {
        let mut props = Properties::new();
        props.set("wrapperPlugins", "nonexistent");
        let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
        let plugin_service = Arc::new(PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string()));
        let ctx = make_test_context(plugin_service, props);
        let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

        let result = builder.get_plugins(&ctx, parser);

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("Unknown plugin code"), "Error message was: {}", err_msg);
    }

    #[test]
    fn test_get_plugins_auto_sort_disabled_preserves_order() {
        let mut props = Properties::new();
        props.set("wrapperPlugins", "failover,initialConnection");
        props.set("autoSortWrapperPluginOrder", "false");
        let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
        let plugin_service = Arc::new(PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string()));
        let ctx = make_test_context(plugin_service, props);
        let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

        let plugins = builder.get_plugins(&ctx, parser).unwrap();

        // With auto-sort disabled, order should be: failover, initialConnection, default
        assert_eq!(plugins.len(), 3);
        let debug_str = format!("{:?}", plugins[0]);
        assert!(debug_str.contains("FailoverPlugin"), "First plugin should be FailoverPlugin, got: {}", debug_str);
        let debug_str = format!("{:?}", plugins[1]);
        assert!(debug_str.contains("InitialConnectionPlugin"), "Second plugin should be InitialConnectionPlugin, got: {}", debug_str);
    }
}
