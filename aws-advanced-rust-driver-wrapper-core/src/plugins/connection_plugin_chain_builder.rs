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
use crate::plugin_service::PluginService;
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
        props: &Properties,
        driver_dialect: Arc<D>,
        parser: Arc<dyn ConnectionStringParser>,
        plugin_service: &PluginService<D>,
    ) -> Result<Vec<Box<dyn ConnectionPlugin<D>>>, PluginError> {
        let mut codes = Self::get_plugin_codes(props);

        if property_definition::AUTO_SORT_PLUGIN_ORDER.get_bool(props) {
            codes = self.sort_plugin_codes(codes);
        }

        let mut plugins: Vec<Box<dyn ConnectionPlugin<D>>> = Vec::with_capacity(codes.len() + 1);

        for code in &codes {
            let factory = self.registry.get(code).ok_or_else(|| {
                let valid = self.registry.codes().join(", ");
                format!("Unknown plugin code \"{}\". Valid codes: {}", code, valid)
            })?;

            let plugin = factory
                .create_plugin(plugin_service, props, Arc::clone(&driver_dialect))
                .map_err(|e| format!("Failed to create plugin \"{}\": {}", code, e))?;

            plugins.push(plugin);
        }

        let default_plugin = DefaultConnectionPlugin::new(driver_dialect, parser);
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
