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

//! Plugin registry — maps plugin codes to their [`ConnectionPluginFactory`] implementations.
//!
//! The registry is generic over `D: DriverDialect`, meaning each concrete driver
//! (tokio-postgres, sqlx, etc.) gets its own registry instance. It is constructed
//! once during wrapper initialization and can be shared via `Arc<PluginRegistry<D>>`.
//!
//! # Usage
//!
//! ```ignore
//! let mut registry = PluginRegistry::<MyDialect>::new();
//! registry.register("myPlugin", Box::new(MyPluginFactory));
//! let factory = registry.get("myPlugin").expect("registered");
//! ```

use std::collections::HashMap;

use crate::driver_dialect::DriverDialect;
use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
use crate::plugins::failover_plugin::FailoverPluginFactory;
use crate::plugins::initial_connection_plugin::InitialConnectionPluginFactory;

/// Maps plugin codes to their factories.
///
/// Generic over `D: DriverDialect` so that each concrete driver gets its own
/// registry with type-safe factory lookups. The registry stores factories as
/// trait objects (`Box<dyn ConnectionPluginFactory<D>>`) for type erasure.
pub struct PluginRegistry<D: DriverDialect> {
    factories: HashMap<String, Box<dyn ConnectionPluginFactory<D>>>,
}

impl<D: DriverDialect + std::fmt::Debug + 'static> PluginRegistry<D> {
    /// Create a new registry with the default built-in plugins.
    ///
    /// Registers the "initialConnection" and "failover" stub factories.
    pub fn new() -> Self {
        let mut registry = Self {
            factories: HashMap::new(),
        };
        registry.register(
            "initialConnection",
            Box::new(InitialConnectionPluginFactory),
        );
        registry.register("failover", Box::new(FailoverPluginFactory));
        registry
    }

    /// Register an additional plugin factory under the given code.
    ///
    /// If a factory was already registered under this code, it is replaced.
    ///
    /// # Arguments
    ///
    /// * `code` — the plugin code string (e.g., "failover", "iam").
    /// * `factory` — the factory that creates plugins for this code.
    pub fn register(
        &mut self,
        code: impl Into<String>,
        factory: Box<dyn ConnectionPluginFactory<D>>,
    ) {
        self.factories.insert(code.into(), factory);
    }

    /// Look up a factory by plugin code.
    ///
    /// Returns `None` if the code is not registered.
    pub fn get(&self, code: &str) -> Option<&dyn ConnectionPluginFactory<D>> {
        self.factories.get(code).map(|f| f.as_ref())
    }

    /// Return all registered plugin codes.
    ///
    /// Useful for error messages that list valid codes when an unknown code
    /// is encountered.
    pub fn codes(&self) -> Vec<&str> {
        self.factories.keys().map(|s| s.as_str()).collect()
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static> Default for PluginRegistry<D> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::mock::MockDialect;
    use std::sync::Arc;

    #[test]
    fn test_new_registers_default_plugins() {
        let registry = PluginRegistry::<MockDialect>::new();
        assert!(registry.get("initialConnection").is_some());
        assert!(registry.get("failover").is_some());
    }

    #[test]
    fn test_get_unknown_code_returns_none() {
        let registry = PluginRegistry::<MockDialect>::new();
        assert!(registry.get("nonexistent").is_none());
        assert!(registry.get("").is_none());
        assert!(registry.get("iam").is_none());
    }

    #[test]
    fn test_register_and_get() {
        use crate::plugin_service::PluginService;
        use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};
        use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
        use crate::properties::Properties;

        /// A custom test plugin factory.
        struct TestPluginFactory;

        impl ConnectionPluginFactory<MockDialect> for TestPluginFactory {
            fn create_plugin(
                &self,
                _plugin_service: &PluginService<MockDialect>,
                _props: &Properties,
                _driver_dialect: Arc<MockDialect>,
            ) -> Result<Box<dyn ConnectionPlugin<MockDialect>>, PluginError> {
                #[derive(Debug)]
                struct TestPlugin;
                #[async_trait::async_trait]
                impl ConnectionPlugin<MockDialect> for TestPlugin {
                    fn subscribed_methods(&self) -> &[&str] {
                        &["*"]
                    }
                }
                Ok(Box::new(TestPlugin))
            }
        }

        let mut registry = PluginRegistry::<MockDialect>::new();
        registry.register("customPlugin", Box::new(TestPluginFactory));
        assert!(registry.get("customPlugin").is_some());
    }

    #[test]
    fn test_codes_returns_all_registered() {
        let registry = PluginRegistry::<MockDialect>::new();
        let mut codes = registry.codes();
        codes.sort();
        assert_eq!(codes, vec!["failover", "initialConnection"]);
    }
}
