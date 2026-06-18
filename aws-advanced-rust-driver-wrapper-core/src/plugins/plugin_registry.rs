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

//! Plugin registry — maps plugin codes to their [`PluginFactory`] functions.
//!
//! The registry is generic over `D: DriverDialect`, meaning each concrete driver
//! (tokio-postgres, sqlx, etc.) gets its own registry instance.

use std::collections::HashMap;

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::plugins::connection_plugin::PluginFactory;
use crate::plugins::failover_plugin::FailoverPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;

/// Maps plugin codes to their factory functions.
pub struct PluginRegistry<D, P> {
    factories: HashMap<String, PluginFactory<D, P>>,
}

impl<D: DriverDialect + std::fmt::Debug + 'static, P: ConnectionStringParser + 'static>
    PluginRegistry<D, P>
{
    /// Create a new registry with the default built-in plugins.
    pub fn new() -> Self {
        let mut registry = Self {
            factories: HashMap::new(),
        };
        registry.register("initialConnection", || {
            Ok(Box::new(InitialConnectionPlugin))
        });
        registry.register("failover", || Ok(Box::new(FailoverPlugin)));
        registry
    }

    /// Register a plugin factory function under the given code.
    pub fn register(&mut self, code: impl Into<String>, factory: PluginFactory<D, P>) {
        self.factories.insert(code.into(), factory);
    }

    /// Look up a factory by plugin code.
    pub fn get(&self, code: &str) -> Option<PluginFactory<D, P>> {
        self.factories.get(code).copied()
    }

    /// Return all registered plugin codes.
    pub fn codes(&self) -> Vec<&str> {
        self.factories.keys().map(|s| s.as_str()).collect()
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static, P: ConnectionStringParser + 'static> Default
    for PluginRegistry<D, P>
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::mock::{MockDialect, MockParser};

    #[test]
    fn test_new_registers_default_plugins() {
        let registry = PluginRegistry::<MockDialect, MockParser>::new();
        assert!(registry.get("initialConnection").is_some());
        assert!(registry.get("failover").is_some());
    }

    #[test]
    fn test_get_unknown_code_returns_none() {
        let registry = PluginRegistry::<MockDialect, MockParser>::new();
        assert!(registry.get("nonexistent").is_none());
        assert!(registry.get("").is_none());
        assert!(registry.get("iam").is_none());
    }

    #[test]
    fn test_register_and_get() {
        use crate::plugins::connection_plugin::ConnectionPlugin;

        fn make_test_plugin() -> Result<
            Box<dyn ConnectionPlugin<MockDialect, MockParser>>,
            crate::plugins::connection_plugin::PluginError,
        > {
            #[derive(Debug)]
            struct TestPlugin;
            #[async_trait::async_trait]
            impl ConnectionPlugin<MockDialect, MockParser> for TestPlugin {
                fn subscribed_methods(&self) -> &[&str] {
                    &["*"]
                }
            }
            Ok(Box::new(TestPlugin))
        }

        let mut registry = PluginRegistry::<MockDialect, MockParser>::new();
        registry.register("customPlugin", make_test_plugin);
        assert!(registry.get("customPlugin").is_some());
    }

    #[test]
    fn test_codes_returns_all_registered() {
        let registry = PluginRegistry::<MockDialect, MockParser>::new();
        let mut codes = registry.codes();
        codes.sort();
        assert_eq!(codes, vec!["failover", "initialConnection"]);
    }
}
