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

use crate::PluginError;
use crate::plugins::connection_plugin::ConnectionPlugin;
use crate::plugins::failover_plugin::FailoverPlugin;
#[cfg(feature = "iam")]
use crate::plugins::iam::iam_auth_plugin::IamAuthPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;

pub type PluginFactory = Box<dyn Fn() -> Result<ConnectionPlugin, PluginError> + Send + Sync>;

/// Maps plugin codes to their factory functions.
#[derive(Default)]
pub struct PluginRegistry {
    factories: HashMap<String, PluginFactory>,
}

impl PluginRegistry {
    /// Create a new registry with the default built-in plugins.
    pub fn new() -> Self {
        let mut registry = Self {
            factories: HashMap::new(),
        };
        registry.register(
            ConnectionPlugin::INITIAL_CONNECTION_CODE,
            Box::new(|| {
                Ok(ConnectionPlugin::InitialConnectionPlugin(
                    InitialConnectionPlugin::new(),
                ))
            }),
        );
        registry.register(
            ConnectionPlugin::FAILOVER_CODE,
            Box::new(|| Ok(ConnectionPlugin::FailoverPlugin(FailoverPlugin::new()))),
        );
        #[cfg(feature = "iam")]
        registry.register(
            ConnectionPlugin::IAM_CODE,
            Box::new(|| Ok(ConnectionPlugin::IamAuthPlugin(IamAuthPlugin::new()))),
        );
        registry
    }

    /// Register a plugin factory function under the given code.
    pub fn register(&mut self, code: impl Into<String>, factory: PluginFactory) {
        self.factories.insert(code.into(), factory);
    }

    /// Look up a factory by plugin code.
    pub fn get(&self, code: &str) -> Option<&PluginFactory> {
        self.factories.get(code)
    }

    /// Return all registered plugin codes.
    pub fn codes(&self) -> Vec<&str> {
        self.factories.keys().map(|s| s.as_str()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_registers_default_plugins() {
        let registry = PluginRegistry::new();
        assert!(registry.get("initialConnection").is_some());
        assert!(registry.get("failover").is_some());
        #[cfg(feature = "iam")]
        assert!(registry.get("iam").is_some());
    }

    #[test]
    fn test_get_unknown_code_returns_none() {
        let registry = PluginRegistry::new();
        assert!(registry.get("nonexistent").is_none());
        assert!(registry.get("").is_none());
    }

    #[test]
    fn test_register_and_get() {
        use crate::plugins::{
            connection_plugin::ConnectionPlugin, default_connection_plugin::DefaultConnectionPlugin,
        };
        let mut registry = PluginRegistry::new();
        registry.register(
            "default",
            Box::new(|| {
                Ok(ConnectionPlugin::DefaultConnectionPlugin(
                    DefaultConnectionPlugin::new(),
                ))
            }),
        );
        assert!(registry.get("default").is_some());
    }

    #[test]
    fn test_codes_returns_all_registered() {
        let registry = PluginRegistry::new();
        let mut codes = registry.codes();
        codes.sort();
        #[cfg(feature = "iam")]
        assert_eq!(codes, vec!["failover", "iam", "initialConnection"]);
        #[cfg(not(feature = "iam"))]
        assert_eq!(codes, vec!["failover", "initialConnection"]);
    }
}
