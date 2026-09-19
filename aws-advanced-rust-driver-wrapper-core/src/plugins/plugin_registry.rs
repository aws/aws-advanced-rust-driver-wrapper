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
#[cfg(feature = "aws-secrets-manager")]
use crate::plugins::secrets_manager::aws_secrets_manager_plugin::AwsSecretsManagerPlugin;
use crate::plugins::sql_parser_plugin::{SQL_PARSER_PLUGIN_CODE, SqlParserPlugin};

/// Constructs a plugin, given the target driver's network-bound method names.
///
/// The names are supplied here so a plugin that must observe every network call
/// is fully subscribed the moment it exists. Plugins with a fixed subscription
/// ignore the argument.
pub type PluginFactory =
    Box<dyn Fn(&[&'static str]) -> Result<ConnectionPlugin, PluginError> + Send + Sync>;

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
            Box::new(|_| {
                Ok(ConnectionPlugin::InitialConnectionPlugin(
                    InitialConnectionPlugin::new(),
                ))
            }),
        );
        registry.register(
            ConnectionPlugin::FAILOVER_CODE,
            Box::new(|_| Ok(ConnectionPlugin::FailoverPlugin(FailoverPlugin::new()))),
        );
        registry.register(
            ConnectionPlugin::BLUE_GREEN_CODE,
            Box::new(|network_bound_methods| {
                Ok(ConnectionPlugin::BlueGreenPlugin(
                    crate::plugins::blue_green_plugin::BlueGreenPlugin::new_uninitialized(
                        network_bound_methods,
                    ),
                ))
            }),
        );
        #[cfg(feature = "iam")]
        registry.register(
            ConnectionPlugin::IAM_CODE,
            Box::new(|_| Ok(ConnectionPlugin::IamAuthPlugin(IamAuthPlugin::new()))),
        );
        registry.register(
            SQL_PARSER_PLUGIN_CODE,
            Box::new(|_| Ok(ConnectionPlugin::SqlParserPlugin(SqlParserPlugin::new()))),
        );
        // The SWR Secrets Manager plugin is registered under `awsSecretsManager`,
        // matching the Java reference. The `awsSecretsManager` code is reserved
        // for the future synchronous base plugin.
        #[cfg(feature = "aws-secrets-manager")]
        registry.register(
            ConnectionPlugin::AWS_SECRETS_MANAGER_CODE,
            Box::new(|_| {
                Ok(ConnectionPlugin::AwsSecretsManagerPlugin(
                    AwsSecretsManagerPlugin::new(),
                ))
            }),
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
        assert!(registry.get("bg").is_some());
        #[cfg(feature = "iam")]
        assert!(registry.get("iam").is_some());
        assert!(registry.get("sqlParser").is_some());
        #[cfg(feature = "aws-secrets-manager")]
        assert!(registry.get("awsSecretsManager").is_some());
    }

    #[test]
    fn test_sql_parser_factory_builds_plugin() {
        let registry = PluginRegistry::new();
        let factory = registry.get("sqlParser").expect("sqlParser registered");
        let plugin = factory(&[]).expect("factory builds plugin");
        assert!(matches!(plugin, ConnectionPlugin::SqlParserPlugin(_)));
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
            Box::new(|_| {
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

        // The always-present codes, plus the feature-gated ones. Build the
        // expected set from the same cfgs that drive registration so this test
        // holds for every feature permutation.
        let mut expected = vec!["bg", "failover", "initialConnection", "sqlParser"];
        #[cfg(feature = "iam")]
        expected.push("iam");
        #[cfg(feature = "aws-secrets-manager")]
        expected.push("awsSecretsManager");
        expected.sort();

        assert_eq!(codes, expected);
    }
}
