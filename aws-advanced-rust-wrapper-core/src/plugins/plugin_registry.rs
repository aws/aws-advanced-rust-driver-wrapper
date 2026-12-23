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

use crate::Error;
use crate::plugins::connection_lifetime_plugin::ConnectionLifetimePlugin;
use crate::plugins::connection_plugin::ConnectionPlugin;
use crate::plugins::failover::failover_plugin::FailoverPlugin;
#[cfg(any(feature = "federated-auth", feature = "okta"))]
use crate::plugins::federated_auth::SamlAuthPlugin;
use crate::plugins::gdb::gdb_failover_plugin::GdbFailoverPlugin;
#[cfg(feature = "iam")]
use crate::plugins::iam::iam_auth_plugin::IamAuthPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;
#[cfg(feature = "kms")]
use crate::plugins::kms_encryption::kms_encryption_plugin::KmsEncryptionPlugin;
use crate::plugins::read_write_splitting::auto_rw_plugin::{
    AUTO_READ_WRITE_SPLITTING_CODE, AutoReadWriteSplittingPlugin,
};
#[cfg(feature = "aws-secrets-manager")]
use crate::plugins::secrets_manager::aws_secrets_manager_plugin::AwsSecretsManagerPlugin;
use crate::plugins::sql_parser_plugin::{SQL_PARSER_PLUGIN_CODE, SqlParserPlugin};

/// Constructs a plugin, given the target driver's network-bound method names.
///
/// The names are supplied here so a plugin that must observe every network call
/// is fully subscribed the moment it exists. Plugins with a fixed subscription
/// ignore the argument.
pub(crate) type PluginFactory =
    Box<dyn Fn(&[&'static str]) -> Result<ConnectionPlugin, Error> + Send + Sync>;

/// A factory for a plugin whose Cargo feature is not enabled in this build.
///
/// Registered rather than omitted so the plugin code still resolves and the error
/// names the feature to turn on, instead of reporting the code as unknown.
// Not compiled when every gated plugin is in the build, or it would be dead code.
#[cfg(not(all(
    feature = "federated-auth",
    feature = "okta",
    feature = "iam",
    feature = "aws-secrets-manager",
    feature = "kms"
)))]
fn feature_gated(code: &'static str, feature: &'static str) -> PluginFactory {
    Box::new(move |_| {
        Err(Error::configuration(format!(
            "The '{code}' plugin is not available: this build was compiled without the \
             '{feature}' feature. Enable it on the wrapper crate your project depends on, \
             not on aws-advanced-rust-wrapper-core (which you need not depend on \
             directly). For example: aws-advanced-rust-wrapper-sqlx-postgres = {{ version = \"...\", \
             features = [\"{feature}\"] }}"
        )))
    })
}

/// Maps plugin codes to their factory functions.
#[derive(Default)]
pub(crate) struct PluginRegistry {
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
            ConnectionPlugin::GDB_FAILOVER_CODE,
            Box::new(|_| Ok(ConnectionPlugin::GdbFailoverPlugin(GdbFailoverPlugin::new()))),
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
        registry.register(
            ConnectionPlugin::CONNECTION_LIFETIME_CODE,
            Box::new(|network_bound_methods| {
                Ok(ConnectionPlugin::ConnectionLifetimePlugin(
                    ConnectionLifetimePlugin::new(network_bound_methods),
                ))
            }),
        );
        #[cfg(feature = "iam")]
        registry.register(
            ConnectionPlugin::IAM_CODE,
            Box::new(|_| Ok(ConnectionPlugin::IamAuthPlugin(IamAuthPlugin::new()))),
        );
        #[cfg(not(feature = "iam"))]
        registry.register(
            ConnectionPlugin::IAM_CODE,
            feature_gated(ConnectionPlugin::IAM_CODE, "iam"),
        );
        registry.register(
            SQL_PARSER_PLUGIN_CODE,
            Box::new(|_| Ok(ConnectionPlugin::SqlParserPlugin(SqlParserPlugin::new()))),
        );
        // The factory signature carries no connection properties, so the plugin
        // is registered with a placeholder config resolved from empty properties
        // and a fixed region. The real configuration is injected from the actual
        // connection properties when the plugin owns its services.
        #[cfg(feature = "kms")]
        registry.register(
            ConnectionPlugin::KMS_ENCRYPTION_CODE,
            Box::new(|_| {
                let config =
                    crate::plugins::kms_encryption::config::EncryptionConfig::from_properties(
                        &crate::properties::Properties::new(),
                        |_| Some("us-east-1".to_string()),
                    )?;
                Ok(ConnectionPlugin::KmsEncryptionPlugin(Box::new(
                    KmsEncryptionPlugin::new(config),
                )))
            }),
        );
        #[cfg(not(feature = "kms"))]
        registry.register(
            ConnectionPlugin::KMS_ENCRYPTION_CODE,
            feature_gated(ConnectionPlugin::KMS_ENCRYPTION_CODE, "kms"),
        );
        registry.register(
            AUTO_READ_WRITE_SPLITTING_CODE,
            Box::new(|_| {
                Ok(ConnectionPlugin::AutoReadWriteSplittingPlugin(
                    AutoReadWriteSplittingPlugin::new(),
                ))
            }),
        );
        // Only the stale-while-revalidate variant is registered; the
        // synchronous base plugin is future work and has no code of its own yet.
        #[cfg(feature = "aws-secrets-manager")]
        registry.register(
            ConnectionPlugin::AWS_SECRETS_MANAGER_CODE,
            Box::new(|_| {
                Ok(ConnectionPlugin::AwsSecretsManagerPlugin(
                    AwsSecretsManagerPlugin::new(),
                ))
            }),
        );
        #[cfg(not(feature = "aws-secrets-manager"))]
        registry.register(
            ConnectionPlugin::AWS_SECRETS_MANAGER_CODE,
            feature_gated(
                ConnectionPlugin::AWS_SECRETS_MANAGER_CODE,
                "aws-secrets-manager",
            ),
        );

        #[cfg(feature = "federated-auth")]
        registry.register(
            ConnectionPlugin::FEDERATED_AUTH_CODE,
            Box::new(|_| {
                Ok(ConnectionPlugin::SamlAuthPlugin(
                    SamlAuthPlugin::federated_auth(),
                ))
            }),
        );
        #[cfg(not(feature = "federated-auth"))]
        registry.register(
            ConnectionPlugin::FEDERATED_AUTH_CODE,
            feature_gated(ConnectionPlugin::FEDERATED_AUTH_CODE, "federated-auth"),
        );

        #[cfg(feature = "okta")]
        registry.register(
            ConnectionPlugin::OKTA_CODE,
            Box::new(|_| Ok(ConnectionPlugin::SamlAuthPlugin(SamlAuthPlugin::okta()))),
        );
        #[cfg(not(feature = "okta"))]
        registry.register(
            ConnectionPlugin::OKTA_CODE,
            feature_gated(ConnectionPlugin::OKTA_CODE, "okta"),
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
        assert!(registry.get("initial_connection").is_some());
        assert!(registry.get("failover").is_some());
        assert!(registry.get("gdb_failover").is_some());
        assert!(registry.get("bg").is_some());
        assert!(registry.get("connection_lifetime").is_some());
        assert!(registry.get("iam").is_some());
        assert!(registry.get("sql_parser").is_some());
        assert!(registry.get("kms_encryption").is_some());
        assert!(registry.get("auto_read_write_splitting").is_some());
        assert!(registry.get("aws_secrets_manager").is_some());
        assert!(registry.get("federated_auth").is_some());
        assert!(registry.get("okta").is_some());
    }

    #[cfg(feature = "kms")]
    #[test]
    fn test_kms_factory_builds_plugin() {
        let registry = PluginRegistry::new();
        let factory = registry
            .get("kms_encryption")
            .expect("kms_encryption registered");
        let plugin = factory(&[]).expect("factory builds plugin");
        assert!(matches!(plugin, ConnectionPlugin::KmsEncryptionPlugin(_)));
    }

    #[test]
    fn test_sql_parser_factory_builds_plugin() {
        let registry = PluginRegistry::new();
        let factory = registry.get("sql_parser").expect("sql_parser registered");
        let plugin = factory(&[]).expect("factory builds plugin");
        assert!(matches!(plugin, ConnectionPlugin::SqlParserPlugin(_)));
    }

    #[test]
    fn test_auto_read_write_splitting_factory_builds_plugin() {
        let registry = PluginRegistry::new();
        let factory = registry
            .get("auto_read_write_splitting")
            .expect("auto_read_write_splitting registered");
        let plugin = factory(&[]).expect("factory builds plugin");
        assert!(matches!(
            plugin,
            ConnectionPlugin::AutoReadWriteSplittingPlugin(_)
        ));
    }

    #[test]
    fn test_connection_lifetime_factory_subscribes_to_network_bound_methods() {
        use crate::db_method;

        let registry = PluginRegistry::new();
        let factory = registry
            .get("connection_lifetime")
            .expect("connection_lifetime registered");
        let plugin = factory(&[db_method::QUERY]).expect("factory builds plugin");

        assert!(matches!(
            plugin,
            ConnectionPlugin::ConnectionLifetimePlugin(_)
        ));
        assert!(plugin.subscribed_methods().contains(db_method::QUERY));
    }

    /// A plugin left out of the build still resolves, and the error says which
    /// feature to enable.
    #[cfg(not(feature = "federated-auth"))]
    #[test]
    fn test_disabled_plugin_names_its_feature() {
        let registry = PluginRegistry::new();
        let factory = registry.get("federated_auth").expect("code is registered");
        let err = factory(&[])
            .expect_err("plugin is not in this build")
            .to_string();
        assert!(err.contains("federated_auth"), "{err}");
        assert!(err.contains("'federated-auth' feature"), "{err}");
    }

    #[cfg(not(feature = "iam"))]
    #[test]
    fn test_disabled_iam_plugin_names_its_feature() {
        let registry = PluginRegistry::new();
        let factory = registry
            .get(ConnectionPlugin::IAM_CODE)
            .expect("code is registered");
        let err = factory(&[])
            .expect_err("plugin is not in this build")
            .to_string();
        assert!(err.contains("'iam' feature"), "{err}");
    }

    #[cfg(not(feature = "aws-secrets-manager"))]
    #[test]
    fn test_disabled_secrets_manager_plugin_names_its_feature() {
        let registry = PluginRegistry::new();
        let factory = registry
            .get(ConnectionPlugin::AWS_SECRETS_MANAGER_CODE)
            .expect("code is registered");
        let err = factory(&[])
            .expect_err("plugin is not in this build")
            .to_string();
        assert!(err.contains("'aws-secrets-manager' feature"), "{err}");
    }

    #[cfg(not(feature = "kms"))]
    #[test]
    fn test_disabled_kms_plugin_names_its_feature() {
        let registry = PluginRegistry::new();
        let factory = registry
            .get(ConnectionPlugin::KMS_ENCRYPTION_CODE)
            .expect("code is registered");
        let err = factory(&[])
            .expect_err("plugin is not in this build")
            .to_string();
        assert!(err.contains("'kms' feature"), "{err}");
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

        // Every code resolves in every feature permutation, so this expected set
        // carries no cfg. A plugin whose feature is off resolves to a factory that
        // names the feature, so the codes a user sees listed are the complete set
        // rather than a subset of this build.
        let mut expected = vec![
            "auto_read_write_splitting",
            "aws_secrets_manager",
            "bg",
            "connection_lifetime",
            "failover",
            "federated_auth",
            "gdb_failover",
            "iam",
            "initial_connection",
            "kms_encryption",
            "okta",
            "sql_parser",
        ];
        expected.sort();

        assert_eq!(codes, expected);
    }
}
