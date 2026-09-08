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
#[cfg(any(feature = "federated-auth", feature = "okta"))]
use crate::plugins::federated_auth::SamlAuthPlugin;
#[cfg(feature = "iam")]
use crate::plugins::iam::iam_auth_plugin::IamAuthPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;

pub type PluginFactory = Box<dyn Fn() -> Result<ConnectionPlugin, PluginError> + Send + Sync>;

/// A factory for a plugin whose Cargo feature is not enabled in this build.
///
/// Registered rather than omitted so the plugin code still resolves and the error
/// names the feature to turn on, instead of reporting the code as unknown.
// Not compiled when every gated plugin is in the build, or it would be dead code.
#[cfg(not(all(feature = "federated-auth", feature = "okta")))]
fn feature_gated(code: &'static str, feature: &'static str) -> PluginFactory {
    Box::new(move || {
        Err(PluginError::configuration(format!(
            "The '{code}' plugin is not available: this build was compiled without the \
             '{feature}' feature. Enable it on the wrapper crate your project depends on, \
             not on aws-advanced-rust-driver-wrapper-core (which you need not depend on \
             directly). For example: aws-sqlx-postgres = {{ version = \"...\", \
             features = [\"{feature}\"] }}"
        )))
    })
}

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
            "initialConnection",
            Box::new(|| {
                Ok(ConnectionPlugin::InitialConnectionPlugin(
                    InitialConnectionPlugin::new(),
                ))
            }),
        );
        registry.register(
            "failover",
            Box::new(|| Ok(ConnectionPlugin::FailoverPlugin(FailoverPlugin::new()))),
        );
        #[cfg(feature = "iam")]
        registry.register(
            "iam",
            Box::new(|| Ok(ConnectionPlugin::IamAuthPlugin(IamAuthPlugin::new()))),
        );
        #[cfg(feature = "federated-auth")]
        registry.register(
            "federatedAuth",
            Box::new(|| {
                Ok(ConnectionPlugin::SamlAuthPlugin(
                    SamlAuthPlugin::federated_auth(),
                ))
            }),
        );
        #[cfg(not(feature = "federated-auth"))]
        registry.register(
            "federatedAuth",
            feature_gated("federatedAuth", "federated-auth"),
        );

        #[cfg(feature = "okta")]
        registry.register(
            "okta",
            Box::new(|| Ok(ConnectionPlugin::SamlAuthPlugin(SamlAuthPlugin::okta()))),
        );
        #[cfg(not(feature = "okta"))]
        registry.register("okta", feature_gated("okta", "okta"));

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
        assert!(registry.get("federatedAuth").is_some());
        assert!(registry.get("okta").is_some());
    }

    /// A plugin left out of the build still resolves, and the error says which
    /// feature to enable.
    #[cfg(not(feature = "federated-auth"))]
    #[test]
    fn test_disabled_plugin_names_its_feature() {
        let registry = PluginRegistry::new();
        let factory = registry.get("federatedAuth").expect("code is registered");
        let err = factory()
            .expect_err("plugin is not in this build")
            .to_string();
        assert!(err.contains("federatedAuth"), "{err}");
        assert!(err.contains("'federated-auth' feature"), "{err}");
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
        // `federatedAuth` and `okta` are registered either way — without their
        // feature the code still resolves, to a factory that names the feature.
        #[cfg(feature = "iam")]
        assert_eq!(
            codes,
            vec![
                "failover",
                "federatedAuth",
                "iam",
                "initialConnection",
                "okta"
            ]
        );
        #[cfg(not(feature = "iam"))]
        assert_eq!(
            codes,
            vec!["failover", "federatedAuth", "initialConnection", "okta"]
        );
    }
}
