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

use std::sync::Arc;

use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};
use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
use crate::plugins::plugin_registry::PluginRegistry;
use crate::properties::Properties;

use super::mock::MockDialect;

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
