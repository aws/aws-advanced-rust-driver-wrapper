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

use crate::connection_props::ConnectionStringParser;
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
use crate::properties::Properties;

use super::mock::{MockDialect, MockParser};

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
    let driver_dialect = Arc::new(MockDialect);
    let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
    let plugin_service = PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string());
    let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

    let plugins = builder.get_plugins(
        &props,
        driver_dialect,
        parser,
        &plugin_service,
    )
    .unwrap();

    // initialConnection + failover + DefaultConnectionPlugin = 3
    assert_eq!(plugins.len(), 3);
}

#[test]
fn test_get_plugins_unknown_code_returns_error() {
    let mut props = Properties::new();
    props.set("wrapperPlugins", "nonexistent");
    let driver_dialect = Arc::new(MockDialect);
    let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
    let plugin_service = PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string());
    let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

    let result = builder.get_plugins(
        &props,
        driver_dialect,
        parser,
        &plugin_service,
    );

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("Unknown plugin code"), "Error message was: {}", err_msg);
}

#[test]
fn test_get_plugins_auto_sort_disabled_preserves_order() {
    let mut props = Properties::new();
    props.set("wrapperPlugins", "failover,initialConnection");
    props.set("autoSortWrapperPluginOrder", "false");
    let driver_dialect = Arc::new(MockDialect);
    let parser: Arc<dyn ConnectionStringParser> = Arc::new(MockParser);
    let plugin_service = PluginService::<MockDialect>::new(Properties::new(), "mock://localhost:5432".to_string());
    let builder = ConnectionPluginChainBuilder::<MockDialect>::new();

    let plugins = builder.get_plugins(
        &props,
        driver_dialect,
        parser,
        &plugin_service,
    )
    .unwrap();

    // With auto-sort disabled, order should be: failover, initialConnection, default
    assert_eq!(plugins.len(), 3);
    // Verify order by checking subscribed_methods (all subscribe to "*")
    // The key check is that we get 3 plugins without error when order is "wrong"
    // We can verify the debug output to confirm ordering
    let debug_str = format!("{:?}", plugins[0]);
    assert!(debug_str.contains("FailoverPlugin"), "First plugin should be FailoverPlugin, got: {}", debug_str);
    let debug_str = format!("{:?}", plugins[1]);
    assert!(debug_str.contains("InitialConnectionPlugin"), "Second plugin should be InitialConnectionPlugin, got: {}", debug_str);
}
