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

//! Known wrapper property definitions — mirrors Java's `PropertyDefinition`.
//!
//! Each constant is a `WrapperProperty` that plugins and the wrapper read from
//! a `Properties` bag using typed accessors.

use crate::properties::WrapperProperty;

pub const PLUGINS: WrapperProperty = WrapperProperty::new(
    "wrapperPlugins",
    None,
    "Comma separated list of connection plugin codes",
);

pub const AUTO_SORT_PLUGIN_ORDER: WrapperProperty = WrapperProperty::new(
    "autoSortWrapperPluginOrder",
    Some("true"),
    "Automatically adjust plugin order to prevent misconfiguration",
);

pub const PROFILE_NAME: WrapperProperty = WrapperProperty::new(
    "wrapperProfileName",
    None,
    "Driver configuration profile name",
);

pub const USER: WrapperProperty = WrapperProperty::new("user", None, "Database user name");

pub const PASSWORD: WrapperProperty = WrapperProperty::new("password", None, "Database password");

pub const DATABASE: WrapperProperty = WrapperProperty::new("database", None, "Database name");

pub const HOST: WrapperProperty = WrapperProperty::new("host", None, "Database host");

pub const PORT: WrapperProperty = WrapperProperty::new("port", None, "Database port");

pub const LOGIN_TIMEOUT: WrapperProperty =
    WrapperProperty::new("loginTimeout", None, "Login timeout in msec");

pub const CONNECT_TIMEOUT: WrapperProperty =
    WrapperProperty::new("connectTimeout", None, "Socket connect timeout in msec");

pub const SOCKET_TIMEOUT: WrapperProperty =
    WrapperProperty::new("socketTimeout", None, "Socket timeout in msec");

pub const TCP_KEEP_ALIVE: WrapperProperty = WrapperProperty::with_choices(
    "tcpKeepAlive",
    Some("false"),
    "Enable or disable TCP keep-alive probe",
    &["true", "false"],
);

pub const TRANSFER_SESSION_STATE_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "transferSessionStateOnSwitch",
    Some("true"),
    "Enables session state transfer to a new connection",
    &["true", "false"],
);

pub const RESET_SESSION_STATE_ON_CLOSE: WrapperProperty = WrapperProperty::with_choices(
    "resetSessionStateOnClose",
    Some("true"),
    "Enables resetting connection session state before closing",
    &["true", "false"],
);

pub const ROLLBACK_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "rollbackOnSwitch",
    Some("true"),
    "Enables rollback of in-progress transaction when switching connections",
    &["true", "false"],
);

pub const CLUSTER_ID: WrapperProperty = WrapperProperty::new(
    "clusterId",
    None,
    "A unique identifier for the cluster. Connections with the same cluster id share a topology cache.",
);

pub const CLUSTER_INSTANCE_HOST_PATTERN: WrapperProperty = WrapperProperty::new(
    "clusterInstanceHostPattern",
    None,
    "The cluster instance DNS pattern. Use '?' as a placeholder for instance names.",
);

pub const CLUSTER_TOPOLOGY_REFRESH_RATE_MS: WrapperProperty = WrapperProperty::new(
    "clusterTopologyRefreshRateMs",
    Some("30000"),
    "Cluster topology refresh rate in milliseconds.",
);

pub const CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS: WrapperProperty = WrapperProperty::new(
    "clusterTopologyHighRefreshRateMs",
    Some("100"),
    "Cluster topology high refresh rate in milliseconds.",
);

/// All wrapper-specific property keys that should NOT be passed through to
/// the underlying driver connection string.
const WRAPPER_PROPERTY_KEYS: &[&str] = &[
    PLUGINS.name,
    AUTO_SORT_PLUGIN_ORDER.name,
    PROFILE_NAME.name,
    LOGIN_TIMEOUT.name,
    CONNECT_TIMEOUT.name,
    SOCKET_TIMEOUT.name,
    TCP_KEEP_ALIVE.name,
    TRANSFER_SESSION_STATE_ON_SWITCH.name,
    RESET_SESSION_STATE_ON_CLOSE.name,
    ROLLBACK_ON_SWITCH.name,
    CLUSTER_ID.name,
    CLUSTER_INSTANCE_HOST_PATTERN.name,
    CLUSTER_TOPOLOGY_REFRESH_RATE_MS.name,
    CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS.name,
];

/// Returns true if the given key is a wrapper-specific property that should
/// be excluded from driver connection strings.
pub fn is_wrapper_property(key: &str) -> bool {
    WRAPPER_PROPERTY_KEYS.contains(&key) || key.starts_with("topology-monitoring-")
}
