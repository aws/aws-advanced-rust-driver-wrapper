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

use crate::host_info::host_availability::{
    DEFAULT_HOST_AVAILABILITY_STRATEGY, HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME,
    HOST_AVAILABILITY_STRATEGY_MAX_RETRIES,
};
use crate::host_selector::round_robin::{
    ROUND_ROBIN_DEFAULT_WEIGHT, ROUND_ROBIN_HOST_WEIGHT_PAIRS,
};
use crate::host_selector::weighted_random::WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS;
use crate::monitoring::blue_green::{
    BG_DROP_BLUE_CONNECTIONS, BG_INTERVAL_BASELINE_MS, BG_INTERVAL_HIGH_MS,
    BG_INTERVAL_INCREASED_MS, BG_SWITCHOVER_TIMEOUT_MS,
};
use crate::plugins::blue_green_plugin::{
    BG_CONNECT_TIMEOUT_MS, BG_SKIP_ROUTING_IN_FORCE_CONNECT, BGD_ID,
};
use crate::plugins::federated_auth::properties::{
    APP_ID, DB_USER, HTTP_CLIENT_CONNECT_TIMEOUT, HTTP_CLIENT_SOCKET_TIMEOUT, IAM_IDP_ARN,
    IAM_ROLE_ARN, IAM_TOKEN_EXPIRATION, IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD,
    IDP_PORT, IDP_REQUIRE_HTTPS, IDP_USERNAME, RELAYING_PARTY_ID, SSL_INSECURE,
};
use crate::plugins::iam::properties::{
    IAM_ACCESS_TOKEN_PROPERTY_NAME, IAM_DEFAULT_PORT, IAM_EXPIRATION, IAM_HOST, IAM_REGION,
};
use crate::plugins::initial_connection_plugin::{
    ENDPOINT_SUBSTITUTION_ROLE, INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY,
    OPEN_CONNECTION_RETRY_INTERVAL_MS, OPEN_CONNECTION_RETRY_TIMEOUT_MS,
    VERIFY_OPENED_CONNECTION_ROLE, WAIT_FOR_INITIAL_TOPOLOGY_MS,
};
use crate::plugins::secrets_manager::property_definitions::{
    ENDPOINT, EXPIRATION_SEC, REGION, SECRET_ID, SECRET_PASSWORD, SECRET_USERNAME,
};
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

pub const DIALECT: WrapperProperty = WrapperProperty::new(
    "wrapperDialect",
    None,
    "Dialect code override, bypassing dialect detection",
);

pub const USER: WrapperProperty = WrapperProperty::new("user", None, "Database user name");

pub const PASSWORD: WrapperProperty = WrapperProperty::new("password", None, "Database password");

pub const DATABASE: WrapperProperty = WrapperProperty::new("database", None, "Database name");

pub const HOST: WrapperProperty = WrapperProperty::new("host", None, "Database host");

pub const PORT: WrapperProperty = WrapperProperty::new("port", None, "Database port");

pub const AWS_PROFILE: WrapperProperty = WrapperProperty::new(
    "awsProfile",
    None,
    "Name of the AWS Profile to use for IAM/SecretsManager auth.",
);

/// Wrapper-owned despite naming a MySQL authentication plugin: it is consumed by
/// the sqlx-mysql dialect, not forwarded. See [`ALL_WRAPPER_PROPERTIES`].
pub const ALLOWS_CLEARTEXT_PASSWORD: WrapperProperty = WrapperProperty::new(
    "allowsCleartextPassword",
    Some("false"),
    "Enables mysql_clear_password plugin support. This may also be required for \
     authentication plugins that store token information in the password field. \
     MySQL only.",
);

pub const LOGIN_TIMEOUT: WrapperProperty =
    WrapperProperty::new("loginTimeout", None, "Login timeout in msec");

pub const CONNECT_TIMEOUT: WrapperProperty =
    WrapperProperty::new("connectTimeout", None, "Socket connect timeout in msec");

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

pub const GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS: WrapperProperty = WrapperProperty::new(
    "globalClusterInstanceHostPatterns",
    None,
    "Comma-separated instance DNS patterns for an Aurora Global Database, one per region. \
     Use '?' as a placeholder for instance names, and prefix an entry with its region \
     ('[us-east-1]?.host' or 'us-east-1:?.host') when the region cannot be read from the \
     hostname. Required for Aurora Global Databases.",
);

pub const GDB_ACCESSIBLE_REGIONS: WrapperProperty = WrapperProperty::new(
    "gdbAccessibleRegions",
    None,
    "Comma-separated list of AWS regions the application can reach. When set, topology \
     monitoring only opens connections to Aurora Global Database nodes in these regions, \
     and nodes outside them are left out of the host list that failover and host selection \
     draw from. Leave unset to treat every region as reachable. A node's region is read \
     from its hostname, so this cannot be combined with custom-domain entries in \
     'globalClusterInstanceHostPatterns' — their region is not recoverable from the \
     resulting endpoint, and every node would be treated as unreachable.",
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

/// Every property that is owned by the wrapper and must NOT be forwarded to the
/// underlying driver when building its connection string.
///
/// ⚠️ MAINTENANCE / CODEGEN: this list must stay in sync with every wrapper-owned
/// `WrapperProperty` constant, including the ones declared in plugin modules.
/// Whenever a new wrapper-owned property is added (here, in a plugin module, or by
/// code generation) it MUST also be added to this array; [`is_wrapper_only`] is the
/// only thing the driver crates consult, and a property missing from here leaks
/// into the underlying driver's connection string. A new **secret-valued** property
/// must also go into [`crate::properties::MASKED_PROPERTIES`], or its value renders
/// in full wherever `Properties` is formatted. Do not remove this note; it is the
/// guard against those omissions.
///
/// This list is **unconditional**, including the entries for feature-gated plugins.
/// A build without a plugin's Cargo feature can still be handed that plugin's
/// property names — from a config template, or a connection string carried over from
/// another deployment — and must strip them rather than forward them: the libpq
/// `key=value` form rejects an unknown key outright, and sqlx-postgres logs one at
/// `WARN` with its **value**, which for `idpPassword` is a credential in cleartext.
/// `federated_auth_properties_are_wrapper_only` checks the gated names against the
/// property constants whenever a plugin feature is enabled.
pub const ALL_WRAPPER_PROPERTIES: &[&str] = &[
    PLUGINS.name,
    AUTO_SORT_PLUGIN_ORDER.name,
    PROFILE_NAME.name,
    DIALECT.name,
    LOGIN_TIMEOUT.name,
    CONNECT_TIMEOUT.name,
    TCP_KEEP_ALIVE.name,
    TRANSFER_SESSION_STATE_ON_SWITCH.name,
    RESET_SESSION_STATE_ON_CLOSE.name,
    ROLLBACK_ON_SWITCH.name,
    CLUSTER_ID.name,
    CLUSTER_INSTANCE_HOST_PATTERN.name,
    GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS.name,
    GDB_ACCESSIBLE_REGIONS.name,
    CLUSTER_TOPOLOGY_REFRESH_RATE_MS.name,
    CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS.name,
    // IAM plugin
    IAM_HOST.name,
    IAM_DEFAULT_PORT.name,
    IAM_REGION.name,
    IAM_EXPIRATION.name,
    IAM_ACCESS_TOKEN_PROPERTY_NAME.name,
    AWS_PROFILE.name,
    ALLOWS_CLEARTEXT_PASSWORD.name,
    SECRET_ID.name,
    REGION.name,
    ENDPOINT.name,
    SECRET_USERNAME.name,
    SECRET_PASSWORD.name,
    EXPIRATION_SEC.name,
    // SAML federated auth plugins
    IDP_ENDPOINT.name,
    IDP_USERNAME.name,
    IDP_PASSWORD.name,
    IAM_ROLE_ARN.name,
    IAM_IDP_ARN.name,
    IAM_TOKEN_EXPIRATION.name,
    DB_USER.name,
    HTTP_CLIENT_SOCKET_TIMEOUT.name,
    HTTP_CLIENT_CONNECT_TIMEOUT.name,
    SSL_INSECURE.name,
    IDP_REQUIRE_HTTPS.name,
    IDP_ALLOWED_REDIRECT_HOSTS.name,
    IDP_PORT.name,
    RELAYING_PARTY_ID.name,
    APP_ID.name,
    // Host-selector strategy config (defined in host_selector/).
    ROUND_ROBIN_HOST_WEIGHT_PAIRS.name,
    ROUND_ROBIN_DEFAULT_WEIGHT.name,
    WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS.name,
    // Host-availability strategy config (defined in host_info/host_availability.rs).
    DEFAULT_HOST_AVAILABILITY_STRATEGY.name,
    HOST_AVAILABILITY_STRATEGY_MAX_RETRIES.name,
    HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME.name,
    // Blue/Green Deployment config (defined in plugins/ and monitoring/blue_green/).
    BGD_ID.name,
    BG_CONNECT_TIMEOUT_MS.name,
    BG_INTERVAL_BASELINE_MS.name,
    BG_INTERVAL_INCREASED_MS.name,
    BG_INTERVAL_HIGH_MS.name,
    BG_SWITCHOVER_TIMEOUT_MS.name,
    BG_DROP_BLUE_CONNECTIONS.name,
    // Internal routing-bypass signal set on monitor connections; never a driver param.
    BG_SKIP_ROUTING_IN_FORCE_CONNECT,
    // Initial connection strategy plugin config.
    ENDPOINT_SUBSTITUTION_ROLE.name,
    INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY.name,
    VERIFY_OPENED_CONNECTION_ROLE.name,
    OPEN_CONNECTION_RETRY_TIMEOUT_MS.name,
    OPEN_CONNECTION_RETRY_INTERVAL_MS.name,
    WAIT_FOR_INITIAL_TOPOLOGY_MS.name,
];

/// Prefix applied to a topology-monitoring connection's property overrides.
/// `<prefix><prop>` overrides `<prop>` for that connection only; applied in
/// [`crate::host_list_provider::cluster_topology_monitor_impl`].
pub const TOPOLOGY_MONITORING_PREFIX: &str = "topology-monitoring-";

/// Prefix applied to a blue/green-monitoring connection's property overrides.
/// `<prefix><prop>` overrides `<prop>` for that connection only; applied in
/// [`crate::monitoring::blue_green::status_provider`].
pub const BLUE_GREEN_MONITORING_PREFIX: &str = "blue-green-monitoring-";

pub const WRAPPER_PROPERTY_PREFIXES: &[&str] =
    &[TOPOLOGY_MONITORING_PREFIX, BLUE_GREEN_MONITORING_PREFIX];

/// Returns `true` if `name` is a wrapper-owned property that must be stripped
/// before building the underlying driver's connection string.
///
/// The full set is [`ALL_WRAPPER_PROPERTIES`] plus [`WRAPPER_PROPERTY_PREFIXES`].
/// It does **not** vary with the enabled Cargo features — see
/// [`ALL_WRAPPER_PROPERTIES`] for why, and for the rationale on what is included
/// and excluded.
pub fn is_wrapper_only(name: &str) -> bool {
    ALL_WRAPPER_PROPERTIES.contains(&name)
        || WRAPPER_PROPERTY_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_wrapper_only_matches_wrapper_props() {
        assert!(is_wrapper_only(PLUGINS.name));
        assert!(is_wrapper_only("wrapperPlugins"));
        assert!(is_wrapper_only("clusterId"));
        assert!(is_wrapper_only("connectTimeout"));
    }

    #[test]
    fn is_wrapper_only_excludes_driver_keys() {
        // Driver keys handled explicitly by build_url must reach the driver.
        assert!(!is_wrapper_only("host"));
        assert!(!is_wrapper_only("port"));
        assert!(!is_wrapper_only("user"));
        assert!(!is_wrapper_only("password"));
        assert!(!is_wrapper_only("database"));
    }

    #[test]
    fn is_wrapper_only_excludes_real_driver_params() {
        // A legitimate driver parameter must not be misclassified as wrapper-only.
        assert!(!is_wrapper_only("application_name"));
        assert!(!is_wrapper_only("sslmode"));
        assert!(!is_wrapper_only("connect_timeout"));
    }

    /// Curated classification check: every wrapper-owned property that lives in a
    /// module other than this one (host selectors, host availability) must be
    /// present in `ALL_WRAPPER_PROPERTIES`. These were previously omitted, causing
    /// them to leak into driver connection strings. A blanket "every
    /// `WrapperProperty` is wrapper-only" assertion is deliberately NOT used —
    /// HOST/PORT/USER/PASSWORD/DATABASE are also `WrapperProperty` constants but
    /// are driver keys, so classification is curated by hand.
    #[test]
    fn is_wrapper_only_covers_cross_module_wrapper_props() {
        assert!(is_wrapper_only(ROUND_ROBIN_HOST_WEIGHT_PAIRS.name));
        assert!(is_wrapper_only(ROUND_ROBIN_DEFAULT_WEIGHT.name));
        assert!(is_wrapper_only(WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS.name));
        assert!(is_wrapper_only(DEFAULT_HOST_AVAILABILITY_STRATEGY.name));
        assert!(is_wrapper_only(HOST_AVAILABILITY_STRATEGY_MAX_RETRIES.name));
        assert!(is_wrapper_only(
            HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME.name
        ));
    }

    /// Every property the SAML plugins own must be stripped from the driver's
    /// connection string. Enumerated from the property constants rather than from
    /// the name lists, so a constant missing from its list fails here instead of
    /// passing trivially.
    #[cfg(any(feature = "federated-auth", feature = "okta"))]
    #[test]
    fn federated_auth_properties_are_wrapper_only() {
        use crate::plugins::federated_auth::base_saml_auth_plugin as base;

        // Only mutated when a plugin feature is on.
        #[allow(unused_mut)]
        let mut props: Vec<&WrapperProperty> = vec![
            &base::IDP_ENDPOINT,
            &base::IDP_USERNAME,
            &base::IDP_PASSWORD,
            &base::IAM_ROLE_ARN,
            &base::IAM_IDP_ARN,
            &base::IAM_TOKEN_EXPIRATION,
            &base::DB_USER,
            &base::HTTP_CLIENT_SOCKET_TIMEOUT,
            &base::HTTP_CLIENT_CONNECT_TIMEOUT,
            &base::SSL_INSECURE,
            &base::IDP_REQUIRE_HTTPS,
            &base::IDP_ALLOWED_REDIRECT_HOSTS,
        ];

        #[cfg(feature = "federated-auth")]
        {
            use crate::plugins::federated_auth::federated_auth_plugin as fed;
            props.extend([&fed::IDP_PORT, &fed::RELAYING_PARTY_ID]);
        }

        #[cfg(feature = "okta")]
        {
            use crate::plugins::federated_auth::okta_auth_plugin as okta;
            props.push(&okta::APP_ID);
        }

        // Enumerates the property constants, not the list, so a name spelled into
        // `ALL_WRAPPER_PROPERTIES` that no constant matches — or a constant whose
        // name is absent from it — fails here rather than passing trivially.
        for prop in props {
            assert!(
                ALL_WRAPPER_PROPERTIES.contains(&prop.name),
                "{} is missing from ALL_WRAPPER_PROPERTIES",
                prop.name
            );
            assert!(
                is_wrapper_only(prop.name),
                "{} is not wrapper-only",
                prop.name
            );
        }
    }

    /// Every plugin-owned property name is stripped **on every build**, including one
    /// where that plugin's Cargo feature is off.
    /// Otherwise unknown wrapper properties reaching the target driver would cause an error.
    #[test]
    fn iam_properties_are_stripped_without_the_iam_feature() {
        for name in [
            "iamHost",
            "iamDefaultPort",
            "iamRegion",
            "iamExpiration",
            "iamAccessTokenPropertyName",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    /// `allowsCleartextPassword` is wrapper-owned and needs to be passed to the driver dialect.
    /// So it must not be stripped out of the URL.
    #[test]
    fn allows_cleartext_password_is_wrapper_owned_but_readable_from_the_bag() {
        use crate::properties::Properties;

        assert!(is_wrapper_only(ALLOWS_CLEARTEXT_PASSWORD.name));

        let mut props = Properties::new();
        ALLOWS_CLEARTEXT_PASSWORD.set(&mut props, "true");
        assert!(
            ALLOWS_CLEARTEXT_PASSWORD.get_bool(&props),
            "the dialect reads this to enable the cleartext plugin"
        );
    }

    #[test]
    fn secrets_manager_properties_are_stripped_without_the_feature() {
        for name in [
            "secretsManagerSecretId",
            "secretsManagerRegion",
            "secretsManagerEndpoint",
            "secretsManagerSecretUsernameProperty",
            "secretsManagerSecretPasswordProperty",
            "secretsManagerExpirationTimeSec",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    #[test]
    fn saml_properties_are_stripped_without_the_plugin_features() {
        for name in [
            "idpEndpoint",
            "idpUsername",
            "idpPassword",
            "iamRoleArn",
            "iamIdpArn",
            "iamTokenExpiration",
            "dbUser",
            "httpClientSocketTimeout",
            "httpClientConnectTimeout",
            "sslInsecure",
            "idpAllowedRedirectHosts",
            "idpPort",
            "rpIdentifier",
            "appId",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    /// Every property whose value is a secret must be in the `Debug` mask list, or
    /// its value renders in full. A new secret-valued property must be added both
    /// here and to `MASKED_PROPERTIES`.
    #[test]
    fn secret_properties_are_masked() {
        use crate::properties::MASKED_PROPERTIES;

        // Only mutated when a plugin feature is on.
        #[allow(unused_mut)]
        let mut props = vec![&PASSWORD];
        #[cfg(any(feature = "federated-auth", feature = "okta"))]
        props.push(&crate::plugins::federated_auth::base_saml_auth_plugin::IDP_PASSWORD);

        for prop in props {
            assert!(
                MASKED_PROPERTIES.contains(&prop.name),
                "{} is a secret but not in MASKED_PROPERTIES",
                prop.name
            );
        }
    }

    /// Every prefix family is stripped, spelled as **literals**.
    ///
    /// Deliberately not driven from `WRAPPER_PROPERTY_PREFIXES`: a loop over that const
    /// asserts `is_wrapper_only` against its own data, so renaming an entry to a value its
    /// producer does not use would pass while the family leaked. These literals must match
    /// the producers — `cluster_topology_monitor_impl` and `blue_green::status_provider`.
    #[test]
    fn is_wrapper_only_matches_every_monitoring_prefix() {
        for name in [
            "topology-monitoring-connectTimeout",
            "topology-monitoring-anySuffix",
            "blue-green-monitoring-connectTimeout",
            "blue-green-monitoring-anySuffix",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    #[test]
    fn prefix_constants_hold_their_wire_strings() {
        assert_eq!(TOPOLOGY_MONITORING_PREFIX, "topology-monitoring-");
        assert_eq!(BLUE_GREEN_MONITORING_PREFIX, "blue-green-monitoring-");
        assert_eq!(WRAPPER_PROPERTY_PREFIXES.len(), 2);
    }

    #[test]
    fn dialect_override_is_wrapper_only() {
        assert_eq!(DIALECT.name, "wrapperDialect");
        assert!(is_wrapper_only("wrapperDialect"));
    }

    #[test]
    fn the_pre_rename_dialect_spelling_is_deliberately_unsupported() {
        assert!(
            !ALL_WRAPPER_PROPERTIES.contains(&"wrapper_dialect"),
            "a stale spelling should reach the driver and be rejected, not be swallowed"
        );
        assert!(!is_wrapper_only("wrapper_dialect"));
        assert_ne!(DIALECT.name, "wrapper_dialect");
    }

    #[test]
    fn username_is_not_stripped_so_the_driver_still_rejects_it() {
        assert!(!is_wrapper_only("username"));
    }
}
