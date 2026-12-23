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

//! Known wrapper property definitions.
//!
//! Each constant is a `WrapperProperty` that plugins and the wrapper read from
//! a `Properties` bag using typed accessors.

use crate::encryption_properties as enc;
use crate::host_info::host_availability::{
    DEFAULT_HOST_AVAILABILITY_STRATEGY, HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME,
    HOST_AVAILABILITY_STRATEGY_MAX_RETRIES,
};
use crate::host_selector::round_robin::{
    ROUND_ROBIN_DEFAULT_WEIGHT, ROUND_ROBIN_HOST_WEIGHT_PAIRS,
};
use crate::host_selector::weighted_random::WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS;
use crate::monitoring::blue_green::{
    BG_DEPLOYMENT_REMOVED_GRACE_MS, BG_DROP_BLUE_CONNECTIONS, BG_INTERVAL_BASELINE_MS,
    BG_INTERVAL_HIGH_MS, BG_INTERVAL_INCREASED_MS, BG_SWITCHOVER_TIMEOUT_MS,
};
use crate::plugins::blue_green_plugin::{
    BG_CONNECT_TIMEOUT_MS, BG_SKIP_ROUTING_IN_FORCE_CONNECT, BGD_ID,
};
use crate::plugins::connection_lifetime_plugin::{
    CONNECTION_LIFETIME_ACTION, CONNECTION_LIFETIME_MS,
};
use crate::plugins::failover::failover_plugin::{
    ENABLE_CONNECT_FAILOVER, FAILOVER_MODE, FAILOVER_READER_HOST_SELECTOR_STRATEGY,
    FAILOVER_TIMEOUT_MS, SKIP_FAILOVER_ON_INTERRUPTED_THREAD,
};
use crate::plugins::federated_auth::properties::{
    APP_ID, DB_USER, HTTP_CLIENT_CONNECT_TIMEOUT, HTTP_CLIENT_SOCKET_TIMEOUT, IAM_IDP_ARN,
    IAM_ROLE_ARN, IAM_TOKEN_EXPIRATION, IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD,
    IDP_PORT, IDP_REQUIRE_HTTPS, IDP_USERNAME, RELAYING_PARTY_ID, SSL_INSECURE,
};
use crate::plugins::gdb::gdb_failover_plugin::{
    ACTIVE_HOME_FAILOVER_MODE, FAILOVER_HOME_REGION, INACTIVE_HOME_FAILOVER_MODE,
};
use crate::plugins::iam::properties::{
    IAM_ACCESS_TOKEN_PROPERTY_NAME, IAM_DEFAULT_PORT, IAM_EXPIRATION, IAM_HOST, IAM_REGION,
};
use crate::plugins::initial_connection_plugin::{
    ENDPOINT_SUBSTITUTION_ROLE, INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE,
    INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY, OPEN_CONNECTION_RETRY_INTERVAL_MS,
    OPEN_CONNECTION_RETRY_TIMEOUT_MS, VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE,
    VERIFY_OPENED_CONNECTION_ROLE, WAIT_FOR_INITIAL_TOPOLOGY_MS,
};
use crate::plugins::read_write_splitting::{
    ALLOW_STATEMENT_RECREATION_ON_CONNECTION_SWITCH, ASSUME_WRITE_TRANSACTION,
    CACHED_READER_KEEP_ALIVE_TIMEOUT_MS, READER_HOST_SELECTOR_STRATEGY,
    VERIFY_INITIAL_CONNECTION_ROLE,
};
use crate::plugins::secrets_manager::property_definitions::{
    ENDPOINT, EXPIRATION_SEC, REGION, SECRET_ID, SECRET_PASSWORD, SECRET_USERNAME,
};
use crate::plugins::stale_dns::aurora_stale_dns_helper::SKIP_INACTIVE_WRITER_CLUSTER_CHECK;
use crate::properties::WrapperProperty;

pub const PLUGINS: WrapperProperty = WrapperProperty::new(
    "wrapper_plugins",
    None,
    "Comma separated list of connection plugin codes",
);

pub const AUTO_SORT_PLUGIN_ORDER: WrapperProperty = WrapperProperty::new(
    "auto_sort_wrapper_plugin_order",
    Some("true"),
    "Automatically adjust plugin order to prevent misconfiguration",
);

pub const PROFILE_NAME: WrapperProperty = WrapperProperty::new(
    "wrapper_profile_name",
    None,
    "Driver configuration profile name",
);

pub const DIALECT: WrapperProperty = WrapperProperty::new(
    "wrapper_dialect",
    None,
    "Dialect code override, bypassing dialect detection",
);

pub const USER: WrapperProperty = WrapperProperty::new("user", None, "Database user name");

pub const PASSWORD: WrapperProperty = WrapperProperty::new("password", None, "Database password");

pub const DATABASE: WrapperProperty = WrapperProperty::new("database", None, "Database name");

pub const HOST: WrapperProperty = WrapperProperty::new("host", None, "Database host");

pub const PORT: WrapperProperty = WrapperProperty::new("port", None, "Database port");

pub const AWS_PROFILE: WrapperProperty = WrapperProperty::new(
    "aws_profile",
    None,
    "Name of the AWS Profile to use for IAM/SecretsManager auth.",
);

/// Wrapper-owned despite naming a MySQL authentication plugin: it is consumed by
/// the sqlx-mysql dialect, not forwarded. See [`ALL_WRAPPER_PROPERTIES`].
pub const ALLOWS_CLEARTEXT_PASSWORD: WrapperProperty = WrapperProperty::new(
    "allows_cleartext_password",
    Some("false"),
    "Enables mysql_clear_password plugin support. This may also be required for \
     authentication plugins that store token information in the password field. \
     MySQL only.",
);

pub const CONNECT_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "connect_timeout",
    None,
    "Connect timeout in msec for every connection the wrapper opens. Unset or 0 \
     disables the timeout. Topology monitors default to 5000 and blue/green status \
     monitors to 10000.",
);
pub const SOCKET_TIMEOUT: WrapperProperty = WrapperProperty::new(
    "socket_timeout",
    None,
    "Socket timeout in msec for each network-bound call and monitor query. A call \
     that exceeds it fails as a connection failure and its connection is closed. \
     Unset or 0 disables the timeout. Topology monitors default to 5000 and \
     blue/green status monitors to 10000.",
);

pub const TRANSFER_SESSION_STATE_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "transfer_session_state_on_switch",
    Some("true"),
    "Enables session state transfer to a new connection",
    &["true", "false"],
);

pub const RESET_SESSION_STATE_ON_CLOSE: WrapperProperty = WrapperProperty::with_choices(
    "reset_session_state_on_close",
    Some("true"),
    "Enables resetting connection session state before closing",
    &["true", "false"],
);

pub const ROLLBACK_ON_SWITCH: WrapperProperty = WrapperProperty::with_choices(
    "rollback_on_switch",
    Some("true"),
    "Enables rollback of in-progress transaction when switching connections",
    &["true", "false"],
);

pub const CLUSTER_ID: WrapperProperty = WrapperProperty::new(
    "cluster_id",
    None,
    "A unique identifier for the cluster. Connections with the same cluster id share a topology cache.",
);

pub const CLUSTER_INSTANCE_HOST_PATTERN: WrapperProperty = WrapperProperty::new(
    "cluster_instance_host_pattern",
    None,
    "The cluster instance DNS pattern. Use '?' as a placeholder for instance names.",
);

pub const GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS: WrapperProperty = WrapperProperty::new(
    "global_cluster_instance_host_patterns",
    None,
    "Comma-separated instance DNS patterns for an Aurora Global Database, one per region. \
     Use '?' as a placeholder for instance names, and prefix an entry with its region \
     ('[us-east-1]?.host' or 'us-east-1:?.host') when the region cannot be read from the \
     hostname. Required for Aurora Global Databases.",
);

pub const GDB_ACCESSIBLE_REGIONS: WrapperProperty = WrapperProperty::new(
    "gdb_accessible_regions",
    None,
    "Comma-separated list of AWS regions the application can reach. When set, topology \
     monitoring only opens connections to Aurora Global Database nodes in these regions, \
     and nodes outside them are left out of the host list that failover and host selection \
     draw from. Leave unset to treat every region as reachable. A node's region is read \
     from its hostname, so this cannot be combined with custom-domain entries in \
     'global_cluster_instance_host_patterns': their region is not recoverable from the \
     resulting endpoint, and every node would be treated as unreachable.",
);

pub const CLUSTER_TOPOLOGY_REFRESH_RATE_MS: WrapperProperty = WrapperProperty::new(
    "cluster_topology_refresh_rate_ms",
    Some("30000"),
    "Cluster topology refresh rate in milliseconds.",
);

pub const CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS: WrapperProperty = WrapperProperty::new(
    "cluster_topology_high_refresh_rate_ms",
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
/// `WARN` with its **value**, which for `idp_password` is a credential in cleartext.
/// `federated_auth_properties_are_wrapper_only` checks the gated names against the
/// property constants whenever a plugin feature is enabled.
pub const ALL_WRAPPER_PROPERTIES: &[&str] = &[
    PLUGINS.name,
    AUTO_SORT_PLUGIN_ORDER.name,
    PROFILE_NAME.name,
    DIALECT.name,
    CONNECT_TIMEOUT.name,
    SOCKET_TIMEOUT.name,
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
    BG_DEPLOYMENT_REMOVED_GRACE_MS.name,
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
    INACTIVE_CLUSTER_WRITER_ENDPOINT_SUBSTITUTION_ROLE.name,
    VERIFY_INACTIVE_CLUSTER_WRITER_ENDPOINT_CONNECTION_TYPE.name,
    // Connection lifetime plugin config.
    CONNECTION_LIFETIME_MS.name,
    CONNECTION_LIFETIME_ACTION.name,
    // Failover plugin config.
    FAILOVER_TIMEOUT_MS.name,
    FAILOVER_MODE.name,
    FAILOVER_READER_HOST_SELECTOR_STRATEGY.name,
    ENABLE_CONNECT_FAILOVER.name,
    SKIP_FAILOVER_ON_INTERRUPTED_THREAD.name,
    // Global database failover plugin config. Shares the failover plugin's timeout
    // and reader-selection strategy, declared above.
    FAILOVER_HOME_REGION.name,
    ACTIVE_HOME_FAILOVER_MODE.name,
    INACTIVE_HOME_FAILOVER_MODE.name,
    // Aurora stale-DNS helper, reached through the failover plugin.
    SKIP_INACTIVE_WRITER_CLUSTER_CHECK.name,
    // Client-side KMS column encryption config. Listed unconditionally: a build
    // without `kms` must still strip these rather than forward them.
    enc::KMS_REGION.name,
    enc::KMS_ENDPOINT.name,
    enc::METADATA_SCHEMA.name,
    enc::METADATA_CACHE_ENABLED.name,
    enc::METADATA_CACHE_EXPIRATION.name,
    enc::METADATA_CACHE_REFRESH_INTERVAL.name,
    enc::DATA_KEY_CACHE_ENABLED.name,
    enc::DATA_KEY_CACHE_MAX_SIZE.name,
    enc::DATA_KEY_CACHE_EXPIRATION.name,
    enc::KEY_MANAGEMENT_MAX_RETRIES.name,
    enc::KEY_MANAGEMENT_RETRY_BACKOFF_BASE.name,
    enc::AUDIT_LOGGING_ENABLED.name,
    enc::WRITE_MAPPING.name,
    enc::RETURN_UNVERIFIED_DATA.name,
    // Read/write splitting plugin config (defined in plugins/read_write_splitting/).
    READER_HOST_SELECTOR_STRATEGY.name,
    VERIFY_INITIAL_CONNECTION_ROLE.name,
    ASSUME_WRITE_TRANSACTION.name,
    CACHED_READER_KEEP_ALIVE_TIMEOUT_MS.name,
    ALLOW_STATEMENT_RECREATION_ON_CONNECTION_SWITCH.name,
];

/// Prefix applied to a topology-monitoring connection's property overrides.
/// `<prefix><prop>` overrides `<prop>` for that connection only; applied in
/// [`crate::host_list_provider::cluster_topology_monitor_impl`].
pub const TOPOLOGY_MONITORING_PREFIX: &str = "topology_monitoring_";

/// Prefix applied to a blue/green-monitoring connection's property overrides.
/// `<prefix><prop>` overrides `<prop>` for that connection only; applied in
/// [`crate::monitoring::blue_green::status_provider`].
pub const BLUE_GREEN_MONITORING_PREFIX: &str = "blue_green_monitoring_";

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
        assert!(is_wrapper_only("wrapper_plugins"));
        assert!(is_wrapper_only("cluster_id"));
        assert!(is_wrapper_only("connect_timeout"));
        assert!(is_wrapper_only("socket_timeout"));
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
        assert!(!is_wrapper_only("tcp_user_timeout"));
    }

    /// `connect_timeout` shares its name with the libpq parameter. The wrapper owns
    /// it and applies it to every connection it opens, so it is never forwarded.
    #[test]
    fn connect_timeout_is_wrapper_owned_not_forwarded() {
        assert_eq!(CONNECT_TIMEOUT.name, "connect_timeout");
        assert!(is_wrapper_only("connect_timeout"));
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
    /// Enumerates the failover constants rather than their name strings, so a
    /// property added to the plugin and not to [`ALL_WRAPPER_PROPERTIES`] fails
    /// here instead of passing trivially. The failure mode this guards is
    /// silent: an unregistered key reaches the target driver, which the libpq
    /// form rejects outright.
    #[test]
    fn failover_properties_are_wrapper_only() {
        use crate::plugins::failover::failover_plugin as fo;
        use crate::plugins::gdb::gdb_failover_plugin as gdb;
        use crate::plugins::stale_dns::aurora_stale_dns_helper as dns;

        let props: Vec<&WrapperProperty> = vec![
            &fo::FAILOVER_TIMEOUT_MS,
            &fo::FAILOVER_MODE,
            &fo::FAILOVER_READER_HOST_SELECTOR_STRATEGY,
            &fo::ENABLE_CONNECT_FAILOVER,
            &fo::SKIP_FAILOVER_ON_INTERRUPTED_THREAD,
            &dns::SKIP_INACTIVE_WRITER_CLUSTER_CHECK,
            &gdb::FAILOVER_HOME_REGION,
            &gdb::ACTIVE_HOME_FAILOVER_MODE,
            &gdb::INACTIVE_HOME_FAILOVER_MODE,
        ];

        for p in props {
            assert!(
                is_wrapper_only(p.name),
                "{} is declared by the failover plugin but is not wrapper-only, so it leaks into \
                 the driver's connection string",
                p.name
            );
        }
    }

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
            "iam_host",
            "iam_default_port",
            "iam_region",
            "iam_expiration",
            "iam_access_token_property_name",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    /// `allows_cleartext_password` is wrapper-owned and needs to be passed to the driver dialect.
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
            "secrets_manager_secret_id",
            "secrets_manager_region",
            "secrets_manager_endpoint",
            "secrets_manager_secret_username_property",
            "secrets_manager_secret_password_property",
            "secrets_manager_expiration_time_sec",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    #[test]
    fn saml_properties_are_stripped_without_the_plugin_features() {
        for name in [
            "idp_endpoint",
            "idp_username",
            "idp_password",
            "iam_role_arn",
            "iam_idp_arn",
            "iam_token_expiration",
            "db_user",
            "http_client_socket_timeout",
            "http_client_connect_timeout",
            "ssl_insecure",
            "idp_allowed_redirect_hosts",
            "idp_port",
            "rp_identifier",
            "app_id",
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
        let mut props = vec![&PASSWORD, &SECRET_ID];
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
            "topology_monitoring_connect_timeout",
            "topology_monitoring_any_suffix",
            "blue_green_monitoring_connect_timeout",
            "blue_green_monitoring_any_suffix",
        ] {
            assert!(is_wrapper_only(name), "{name} would reach the driver");
        }
    }

    #[test]
    fn prefix_constants_hold_their_wire_strings() {
        assert_eq!(TOPOLOGY_MONITORING_PREFIX, "topology_monitoring_");
        assert_eq!(BLUE_GREEN_MONITORING_PREFIX, "blue_green_monitoring_");
        assert_eq!(WRAPPER_PROPERTY_PREFIXES.len(), 2);
    }

    #[test]
    fn dialect_override_is_wrapper_only() {
        assert_eq!(DIALECT.name, "wrapper_dialect");
        assert!(is_wrapper_only("wrapper_dialect"));
    }

    /// Property names are snake_case only. A camelCase spelling is not an alias:
    /// it reaches the driver and is rejected there, rather than being swallowed.
    #[rstest::rstest]
    #[case::dialect("wrapperDialect")]
    #[case::plugins("wrapperPlugins")]
    #[case::cluster_id("clusterId")]
    #[case::connect_timeout("connectTimeout")]
    #[case::secret_id("secretsManagerSecretId")]
    #[case::monitoring_prefix("topology-monitoring-connectTimeout")]
    fn camel_case_spellings_are_deliberately_unsupported(#[case] name: &str) {
        assert!(
            !ALL_WRAPPER_PROPERTIES.contains(&name),
            "{name} should reach the driver and be rejected, not be swallowed"
        );
        assert!(
            !is_wrapper_only(name),
            "{name} is still treated as wrapper-owned"
        );
    }

    #[test]
    fn username_is_not_stripped_so_the_driver_still_rejects_it() {
        assert!(!is_wrapper_only("username"));
    }

    // The tests above only cover properties someone also wrote an assertion for.
    // The scan below covers the rest. Rust has no reflection over `const` items,
    // so reading the sources is the only way to enumerate every declaration.

    /// Keys declared as [`WrapperProperty`] that are driver connection parameters
    /// and must reach the underlying driver.
    ///
    /// Adding an entry forwards that key to the driver.
    const FORWARDED_TO_DRIVER: &[&str] = &["host", "port", "user", "password", "database"];

    /// Floor on how many declarations the scan must find.
    ///
    /// A filesystem walk that matches nothing would pass every assertion below,
    /// so a scan pointed at the wrong directory, or one whose pattern no longer
    /// matches, has to fail here instead. Raising it is optional.
    const MIN_EXPECTED_DECLARATIONS: usize = 55;

    /// This crate's `src`, plus every sibling crate's `src` when the parent
    /// directory is the cargo workspace root.
    ///
    /// Without the workspace check, a standalone build out of a registry cache
    /// would scan whatever other packages share its parent.
    fn property_source_roots() -> Vec<std::path::PathBuf> {
        let crate_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut roots = vec![crate_dir.join("src")];

        let Some(parent) = crate_dir.parent() else {
            return roots;
        };
        let is_workspace_root = std::fs::read_to_string(parent.join("Cargo.toml"))
            .is_ok_and(|toml| toml.contains("[workspace]"));
        if !is_workspace_root {
            return roots;
        }

        let Ok(entries) = std::fs::read_dir(parent) else {
            return roots;
        };
        for entry in entries.flatten() {
            let sibling = entry.path().join("src");
            if sibling != roots[0] && sibling.is_dir() {
                roots.push(sibling);
            }
        }
        roots
    }

    fn rust_files_under(root: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(root) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                // Build output can contain generated sources.
                if path.file_name().is_some_and(|n| n == "target") {
                    continue;
                }
                // An out-of-line `#[cfg(test)]` module, as declared in lib.rs and
                // in monitoring/blue_green/mod.rs. Its own file carries no
                // attribute saying it is test-only, so its fixtures would read as
                // production declarations.
                if path.file_name().is_some_and(|n| n == "tests") {
                    continue;
                }
                rust_files_under(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs")
                && path.file_name().is_some_and(|n| n != "tests.rs")
            {
                out.push(path);
            }
        }
    }

    /// Returns `true` when `attrs` carries a `cfg` that mentions `test`, which
    /// covers `#[cfg(test)]` and nested forms such as
    /// `#[cfg(all(test, feature = "okta"))]`.
    ///
    /// Only a bare `test` ident counts, `#[cfg(feature = "test-utils")]`
    /// won't get matched.
    fn is_cfg_test(attrs: &[syn::Attribute]) -> bool {
        fn mentions_test(tree: &proc_macro2::TokenTree) -> bool {
            match tree {
                proc_macro2::TokenTree::Ident(ident) => ident == "test",
                proc_macro2::TokenTree::Group(group) => group
                    .stream()
                    .into_iter()
                    .any(|inner| mentions_test(&inner)),
                _ => false,
            }
        }

        attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr.meta.require_list().is_ok_and(|list| {
                    list.tokens
                        .clone()
                        .into_iter()
                        .any(|tree| mentions_test(&tree))
                })
        })
    }

    /// `syn` exposes no uniform attribute accessor over these enums, so the
    /// variants that can carry `#[cfg(test)]` are matched out by hand.
    fn item_attrs(item: &syn::Item) -> &[syn::Attribute] {
        match item {
            syn::Item::Const(i) => &i.attrs,
            syn::Item::Enum(i) => &i.attrs,
            syn::Item::ExternCrate(i) => &i.attrs,
            syn::Item::Fn(i) => &i.attrs,
            syn::Item::ForeignMod(i) => &i.attrs,
            syn::Item::Impl(i) => &i.attrs,
            syn::Item::Macro(i) => &i.attrs,
            syn::Item::Mod(i) => &i.attrs,
            syn::Item::Static(i) => &i.attrs,
            syn::Item::Struct(i) => &i.attrs,
            syn::Item::Trait(i) => &i.attrs,
            syn::Item::TraitAlias(i) => &i.attrs,
            syn::Item::Type(i) => &i.attrs,
            syn::Item::Union(i) => &i.attrs,
            syn::Item::Use(i) => &i.attrs,
            _ => &[],
        }
    }

    fn impl_item_attrs(item: &syn::ImplItem) -> &[syn::Attribute] {
        match item {
            syn::ImplItem::Const(i) => &i.attrs,
            syn::ImplItem::Fn(i) => &i.attrs,
            syn::ImplItem::Macro(i) => &i.attrs,
            syn::ImplItem::Type(i) => &i.attrs,
            _ => &[],
        }
    }

    fn trait_item_attrs(item: &syn::TraitItem) -> &[syn::Attribute] {
        match item {
            syn::TraitItem::Const(i) => &i.attrs,
            syn::TraitItem::Fn(i) => &i.attrs,
            syn::TraitItem::Macro(i) => &i.attrs,
            syn::TraitItem::Type(i) => &i.attrs,
            _ => &[],
        }
    }

    struct PropertyScan {
        /// `(key, file)` for every declaration whose name is a string literal.
        declared: Vec<(String, String)>,
        /// Keys that are not string literals and cannot be read at the declaration site.
        opaque: Vec<String>,
    }

    /// Records every `WrapperProperty` constructor call in one parsed file.
    struct PropertyCollector {
        file: String,
        declared: Vec<(String, String)>,
        opaque: Vec<String>,
    }

    impl PropertyCollector {
        /// Matches `WrapperProperty::new` and `WrapperProperty::with_choices`
        fn is_constructor(path: &syn::Path) -> bool {
            let mut segments = path.segments.iter().rev();
            let Some(method) = segments.next() else {
                return false;
            };
            if method.ident != "new" && method.ident != "with_choices" {
                return false;
            }
            segments
                .next()
                .is_some_and(|ty| ty.ident == "WrapperProperty")
        }
    }

    impl<'ast> syn::visit::Visit<'ast> for PropertyCollector {
        fn visit_item(&mut self, item: &'ast syn::Item) {
            if is_cfg_test(item_attrs(item)) {
                return;
            }
            syn::visit::visit_item(self, item);
        }

        fn visit_impl_item(&mut self, item: &'ast syn::ImplItem) {
            if is_cfg_test(impl_item_attrs(item)) {
                return;
            }
            syn::visit::visit_impl_item(self, item);
        }

        fn visit_trait_item(&mut self, item: &'ast syn::TraitItem) {
            if is_cfg_test(trait_item_attrs(item)) {
                return;
            }
            syn::visit::visit_trait_item(self, item);
        }

        fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
            if let syn::Expr::Path(func) = &*call.func
                && Self::is_constructor(&func.path)
            {
                match call.args.first() {
                    Some(syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(key),
                        ..
                    })) => self.declared.push((key.value(), self.file.clone())),
                    _ => self.opaque.push(self.file.clone()),
                }
            }
            syn::visit::visit_expr_call(self, call);
        }
    }

    /// Extracts the key of every `WrapperProperty::new` / `::with_choices`
    /// declaration outside a `#[cfg(test)]` item.
    ///
    /// The sources are parsed rather than matched as text, so a constructor
    /// named in a comment, a doc comment or a string literal is not counted, a
    /// quote inside a char literal or a raw string cannot throw off where an
    /// item ends, and `#[cfg(test)]` is read as an attribute of the item it
    /// annotates instead of as the text preceding the next brace.
    ///
    /// Two limits remain, both inherent to reading sources rather than to
    /// parsing them. A property declared inside a macro body is invisible,
    /// because macros are not expanded, which leaves
    /// `MIN_EXPECTED_DECLARATIONS` as the only backstop. A property whose name
    /// is not a literal is seen but unreadable, and lands in
    /// [`PropertyScan::opaque`]. No declaration is in either shape today.
    fn collect_declared_properties() -> PropertyScan {
        use syn::visit::Visit;

        let mut files = Vec::new();
        for root in property_source_roots() {
            rust_files_under(&root, &mut files);
        }

        let mut scan = PropertyScan {
            declared: Vec::new(),
            opaque: Vec::new(),
        };
        for file in files {
            // A file that cannot be read or parsed is a file that was not
            // scanned, so neither is passed over quietly.
            let raw = std::fs::read_to_string(&file)
                .unwrap_or_else(|err| panic!("cannot read {}: {err}", file.display()));
            let parsed = syn::parse_file(&raw)
                .unwrap_or_else(|err| panic!("cannot parse {}: {err}", file.display()));

            let mut collector = PropertyCollector {
                file: file
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                declared: Vec::new(),
                opaque: Vec::new(),
            };
            collector.visit_file(&parsed);
            scan.declared.append(&mut collector.declared);
            scan.opaque.append(&mut collector.opaque);
        }
        scan
    }

    /// Every `WrapperProperty` declared in the workspace is classified: stripped
    /// before the driver's connection string is built, or listed in
    /// [`FORWARDED_TO_DRIVER`].
    ///
    /// A property added in a plugin module and left out of
    /// [`ALL_WRAPPER_PROPERTIES`] fails here, naming the file that declared it,
    /// rather than reaching the driver at runtime.
    #[test]
    fn every_declared_property_is_classified() {
        let scan = collect_declared_properties();

        assert!(
            scan.opaque.is_empty(),
            "{} declaration(s) name their property with something other than a \
             string literal, so the key cannot be read and the property cannot be \
             classified, in: {}",
            scan.opaque.len(),
            scan.opaque.join(", ")
        );

        assert!(
            scan.declared.len() >= MIN_EXPECTED_DECLARATIONS,
            "found only {} property declarations, expected at least {}. The scan is \
             broken or pointed at the wrong directory, so the check below would \
             pass without reading anything.",
            scan.declared.len(),
            MIN_EXPECTED_DECLARATIONS
        );

        let mut unclassified: Vec<String> = scan
            .declared
            .into_iter()
            .filter(|(key, _)| {
                !is_wrapper_only(key) && !FORWARDED_TO_DRIVER.contains(&key.as_str())
            })
            .map(|(key, file)| format!("  {key}  (declared in {file})"))
            .collect();
        unclassified.sort();
        unclassified.dedup();

        assert!(
            unclassified.is_empty(),
            "{} wrapper property name(s) are classified neither as wrapper-only nor \
             as forwarded to the driver:\n{}\n\n\
             Each is appended to the underlying driver's connection string, where \
             libpq rejects an unknown key outright and sqlx-postgres logs it at WARN \
             with its value.\n\n\
             Fix by either:\n\
             \x20 - adding the constant's `.name` to ALL_WRAPPER_PROPERTIES, and to \
             MASKED_PROPERTIES if its value is a secret, or\n\
             \x20 - adding the key to FORWARDED_TO_DRIVER in this file, if the driver \
             is meant to receive it.",
            unclassified.len(),
            unclassified.join("\n")
        );
    }

    /// The scan reaches declarations in other modules and ignores `#[cfg(test)]`
    /// fixtures.
    ///
    /// Covers the case where the scan still finds enough declarations to clear
    /// [`MIN_EXPECTED_DECLARATIONS`] but has stopped seeing some of them.
    #[test]
    fn property_scan_sees_other_modules_and_skips_test_fixtures() {
        let scan = collect_declared_properties();
        let keys: Vec<&str> = scan.declared.iter().map(|(key, _)| key.as_str()).collect();

        assert!(
            keys.contains(&"bgd_id"),
            "scan missed bgd_id, declared in plugins/blue_green_plugin.rs"
        );
        assert!(
            keys.contains(&"round_robin_host_weight_pairs"),
            "scan missed round_robin_host_weight_pairs, declared in host_selector/round_robin.rs"
        );
        assert!(
            !keys.contains(&"test_prop"),
            "scan picked up test_prop, a #[cfg(test)] fixture in properties.rs"
        );
    }
}
