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

//! IAM Authentication Plugin.
//!
//! Intercepts the `open` pipeline to generate an RDS IAM auth token and inject
//! it as the connection password before delegating downstream. Tokens are cached
//! with a sliding TTL to avoid redundant SigV4 signing on every connection.
//!
//! Mirrors the behavior of the AWS Advanced JDBC Wrapper's `IamAuthConnectionPlugin`.

use std::collections::HashSet;
use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;

use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin::OpenFunc;
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::iam::iam_token_utility::generate_rds_iam_token;
use crate::properties::{Properties, WrapperProperty};
use crate::rds_utils;
use crate::storage::SlidingExpirationCache;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

use aws_config::BehaviorVersion;
use aws_credential_types::provider::SharedCredentialsProvider;

// ─── Configuration Properties ───────────────────────────────────────────────

/// Overrides the host that is used to generate the IAM token.
pub const IAM_HOST: WrapperProperty = WrapperProperty::new(
    "iamHost",
    None,
    "Overrides the host that is used to generate the IAM token",
);

/// Overrides the default port for IAM token generation when port is not provided.
pub const IAM_DEFAULT_PORT: WrapperProperty = WrapperProperty::new(
    "iamDefaultPort",
    None,
    "Overrides the default port for IAM token generation when port is not provided",
);

/// Overrides the AWS region used for IAM token generation.
/// If not set, the region is extracted from the RDS hostname.
pub const IAM_REGION: WrapperProperty = WrapperProperty::new(
    "iamRegion",
    None,
    "Overrides the AWS region used for IAM token generation",
);

/// IAM token cache expiration in seconds.
/// Tokens are cached for this duration to avoid re-signing on every connection.
/// Default: 870 seconds (14.5 minutes), leaving a 30-second buffer before the
/// token's hard 15-minute expiry.
pub const IAM_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iamExpiration",
    Some("870"),
    "IAM token cache expiration in seconds",
);

/// IAM auth token expiration in seconds (passed to the RDS signer as `expires_in`).
/// Default: 900 seconds (15 minutes), the maximum allowed by RDS.
pub const IAM_TOKEN_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "iamTokenExpiration",
    Some("900"),
    "IAM auth token expiration in seconds (passed to RDS signer)",
);

/// The property name on which to set the generated token.
/// Default: "password". Change this if your driver uses a different property name
/// for the connection password.
pub const IAM_ACCESS_TOKEN_PROPERTY_NAME: WrapperProperty = WrapperProperty::new(
    "iamAccessTokenPropertyName",
    Some("password"),
    "The property name to set the token on (default: password)",
);

// ─── Token Cache ────────────────────────────────────────────────────────────

/// Cached IAM auth token value.
#[derive(Clone, Debug)]
struct TokenInfo {
    token: String,
}

/// Global token cache shared across all connections.
/// Key format: `<host>:<port>/<username>/<region>`
static TOKEN_CACHE: LazyLock<SlidingExpirationCache<String, TokenInfo>> =
    LazyLock::new(SlidingExpirationCache::new);

// ─── IamAuthPlugin ──────────────────────────────────────────────────────────

/// IAM Authentication Plugin.
///
/// Generates RDS IAM auth tokens and injects them as the database password
/// before the connection is opened. Caches tokens to minimize signing overhead.
///
/// # How it works
///
/// 1. On `open`, resolves the AWS credentials provider (custom handler or default chain).
/// 2. Builds a cache key from the target host, port, username, and region.
/// 3. If a valid cached token exists, reuses it.
/// 4. Otherwise, generates a fresh token via SigV4 presigning.
/// 5. Sets the token on the configured property (default: `password`) using
///    interior mutability on the shared `Properties`.
/// 6. Delegates to the next plugin in the chain.
#[derive(Debug, PartialEq, Eq)]
pub struct IamAuthPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPlugin for IamAuthPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.update_auth_token(host_spec, ctx).await?;
        open_func(host_spec).await
    }

    async fn force_open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.update_auth_token(host_spec, ctx).await?;
        force_open_func(host_spec).await
    }
}

impl Default for IamAuthPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl IamAuthPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]),
        }
    }

    /// Generate or retrieve a cached IAM auth token, then set it on the properties.
    ///
    /// Uses `PipelineContext::with_props_mut` to inject the token as the password
    /// so that downstream plugins (e.g., `DefaultConnectionPlugin`) see it when
    /// building the connection URL.
    async fn update_auth_token<D: DriverDialect, P: ConnectionStringParser>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError> {
        let props = ctx.props();
        let host = self.resolve_host(host_spec, &props);
        let port = self.resolve_port(host_spec, &props);

        let username = props
            .get("user")
            .or_else(|| props.get("username"))
            .unwrap_or("")
            .to_string();

        if username.is_empty() {
            return Err(PluginError::configuration(
                "IAM authentication requires a username. Set the 'user' or 'username' property.",
            ));
        }

        let region = self.resolve_region(&host, &props)?;
        let cache_key = Self::build_cache_key(&host, port, &username, &region);

        let cache_ttl =
            Duration::from_secs(IAM_EXPIRATION.get_i64(&props).unwrap_or(870).max(0) as u64);

        // Check cache first.
        if let Some(token_info) = TOKEN_CACHE.get(&cache_key, cache_ttl) {
            log::debug!(
                "[IamAuthPlugin] Using cached IAM token for {}:{}",
                host,
                port
            );
            let property_name = self.get_token_property_name(&props);
            ctx.with_props_mut(|p| {
                p.set(
                    &property_name,
                    utf8_percent_encode(&token_info.token, NON_ALPHANUMERIC).to_string(),
                )
            });
            return Ok(());
        }

        // Resolve credentials provider.
        let credentials_provider = self
            .resolve_credentials_provider(host_spec, &props, ctx.credentials_handler)
            .await?;

        // Generate a fresh token.
        log::debug!(
            "[IamAuthPlugin] Generating new IAM token for {}:{} user={} region={}",
            host,
            port,
            username,
            region
        );

        let token = generate_rds_iam_token(&credentials_provider, &region, &host, port, &username)
            .await
            .map_err(|e| {
                PluginError::configuration(format!("Failed to generate IAM auth token: {e}"))
            })?;

        // Cache the token.
        TOKEN_CACHE.put(
            cache_key,
            TokenInfo {
                token: token.clone(),
            },
            cache_ttl,
        );

        let property_name = self.get_token_property_name(&props);
        ctx.with_props_mut(|p| {
            p.set(
                &property_name,
                utf8_percent_encode(&token, NON_ALPHANUMERIC).to_string(),
            )
        });
        Ok(())
    }

    /// Resolve the host to use for IAM token generation.
    /// Priority: iamHost property > host_spec host.
    fn resolve_host(&self, host_spec: &HostSpec, props: &Properties) -> String {
        if let Some(iam_host) = IAM_HOST.get_string(props)
            && !iam_host.is_empty()
        {
            return iam_host.to_string();
        }

        host_spec.host.clone()
    }

    /// Resolve the port to use for token generation.
    /// Priority: host_spec port > iamDefaultPort property.
    fn resolve_port(&self, host_spec: &HostSpec, props: &Properties) -> u16 {
        if host_spec.is_port_specified() {
            return host_spec.port;
        }

        if let Some(default_port) = IAM_DEFAULT_PORT.get_i64(props)
            && default_port > 0
            && default_port <= u16::MAX as i64
        {
            return default_port as u16;
        }

        host_spec.port
    }

    /// Resolve the AWS region for token generation.
    /// Priority: iamRegion property > extracted from hostname.
    fn resolve_region(&self, host: &str, props: &Properties) -> Result<String, PluginError> {
        if let Some(region) = IAM_REGION.get_string(props)
            && !region.is_empty()
        {
            return Ok(region.to_string());
        }

        rds_utils::get_rds_region(host).ok_or_else(|| {
            PluginError::configuration(format!(
                "Unable to determine AWS region from hostname '{}'. \
                 Set the '{}' property explicitly.",
                host, IAM_REGION.name
            ))
        })
    }

    /// Resolve the credentials provider to use for signing.
    ///
    /// If the configured handler returns a provider, use it. Otherwise, fall back
    /// to the AWS SDK's default credential chain (environment variables, profile,
    /// IMDS, ECS task role, etc.).
    async fn resolve_credentials_provider(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
        credentials_handler: Option<&dyn AwsCredentialsProviderHandler>,
    ) -> Result<SharedCredentialsProvider, PluginError> {
        // Try the user-supplied handler first.
        if let Some(handler) = credentials_handler
            && let Some(provider) = handler.get_aws_credentials_provider(host_spec, props)
        {
            return Ok(provider);
        }

        // Fall back to the default credential chain.
        let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        config.credentials_provider().ok_or_else(|| {
            PluginError::configuration(
                "No AWS credentials provider available. The default credential chain \
                 did not resolve any credentials. Ensure AWS credentials are configured \
                 (environment variables, ~/.aws/credentials, IMDS, etc.).",
            )
        })
    }

    /// Get the property name to set the token on.
    fn get_token_property_name(&self, props: &Properties) -> String {
        IAM_ACCESS_TOKEN_PROPERTY_NAME
            .get_string(props)
            .unwrap_or("password")
            .to_string()
    }

    /// Build the cache key for a token.
    /// Format: `host:port/username/region`
    fn build_cache_key(host: &str, port: u16, username: &str, region: &str) -> String {
        format!("{}:{}/{}/{}", host, port, username, region)
    }

    /// Clear the global token cache. Useful for testing or credential rotation.
    pub fn clear_token_cache() {
        TOKEN_CACHE.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authentication::{AwsCredentialsProviderHandler, FnCredentialsHandler};
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::get_core_services;
    use crate::db_method;
    use crate::driver_dialect::DatabaseFamily;
    use crate::host_info::{HostRole, HostSpec, NO_PORT};
    use crate::pipeline_context::PipelineContext;
    use crate::tests::mock::{MockDialect, MockParser};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use rstest::*;
    use std::time::Duration;

    // ─── Helpers ────────────────────────────────────────────────────────────

    fn make_host_spec(host: &str, port: u16) -> HostSpec {
        HostSpec::new(
            "instance-1".to_string(),
            host.to_string(),
            port,
            HostRole::Writer,
            100,
        )
    }

    fn make_plugin() -> IamAuthPlugin {
        IamAuthPlugin::new()
    }

    fn make_test_credentials_provider() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
            None,
            "test-provider",
        ))
    }

    fn make_pipeline_context<'a>(
        props: Properties,
        dialect: &'a MockDialect,
        parser: &'a MockParser,
        holder: &'a PluginServiceHolder<MockDialect>,
        cpm: &'a ConnectionProviderManager<MockDialect>,
        credentials_handler: Option<&'a dyn AwsCredentialsProviderHandler>,
    ) -> PipelineContext<'a, MockDialect, MockParser> {
        let core_services = get_core_services();
        PipelineContext::new(
            props,
            dialect,
            parser,
            holder,
            core_services,
            cpm,
            credentials_handler,
        )
    }

    // ─── new() and subscribed_methods() ─────────────────────────────────────

    #[rstest]
    fn new_returns_default_plugin() {
        let plugin = make_plugin();
        assert_eq!(plugin, IamAuthPlugin::default());
    }

    #[rstest]
    fn subscribed_methods_contains_open_and_force_open() {
        let plugin = make_plugin();
        let methods = plugin.subscribed_methods();
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::FORCE_OPEN));
        assert_eq!(methods.len(), 2);
    }

    // ─── resolve_port ───────────────────────────────────────────────────────

    #[rstest]
    fn resolve_port_uses_host_spec_when_port_specified() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 3306);
        let props = Properties::new();
        assert_eq!(plugin.resolve_port(&host_spec, &props), 3306);
    }

    #[rstest]
    fn resolve_port_uses_iam_default_port_property_when_host_has_no_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "5432");
        assert_eq!(plugin.resolve_port(&host_spec, &props), 5432);
    }

    #[rstest]
    fn resolve_port_falls_back_to_host_spec_port_when_no_property() {
        let plugin = make_plugin();
        // NO_PORT = 0, so falls through all branches and returns host_spec.port
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let props = Properties::new();
        assert_eq!(plugin.resolve_port(&host_spec, &props), NO_PORT);
    }

    #[rstest]
    fn resolve_port_ignores_invalid_iam_default_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "-1"); // Invalid port
        assert_eq!(plugin.resolve_port(&host_spec, &props), NO_PORT);
    }

    #[rstest]
    fn resolve_port_ignores_zero_iam_default_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "0"); // Zero is not > 0
        assert_eq!(plugin.resolve_port(&host_spec, &props), NO_PORT);
    }

    #[rstest]
    fn resolve_port_ignores_port_exceeding_u16_max() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "70000"); // > u16::MAX
        assert_eq!(plugin.resolve_port(&host_spec, &props), NO_PORT);
    }

    #[rstest]
    fn resolve_port_prefers_host_spec_over_property() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 3306);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "5432");
        // host_spec has port specified, so property is ignored
        assert_eq!(plugin.resolve_port(&host_spec, &props), 3306);
    }

    // ─── resolve_region ─────────────────────────────────────────────────────

    #[rstest]
    fn resolve_region_uses_iam_region_property() {
        let plugin = make_plugin();
        let mut props = Properties::new();
        props.set("iamRegion", "eu-west-1");
        let result = plugin.resolve_region("some-host.example.com", &props);
        assert_eq!(result.unwrap(), "eu-west-1");
    }

    #[rstest]
    fn resolve_region_extracts_from_rds_hostname() {
        let plugin = make_plugin();
        let props = Properties::new();
        let result =
            plugin.resolve_region("mydb.cluster-abc123.us-east-1.rds.amazonaws.com", &props);
        assert_eq!(result.unwrap(), "us-east-1");
    }

    #[rstest]
    fn resolve_region_ignores_empty_property() {
        let plugin = make_plugin();
        let mut props = Properties::new();
        props.set("iamRegion", "");
        let result = plugin.resolve_region(
            "mydb.cluster-abc123.ap-southeast-2.rds.amazonaws.com",
            &props,
        );
        assert_eq!(result.unwrap(), "ap-southeast-2");
    }

    #[rstest]
    fn resolve_region_errors_for_non_rds_hostname_without_property() {
        let plugin = make_plugin();
        let props = Properties::new();
        let result = plugin.resolve_region("localhost", &props);
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("Unable to determine AWS region"));
        assert!(err_msg.contains("localhost"));
    }

    #[rstest]
    fn resolve_region_property_takes_precedence_over_hostname() {
        let plugin = make_plugin();
        let mut props = Properties::new();
        props.set("iamRegion", "us-west-2");
        // Even though hostname has us-east-1, the property wins
        let result =
            plugin.resolve_region("mydb.cluster-abc123.us-east-1.rds.amazonaws.com", &props);
        assert_eq!(result.unwrap(), "us-west-2");
    }

    // ─── build_cache_key ────────────────────────────────────────────────────

    #[rstest]
    fn build_cache_key_format() {
        let key =
            IamAuthPlugin::build_cache_key("myhost.rds.amazonaws.com", 5432, "admin", "us-east-1");
        assert_eq!(key, "myhost.rds.amazonaws.com:5432/admin/us-east-1");
    }

    #[rstest]
    fn build_cache_key_different_inputs_produce_different_keys() {
        let key1 = IamAuthPlugin::build_cache_key("host-a", 3306, "user1", "us-east-1");
        let key2 = IamAuthPlugin::build_cache_key("host-b", 3306, "user1", "us-east-1");
        let key3 = IamAuthPlugin::build_cache_key("host-a", 5432, "user1", "us-east-1");
        let key4 = IamAuthPlugin::build_cache_key("host-a", 3306, "user2", "us-east-1");
        let key5 = IamAuthPlugin::build_cache_key("host-a", 3306, "user1", "eu-west-1");

        assert_ne!(key1, key2);
        assert_ne!(key1, key3);
        assert_ne!(key1, key4);
        assert_ne!(key1, key5);
    }

    // ─── get_token_property_name ────────────────────────────────────────────

    #[rstest]
    fn get_token_property_name_defaults_to_password() {
        let plugin = make_plugin();
        let props = Properties::new();
        assert_eq!(plugin.get_token_property_name(&props), "password");
    }

    #[rstest]
    fn get_token_property_name_uses_custom_property() {
        let plugin = make_plugin();
        let mut props = Properties::new();
        props.set("iamAccessTokenPropertyName", "authToken");
        assert_eq!(plugin.get_token_property_name(&props), "authToken");
    }

    // ─── clear_token_cache ──────────────────────────────────────────────────

    #[rstest]
    fn clear_token_cache_empties_the_cache() {
        // Put an entry in the cache.
        TOKEN_CACHE.put(
            "test-clear-key".to_string(),
            TokenInfo {
                token: "test-token".to_string(),
            },
            Duration::from_secs(60),
        );
        assert!(
            TOKEN_CACHE
                .get(&"test-clear-key".to_string(), Duration::from_secs(60))
                .is_some()
        );

        IamAuthPlugin::clear_token_cache();
        assert!(
            TOKEN_CACHE
                .get(&"test-clear-key".to_string(), Duration::from_secs(60))
                .is_none()
        );
    }

    // ─── resolve_credentials_provider ───────────────────────────────────────

    #[rstest]
    #[tokio::test]
    async fn resolve_credentials_provider_uses_custom_handler() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();

        let expected_provider = make_test_credentials_provider();
        let expected_clone = expected_provider.clone();

        let handler = FnCredentialsHandler(move |_host: &HostSpec, _props: &Properties| {
            Some(expected_clone.clone())
        });

        let result = plugin
            .resolve_credentials_provider(&host_spec, &props, Some(&handler))
            .await;

        assert!(result.is_ok());
    }

    #[rstest]
    #[tokio::test]
    async fn resolve_credentials_provider_skips_handler_returning_none() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();

        // Handler returns None — should fall back to default chain.
        let handler = FnCredentialsHandler(|_host: &HostSpec, _props: &Properties| None);

        // This will attempt the AWS default credential chain, which may or may
        // not be configured in CI. We just verify it doesn't panic on the
        // handler path.
        let _result = plugin
            .resolve_credentials_provider(&host_spec, &props, Some(&handler))
            .await;
        // Result depends on environment; we're testing that the handler path works.
    }

    #[rstest]
    #[tokio::test]
    async fn resolve_credentials_provider_with_no_handler() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();

        // No handler provided — falls directly to default chain.
        let _result = plugin
            .resolve_credentials_provider(&host_spec, &props, None)
            .await;
    }

    // ─── update_auth_token ──────────────────────────────────────────────────

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_errors_without_username() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        // No user/username set

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(props, &dialect, &parser, &holder, &cpm, None);

        let result = plugin.update_auth_token(&host_spec, &ctx).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("username"));
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_generates_and_caches_token() {
        IamAuthPlugin::clear_token_cache();

        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "iam_user");
        props.set("iamRegion", "us-east-1");

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(props, &dialect, &parser, &holder, &cpm, Some(&handler));

        let result = plugin.update_auth_token(&host_spec, &ctx).await;
        assert!(result.is_ok());

        // Verify the password was set on the context props.
        let updated_props = ctx.props();
        assert!(updated_props.get("password").is_some());
        let password = updated_props.get("password").unwrap();
        assert!(!password.is_empty());

        // Verify the token is cached.
        let cache_key = IamAuthPlugin::build_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "iam_user",
            "us-east-1",
        );
        let cached = TOKEN_CACHE.get(&cache_key, Duration::from_secs(870));
        assert!(cached.is_some());
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_uses_cached_token_on_second_call() {
        IamAuthPlugin::clear_token_cache();

        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "cache_test_user");
        props.set("iamRegion", "us-east-1");

        let test_provider = make_test_credentials_provider();
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let handler = FnCredentialsHandler(move |_: &HostSpec, _: &Properties| {
            call_count_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(test_provider.clone())
        });

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props.clone(),
            &dialect,
            &parser,
            &holder,
            &cpm,
            Some(&handler),
        );

        // First call — generates a fresh token.
        let result = plugin.update_auth_token(&host_spec, &ctx).await;
        assert!(result.is_ok());
        assert_eq!(call_count.load(std::sync::atomic::Ordering::Relaxed), 1);

        // Second call — should use cached token (handler not called again).
        let result2 = plugin.update_auth_token(&host_spec, &ctx).await;
        assert!(result2.is_ok());
        assert_eq!(call_count.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_uses_custom_token_property_name() {
        IamAuthPlugin::clear_token_cache();

        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "iam_user");
        props.set("iamRegion", "us-east-1");
        props.set("iamAccessTokenPropertyName", "authToken");

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(props, &dialect, &parser, &holder, &cpm, Some(&handler));

        let result = plugin.update_auth_token(&host_spec, &ctx).await;
        assert!(result.is_ok());

        // Verify token was set on the custom property name.
        let updated_props = ctx.props();
        assert!(updated_props.get("authToken").is_some());
        // "password" should NOT be set (we used a custom property name).
        assert!(updated_props.get("password").is_none());
    }

    // ─── ConnectionConfig tests ─────────────────────────────────────────────

    #[rstest]
    fn connection_config_default_has_all_none() {
        let config = crate::connection_config::ConnectionConfig::<MockDialect>::new();
        assert!(config.configuration_profile.is_none());
        assert!(config.connection_provider.is_none());
        assert!(config.credentials_handler.is_none());
    }

    #[rstest]
    fn connection_config_with_credentials_handler() {
        let handler = FnCredentialsHandler(|_: &HostSpec, _: &Properties| None);
        let config = crate::connection_config::ConnectionConfig::<MockDialect>::new()
            .with_credentials_handler(handler);
        assert!(config.credentials_handler.is_some());
    }

    // ─── AwsCredentialsProviderHandler trait tests ───────────────────────────

    #[rstest]
    fn default_handler_returns_none() {
        let handler = crate::authentication::DefaultAwsCredentialsHandler;
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();
        let result = handler.get_aws_credentials_provider(&host_spec, &props);
        assert!(result.is_none());
    }

    #[rstest]
    fn fn_credentials_handler_returns_custom_provider() {
        let expected = make_test_credentials_provider();
        let expected_clone = expected.clone();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(expected_clone.clone()));

        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();
        let result = handler.get_aws_credentials_provider(&host_spec, &props);
        assert!(result.is_some());
    }

    // ─── Property definition tests ──────────────────────────────────────────

    #[rstest]
    fn iam_expiration_default_is_870() {
        let props = Properties::new();
        assert_eq!(IAM_EXPIRATION.get_i64(&props), Some(870));
    }

    #[rstest]
    fn iam_token_expiration_default_is_900() {
        let props = Properties::new();
        assert_eq!(IAM_TOKEN_EXPIRATION.get_i64(&props), Some(900));
    }

    #[rstest]
    fn iam_default_port_has_no_default() {
        let props = Properties::new();
        assert_eq!(IAM_DEFAULT_PORT.get_i64(&props), None);
    }

    #[rstest]
    fn iam_region_has_no_default() {
        let props = Properties::new();
        assert_eq!(IAM_REGION.get_string(&props), None);
    }

    #[rstest]
    fn iam_access_token_property_name_default() {
        let props = Properties::new();
        assert_eq!(
            IAM_ACCESS_TOKEN_PROPERTY_NAME.get_string(&props),
            Some("password")
        );
    }

    #[rstest]
    fn iam_expiration_custom_value() {
        let mut props = Properties::new();
        props.set("iamExpiration", "600");
        assert_eq!(IAM_EXPIRATION.get_i64(&props), Some(600));
    }
}
