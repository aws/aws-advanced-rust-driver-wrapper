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
        let host = &host_spec.host;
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

        let region = self.resolve_region(host, &props)?;
        let cache_key = Self::build_cache_key(host, port, &username, &region);

        let cache_ttl = Duration::from_secs(
            IAM_EXPIRATION
                .get_i64(&props)
                .unwrap_or(870)
                .max(0) as u64,
        );

        // Check cache first.
        if let Some(token_info) = TOKEN_CACHE.get(&cache_key, cache_ttl) {
            log::debug!(
                "[IamAuthPlugin] Using cached IAM token for {}:{}",
                host,
                port
            );
            let property_name = self.get_token_property_name(&props);
            ctx.with_props_mut(|p| p.set(&property_name, utf8_percent_encode(&token_info.token, NON_ALPHANUMERIC).to_string()));
            return Ok(());
        }

        // Resolve credentials provider.
        let credentials_provider =
            self.resolve_credentials_provider(host_spec, &props, ctx.credentials_handler)
                .await?;

        // Generate a fresh token.
        log::debug!(
            "[IamAuthPlugin] Generating new IAM token for {}:{} user={} region={}",
            host,
            port,
            username,
            region
        );

        let token = generate_rds_iam_token(&credentials_provider, &region, host, port, &username)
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
        ctx.with_props_mut(|p| p.set(&property_name, utf8_percent_encode(&token, NON_ALPHANUMERIC).to_string()));
        Ok(())
    }

    /// Resolve the port to use for token generation.
    /// Priority: host_spec port > iamDefaultPort property.
    fn resolve_port(&self, host_spec: &HostSpec, props: &Properties) -> u16 {
        if host_spec.is_port_specified() {
            return host_spec.port;
        }

        if let Some(default_port) = IAM_DEFAULT_PORT.get_i64(props) {
            if default_port > 0 && default_port <= u16::MAX as i64 {
                return default_port as u16;
            }
        }

        host_spec.port
    }

    /// Resolve the AWS region for token generation.
    /// Priority: iamRegion property > extracted from hostname.
    fn resolve_region(&self, host: &str, props: &Properties) -> Result<String, PluginError> {
        if let Some(region) = IAM_REGION.get_string(props) {
            if !region.is_empty() {
                return Ok(region.to_string());
            }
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
        if let Some(handler) = credentials_handler {
            if let Some(provider) = handler.get_aws_credentials_provider(host_spec, props) {
                return Ok(provider);
            }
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
