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

use std::collections::HashSet;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use jiff::{Span, Timestamp};

use crate::authentication::{AwsCredentialsProviderHandler, DefaultAwsCredentialsHandler};
use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::driver_dialect::DriverDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostSpec, HostSpecBuilder};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin::OpenFunc;
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::iam::gdb_region::{self, GlobalClusterLookup, RdsGlobalClusterLookup};
use crate::plugins::iam::iam_auth_utils;
use crate::plugins::iam::iam_token_utility::generate_rds_iam_token;
pub use crate::plugins::iam::properties::{
    IAM_ACCESS_TOKEN_PROPERTY_NAME, IAM_DEFAULT_PORT, IAM_EXPIRATION, IAM_HOST, IAM_REGION,
};
use crate::plugins::token_info::TokenInfo;
use crate::properties::Properties;
use crate::property_definition::AWS_PROFILE;
use crate::rds_utils::{self, RdsUrlType};

use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};

pub(crate) const DEFAULT_TOKEN_EXPIRATION_SEC: i64 = 870;
pub(crate) const MAX_TOKEN_EXPIRATION_SEC: i64 = 86_400;
/// Refresh reused credentials this long before they expire.
const CREDENTIALS_REFRESH_MARGIN: Duration = Duration::from_secs(300);

// ─── Configuration Properties ───────────────────────────────────────────────

// ─── IamTokenContext ────────────────────────────────────────────────────────

/// Resolved IAM connection parameters needed to generate and cache an auth token.
///
/// These values are derived once (from the connection properties and host spec)
/// in `open_internal`, then reused for token generation and any retry, so they
/// are stored as owned values rather than borrowed slices.
struct IamTokenContext {
    /// Host used to generate the token (may be overridden by `iamHost`).
    host: String,
    /// Port used to generate the token.
    port: u16,
    /// AWS region for SigV4 signing.
    region: String,
    /// Database username the token authenticates.
    username: String,
}

impl IamTokenContext {
    fn cache_key(&self, credentials: &Credentials) -> String {
        IamAuthPlugin::build_cache_key(
            &self.host,
            self.port,
            &self.username,
            &self.region,
            &iam_auth_utils::credentials_identity(credentials),
        )
    }
}

/// Credentials without an expiry are reused until a login failure drops them.
fn is_reusable(credentials: &Credentials) -> bool {
    credentials
        .expiry()
        .is_none_or(|expiry| expiry > SystemTime::now() + CREDENTIALS_REFRESH_MARGIN)
}

// ─── IamAuthPlugin ──────────────────────────────────────────────────────────

/// IAM Authentication Plugin.
///
/// Generates RDS IAM auth tokens and injects them as the database password
/// before the connection is opened. Caches tokens to minimize signing overhead.
///
/// # How it works
///
/// 1. On `open`, resolves the AWS credentials (custom handler or default chain).
/// 2. Builds a cache key from the target host, port, username, region, and a keyed
///    hash of the credentials.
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
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(host_spec, ctx, open_func, &RdsGlobalClusterLookup)
            .await
    }

    async fn force_open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(host_spec, ctx, force_open_func, &RdsGlobalClusterLookup)
            .await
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
    async fn open_internal<D: DriverDialect + 'static, P: ConnectionStringParser>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
        lookup: &impl GlobalClusterLookup,
    ) -> Result<D::Wrapper, PluginError> {
        let storage_service = &ctx.core_services.storage_service;
        let props = ctx.props();
        let host = self.resolve_host(host_spec, &props);
        let dialect_default_port = ctx.plugin_service.dialect().default_port();
        let port = self.resolve_port(host_spec, &props, dialect_default_port);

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

        let region = if let Some(region) = iam_auth_utils::get_iam_region_property(&props) {
            region.to_string()
        } else if rds_utils::identify_rds_type(&host) == RdsUrlType::RdsGlobalWriterCluster {
            // The lookup credentials are requested for the `iamHost` host, the host
            // the token is for. Signing below requests them for the connection host.
            let (region, _) = gdb_region::get_global_writer_region(&host, lookup, || async {
                if host == host_spec.host {
                    return self
                        .resolve_credentials_provider(host_spec, &props, ctx.credentials_handler)
                        .await;
                }
                let iam_host_spec = HostSpecBuilder::new()
                    .copy_from(host_spec)
                    .host(host.as_str())
                    .build()
                    .map_err(PluginError::configuration)?;
                self.resolve_credentials_provider(&iam_host_spec, &props, ctx.credentials_handler)
                    .await
            })
            .await?;
            region
        } else {
            iam_auth_utils::get_region_from_host(&host)?
        };
        let credentials = self
            .resolve_credentials(host_spec, &props, ctx, false)
            .await?;
        let token_ctx = IamTokenContext {
            host,
            port,
            region,
            username,
        };

        let property_name = self.get_token_property_name(&props);

        // Use a cached token when a valid (non-expired) one is available;
        // otherwise generate a fresh one.
        // `is_cached_token` gates the retry: we only retry after a login failure
        // when the token we used came from the cache, since a freshly generated
        // token that fails to log in will not succeed on a second attempt.
        let cached_token = storage_service
            .get_token_info(&token_ctx.cache_key(&credentials), true)
            .filter(|token_info| !token_info.is_expired());

        let is_cached_token = if let Some(token_info) = cached_token {
            log::debug!(
                "[IamAuthPlugin] Using cached IAM token for {}:{}",
                token_ctx.host,
                token_ctx.port
            );
            self.set_token_property(ctx, &property_name, token_info.token());
            true
        } else {
            self.generate_and_cache_token(ctx, &props, &token_ctx, &credentials)
                .await?;
            false
        };

        // Attempt to open the connection with the current token.
        match open_func(host_spec).await {
            Ok(wrapper) => Ok(wrapper),
            Err(error) => {
                log::debug!("[IamAuthPlugin] Connection attempt failed: {error}");

                // Only retry when the failure is a login error AND the token we
                // used was a cached one. Otherwise, propagate the error as-is.
                let is_login_error =
                    ctx.plugin_service.classify_plugin_error(&error) == ErrorCategory::Login;
                if is_login_error {
                    // The reused credentials may have been rotated or revoked.
                    ctx.core_services
                        .default_aws_credentials
                        .remove(&AWS_PROFILE.get_string(&props).map(str::to_string));
                }
                if !is_login_error || !is_cached_token {
                    return Err(error);
                }

                // Login failed with a cached token: regenerate the token and retry once.
                log::debug!(
                    "[IamAuthPlugin] Login failed with cached IAM token for {}:{}. \
                     Generating a new token and retrying.",
                    token_ctx.host,
                    token_ctx.port
                );
                let credentials = self
                    .resolve_credentials(host_spec, &props, ctx, true)
                    .await?;
                self.generate_and_cache_token(ctx, &props, &token_ctx, &credentials)
                    .await?;
                open_func(host_spec).await
            }
        }
    }

    /// Generate a fresh IAM auth token, cache it, and inject it into the properties.
    async fn generate_and_cache_token<D: DriverDialect, P: ConnectionStringParser>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
        props: &Properties,
        token_ctx: &IamTokenContext,
        credentials: &Credentials,
    ) -> Result<(), PluginError> {
        let storage_service = &ctx.core_services.storage_service;

        // Clamped: `CacheMap::put` adds the TTL to `Instant::now()` unchecked, so an
        // unbounded value panics.
        let configured_expiration = IAM_EXPIRATION
            .get_i64(props)
            .unwrap_or(DEFAULT_TOKEN_EXPIRATION_SEC);
        let iam_expiration_secs = configured_expiration.clamp(0, MAX_TOKEN_EXPIRATION_SEC);
        if iam_expiration_secs != configured_expiration {
            log::warn!(
                "[IamAuthPlugin] '{}' of {configured_expiration} is outside \
                 0..={MAX_TOKEN_EXPIRATION_SEC} seconds and was capped at {iam_expiration_secs}.",
                IAM_EXPIRATION.name
            );
        }
        let expiration_duration = Duration::from_secs(iam_expiration_secs as u64);
        // Absolute time at which the token expires: now + iamExpiration seconds.
        let expiration = Timestamp::now()
            .checked_add(Span::new().seconds(iam_expiration_secs))
            .unwrap_or_else(|_| Timestamp::now());

        // Generate a fresh token.
        log::debug!(
            "[IamAuthPlugin] Generating new IAM token for {}:{} region={}",
            token_ctx.host,
            token_ctx.port,
            token_ctx.region
        );

        let token = generate_rds_iam_token(
            &SharedCredentialsProvider::new(credentials.clone()),
            &token_ctx.region,
            &token_ctx.host,
            token_ctx.port,
            &token_ctx.username,
        )
        .await
        .map_err(|e| {
            PluginError::configuration(format!("Failed to generate IAM auth token: {e}"))
        })?;

        // Cache the token.
        storage_service.set_token_info(
            token_ctx.cache_key(credentials),
            TokenInfo::new(token.clone(), expiration),
            expiration_duration,
        );

        let property_name = self.get_token_property_name(props);
        self.set_token_property(ctx, &property_name, &token);
        Ok(())
    }

    /// Inject the token into the shared properties under `property_name` so
    /// downstream plugins use it as the connection password.
    ///
    /// Stored **raw**. Escaping it here would be wrong for any parser whose format
    /// does not percent-decode — the libpq `key=value` form does not — and the
    /// escaped text would be sent as the password. Each parser escapes for its own
    /// format; see [`crate::connection_props`].
    fn set_token_property<D: DriverDialect, P: ConnectionStringParser>(
        &self,
        ctx: &PipelineContext<'_, D, P>,
        property_name: &str,
        token: &str,
    ) {
        ctx.with_props_mut(|p| p.set(property_name, token));
    }

    /// Resolve the host to use for IAM token generation.
    /// Priority: iamHost property > host_spec host.
    fn resolve_host(&self, host_spec: &HostSpec, props: &Properties) -> String {
        iam_auth_utils::get_iam_host(IAM_HOST.get_string(props), host_spec)
    }

    /// Resolve the port to use for token generation.
    /// Priority: iamDefaultPort property > host_spec port > dialect default port.
    fn resolve_port(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
        dialect_default_port: u16,
    ) -> u16 {
        iam_auth_utils::get_iam_port(
            IAM_DEFAULT_PORT.get_i64(props),
            host_spec,
            dialect_default_port,
        )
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
            && let Some(provider) = handler.get_aws_credentials_provider(host_spec, props).await
        {
            return Ok(provider);
        }

        // Fall back to the default credential chain (environment variables,
        // profile, STS web identity, ECS/EKS container role, IMDS), honoring an
        // explicit profile (`awsProfile`) if one is configured.
        DefaultAwsCredentialsHandler
            .get_aws_credentials_provider(host_spec, props)
            .await
            .ok_or_else(|| {
                PluginError::configuration(
                    "No AWS credentials provider available. The default credential chain \
                     did not resolve any credentials. Ensure AWS credentials are configured \
                     (environment variables, ~/.aws/credentials, IMDS, etc.).",
                )
            })
    }

    /// The credentials that sign the token and form its cache key.
    ///
    /// The default chain does not cache, so its credentials are reused per `awsProfile` in the
    /// `App` until shortly before they expire or a login fails, and `refresh` resolves them
    /// again. Resolving the chain on every connect would call IMDS or STS each time and change
    /// the cache key of temporary credentials. A custom handler's credentials are never reused,
    /// because the handler can return a different identity for each connection.
    async fn resolve_credentials<D: DriverDialect, P: ConnectionStringParser>(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        refresh: bool,
    ) -> Result<Credentials, PluginError> {
        let custom = match ctx.credentials_handler {
            Some(handler) => handler.get_aws_credentials_provider(host_spec, props).await,
            None => None,
        };
        let reused = &ctx.core_services.default_aws_credentials;
        let profile = AWS_PROFILE.get_string(props).map(str::to_string);
        if custom.is_none()
            && !refresh
            && let Some(credentials) = reused.get(&profile).map(|entry| entry.clone())
            && is_reusable(&credentials)
        {
            return Ok(credentials);
        }

        let is_default = custom.is_none();
        let provider = match custom {
            Some(provider) => provider,
            None => {
                self.resolve_credentials_provider(host_spec, props, None)
                    .await?
            }
        };
        let credentials = provider.provide_credentials().await.map_err(|e| {
            PluginError::configuration(format!("Failed to load AWS credentials: {e}"))
        })?;
        if is_default {
            reused.insert(profile, credentials.clone());
        }
        Ok(credentials)
    }

    /// Get the property name to set the token on.
    fn get_token_property_name(&self, props: &Properties) -> String {
        IAM_ACCESS_TOKEN_PROPERTY_NAME
            .get_string(props)
            .unwrap_or("password")
            .to_string()
    }

    /// Build the cache key for a token.
    /// Format: `host:port/username/region/identity`, where `identity` comes from
    /// `iam_auth_utils::credentials_identity`.
    pub(crate) fn build_cache_key(
        host: &str,
        port: u16,
        username: &str,
        region: &str,
        identity: &str,
    ) -> String {
        format!("{host}:{port}/{username}/{region}/{identity}")
    }

    /// Clear the token cache. Useful for testing or credential rotation.
    pub fn clear_token_cache(storage_service: &crate::storage::StorageService) {
        storage_service.clear_token_info();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authentication::{AwsCredentialsProviderHandler, FnCredentialsHandler};
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::db_method;
    use crate::driver_dialect::DatabaseFamily;
    use crate::host_info::{HostRole, HostSpec, NO_PORT};
    use crate::pipeline_context::PipelineContext;
    use crate::plugins::iam::gdb_region::tests::FakeLookup;
    use crate::tests::mock::{MockDialect, MockParser, MockWrapper};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use rstest::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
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

    /// Build an `open_func` that records how many times it was called and returns
    /// a fresh `MockWrapper`. The returned counter lets tests assert the func was
    /// (or was not) invoked.
    fn make_open_func() -> (Box<OpenFunc<'static, MockDialect>>, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let calls_clone = calls.clone();
        let func: Box<OpenFunc<'static, MockDialect>> = Box::new(move |_host_spec: &HostSpec| {
            calls_clone.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(MockWrapper::new()) })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<MockWrapper, PluginError>> + Send>,
                >
        });
        (func, calls)
    }

    /// A `PluginError` that classifies as a login error for the Postgres dialect
    /// (SQL state 28000 = invalid authorization).
    fn login_error() -> PluginError {
        PluginError::driver_with_info(
            std::io::Error::other("access denied"),
            crate::errors::plugin_error::ErrorInfo {
                sql_state: Some("28000".to_string()),
                error_code: None,
            },
        )
    }

    /// A `PluginError` that is NOT a login error (a plain configuration error).
    fn non_login_error() -> PluginError {
        PluginError::configuration("some non-login failure")
    }

    /// Build an `open_func` that returns `error` for its first `fail_times` calls,
    /// then returns a `MockWrapper` on subsequent calls. The returned counter
    /// records the total number of invocations.
    fn make_failing_open_func(
        fail_times: u32,
        error: fn() -> PluginError,
    ) -> (Box<OpenFunc<'static, MockDialect>>, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let calls_clone = calls.clone();
        let func: Box<OpenFunc<'static, MockDialect>> = Box::new(move |_host_spec: &HostSpec| {
            let call_number = calls_clone.fetch_add(1, Ordering::Relaxed);
            let should_fail = call_number < fail_times;
            Box::pin(async move {
                if should_fail {
                    Err(error())
                } else {
                    Ok(MockWrapper::new())
                }
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<MockWrapper, PluginError>> + Send>,
                >
        });
        (func, calls)
    }

    fn make_plugin() -> IamAuthPlugin {
        IamAuthPlugin::new()
    }

    fn test_credentials() -> Credentials {
        Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
            None,
            "test-provider",
        )
    }

    fn make_test_credentials_provider() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(test_credentials())
    }

    fn test_cache_key(host: &str, port: u16, username: &str, region: &str) -> String {
        let identity = iam_auth_utils::credentials_identity(&test_credentials());
        IamAuthPlugin::build_cache_key(host, port, username, region, &identity)
    }

    fn make_pipeline_context<'a>(
        props: Properties,
        dialect: &'a MockDialect,
        parser: &'a MockParser,
        holder: &'a PluginServiceHolder<MockDialect>,
        core_services: Arc<CoreServicesContainer>,
        cpm: &'a ConnectionProviderManager<MockDialect>,
        credentials_handler: Option<&'a dyn AwsCredentialsProviderHandler>,
    ) -> PipelineContext<'a, MockDialect, MockParser> {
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

    /// The token must be stored raw, so each parser can escape it for its own
    /// format. Percent-encoding it here instead sends the escaped text as the
    /// password on `aws-tokio-postgres`, whose libpq `key=value` form does not
    /// decode, and double-escapes it on the URL-format parsers, which do.
    #[rstest]
    #[tokio::test]
    async fn set_token_property_stores_the_token_raw() {
        // The shape of an RDS token: a presigned URL, almost entirely characters an
        // encoder would escape.
        const TOKEN: &str = "mydb.cluster-abc.us-east-1.rds.amazonaws.com:5432/?Action=connect\
             &DBUser=dbadmin&X-Amz-Signature=9f8e%2F7d6";

        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::new(CoreServicesContainer::new()),
            &cpm,
            None,
        );

        make_plugin().set_token_property(&ctx, "password", TOKEN);

        assert_eq!(
            ctx.props().get("password"),
            Some(TOKEN),
            "the token was transformed on the way into the property bag"
        );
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

    // A distinctive dialect default port used to verify the fallback branch.
    const TEST_DIALECT_DEFAULT_PORT: u16 = 5432;

    #[rstest]
    fn resolve_port_uses_host_spec_when_port_specified() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 3306);
        let props = Properties::new();
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            3306
        );
    }

    #[rstest]
    fn resolve_port_uses_iam_default_port_property_when_host_has_no_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "5432");
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            5432
        );
    }

    #[rstest]
    fn resolve_port_falls_back_to_dialect_default_port_when_no_property() {
        let plugin = make_plugin();
        // NO_PORT = 0, so falls through all branches and returns the dialect default.
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let props = Properties::new();
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            TEST_DIALECT_DEFAULT_PORT
        );
    }

    #[rstest]
    fn resolve_port_ignores_invalid_iam_default_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "-1"); // Invalid port
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            TEST_DIALECT_DEFAULT_PORT
        );
    }

    #[rstest]
    fn resolve_port_ignores_zero_iam_default_port() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "0"); // Zero is not > 0
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            TEST_DIALECT_DEFAULT_PORT
        );
    }

    #[rstest]
    fn resolve_port_ignores_port_exceeding_u16_max() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", NO_PORT);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "70000"); // > u16::MAX
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            TEST_DIALECT_DEFAULT_PORT
        );
    }

    #[rstest]
    fn resolve_port_prefers_property_over_host_spec() {
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 3306);
        let mut props = Properties::new();
        props.set("iamDefaultPort", "5432");
        // iamDefaultPort takes priority over the host_spec port when both are set.
        assert_eq!(
            plugin.resolve_port(&host_spec, &props, TEST_DIALECT_DEFAULT_PORT),
            5432
        );
    }

    // ─── build_cache_key ────────────────────────────────────────────────────

    #[rstest]
    fn build_cache_key_format() {
        let key = IamAuthPlugin::build_cache_key(
            "myhost.rds.amazonaws.com",
            5432,
            "admin",
            "us-east-1",
            "id",
        );
        assert_eq!(key, "myhost.rds.amazonaws.com:5432/admin/us-east-1/id");
    }

    #[rstest]
    fn build_cache_key_different_inputs_produce_different_keys() {
        let key1 = IamAuthPlugin::build_cache_key("host-a", 3306, "user1", "us-east-1", "id");
        let key2 = IamAuthPlugin::build_cache_key("host-b", 3306, "user1", "us-east-1", "id");
        let key3 = IamAuthPlugin::build_cache_key("host-a", 5432, "user1", "us-east-1", "id");
        let key4 = IamAuthPlugin::build_cache_key("host-a", 3306, "user2", "us-east-1", "id");
        let key5 = IamAuthPlugin::build_cache_key("host-a", 3306, "user1", "eu-west-1", "id");
        let key6 = IamAuthPlugin::build_cache_key("host-a", 3306, "user1", "us-east-1", "id-2");

        assert_ne!(key1, key2);
        assert_ne!(key1, key3);
        assert_ne!(key1, key4);
        assert_ne!(key1, key5);
        assert_ne!(key1, key6);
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
        let core_services = Arc::new(CoreServicesContainer::new());
        let storage = &core_services.storage_service;

        // Put an entry in the cache.
        storage.set_token_info(
            "test-clear-key".to_string(),
            TokenInfo::new("test-token", Timestamp::now()),
            Duration::from_secs(60),
        );
        assert!(storage.get_token_info("test-clear-key", false).is_some());

        IamAuthPlugin::clear_token_cache(storage);
        assert!(storage.get_token_info("test-clear-key", false).is_none());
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
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let core_services = Arc::new(CoreServicesContainer::new());
        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            None,
        );

        let (open_func, open_calls) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("username"));
        // The downstream open should not be reached when auth setup fails.
        assert_eq!(open_calls.load(Ordering::Relaxed), 0);
    }

    /// `CacheMap::put` adds the TTL to `Instant::now()` unchecked, so an unbounded
    /// `iamExpiration` panics rather than erroring. Asserting only `is_ok()` is
    /// enough to make the clamp load-bearing: without it these values panic.
    #[rstest]
    #[case::huge("999999999999")]
    #[case::i64_max("9223372036854775807")]
    #[case::negative("-1")]
    #[tokio::test]
    async fn the_iam_expiration_is_clamped(#[case] expiration: &str) {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "clamped_user");
        props.set("iamRegion", "us-east-1");
        props.set("iamExpiration", expiration);

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        let (open_func, _) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result.is_ok(), "{result:?}");
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_generates_and_caches_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "generates_and_caches_user");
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
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        let (open_func, open_calls) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result.is_ok());
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);

        // Verify the password was set on the context props.
        let updated_props = ctx.props();
        assert!(updated_props.get("password").is_some());
        let password = updated_props.get("password").unwrap();
        assert!(!password.is_empty());

        // Verify the token is cached.
        let cache_key = test_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "generates_and_caches_user",
            "us-east-1",
        );
        let cached = core_services
            .storage_service
            .get_token_info(&cache_key, false);
        assert!(cached.is_some());
    }

    /// Runs `open_internal` against `host` with a fake global cluster lookup,
    /// recording the host each credentials request was made for.
    async fn open_with_lookup(
        host: &str,
        props: Properties,
        lookup: &FakeLookup,
        core_services: Arc<CoreServicesContainer>,
    ) -> (Result<MockWrapper, PluginError>, Vec<String>) {
        let plugin = make_plugin();
        let host_spec = make_host_spec(host, 5432);
        let requested_hosts = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requested_hosts);
        let test_provider = make_test_credentials_provider();
        let handler = FnCredentialsHandler(move |spec: &HostSpec, _: &Properties| {
            recorded.lock().push(spec.host.clone());
            Some(test_provider.clone())
        });

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            core_services,
            &cpm,
            Some(&handler),
        );

        let (open_func, _) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, lookup)
            .await;
        let hosts = requested_hosts.lock().clone();
        (result, hosts)
    }

    const GLOBAL_HOST: &str = "my-global-db.global-abc123.global.rds.amazonaws.com";

    #[cfg(feature = "gdb-auth")]
    #[rstest]
    #[tokio::test]
    async fn a_global_endpoint_signs_for_the_writer_region() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let mut props = Properties::new();
        props.set("user", "global_user");
        let lookup = FakeLookup::writer_in("eu-west-2");

        let (result, hosts) =
            open_with_lookup(GLOBAL_HOST, props, &lookup, Arc::clone(&core_services)).await;

        assert!(result.is_ok());
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
        // Once for the lookup, once for signing.
        assert_eq!(hosts, vec![GLOBAL_HOST, GLOBAL_HOST]);
        let cache_key = test_cache_key(GLOBAL_HOST, 5432, "global_user", "eu-west-2");
        assert!(
            core_services
                .storage_service
                .get_token_info(&cache_key, false)
                .is_some()
        );
    }

    #[cfg(feature = "gdb-auth")]
    /// The lookup credentials are requested for the `iamHost` host and the signing
    /// credentials for the connection host.
    #[rstest]
    #[tokio::test]
    async fn the_lookup_credentials_are_requested_for_the_iam_host() {
        const CONNECTION_HOST: &str = "10.0.0.1";
        let mut props = Properties::new();
        props.set("user", "global_user");
        props.set("iamHost", GLOBAL_HOST);
        let lookup = FakeLookup::writer_in("eu-west-2");

        let (result, hosts) = open_with_lookup(
            CONNECTION_HOST,
            props,
            &lookup,
            Arc::new(CoreServicesContainer::new()),
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(hosts, vec![GLOBAL_HOST, CONNECTION_HOST]);
    }

    #[cfg(feature = "gdb-auth")]
    /// An empty `iamRegion` is not an explicit region, so the lookup still runs.
    #[rstest]
    #[tokio::test]
    async fn an_empty_iam_region_does_not_skip_the_global_lookup() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let mut props = Properties::new();
        props.set("user", "global_user");
        props.set("iamRegion", "");
        let lookup = FakeLookup::writer_in("eu-west-2");

        let (result, _) =
            open_with_lookup(GLOBAL_HOST, props, &lookup, Arc::clone(&core_services)).await;

        assert!(result.is_ok());
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
        let cache_key = test_cache_key(GLOBAL_HOST, 5432, "global_user", "eu-west-2");
        assert!(
            core_services
                .storage_service
                .get_token_info(&cache_key, false)
                .is_some()
        );
    }

    #[rstest]
    #[tokio::test]
    async fn iam_region_skips_the_global_lookup() {
        let mut props = Properties::new();
        props.set("user", "global_user");
        props.set("iamRegion", "us-west-2");
        let lookup = FakeLookup::writer_in("eu-west-2");

        let (result, hosts) = open_with_lookup(
            GLOBAL_HOST,
            props,
            &lookup,
            Arc::new(CoreServicesContainer::new()),
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 0);
        assert_eq!(hosts, vec![GLOBAL_HOST]);
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_uses_cached_token_on_second_call() {
        let core_services = Arc::new(CoreServicesContainer::new());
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
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props.clone(),
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        let (open_func, open_calls) = make_open_func();

        // First call — generates a fresh token.
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result.is_ok());
        assert_eq!(call_count.load(std::sync::atomic::Ordering::Relaxed), 1);
        // Replace the cached token with a sentinel, since a regenerated token can equal the first.
        core_services.storage_service.set_token_info(
            test_cache_key(
                "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
                5432,
                "cache_test_user",
                "us-east-1",
            ),
            TokenInfo::new(
                "sentinel-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        // Second call — the credentials are resolved for the key, and the cached token is reused.
        let result2 = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result2.is_ok());
        assert_eq!(call_count.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(ctx.props().get("password"), Some("sentinel-token"));

        // Both calls delegate downstream regardless of cache hit/miss.
        assert_eq!(open_calls.load(Ordering::Relaxed), 2);
    }

    #[rstest]
    #[tokio::test]
    async fn update_auth_token_uses_custom_token_property_name() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "custom_token_prop_user");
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
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        let (open_func, _open_calls) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;
        assert!(result.is_ok());

        // Verify token was set on the custom property name.
        let updated_props = ctx.props();
        assert!(updated_props.get("authToken").is_some());
        // "password" should NOT be set (we used a custom property name).
        assert!(updated_props.get("password").is_none());
    }

    // ─── retry on login error ───────────────────────────────────────────────

    #[rstest]
    #[tokio::test]
    async fn open_internal_retries_after_login_error_with_cached_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "retry_login_user");
        props.set("iamRegion", "us-east-1");

        // Pre-seed the cache so the plugin uses a cached token on the first attempt.
        let cache_key = test_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "retry_login_user",
            "us-east-1",
        );
        core_services.storage_service.set_token_info(
            cache_key.clone(),
            TokenInfo::new(
                "stale-cached-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        // Fail once with a login error, then succeed on the retry.
        let (open_func, open_calls) = make_failing_open_func(1, login_error);
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;

        assert!(result.is_ok());
        // open_func called twice: initial attempt (login failure) + retry (success).
        assert_eq!(open_calls.load(Ordering::Relaxed), 2);

        // A freshly generated token should have replaced the stale cached one.
        let cached = core_services
            .storage_service
            .get_token_info(&cache_key, false)
            .unwrap();
        assert_ne!(cached.token(), "stale-cached-token");
    }

    #[rstest]
    #[tokio::test]
    async fn a_token_cached_for_another_identity_is_not_used() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let host = "mydb.cluster-abc.us-east-1.rds.amazonaws.com";
        let other = Credentials::new("AKIAOTHER", "other-secret", None, None, "other");
        let other_key = IamAuthPlugin::build_cache_key(
            host,
            5432,
            "shared_user",
            "us-east-1",
            &iam_auth_utils::credentials_identity(&other),
        );
        core_services.storage_service.set_token_info(
            other_key,
            TokenInfo::new(
                "other-identity-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));
        let password = open_once(reuse_props("shared_user"), core_services, Some(&handler))
            .await
            .unwrap();

        assert_ne!(password.as_deref(), Some("other-identity-token"));
    }

    /// Runs `open_internal` once against the test cluster host and returns the injected password.
    async fn open_once(
        props: Properties,
        core_services: Arc<CoreServicesContainer>,
        handler: Option<&dyn AwsCredentialsProviderHandler>,
    ) -> Result<Option<String>, PluginError> {
        open_with(props, core_services, handler, &make_open_func().0).await
    }

    /// `open_once` with the caller's `open_func`.
    async fn open_with(
        props: Properties,
        core_services: Arc<CoreServicesContainer>,
        handler: Option<&dyn AwsCredentialsProviderHandler>,
        open_func: &OpenFunc<'_, MockDialect>,
    ) -> Result<Option<String>, PluginError> {
        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            core_services,
            &cpm,
            handler,
        );
        make_plugin()
            .open_internal(
                &make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432),
                &ctx,
                open_func,
                &RdsGlobalClusterLookup,
            )
            .await?;
        Ok(ctx.props().get("password").map(str::to_string))
    }

    fn reuse_props(user: &str) -> Properties {
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", user);
        props.set("iamRegion", "us-east-1");
        props
    }

    #[rstest]
    #[tokio::test]
    async fn reused_default_chain_credentials_key_the_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let reused = Credentials::new(
            "AKIAREUSED",
            "reused-secret",
            None,
            Some(SystemTime::now() + Duration::from_secs(3600)),
            "reused",
        );
        core_services
            .default_aws_credentials
            .insert(None, reused.clone());

        open_once(reuse_props("reuse_user"), Arc::clone(&core_services), None)
            .await
            .unwrap();

        let key = IamAuthPlugin::build_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "reuse_user",
            "us-east-1",
            &iam_auth_utils::credentials_identity(&reused),
        );
        assert!(
            core_services
                .storage_service
                .get_token_info(&key, false)
                .is_some()
        );
    }

    #[rstest]
    #[case::no_expiry(None, true)]
    #[case::far_from_expiry(Some(3600), true)]
    #[case::near_expiry(Some(60), false)]
    fn credentials_are_reused_until_near_expiry(#[case] secs: Option<u64>, #[case] expected: bool) {
        let expiry = secs.map(|s| SystemTime::now() + Duration::from_secs(s));
        let credentials = Credentials::new("AKIA", "secret", None, expiry, "test");
        assert_eq!(is_reusable(&credentials), expected);
    }

    /// Returns a new access key on every call, like an STS-backed provider.
    #[derive(Debug)]
    struct RotatingProvider(Arc<AtomicU32>);

    impl ProvideCredentials for RotatingProvider {
        fn provide_credentials<'a>(
            &'a self,
        ) -> aws_credential_types::provider::future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            aws_credential_types::provider::future::ProvideCredentials::ready(Ok(Credentials::new(
                format!("ASIA{n}"),
                "secret",
                None,
                None,
                "rotating",
            )))
        }
    }

    #[rstest]
    #[tokio::test]
    async fn a_cache_miss_resolves_the_credentials_once() {
        let calls = Arc::new(AtomicU32::new(0));
        let provider = SharedCredentialsProvider::new(RotatingProvider(Arc::clone(&calls)));
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(provider.clone()));
        let core_services = Arc::new(CoreServicesContainer::new());

        open_once(
            reuse_props("miss_user"),
            Arc::clone(&core_services),
            Some(&handler),
        )
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let key = IamAuthPlugin::build_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "miss_user",
            "us-east-1",
            &iam_auth_utils::credentials_identity(&Credentials::new(
                "ASIA0", "secret", None, None, "rotating",
            )),
        );
        assert!(
            core_services
                .storage_service
                .get_token_info(&key, false)
                .is_some()
        );
    }

    fn key_for(user: &str, credentials: &Credentials) -> String {
        IamAuthPlugin::build_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            user,
            "us-east-1",
            &iam_auth_utils::credentials_identity(credentials),
        )
    }

    fn rotating(n: u32) -> Credentials {
        Credentials::new(format!("ASIA{n}"), "secret", None, None, "rotating")
    }

    fn expiring_in(akid: &str, secs: u64) -> Credentials {
        let expiry = SystemTime::now() + Duration::from_secs(secs);
        Credentials::new(akid, "secret", None, Some(expiry), "test")
    }

    fn seed_token(core_services: &CoreServicesContainer, key: String, token: &str) {
        core_services.storage_service.set_token_info(
            key,
            TokenInfo::new(
                token,
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );
    }

    fn has_token(core_services: &CoreServicesContainer, key: &str) -> bool {
        core_services
            .storage_service
            .get_token_info(key, false)
            .is_some()
    }

    #[rstest]
    #[tokio::test]
    async fn a_custom_handlers_credentials_are_never_reused() {
        let calls = Arc::new(AtomicU32::new(0));
        let provider = SharedCredentialsProvider::new(RotatingProvider(Arc::clone(&calls)));
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(provider.clone()));
        let core_services = Arc::new(CoreServicesContainer::new());

        for _ in 0..2 {
            open_once(
                reuse_props("handler_user"),
                Arc::clone(&core_services),
                Some(&handler),
            )
            .await
            .unwrap();
        }

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(core_services.default_aws_credentials.is_empty());
        assert!(has_token(
            &core_services,
            &key_for("handler_user", &rotating(1))
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn a_login_retry_caches_the_token_under_the_refreshed_identity() {
        let calls = Arc::new(AtomicU32::new(0));
        let provider = SharedCredentialsProvider::new(RotatingProvider(Arc::clone(&calls)));
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(provider.clone()));
        let core_services = Arc::new(CoreServicesContainer::new());
        seed_token(
            &core_services,
            key_for("retry_user", &rotating(0)),
            "stale-cached-token",
        );

        let (open_func, _) = make_failing_open_func(1, login_error);
        open_with(
            reuse_props("retry_user"),
            Arc::clone(&core_services),
            Some(&handler),
            &open_func,
        )
        .await
        .unwrap();

        let token = core_services
            .storage_service
            .get_token_info(&key_for("retry_user", &rotating(1)), false)
            .expect("token cached under the refreshed identity");
        assert!(token.token().contains("X-Amz-Credential=ASIA1%2F"));
    }

    #[rstest]
    #[tokio::test]
    async fn reused_credentials_are_kept_per_aws_profile() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let profile = expiring_in("AKIAPROFILE", 3600);
        core_services
            .default_aws_credentials
            .insert(None, expiring_in("AKIADEFAULT", 3600));
        core_services
            .default_aws_credentials
            .insert(Some("other".to_string()), profile.clone());
        let mut props = reuse_props("profile_user");
        props.set("awsProfile", "other");

        open_once(props, Arc::clone(&core_services), None)
            .await
            .unwrap();

        assert!(has_token(
            &core_services,
            &key_for("profile_user", &profile)
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn a_custom_handler_is_used_over_reused_default_chain_credentials() {
        let calls = Arc::new(AtomicU32::new(0));
        let provider = SharedCredentialsProvider::new(RotatingProvider(Arc::clone(&calls)));
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(provider.clone()));
        let core_services = Arc::new(CoreServicesContainer::new());
        let reused = expiring_in("AKIAREUSED", 3600);
        core_services
            .default_aws_credentials
            .insert(None, reused.clone());

        open_once(
            reuse_props("override_user"),
            Arc::clone(&core_services),
            Some(&handler),
        )
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(has_token(
            &core_services,
            &key_for("override_user", &rotating(0))
        ));
        assert!(!has_token(
            &core_services,
            &key_for("override_user", &reused)
        ));
    }

    #[rstest]
    #[tokio::test]
    async fn a_login_failure_drops_reused_credentials() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.default_aws_credentials.insert(
            None,
            Credentials::new("AKIASTATIC", "secret", None, None, "test"),
        );
        let mut props = reuse_props("rotated_user");
        props.set("iamExpiration", "0");

        let (open_func, _) = make_failing_open_func(1, login_error);
        let _ = open_with(props, Arc::clone(&core_services), None, &open_func).await;

        assert!(core_services.default_aws_credentials.is_empty());
    }

    // The two tests below reach the default chain. Whether it fails or resolves other
    // credentials, the seeded credentials must not sign a token.

    #[rstest]
    #[tokio::test]
    async fn credentials_near_expiry_are_not_reused() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let near = expiring_in("AKIANEAR", 60);
        core_services
            .default_aws_credentials
            .insert(None, near.clone());

        let _ = open_once(reuse_props("near_user"), Arc::clone(&core_services), None).await;

        assert!(!has_token(&core_services, &key_for("near_user", &near)));
    }

    #[rstest]
    #[tokio::test]
    async fn a_login_retry_does_not_reuse_the_default_chain_credentials() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let reused = expiring_in("AKIAREUSED", 3600);
        core_services
            .default_aws_credentials
            .insert(None, reused.clone());
        let key = key_for("refresh_user", &reused);
        seed_token(&core_services, key.clone(), "stale-cached-token");

        let (open_func, _) = make_failing_open_func(1, login_error);
        let _ = open_with(
            reuse_props("refresh_user"),
            Arc::clone(&core_services),
            None,
            &open_func,
        )
        .await;

        let cached = core_services
            .storage_service
            .get_token_info(&key, false)
            .unwrap();
        assert_eq!(cached.token(), "stale-cached-token");
    }

    #[rstest]
    #[tokio::test]
    async fn open_internal_does_not_retry_on_login_error_with_fresh_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "fresh_token_user");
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
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        // The token is freshly generated (cache empty). A login failure must NOT
        // trigger a retry because the token was not from the cache.
        let (open_func, open_calls) = make_failing_open_func(1, login_error);
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;

        assert!(result.is_err());
        // open_func called exactly once: no retry.
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn open_internal_does_not_retry_on_non_login_error_with_cached_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "non_login_user");
        props.set("iamRegion", "us-east-1");

        // Pre-seed the cache so a cached token is used on the first attempt.
        let cache_key = test_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "non_login_user",
            "us-east-1",
        );
        core_services.storage_service.set_token_info(
            cache_key.clone(),
            TokenInfo::new(
                "cached-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        // A non-login error must be propagated without a retry.
        let (open_func, open_calls) = make_failing_open_func(1, non_login_error);
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;

        assert!(result.is_err());
        // open_func called exactly once: no retry.
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn open_internal_regenerates_expired_cached_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let plugin = make_plugin();
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let mut props = Properties::new();
        props.set("host", "mydb.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("user", "expired_token_user");
        props.set("iamRegion", "us-east-1");

        // Pre-seed the cache with an already-expired token.
        let cache_key = test_cache_key(
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com",
            5432,
            "expired_token_user",
            "us-east-1",
        );
        core_services.storage_service.set_token_info(
            cache_key.clone(),
            TokenInfo::new(
                "expired-cached-token",
                Timestamp::now()
                    .checked_sub(Span::new().seconds(60))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let test_provider = make_test_credentials_provider();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(test_provider.clone()));

        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://mydb:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();

        let ctx = make_pipeline_context(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
            Some(&handler),
        );

        // The cached token is expired, so a fresh token must be generated.
        let (open_func, open_calls) = make_open_func();
        let result = plugin
            .open_internal(&host_spec, &ctx, &open_func, &RdsGlobalClusterLookup)
            .await;

        assert!(result.is_ok());
        // open_func called exactly once (no login failure, so no retry).
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);

        // The expired cached token must have been replaced with a fresh one.
        let cached = core_services
            .storage_service
            .get_token_info(&cache_key, false)
            .unwrap();
        assert_ne!(cached.token(), "expired-cached-token");
        assert!(!cached.is_expired());
    }

    // ─── AwsCredentialsProviderHandler trait tests ───────────────────────────

    #[rstest]
    #[tokio::test]
    async fn default_handler_resolves_from_default_chain() {
        // The default handler now loads the AWS default credential chain. The
        // result depends on the environment (env vars, profile, IMDS, etc.), so
        // we only assert that the async resolution path runs to completion.
        let handler = crate::authentication::DefaultAwsCredentialsHandler;
        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();
        let _result = handler
            .get_aws_credentials_provider(&host_spec, &props)
            .await;
    }

    #[rstest]
    #[tokio::test]
    async fn fn_credentials_handler_returns_custom_provider() {
        let expected = make_test_credentials_provider();
        let expected_clone = expected.clone();
        let handler =
            FnCredentialsHandler(move |_: &HostSpec, _: &Properties| Some(expected_clone.clone()));

        let host_spec = make_host_spec("mydb.cluster-abc.us-east-1.rds.amazonaws.com", 5432);
        let props = Properties::new();
        let result = handler
            .get_aws_credentials_provider(&host_spec, &props)
            .await;
        assert!(result.is_some());
    }

    // ─── Property definition tests ──────────────────────────────────────────

    #[rstest]
    fn iam_expiration_default_is_870() {
        let props = Properties::new();
        assert_eq!(IAM_EXPIRATION.get_i64(&props), Some(870));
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
