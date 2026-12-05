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

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use jiff::{Span, Timestamp};

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::driver_dialect::DriverDialect;
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin::OpenFunc;
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
#[cfg(feature = "federated-auth")]
use crate::plugins::federated_auth::adfs_credentials_provider_factory;
use crate::plugins::federated_auth::credentials_provider_factory::CredentialsProviderFactory;
use crate::plugins::federated_auth::http_client_factory::MAX_TIMEOUT_MS;
#[cfg(feature = "okta")]
use crate::plugins::federated_auth::okta_credentials_provider_factory;
use crate::plugins::federated_auth::properties::DEFAULT_HTTP_TIMEOUT_MS;
// Re-exported rather than merely imported: both plugin modules re-export these
// onward, and a private import here would make them unreachable from
// `federated_auth_plugin` and `okta_auth_plugin`.
pub use crate::plugins::federated_auth::properties::{
    DB_USER, HTTP_CLIENT_CONNECT_TIMEOUT, HTTP_CLIENT_SOCKET_TIMEOUT, IAM_IDP_ARN, IAM_ROLE_ARN,
    IAM_TOKEN_EXPIRATION, IDP_ALLOWED_REDIRECT_HOSTS, IDP_ENDPOINT, IDP_PASSWORD,
    IDP_REQUIRE_HTTPS, IDP_USERNAME, SSL_INSECURE,
};
use crate::plugins::federated_auth::saml_utils;
use crate::plugins::iam::gdb_region::{self, GlobalClusterLookup, RdsGlobalClusterLookup};
use crate::plugins::iam::iam_auth_plugin::{
    DEFAULT_TOKEN_EXPIRATION_SEC, IAM_DEFAULT_PORT, IAM_HOST, MAX_TOKEN_EXPIRATION_SEC,
};
use crate::plugins::iam::iam_auth_utils;
use crate::plugins::iam::iam_token_utility::generate_rds_iam_token;
use crate::plugins::token_info::TokenInfo;
use crate::properties::{Properties, WrapperProperty};
use crate::property_definition::{PASSWORD, USER};
use crate::rds_utils::{self, RdsUrlType};
use crate::storage::StorageService;

use aws_credential_types::provider::SharedCredentialsProvider;

// ─── Configuration properties shared by both ADFS and Okta authentication plugins ────────────────

/// The Identity Provider HTTP timeouts, as `(socket, connect)` milliseconds.
pub(crate) fn http_timeouts(plugin_code: &str, props: &Properties) -> (u64, u64) {
    (
        http_timeout_ms(plugin_code, &HTTP_CLIENT_SOCKET_TIMEOUT, props),
        http_timeout_ms(plugin_code, &HTTP_CLIENT_CONNECT_TIMEOUT, props),
    )
}

/// Read one timeout, warning when a set value is replaced by the default or the cap.
fn http_timeout_ms(plugin_code: &str, property: &WrapperProperty, props: &Properties) -> u64 {
    match property.get_i64(props) {
        Some(ms) if ms > MAX_TIMEOUT_MS as i64 => {
            log::warn!(
                "[{plugin_code}] '{}' of {ms} is above {MAX_TIMEOUT_MS} milliseconds and was \
                 capped at {MAX_TIMEOUT_MS}.",
                property.name
            );
            MAX_TIMEOUT_MS
        }
        Some(ms) if ms > 0 => ms as u64,
        _ => {
            log::warn!(
                "[{plugin_code}] '{}' of '{}' is not a positive number of milliseconds. \
                 Using {DEFAULT_HTTP_TIMEOUT_MS}.",
                property.name,
                property.get_string(props).unwrap_or_default()
            );
            DEFAULT_HTTP_TIMEOUT_MS
        }
    }
}

// ─── Cache key ──────────────────────────────────────────────────────────────

pub(crate) struct SamlCacheKeyParts<'a> {
    pub plugin_code: &'a str,
    pub region: &'a str,
    pub host: &'a str,
    pub port: u16,
    pub db_user: &'a str,
    pub idp_endpoint: Option<&'a str>,
    pub idp_username: Option<&'a str>,
    pub idp_password_hash: Option<String>,
    pub iam_role_arn: Option<&'a str>,
    pub iam_idp_arn: Option<&'a str>,
    pub plugin_segments: Vec<Option<&'a str>>,
}

impl SamlCacheKeyParts<'_> {
    /// Build the cache key.
    pub(crate) fn to_cache_key(&self) -> String {
        let port = self.port.to_string();
        let mut key = String::from(self.plugin_code);

        let shared = [
            Some(self.region),
            Some(self.host),
            Some(port.as_str()),
            Some(self.db_user),
            self.idp_endpoint,
            self.idp_username,
            self.idp_password_hash.as_deref(),
            self.iam_role_arn,
            self.iam_idp_arn,
        ];

        for segment in shared
            .into_iter()
            .chain(self.plugin_segments.iter().copied())
        {
            key.push('|');
            match segment {
                Some(value) => key.push_str(&format!("S{}:{}", value.len(), value)),
                None => key.push('N'),
            }
        }

        key
    }
}

/// Resolved token target, derived once and reused by the retry.
struct SamlTokenContext {
    host: String,
    port: u16,
    region: String,
    /// The credentials assumed to look up a global database's region. Reusing them
    /// for the token saves a second IdP login. `None` on every other path.
    credentials: Option<SharedCredentialsProvider>,
    db_user: String,
    cache_key: String,
}

pub(crate) async fn connect_internal<D, P>(
    factory: &dyn CredentialsProviderFactory,
    plugin_code: &'static str,
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
    connect_func: &OpenFunc<'_, D>,
    lookup: &impl GlobalClusterLookup,
) -> Result<D::Wrapper, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser,
{
    // Must not touch `ctx` from inside: the properties lock is not reentrant.
    ctx.with_props_mut(|props| {
        saml_utils::check_idp_credentials_with_fallback(&IDP_USERNAME, &IDP_PASSWORD, props)
    });

    let props = ctx.props();

    let host = iam_auth_utils::get_iam_host(IAM_HOST.get_string(&props), host_spec);
    let port = iam_auth_utils::get_iam_port(
        IAM_DEFAULT_PORT.get_i64(&props),
        host_spec,
        ctx.plugin_service.dialect().default_port(),
    );
    let (region, credentials) =
        if let Some(region) = iam_auth_utils::get_iam_region_property(&props) {
            (region.to_string(), None)
        } else if rds_utils::identify_rds_type(&host) == RdsUrlType::RdsGlobalWriterCluster {
            let (region, credentials) = gdb_region::get_global_writer_region(&host, lookup, || {
                factory.get_aws_credentials_provider(None, &props)
            })
            .await?;
            (region, Some(credentials))
        } else {
            (iam_auth_utils::get_region_from_host(&host)?, None)
        };

    let db_user = DB_USER
        .get_string(&props)
        .filter(|db_user| !db_user.is_empty())
        .ok_or_else(|| {
            PluginError::configuration(format!(
                "The '{}' property is required by the {plugin_code} plugin.",
                DB_USER.name
            ))
        })?
        .to_string();

    let cache_key = SamlCacheKeyParts {
        plugin_code,
        region: &region,
        host: &host,
        port,
        db_user: &db_user,
        idp_endpoint: IDP_ENDPOINT.get_string(&props),
        idp_username: IDP_USERNAME.get_string(&props),
        idp_password_hash: IDP_PASSWORD
            .get_string(&props)
            .map(iam_auth_utils::hash_cache_key_secret),
        iam_role_arn: IAM_ROLE_ARN.get_string(&props),
        iam_idp_arn: IAM_IDP_ARN.get_string(&props),
        plugin_segments: factory.cache_key_segments(&props),
    }
    .to_cache_key();

    let token_ctx = SamlTokenContext {
        host,
        port,
        region,
        credentials,
        db_user,
        cache_key,
    };

    let storage_service = &ctx.core_services.storage_service;
    let cached = storage_service
        .get_token_info(&token_ctx.cache_key, false)
        .filter(|token_info| !token_info.is_expired());

    let is_cached_token = if let Some(token_info) = cached {
        log::debug!(
            "[{plugin_code}] Using cached authentication token for {}:{}",
            token_ctx.host,
            token_ctx.port
        );
        set_password(ctx, token_info.token());
        true
    } else {
        update_authentication_token(factory, plugin_code, ctx, &props, &token_ctx).await?;
        false
    };

    ctx.with_props_mut(|props| USER.set(props, token_ctx.db_user.clone()));

    match connect_func(host_spec).await {
        Ok(wrapper) => Ok(wrapper),
        Err(error) => {
            let is_login_error =
                ctx.plugin_service.classify_plugin_error(&error) == ErrorCategory::Login;
            if !is_login_error || !is_cached_token {
                return Err(error);
            }

            log::debug!(
                "[{plugin_code}] Login failed with the cached authentication token for {}:{}. \
                 Generating a new token and retrying.",
                token_ctx.host,
                token_ctx.port
            );
            update_authentication_token(factory, plugin_code, ctx, &props, &token_ctx).await?;
            connect_func(host_spec).await
        }
    }
}

async fn update_authentication_token<D: DriverDialect, P: ConnectionStringParser>(
    factory: &dyn CredentialsProviderFactory,
    plugin_code: &'static str,
    ctx: &PipelineContext<'_, D, P>,
    props: &Properties,
    token_ctx: &SamlTokenContext,
) -> Result<(), PluginError> {
    // Clamped: the cache adds this to the current instant unchecked.
    let configured_expiration = IAM_TOKEN_EXPIRATION
        .get_i64(props)
        .unwrap_or(DEFAULT_TOKEN_EXPIRATION_SEC);
    let expiration_secs = configured_expiration.clamp(0, MAX_TOKEN_EXPIRATION_SEC);
    if expiration_secs != configured_expiration {
        log::warn!(
            "[{plugin_code}] '{}' of {configured_expiration} is outside \
             0..={MAX_TOKEN_EXPIRATION_SEC} seconds and was capped at {expiration_secs}.",
            IAM_TOKEN_EXPIRATION.name
        );
    }
    let expiration = Timestamp::now()
        .checked_add(Span::new().seconds(expiration_secs))
        .unwrap_or_else(|_| Timestamp::now());

    let credentials_provider = match &token_ctx.credentials {
        Some(credentials) => credentials.clone(),
        None => {
            factory
                .get_aws_credentials_provider(Some(&token_ctx.region), props)
                .await?
        }
    };

    let token = generate_rds_iam_token(
        &credentials_provider,
        &token_ctx.region,
        &token_ctx.host,
        token_ctx.port,
        &token_ctx.db_user,
    )
    .await
    .map_err(|e| {
        PluginError::configuration(format!("Failed to generate an authentication token: {e}"))
    })?;

    log::debug!(
        "[{plugin_code}] Generated new authentication token for {}:{}",
        token_ctx.host,
        token_ctx.port
    );

    ctx.core_services.storage_service.set_token_info(
        token_ctx.cache_key.clone(),
        TokenInfo::new(token.clone(), expiration),
        Duration::from_secs(expiration_secs as u64),
    );

    set_password(ctx, &token);
    Ok(())
}

/// Set the token as the password.
///
/// Stored **raw**. Escaping it here would be wrong for any parser whose format
/// does not percent-decode — the libpq `key=value` form does not — and the escaped
/// text would be sent as the password. Each parser escapes for its own format; see
/// [`crate::connection_props`].
fn set_password<D: DriverDialect, P: ConnectionStringParser>(
    ctx: &PipelineContext<'_, D, P>,
    token: &str,
) {
    ctx.with_props_mut(|props| PASSWORD.set(props, token));
}

/// Clear the cached authentication tokens.
pub fn clear_token_cache(storage_service: &StorageService) {
    storage_service.clear_token_info();
}

/// Which Identity Provider a [`SamlAuthPlugin`] authenticates against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SamlIdp {
    /// Active Directory Federation Services, selected by `wrapperPlugins=federatedAuth`.
    #[cfg(feature = "federated-auth")]
    Adfs,
    /// Okta, selected by `wrapperPlugins=okta`.
    #[cfg(feature = "okta")]
    Okta,
}

impl SamlIdp {
    /// The `wrapperPlugins` code that selects this Identity Provider.
    pub fn plugin_code(self) -> &'static str {
        match self {
            #[cfg(feature = "federated-auth")]
            SamlIdp::Adfs => crate::plugins::federated_auth::federated_auth_plugin::PLUGIN_CODE,
            #[cfg(feature = "okta")]
            SamlIdp::Okta => crate::plugins::federated_auth::okta_auth_plugin::PLUGIN_CODE,
        }
    }

    fn factory(self) -> &'static dyn CredentialsProviderFactory {
        match self {
            #[cfg(feature = "federated-auth")]
            SamlIdp::Adfs => &adfs_credentials_provider_factory::AdfsCredentialsProviderFactory,
            #[cfg(feature = "okta")]
            SamlIdp::Okta => &okta_credentials_provider_factory::OktaCredentialsProviderFactory,
        }
    }
}

/// SAML federated authentication plugin.
#[derive(Debug, PartialEq, Eq)]
pub struct SamlAuthPlugin {
    idp: SamlIdp,
    subscribed_methods: HashSet<&'static str>,
}

impl SamlAuthPlugin {
    pub fn new(idp: SamlIdp) -> Self {
        Self {
            idp,
            subscribed_methods: HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]),
        }
    }

    /// The `federatedAuth` plugin — ADFS.
    #[cfg(feature = "federated-auth")]
    pub fn federated_auth() -> Self {
        Self::new(SamlIdp::Adfs)
    }

    /// The `okta` plugin.
    #[cfg(feature = "okta")]
    pub fn okta() -> Self {
        Self::new(SamlIdp::Okta)
    }

    /// Which Identity Provider this instance authenticates against.
    pub fn idp(&self) -> SamlIdp {
        self.idp
    }

    pub fn clear_token_cache(storage_service: &StorageService) {
        clear_token_cache(storage_service);
    }

    async fn open_internal<D: DriverDialect + 'static, P: ConnectionStringParser>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        connect_internal(
            self.idp.factory(),
            self.idp.plugin_code(),
            host_spec,
            ctx,
            open_func,
            &RdsGlobalClusterLookup,
        )
        .await
    }
}

#[async_trait]
impl ConnectionPluginTrait for SamlAuthPlugin {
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
        self.open_internal(host_spec, ctx, open_func).await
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
        self.open_internal(host_spec, ctx, force_open_func).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::connection_provider::ConnectionProviderManager;
    use crate::core_services_container::CoreServicesContainer;
    use crate::driver_dialect::DatabaseFamily;
    use crate::errors::plugin_error::ErrorInfo;
    use crate::host_info::HostRole;
    use crate::plugins::iam::gdb_region::tests::FakeLookup;
    use crate::tests::mock::{MockDialect, MockParser, MockWrapper};
    use async_trait::async_trait;
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use rstest::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    const TEST_PLUGIN_CODE: &str = "federatedAuth";

    /// What the stub factories contribute to the cache key. `cache_key_for` repeats
    /// it, so a key built without the factory's segments fails the cache assertions.
    const STUB_CACHE_KEY_SEGMENT: &str = "stub-segment";

    /// Stands in for a real Identity Provider exchange, and records how often it
    /// was asked for credentials so a cache hit can be proven.
    struct StubCredentialsProviderFactory {
        calls: Arc<AtomicU32>,
        /// The region of each request, in order.
        regions: parking_lot::Mutex<Vec<Option<String>>>,
    }

    impl StubCredentialsProviderFactory {
        fn new() -> (Self, Arc<AtomicU32>) {
            let calls = Arc::new(AtomicU32::new(0));
            (
                Self {
                    calls: Arc::clone(&calls),
                    regions: parking_lot::Mutex::new(Vec::new()),
                },
                calls,
            )
        }

        fn requested_regions(&self) -> Vec<Option<String>> {
            self.regions.lock().clone()
        }
    }

    #[async_trait]
    impl CredentialsProviderFactory for StubCredentialsProviderFactory {
        async fn get_aws_credentials_provider(
            &self,
            region: Option<&str>,
            _props: &Properties,
        ) -> Result<SharedCredentialsProvider, PluginError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.regions.lock().push(region.map(str::to_string));
            Ok(SharedCredentialsProvider::new(Credentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                None,
                None,
                "test-provider",
            )))
        }

        fn cache_key_segments<'a>(&self, _props: &'a Properties) -> Vec<Option<&'a str>> {
            vec![Some(STUB_CACHE_KEY_SEGMENT)]
        }
    }

    /// A factory that always fails, for the paths that must not reach it.
    struct FailingCredentialsProviderFactory;

    #[async_trait]
    impl CredentialsProviderFactory for FailingCredentialsProviderFactory {
        async fn get_aws_credentials_provider(
            &self,
            _region: Option<&str>,
            _props: &Properties,
        ) -> Result<SharedCredentialsProvider, PluginError> {
            Err(PluginError::configuration(
                "the factory should not be called",
            ))
        }

        fn cache_key_segments<'a>(&self, _props: &'a Properties) -> Vec<Option<&'a str>> {
            vec![Some(STUB_CACHE_KEY_SEGMENT)]
        }
    }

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

    type BoxedOpenFunc = Box<OpenFunc<'static, MockDialect>>;
    type OpenFuture = Pin<Box<dyn Future<Output = Result<MockWrapper, PluginError>> + Send>>;

    fn make_open_func() -> (BoxedOpenFunc, Arc<AtomicU32>) {
        make_failing_open_func(0, non_login_error)
    }

    /// An `open_func` that fails `fail_times` times before succeeding.
    fn make_failing_open_func(
        fail_times: u32,
        error: fn() -> PluginError,
    ) -> (BoxedOpenFunc, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let calls_clone = Arc::clone(&calls);
        let func: BoxedOpenFunc = Box::new(move |_host_spec: &HostSpec| {
            let call_number = calls_clone.fetch_add(1, Ordering::Relaxed);
            let should_fail = call_number < fail_times;
            Box::pin(async move {
                if should_fail {
                    Err(error())
                } else {
                    Ok(MockWrapper::new())
                }
            }) as OpenFuture
        });
        (func, calls)
    }

    /// SQL state 28000 classifies as a login failure for the Postgres dialect.
    fn login_error() -> PluginError {
        PluginError::driver_with_info(
            std::io::Error::other("access denied"),
            ErrorInfo {
                sql_state: Some("28000".to_string()),
                error_code: None,
            },
        )
    }

    fn non_login_error() -> PluginError {
        PluginError::configuration("some non-login failure")
    }

    fn test_props(db_user: &str) -> Properties {
        let mut props = Properties::new();
        props.set("host", "db.cluster-abc.us-east-1.rds.amazonaws.com");
        props.set("iamRegion", "us-east-1");
        props.set("idpEndpoint", "idp.example.com");
        props.set("idpUsername", "federated@example.com");
        props.set("idpPassword", "federated-password");
        if !db_user.is_empty() {
            props.set("dbUser", db_user);
        }
        props
    }

    /// Runs `connect_internal` against the mock driver, returning its result along
    /// with the open-call and factory-call counters.
    async fn run_connect(
        factory: &dyn CredentialsProviderFactory,
        props: Properties,
        core_services: Arc<CoreServicesContainer>,
        open_func: BoxedOpenFunc,
    ) -> Result<MockWrapper, PluginError> {
        run_connect_to(
            "db.cluster-abc.us-east-1.rds.amazonaws.com",
            factory,
            &RdsGlobalClusterLookup,
            props,
            core_services,
            open_func,
        )
        .await
    }

    /// `run_connect` against `host`, with `lookup` answering global endpoint lookups.
    async fn run_connect_to(
        host: &str,
        factory: &dyn CredentialsProviderFactory,
        lookup: &impl GlobalClusterLookup,
        props: Properties,
        core_services: Arc<CoreServicesContainer>,
        open_func: BoxedOpenFunc,
    ) -> Result<MockWrapper, PluginError> {
        let host_spec = make_host_spec(host, 5432);
        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://db:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx =
            PipelineContext::new(props, &dialect, &parser, &holder, core_services, &cpm, None);

        connect_internal(
            factory,
            TEST_PLUGIN_CODE,
            &host_spec,
            &ctx,
            &open_func,
            lookup,
        )
        .await
    }

    /// The token must be stored raw, so each parser can escape it for its own
    /// format. Percent-encoding it here instead sends the escaped text as the
    /// password on `aws-tokio-postgres`, whose libpq `key=value` form does not
    /// decode, and double-escapes it on the URL-format parsers, which do.
    #[rstest]
    #[tokio::test]
    async fn the_token_is_stored_raw() {
        // The shape of an RDS token: a presigned URL, almost entirely characters an
        // encoder would escape.
        const TOKEN: &str = "db.cluster-abc.us-east-1.rds.amazonaws.com:5432/?Action=connect\
             &DBUser=dbadmin&X-Amz-Signature=9f8e%2F7d6";

        let props = test_props("raw_token_user");
        let dialect = MockDialect;
        let parser = MockParser;
        let plugin_service = PluginService::<MockDialect>::new(
            props.clone(),
            "mock://db:5432".to_string(),
            DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let holder = PluginServiceHolder::Full(plugin_service);
        let cpm = ConnectionProviderManager::<MockDialect>::new();
        let ctx = PipelineContext::new(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::new(CoreServicesContainer::new()),
            &cpm,
            None,
        );

        set_password(&ctx, TOKEN);

        assert_eq!(
            ctx.props().get("password"),
            Some(TOKEN),
            "the token was transformed on the way into the property bag"
        );
    }

    /// The cache key `run_connect` will use for `db_user`.
    fn cache_key_for(db_user: &str) -> String {
        SamlCacheKeyParts {
            plugin_code: TEST_PLUGIN_CODE,
            region: "us-east-1",
            host: "db.cluster-abc.us-east-1.rds.amazonaws.com",
            port: 5432,
            db_user,
            idp_endpoint: Some("idp.example.com"),
            idp_username: Some("federated@example.com"),
            idp_password_hash: Some(iam_auth_utils::hash_cache_key_secret("federated-password")),
            iam_role_arn: None,
            iam_idp_arn: None,
            plugin_segments: vec![Some(STUB_CACHE_KEY_SEGMENT)],
        }
        .to_cache_key()
    }

    // ─── http_timeouts ──────────────────────────────────────────────────────

    #[rstest]
    fn http_timeouts_fall_back_to_the_property_defaults() {
        assert_eq!(
            http_timeouts("okta", &Properties::new()),
            (DEFAULT_HTTP_TIMEOUT_MS, DEFAULT_HTTP_TIMEOUT_MS)
        );
    }

    #[rstest]
    fn http_timeouts_read_configured_values() {
        let mut props = Properties::new();
        props.set("httpClientSocketTimeout", "1000");
        props.set("httpClientConnectTimeout", "2000");
        assert_eq!(http_timeouts("okta", &props), (1000, 2000));
    }

    /// A set value that is not a positive number falls back to the default rather
    /// than failing the connection.
    #[rstest]
    #[case::not_a_number("30s")]
    #[case::empty("")]
    #[case::negative("-1")]
    #[case::zero("0")]
    fn an_unusable_timeout_falls_back(#[case] value: &str) {
        let mut props = Properties::new();
        props.set("httpClientSocketTimeout", value);
        props.set("httpClientConnectTimeout", value);
        assert_eq!(
            http_timeouts("okta", &props),
            (DEFAULT_HTTP_TIMEOUT_MS, DEFAULT_HTTP_TIMEOUT_MS)
        );
    }

    #[rstest]
    fn a_timeout_above_the_cap_is_capped() {
        let mut props = Properties::new();
        props.set("httpClientSocketTimeout", "600001");
        props.set("httpClientConnectTimeout", "600000");
        assert_eq!(
            http_timeouts("okta", &props),
            (MAX_TIMEOUT_MS, MAX_TIMEOUT_MS)
        );
    }

    // ─── SamlAuthPlugin ─────────────────────────────────────────────────────

    /// An Identity Provider that exists in whatever feature set is being built, so
    /// the provider-agnostic tests below compile under either single feature.
    #[cfg(feature = "federated-auth")]
    fn any_idp() -> SamlIdp {
        SamlIdp::Adfs
    }
    #[cfg(all(not(feature = "federated-auth"), feature = "okta"))]
    fn any_idp() -> SamlIdp {
        SamlIdp::Okta
    }

    #[rstest]
    fn subscribes_to_open_and_force_open() {
        let plugin = SamlAuthPlugin::new(any_idp());
        let methods = ConnectionPluginTrait::subscribed_methods(&plugin);
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::FORCE_OPEN));
        assert_eq!(methods.len(), 2);
    }

    /// One type serves both codes, so the code must come from the IdP field rather
    /// than being baked in. A constructor wired to the wrong variant fails here.
    #[cfg(feature = "federated-auth")]
    #[rstest]
    fn adfs_carries_the_federated_auth_code() {
        assert_eq!(SamlIdp::Adfs.plugin_code(), "federatedAuth");
        assert_eq!(SamlAuthPlugin::federated_auth().idp(), SamlIdp::Adfs);
        assert_eq!(
            SamlAuthPlugin::federated_auth().idp().plugin_code(),
            "federatedAuth"
        );
    }

    #[cfg(feature = "okta")]
    #[rstest]
    fn okta_carries_the_okta_code() {
        assert_eq!(SamlIdp::Okta.plugin_code(), "okta");
        assert_eq!(SamlAuthPlugin::okta().idp(), SamlIdp::Okta);
        assert_eq!(SamlAuthPlugin::okta().idp().plugin_code(), "okta");
    }

    #[cfg(feature = "okta")]
    #[rstest]
    fn the_wrapped_okta_plugin_reports_the_okta_code() {
        let wrapped = ConnectionPluginEnum::SamlAuthPlugin(SamlAuthPlugin::okta());
        assert_eq!(wrapped.plugin_code(), Some(ConnectionPluginEnum::OKTA_CODE));
    }

    #[cfg(feature = "federated-auth")]
    #[rstest]
    fn the_wrapped_adfs_plugin_reports_the_federated_auth_code() {
        let wrapped = ConnectionPluginEnum::SamlAuthPlugin(SamlAuthPlugin::federated_auth());
        assert_eq!(
            wrapped.plugin_code(),
            Some(ConnectionPluginEnum::FEDERATED_AUTH_CODE)
        );
    }

    /// The open chain filters plugins by value (`Some(*p) != skip`), so two SAML
    /// plugins for different Identity Providers must not compare equal. They did
    /// when each provider had its own field-less type.
    #[cfg(all(feature = "federated-auth", feature = "okta"))]
    #[rstest]
    fn plugins_for_different_idps_are_not_equal() {
        assert_ne!(SamlAuthPlugin::federated_auth(), SamlAuthPlugin::okta());
        assert_eq!(
            SamlAuthPlugin::federated_auth(),
            SamlAuthPlugin::federated_auth()
        );
    }

    /// `Debug` reaches the chain-builder's assertions, so it must name the provider.
    #[rstest]
    fn debug_names_the_idp() {
        let idp = any_idp();
        let rendered = format!("{:?}", SamlAuthPlugin::new(idp));
        assert!(rendered.contains(&format!("{idp:?}")), "{rendered}");
    }

    // ─── connect_internal ───────────────────────────────────────────────────

    #[rstest]
    #[tokio::test]
    async fn a_cold_cache_generates_and_caches_a_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let (factory, factory_calls) = StubCredentialsProviderFactory::new();
        let (open_func, open_calls) = make_open_func();

        let result = run_connect(
            &factory,
            test_props("cold_cache_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(factory_calls.load(Ordering::Relaxed), 1);
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
        assert!(
            core_services
                .storage_service
                .get_token_info(&cache_key_for("cold_cache_user"), false)
                .is_some()
        );
    }

    #[rstest]
    #[tokio::test]
    async fn a_wrong_idp_password_does_not_get_the_cached_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.storage_service.set_token_info(
            cache_key_for("wrong_password_user"),
            TokenInfo::new(
                "cached-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );
        let mut props = test_props("wrong_password_user");
        props.set("idpPassword", "wrong-password");

        let (open_func, open_calls) = make_open_func();
        let result = run_connect(
            &FailingCredentialsProviderFactory,
            props,
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(open_calls.load(Ordering::Relaxed), 0);
    }

    #[rstest]
    #[tokio::test]
    async fn a_cached_token_is_reused_without_calling_the_factory() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.storage_service.set_token_info(
            cache_key_for("cache_hit_user"),
            TokenInfo::new(
                "cached-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let (open_func, open_calls) = make_open_func();
        let result = run_connect(
            &FailingCredentialsProviderFactory,
            test_props("cache_hit_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn an_expired_entry_is_regenerated() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let cache_key = cache_key_for("expired_user");
        core_services.storage_service.set_token_info(
            cache_key.clone(),
            TokenInfo::new(
                "expired-token",
                Timestamp::now()
                    .checked_sub(Span::new().seconds(60))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let (factory, factory_calls) = StubCredentialsProviderFactory::new();
        let (open_func, _) = make_open_func();
        let result = run_connect(
            &factory,
            test_props("expired_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(factory_calls.load(Ordering::Relaxed), 1);
        let cached = core_services
            .storage_service
            .get_token_info(&cache_key, false)
            .unwrap();
        assert_ne!(cached.token(), "expired-token");
        assert!(!cached.is_expired());
    }

    #[rstest]
    #[tokio::test]
    async fn a_login_error_on_a_cached_token_retries_once() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let cache_key = cache_key_for("retry_user");
        core_services.storage_service.set_token_info(
            cache_key.clone(),
            TokenInfo::new(
                "stale-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let (factory, factory_calls) = StubCredentialsProviderFactory::new();
        let (open_func, open_calls) = make_failing_open_func(1, login_error);
        let result = run_connect(
            &factory,
            test_props("retry_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(open_calls.load(Ordering::Relaxed), 2);
        assert_eq!(factory_calls.load(Ordering::Relaxed), 1);
        let cached = core_services
            .storage_service
            .get_token_info(&cache_key, false)
            .unwrap();
        assert_ne!(cached.token(), "stale-token");
    }

    /// A token that was just generated and still failed to log in will not succeed
    /// on a second attempt.
    #[rstest]
    #[tokio::test]
    async fn a_login_error_on_a_fresh_token_does_not_retry() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let (factory, _) = StubCredentialsProviderFactory::new();
        let (open_func, open_calls) = make_failing_open_func(1, login_error);

        let result = run_connect(
            &factory,
            test_props("fresh_token_user"),
            core_services,
            open_func,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    }

    #[rstest]
    #[tokio::test]
    async fn a_non_login_error_does_not_retry() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.storage_service.set_token_info(
            cache_key_for("non_login_user"),
            TokenInfo::new(
                "cached-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        // A stub rather than a failing factory: with a failing one, an
        // implementation that retried on ANY error would still end in Err with one
        // open call, so both assertions would pass under the mutation.
        let (factory, factory_calls) = StubCredentialsProviderFactory::new();
        let (open_func, open_calls) = make_failing_open_func(1, non_login_error);
        let result = run_connect(
            &factory,
            test_props("non_login_user"),
            core_services,
            open_func,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);
        assert_eq!(factory_calls.load(Ordering::Relaxed), 0);
    }

    /// A retry loop rather than a single retry is invisible when the second attempt
    /// succeeds, so fail both.
    #[rstest]
    #[tokio::test]
    async fn a_login_error_retries_at_most_once() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.storage_service.set_token_info(
            cache_key_for("retry_once_user"),
            TokenInfo::new(
                "stale-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );

        let (factory, _) = StubCredentialsProviderFactory::new();
        let (open_func, open_calls) = make_failing_open_func(2, login_error);
        let result = run_connect(
            &factory,
            test_props("retry_once_user"),
            core_services,
            open_func,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(open_calls.load(Ordering::Relaxed), 2);
    }

    /// A "make it consistent with the IAM plugin" refactor would fall back to
    /// `user`; the error must still name `dbUser`.
    #[rstest]
    #[tokio::test]
    async fn a_missing_db_user_is_not_satisfied_by_user() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let mut props = test_props("");
        props.set("user", "some_db_user");

        let (open_func, open_calls) = make_open_func();
        let result = run_connect(
            &FailingCredentialsProviderFactory,
            props,
            core_services,
            open_func,
        )
        .await;

        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("a missing dbUser must fail even when user is set"),
        };
        assert!(
            err.contains("'dbUser' property is required"),
            "message: {err}"
        );
        assert_eq!(open_calls.load(Ordering::Relaxed), 0);
    }

    #[rstest]
    #[tokio::test]
    async fn a_missing_db_user_is_an_error_before_the_connection_is_opened() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let (open_func, open_calls) = make_open_func();

        let result = run_connect(
            &FailingCredentialsProviderFactory,
            test_props(""),
            core_services,
            open_func,
        )
        .await;

        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("a missing dbUser must fail"),
        };
        assert!(err.contains("'dbUser' property is required"));
        assert_eq!(open_calls.load(Ordering::Relaxed), 0);
    }

    /// The Identity Provider credentials fall back to the database credentials.
    #[rstest]
    #[tokio::test]
    async fn the_idp_credentials_fall_back_to_the_database_credentials() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let mut props = test_props("fallback_user");
        props.remove("idpUsername");
        props.remove("idpPassword");
        props.set("user", "db_user");
        props.set("password", "db_password");

        let (factory, factory_calls) = StubCredentialsProviderFactory::new();
        let (open_func, _) = make_open_func();
        let result = run_connect(&factory, props, core_services, open_func).await;

        assert!(result.is_ok());
        assert_eq!(factory_calls.load(Ordering::Relaxed), 1);
    }

    /// An unbounded expiration would otherwise overflow the cache's expiry instant.
    #[rstest]
    #[case::huge("999999999999")]
    #[case::negative("-1")]
    #[tokio::test]
    async fn the_token_expiration_is_clamped(#[case] expiration: &str) {
        let core_services = Arc::new(CoreServicesContainer::new());
        let mut props = test_props("clamped_user");
        props.set("iamTokenExpiration", expiration);

        let (factory, _) = StubCredentialsProviderFactory::new();
        let (open_func, _) = make_open_func();
        let result = run_connect(&factory, props, core_services, open_func).await;

        assert!(result.is_ok());
    }

    // ─── Cache key ──────────────────────────────────────────────────────────

    fn parts<'a>(plugin_code: &'a str) -> SamlCacheKeyParts<'a> {
        SamlCacheKeyParts {
            plugin_code,
            region: "us-east-1",
            host: "db.us-east-1.rds.amazonaws.com",
            port: 5432,
            db_user: "dbadmin",
            idp_endpoint: Some("idp.example.com"),
            idp_username: Some("user@example.com"),
            idp_password_hash: Some(iam_auth_utils::hash_cache_key_secret("password")),
            iam_role_arn: Some("arn:aws:iam::111111111111:role/rds"),
            iam_idp_arn: Some("arn:aws:iam::111111111111:saml-provider/idp"),
            // What AdfsCredentialsProviderFactory contributes.
            plugin_segments: vec![Some("443"), Some("urn:amazon:webservices")],
        }
    }

    /// The maintenance rule is "key on every property that feeds the assertion
    /// request", so perturb each field in turn rather than a chosen few.
    #[rstest]
    #[case::region("region")]
    #[case::host("host")]
    #[case::port("port")]
    #[case::db_user("db_user")]
    #[case::idp_endpoint("idp_endpoint")]
    #[case::idp_username("idp_username")]
    #[case::idp_password("idp_password")]
    #[case::iam_role_arn("iam_role_arn")]
    #[case::iam_idp_arn("iam_idp_arn")]
    #[case::plugin_segment_0("plugin_segments[0]")]
    #[case::plugin_segment_1("plugin_segments[1]")]
    fn cache_key_separates_every_field(#[case] field: &str) {
        let baseline = parts("federatedAuth");
        let mut other = parts("federatedAuth");
        match field {
            "region" => other.region = "eu-west-1",
            "host" => other.host = "other.us-east-1.rds.amazonaws.com",
            "port" => other.port = 3306,
            "db_user" => other.db_user = "other_user",
            "idp_endpoint" => other.idp_endpoint = Some("other-idp.example.com"),
            "idp_username" => other.idp_username = Some("other@example.com"),
            "idp_password" => {
                other.idp_password_hash = Some(iam_auth_utils::hash_cache_key_secret("wrong"))
            }
            "iam_role_arn" => other.iam_role_arn = Some("arn:aws:iam::111111111111:role/other"),
            "iam_idp_arn" => {
                other.iam_idp_arn = Some("arn:aws:iam::111111111111:saml-provider/other")
            }
            "plugin_segments[0]" => other.plugin_segments[0] = Some("8443"),
            "plugin_segments[1]" => other.plugin_segments[1] = Some("urn:other"),
            _ => unreachable!("unknown field {field}"),
        }
        assert_ne!(
            baseline.to_cache_key(),
            other.to_cache_key(),
            "{field} does not separate the key"
        );
    }

    #[rstest]
    fn cache_key_separates_role_arns() {
        let mut other = parts("federatedAuth");
        other.iam_role_arn = Some("arn:aws:iam::111111111111:role/other");
        assert_ne!(parts("federatedAuth").to_cache_key(), other.to_cache_key());
    }

    #[rstest]
    fn cache_key_separates_idp_users() {
        let mut other = parts("federatedAuth");
        other.idp_username = Some("other@example.com");
        assert_ne!(parts("federatedAuth").to_cache_key(), other.to_cache_key());
    }

    #[rstest]
    fn cache_key_separates_okta_apps() {
        let mut a = parts("okta");
        a.plugin_segments = vec![Some("0oa1")];
        let mut b = parts("okta");
        b.plugin_segments = vec![Some("0oa2")];
        assert_ne!(a.to_cache_key(), b.to_cache_key());
    }

    #[rstest]
    fn cache_key_separates_plugins() {
        assert_ne!(
            parts("federatedAuth").to_cache_key(),
            parts("okta").to_cache_key()
        );
    }

    /// The IAM plugin's key is a different shape entirely, so a token minted from
    /// ambient credentials can never satisfy a federated connection.
    #[rstest]
    fn cache_key_never_matches_the_iam_plugin_key() {
        let iam_key = crate::plugins::iam::iam_auth_plugin::IamAuthPlugin::build_cache_key(
            "db.us-east-1.rds.amazonaws.com",
            5432,
            "dbadmin",
            "us-east-1",
            "id",
        );
        assert_ne!(parts("federatedAuth").to_cache_key(), iam_key);
    }

    /// An absent value must not be spellable by a present one.
    #[rstest]
    fn cache_key_distinguishes_absent_empty_and_dash() {
        let mut absent = parts("federatedAuth");
        absent.plugin_segments[0] = None;
        let mut empty = parts("federatedAuth");
        empty.plugin_segments[0] = Some("");
        let mut dash = parts("federatedAuth");
        dash.plugin_segments[0] = Some("-");

        let keys = [
            absent.to_cache_key(),
            empty.to_cache_key(),
            dash.to_cache_key(),
        ];
        assert_ne!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
        assert_ne!(keys[1], keys[2]);
    }

    /// A delimiter inside a value cannot shift the following segments.
    #[rstest]
    #[case::colon("dbadmin:5432")]
    #[case::pipe("dbadmin|S9:us-east-1")]
    fn cache_key_resists_delimiter_injection(#[case] db_user: &str) {
        let mut forged = parts("federatedAuth");
        forged.db_user = db_user;
        assert_ne!(parts("federatedAuth").to_cache_key(), forged.to_cache_key());
    }

    // ─── Global Database endpoints ──────────────────────────────────────────

    const GLOBAL_HOST: &str = "my-global-db.global-abc123.global.rds.amazonaws.com";

    /// Props for a global endpoint: no `iamRegion`, so the region is looked up.
    fn global_props(db_user: &str) -> Properties {
        let mut props = test_props(db_user);
        props.remove("iamRegion");
        props
    }

    #[cfg(feature = "gdb-auth")]
    fn global_cache_key_for(db_user: &str) -> String {
        SamlCacheKeyParts {
            plugin_code: TEST_PLUGIN_CODE,
            region: "eu-west-2",
            host: GLOBAL_HOST,
            port: 5432,
            db_user,
            idp_endpoint: Some("idp.example.com"),
            idp_username: Some("federated@example.com"),
            idp_password_hash: Some(iam_auth_utils::hash_cache_key_secret("federated-password")),
            iam_role_arn: None,
            iam_idp_arn: None,
            plugin_segments: vec![Some(STUB_CACHE_KEY_SEGMENT)],
        }
        .to_cache_key()
    }

    #[cfg(feature = "gdb-auth")]
    /// The role is assumed once, without a region, and the token is signed with
    /// those credentials.
    #[rstest]
    #[tokio::test]
    async fn a_global_endpoint_reuses_the_lookup_credentials_for_the_token() {
        let core_services = Arc::new(CoreServicesContainer::new());
        let (factory, _) = StubCredentialsProviderFactory::new();
        let lookup = FakeLookup::writer_in("eu-west-2");
        let (open_func, _) = make_open_func();

        let result = run_connect_to(
            GLOBAL_HOST,
            &factory,
            &lookup,
            global_props("global_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(factory.requested_regions(), vec![None]);
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
        assert!(
            core_services
                .storage_service
                .get_token_info(&global_cache_key_for("global_user"), false)
                .is_some()
        );
    }

    #[cfg(feature = "gdb-auth")]
    #[rstest]
    #[tokio::test]
    async fn a_global_endpoint_retry_reuses_the_lookup_credentials() {
        let core_services = Arc::new(CoreServicesContainer::new());
        core_services.storage_service.set_token_info(
            global_cache_key_for("retry_user"),
            TokenInfo::new(
                "stale-token",
                Timestamp::now()
                    .checked_add(Span::new().seconds(870))
                    .unwrap(),
            ),
            Duration::from_secs(870),
        );
        let (factory, _) = StubCredentialsProviderFactory::new();
        let lookup = FakeLookup::writer_in("eu-west-2");
        let (open_func, open_calls) = make_failing_open_func(1, login_error);

        let result = run_connect_to(
            GLOBAL_HOST,
            &factory,
            &lookup,
            global_props("retry_user"),
            Arc::clone(&core_services),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(open_calls.load(Ordering::Relaxed), 2);
        assert_eq!(factory.requested_regions(), vec![None]);
    }

    #[rstest]
    #[tokio::test]
    async fn iam_region_on_a_global_endpoint_skips_the_lookup() {
        let (factory, _) = StubCredentialsProviderFactory::new();
        let lookup = FakeLookup::writer_in("eu-west-2");
        let (open_func, _) = make_open_func();
        let mut props = global_props("global_user");
        props.set("iamRegion", "us-west-2");

        let result = run_connect_to(
            GLOBAL_HOST,
            &factory,
            &lookup,
            props,
            Arc::new(CoreServicesContainer::new()),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            factory.requested_regions(),
            vec![Some("us-west-2".to_string())]
        );
    }

    #[rstest]
    #[tokio::test]
    async fn a_regional_endpoint_requests_credentials_for_its_region() {
        let (factory, _) = StubCredentialsProviderFactory::new();
        let (open_func, _) = make_open_func();
        let mut props = test_props("regional_user");
        props.remove("iamRegion");

        let result = run_connect(
            &factory,
            props,
            Arc::new(CoreServicesContainer::new()),
            open_func,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(
            factory.requested_regions(),
            vec![Some("us-east-1".to_string())]
        );
    }
}
