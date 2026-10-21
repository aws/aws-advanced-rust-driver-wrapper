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

//! Stale-while-revalidate (SWR) AWS Secrets Manager plugin.
//!
//! `AwsSecretsManagerPlugin` is a thin wrapper over the shared
//! [`SecretsManagerCore`](crate::plugins::secrets_manager::SecretsManagerCore).
//! It contributes only the SWR [`RefreshStrategy`]; all credential fetching,
//! JSON parsing, caching, and injection live in the shared core so the future
//! synchronous base plugin can reuse them.
//!
//! At open time the plugin resolves credentials from the shared cache (fetching
//! from AWS Secrets Manager on a miss), then injects the resulting `user`/
//! `password` into the shared [`PipelineContext`] properties via
//! [`with_props_mut`](crate::pipeline_context::PipelineContext::with_props_mut).
//! Because the pipeline threads a single context reference through the whole
//! chain, the terminal `DefaultConnectionPlugin` builds its connection URL from
//! the injected credentials. This is the same seam the IAM plugin uses.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;

use crate::errors::error_handler::ErrorCategory;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::secrets_manager::{
    AwsSdkSecretFetcher, RefreshStrategy, Secret, SecretFetcher, SecretsManagerCore,
};
use crate::property_definition::{PASSWORD, USER};
use crate::{
    ConnectionStringParser, DriverDialect, HostSpec, PipelineContext, PluginError, db_method,
};

/// SWR (stale-while-revalidate) AWS Secrets Manager plugin.
///
/// Subscribes to `open`/`force_open`. On each open it builds a
/// [`SecretsManagerCore`] from the connection properties (so configuration is
/// read at call time, matching the framework's stateless-plugin model),
/// resolves credentials, and injects them.
pub struct AwsSecretsManagerPlugin {
    subscribed_methods: HashSet<&'static str>,
    fetcher: Arc<dyn SecretFetcher>,
}

impl std::fmt::Debug for AwsSecretsManagerPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AwsSecretsManagerPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .finish_non_exhaustive()
    }
}

// The fetcher is a behavioural collaborator, not comparable state; equality is
// defined by the subscribed methods (all instances of this plugin are
// equivalent), which keeps the `ConnectionPlugin` enum's `Eq` derive valid.
impl PartialEq for AwsSecretsManagerPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
    }
}

impl Eq for AwsSecretsManagerPlugin {}

impl Default for AwsSecretsManagerPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl AwsSecretsManagerPlugin {
    /// Create a plugin using the production AWS SDK fetcher.
    pub fn new() -> Self {
        Self::with_fetcher(Arc::new(AwsSdkSecretFetcher::new()))
    }

    /// Create a plugin with a custom [`SecretFetcher`] (used in tests).
    pub fn with_fetcher(fetcher: Arc<dyn SecretFetcher>) -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]),
            fetcher,
        }
    }

    /// Inject the resolved credentials in-place so downstream plugins (e.g.
    /// `DefaultConnectionPlugin`) build the connection URL with them. Uses the
    /// same `with_props_mut` pipeline seam as the IAM plugin. Mirrors Java's
    /// `applySecretToProperties`.
    fn apply_secret<D, P>(ctx: &PipelineContext<'_, D, P>, secret: &Secret)
    where
        D: DriverDialect,
        P: ConnectionStringParser,
    {
        ctx.with_props_mut(|p| {
            USER.set(p, secret.username());
            PASSWORD.set(p, secret.password());
        });
    }

    async fn open_internal<D, P>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let core = SecretsManagerCore::from_props(
            &ctx.props(),
            Arc::clone(&self.fetcher),
            RefreshStrategy::StaleWhileRevalidate,
        )?;

        // Resolve credentials (cache hit, stale-serve + background refresh, or
        // synchronous fetch on a miss). `was_fetched()` is true only when the
        // credentials came fresh from the service; a cache hit (fresh or stale)
        // returns false. This mirrors Java's `secretWasFetched`.
        let outcome = core.update_secret(&ctx.core_services, false).await?;
        Self::apply_secret(ctx, outcome.secret());
        let secret_was_fetched = outcome.was_fetched();

        // Attempt to open with the resolved credentials.
        match open_func(host_spec).await {
            Ok(wrapper) => Ok(wrapper),
            Err(error) => {
                log::debug!("[AwsSecretsManagerPlugin] connection attempt failed: {error}");

                // Retry once only when the failure is a login error AND the
                // credentials we used came from the cache (not freshly fetched).
                // A freshly-fetched secret that still fails to log in is not
                // retried. Mirrors Java's `isLoginException && !secretWasFetched`.
                let is_login_error =
                    ctx.plugin_service.classify_plugin_error(&error) == ErrorCategory::Login;
                if !is_login_error || secret_was_fetched {
                    return Err(error);
                }

                // Login failed with cached credentials: force a re-fetch and
                // retry once. Only retry if the forced fetch actually produced
                // fresh credentials, matching Java's guarded retry.
                log::debug!(
                    "[AwsSecretsManagerPlugin] login failed with cached credentials; \
                     re-fetching the secret and retrying"
                );
                let retry_outcome = core.update_secret(&ctx.core_services, true).await?;
                if !retry_outcome.was_fetched() {
                    return Err(error);
                }
                Self::apply_secret(ctx, retry_outcome.secret());
                open_func(host_spec).await
            }
        }
    }
}

#[async_trait]
impl ConnectionPlugin for AwsSecretsManagerPlugin {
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
    use crate::host_info::HostRole;
    use crate::plugins::secrets_manager::property_definitions::{SECRET_ID, SecretsManagerConfig};
    use crate::properties::Properties;
    use crate::tests::mock::{MockDialect, MockParser, MockWrapper};
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn new_subscribes_to_open_and_force_open() {
        let plugin = AwsSecretsManagerPlugin::new();
        let methods = plugin.subscribed_methods();
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::FORCE_OPEN));
        assert_eq!(methods.len(), 2);
    }

    #[test]
    fn instances_are_equal() {
        assert_eq!(
            AwsSecretsManagerPlugin::new(),
            AwsSecretsManagerPlugin::default()
        );
    }

    // ─── Credential injection ────────────────────────────────────────────────

    /// A fake fetcher returning a canned JSON payload so tests never touch AWS.
    struct FakeFetcher {
        payload: String,
    }

    #[async_trait]
    impl SecretFetcher for FakeFetcher {
        async fn fetch_secret_string(
            &self,
            _config: &SecretsManagerConfig,
        ) -> Result<String, PluginError> {
            Ok(self.payload.clone())
        }
    }

    fn make_host_spec() -> HostSpec {
        HostSpec::new(
            "instance-1".to_string(),
            "mydb.cluster-abc.us-east-1.rds.amazonaws.com".to_string(),
            5432,
            HostRole::Writer,
            100,
        )
    }

    /// An `open_func` that records invocations and returns a fresh `MockWrapper`.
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

    fn make_ctx<'a>(
        props: Properties,
        dialect: &'a MockDialect,
        parser: &'a MockParser,
        holder: &'a PluginServiceHolder<MockDialect>,
        core_services: Arc<CoreServicesContainer>,
        cpm: &'a ConnectionProviderManager<MockDialect>,
    ) -> PipelineContext<'a, MockDialect, MockParser> {
        PipelineContext::new(
            props,
            dialect,
            parser,
            holder,
            core_services,
            cpm,
            #[cfg(feature = "iam")]
            None,
        )
    }

    /// The core guarantee: after `open_internal`, the credentials fetched from
    /// the secret are injected into the shared pipeline context, so the terminal
    /// plugin (which reads `ctx.props()`) connects with them. This mirrors the
    /// IAM plugin's injection verification.
    #[tokio::test]
    async fn open_injects_fetched_credentials_into_pipeline_context() {
        let plugin = AwsSecretsManagerPlugin::with_fetcher(Arc::new(FakeFetcher {
            payload: r#"{"username":"alice","password":"hunter2"}"#.to_string(),
        }));

        let mut props = Properties::new();
        props.set(SECRET_ID.name, "my-secret");
        // A pre-existing user that injection must overwrite.
        USER.set(&mut props, "original-user");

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

        let ctx = make_ctx(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
        );

        let (open_func, open_calls) = make_open_func();
        let result = plugin
            .open_internal(&make_host_spec(), &ctx, &open_func)
            .await;

        assert!(result.is_ok(), "open should succeed: {result:?}");
        // Downstream open was reached exactly once (injection did not short-circuit).
        assert_eq!(open_calls.load(Ordering::Relaxed), 1);

        // The injected credentials are visible on the shared context that the
        // terminal plugin reads via ctx.props().
        let injected = ctx.props();
        assert_eq!(USER.get_string(&injected), Some("alice"));
        assert_eq!(PASSWORD.get_string(&injected), Some("hunter2"));
    }

    // ─── Login-failure retry ─────────────────────────────────────────────────

    use crate::errors::plugin_error::ErrorInfo;
    use crate::plugins::secrets_manager::Secret;
    use std::sync::Mutex;

    /// A fetcher that returns a distinct payload on each call and counts calls,
    /// so a test can tell whether a forced re-fetch happened and see the new
    /// credentials it produced.
    struct SequenceFetcher {
        payloads: Mutex<std::collections::VecDeque<String>>,
        calls: Arc<AtomicU32>,
    }

    impl SequenceFetcher {
        fn new(payloads: impl IntoIterator<Item = &'static str>) -> Self {
            Self {
                payloads: Mutex::new(payloads.into_iter().map(String::from).collect()),
                calls: Arc::new(AtomicU32::new(0)),
            }
        }
    }

    #[async_trait]
    impl SecretFetcher for SequenceFetcher {
        async fn fetch_secret_string(
            &self,
            _config: &SecretsManagerConfig,
        ) -> Result<String, PluginError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut q = self.payloads.lock().unwrap();
            // Repeat the last payload once the queue is drained.
            let front = q.pop_front();
            Ok(front.unwrap_or_else(|| r#"{"username":"last","password":"last"}"#.to_string()))
        }
    }

    /// A login error (SQL state 28000 = invalid authorization), classified as
    /// `ErrorCategory::Login` for the Postgres-family MockDialect.
    fn login_error() -> PluginError {
        PluginError::driver_with_info(
            std::io::Error::other("invalid password"),
            ErrorInfo {
                sql_state: Some("28000".to_string()),
                error_code: None,
            },
        )
    }

    /// A non-login error (plain configuration error) that must never trigger a retry.
    fn non_login_error() -> PluginError {
        PluginError::configuration("some non-login failure")
    }

    /// An `open_func` that returns `error()` for its first `fail_times` calls,
    /// then succeeds. Returns the invocation counter.
    fn make_failing_open_func(
        fail_times: u32,
        error: fn() -> PluginError,
    ) -> (Box<OpenFunc<'static, MockDialect>>, Arc<AtomicU32>) {
        let calls = Arc::new(AtomicU32::new(0));
        let calls_clone = calls.clone();
        let func: Box<OpenFunc<'static, MockDialect>> = Box::new(move |_host_spec: &HostSpec| {
            let n = calls_clone.fetch_add(1, Ordering::SeqCst);
            let fail = n < fail_times;
            Box::pin(async move {
                if fail {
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

    /// Build a plugin + ctx + services where the cache is pre-seeded with a
    /// fresh secret for the `my-secret` key, so the first `update_secret` is a
    /// cache hit (`was_fetched() == false`) — the precondition for a retry.
    fn setup_with_cached_secret() -> (Properties, Arc<CoreServicesContainer>) {
        let mut props = Properties::new();
        props.set(SECRET_ID.name, "my-secret");

        let core_services = Arc::new(CoreServicesContainer::new());
        // Seed a fresh (non-expired) cached secret under the same key the plugin
        // will compute from `props`.
        let key = SecretsManagerConfig::from_props(&props, |s| s.max(300))
            .unwrap()
            .key
            .cache_key();
        let fresh = Secret::new(
            "cached-user",
            "cached-pass",
            jiff::Timestamp::now()
                .checked_add(jiff::Span::new().hours(1))
                .unwrap(),
        );
        core_services.storage_service.set_secrets(
            key,
            fresh,
            crate::plugins::secrets_manager::property_definitions::CACHE_DISPOSAL_TIME,
        );
        (props, core_services)
    }

    /// Login failure with cached credentials triggers a forced re-fetch and a
    /// successful retry. Mirrors Java's `isLoginException && !secretWasFetched`.
    #[tokio::test]
    async fn login_failure_with_cached_secret_refetches_and_retries() {
        let fetcher = Arc::new(SequenceFetcher::new([
            r#"{"username":"fresh","password":"fresh-pass"}"#,
        ]));
        let fetch_calls = Arc::clone(&fetcher.calls);
        let plugin = AwsSecretsManagerPlugin::with_fetcher(fetcher);

        let (props, core_services) = setup_with_cached_secret();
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
        let ctx = make_ctx(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
        );

        // Fail the first open with a login error, succeed on the retry.
        let (open_func, open_calls) = make_failing_open_func(1, login_error);
        let result = plugin
            .open_internal(&make_host_spec(), &ctx, &open_func)
            .await;

        assert!(result.is_ok(), "retry should succeed: {result:?}");
        // Two open attempts: initial (login failure) + retry (success).
        assert_eq!(open_calls.load(Ordering::SeqCst), 2);
        // Exactly one fetch: the forced re-fetch (the first attempt used the cache).
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
        // The retry injected the freshly-fetched credentials.
        let injected = ctx.props();
        assert_eq!(USER.get_string(&injected), Some("fresh"));
        assert_eq!(PASSWORD.get_string(&injected), Some("fresh-pass"));
    }

    /// A login failure on a freshly-fetched secret (cache miss) must NOT retry:
    /// re-fetching would only produce the same failing credentials.
    #[tokio::test]
    async fn login_failure_with_freshly_fetched_secret_does_not_retry() {
        let fetcher = Arc::new(SequenceFetcher::new([
            r#"{"username":"fresh","password":"fresh-pass"}"#,
        ]));
        let fetch_calls = Arc::clone(&fetcher.calls);
        let plugin = AwsSecretsManagerPlugin::with_fetcher(fetcher);

        // No pre-seeded cache → the first update_secret is a fetch (was_fetched == true).
        let mut props = Properties::new();
        props.set(SECRET_ID.name, "my-secret");
        let core_services = Arc::new(CoreServicesContainer::new());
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
        let ctx = make_ctx(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
        );

        let (open_func, open_calls) = make_failing_open_func(1, login_error);
        let result = plugin
            .open_internal(&make_host_spec(), &ctx, &open_func)
            .await;

        assert!(result.is_err(), "fresh-fetch login failure must not retry");
        // Exactly one open attempt: no retry.
        assert_eq!(open_calls.load(Ordering::SeqCst), 1);
        // Exactly one fetch: the initial cache-miss fetch, no forced re-fetch.
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);
    }

    /// A non-login error must be propagated without a retry, even with cached credentials.
    #[tokio::test]
    async fn non_login_failure_does_not_retry() {
        let fetcher = Arc::new(SequenceFetcher::new([
            r#"{"username":"fresh","password":"fresh-pass"}"#,
        ]));
        let fetch_calls = Arc::clone(&fetcher.calls);
        let plugin = AwsSecretsManagerPlugin::with_fetcher(fetcher);

        let (props, core_services) = setup_with_cached_secret();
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
        let ctx = make_ctx(
            props,
            &dialect,
            &parser,
            &holder,
            Arc::clone(&core_services),
            &cpm,
        );

        let (open_func, open_calls) = make_failing_open_func(1, non_login_error);
        let result = plugin
            .open_internal(&make_host_spec(), &ctx, &open_func)
            .await;

        assert!(result.is_err(), "non-login error must propagate");
        // Exactly one open attempt: no retry.
        assert_eq!(open_calls.load(Ordering::SeqCst), 1);
        // No forced re-fetch: the cached secret was used and never re-fetched.
        assert_eq!(fetch_calls.load(Ordering::SeqCst), 0);
    }
}
