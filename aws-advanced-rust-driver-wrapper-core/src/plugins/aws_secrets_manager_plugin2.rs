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
//! `AwsSecretsManagerPlugin2` is a thin wrapper over the shared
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

use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::secrets_manager::{
    AwsSdkSecretFetcher, RefreshStrategy, SecretFetcher, SecretsManagerCore,
};
use crate::property_definition::{PASSWORD, USER};
use crate::{ConnectionStringParser, DriverDialect, HostSpec, PipelineContext, PluginError, db_method};

/// SWR (stale-while-revalidate) AWS Secrets Manager plugin.
///
/// Subscribes to `open`/`force_open`. On each open it builds a
/// [`SecretsManagerCore`] from the connection properties (so configuration is
/// read at call time, matching the framework's stateless-plugin model),
/// resolves credentials, and injects them.
pub struct AwsSecretsManagerPlugin2 {
    subscribed_methods: HashSet<&'static str>,
    fetcher: Arc<dyn SecretFetcher>,
}

impl std::fmt::Debug for AwsSecretsManagerPlugin2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AwsSecretsManagerPlugin2")
            .field("subscribed_methods", &self.subscribed_methods)
            .finish_non_exhaustive()
    }
}

// The fetcher is a behavioural collaborator, not comparable state; equality is
// defined by the subscribed methods (all instances of this plugin are
// equivalent), which keeps the `ConnectionPlugin` enum's `Eq` derive valid.
impl PartialEq for AwsSecretsManagerPlugin2 {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
    }
}

impl Eq for AwsSecretsManagerPlugin2 {}

impl Default for AwsSecretsManagerPlugin2 {
    fn default() -> Self {
        Self::new()
    }
}

impl AwsSecretsManagerPlugin2 {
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
        // synchronous fetch on a miss).
        let outcome = core.update_secret(&ctx.core_services, false).await?;
        let secret = outcome.secret();

        // Inject the resolved credentials in-place so downstream plugins (e.g.
        // `DefaultConnectionPlugin`) build the connection URL with them. This
        // uses the same `with_props_mut` pipeline seam as the IAM plugin.
        ctx.with_props_mut(|p| {
            USER.set(p, secret.username());
            PASSWORD.set(p, secret.password());
        });

        open_func(host_spec).await
    }
}

#[async_trait]
impl ConnectionPlugin for AwsSecretsManagerPlugin2 {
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
        self.open_internal(host_spec, ctx, open_func).await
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
        let plugin = AwsSecretsManagerPlugin2::new();
        let methods = plugin.subscribed_methods();
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::FORCE_OPEN));
        assert_eq!(methods.len(), 2);
    }

    #[test]
    fn instances_are_equal() {
        assert_eq!(
            AwsSecretsManagerPlugin2::new(),
            AwsSecretsManagerPlugin2::default()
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
        let plugin = AwsSecretsManagerPlugin2::with_fetcher(Arc::new(FakeFetcher {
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
}
