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

//! Connection lifetime plugin: limits how long a physical connection is used.
//!
//! Enable it with the plugin code `connection_lifetime` and set
//! `connection_lifetime_ms`. When an expired connection is about to make a
//! network-bound call, the plugin either closes the connection or replaces it
//! with a new connection to the host the application originally connected to,
//! depending on `connection_lifetime_action` (`reconnect` by default, or `close`).
//!
//! # Expiration checks
//!
//! The lifetime starts when a physical connection is opened. A connection is
//! expired once its age is greater than or equal to `connection_lifetime_ms`. The
//! check runs only immediately before the driver's network-bound methods:
//!
//! - queries and statement execution
//! - statement preparation
//! - `begin`
//! - `commit`
//! - `rollback`
//!
//! There is no background timer, so an expired connection stays open until the
//! next such call. Dropping the connection never triggers the action.
//!
//! The age travels with the connection, so a connection another plugin parks and
//! restores later is still timed from its own open. A connection whose wrapper
//! does not report an open time has no age and is left alone.
//!
//! The action runs instead of the pending call, which is never executed. The
//! plugin applies only to the application's connection: connections opened by
//! the topology and Blue/Green monitors are not tracked.
//!
//! # Actions
//!
//! - `close`: the connection is closed and the call fails with
//!   [`ConnectionLifetimeError::Expired`]. Every later network-bound call on the
//!   connection fails with the same error, so discard it.
//! - `reconnect`: a new connection is opened to the original host and installed
//!   in place of the expired one, and the call fails with
//!   [`ConnectionLifetimeError::Success`]. The connection is usable; restore
//!   any session state and retry the operation. A successful reconnect starts a
//!   new lifetime. If the replacement cannot be opened the call fails with
//!   [`ConnectionLifetimeError::Failed`], which carries the cause. The expired
//!   connection stays attached and its lifetime is not reset, so the next
//!   network-bound call tries the reconnect again.
//!
//! # Transactions
//!
//! Neither action runs while a transaction is open, so `commit` and `rollback`
//! reach the current connection. Deferral does not extend the lifetime: the
//! first network-bound call after the transaction ends runs the action.
//!
//! # Handling the errors
//!
//! [`ConnectionLifetimeError::is_operation_retriable`] is true only for
//! `Success`, where the same connection object can be kept and the operation
//! retried. After `Expired`, drop the connection and open a new one. After
//! `Failed`, the connection is still attached: keep it to have the next call
//! retry the reconnect, or drop it and open a new one.
//!
//! # Internal connection pools
//!
//! With the `deadpool-internal-pooling` connection provider, dropping a
//! connection only returns it to the provider's pool. The plugin therefore
//! marks an expired connection abandoned before dropping it, so the pool guard
//! closes the physical connection instead of handing it out again. This applies
//! to both actions.
//!
//! A replacement taken from the pool may already be older than
//! `connection_lifetime_ms`. The plugin measures the lifetime from the moment it
//! receives the connection, not from when the pool opened it.
//!
//! # Aurora DB cluster group routing endpoints
//!
//! The routing layer behind a database cluster group routing endpoint closes
//! every client connection 12 hours after it opened, even a connection in
//! steady use. A connection also stays on the router it opened
//! on, so only new connections reach routers that the routing layer adds as it
//! scales. AWS recommends retiring connections well before the 12-hour limit,
//! for example after 30 minutes. See
//! <https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html>.
//! Set `connection_lifetime_ms` below that limit, for example `1800000`, and set
//! the plugin list explicitly, because topology-based plugins such as failover
//! and read/write splitting are not compatible with the routing endpoint.
//!
//! The plugin applies the same lifetime to every connection and adds no jitter,
//! so connections opened together expire together. Stagger connections when
//! many open at once, because the routing layer can reject bursts of new
//! connections.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::{
    ClientWrapper, ConnectionStringParser, DriverDialect, Error, HostSpec, PipelineContext,
    PluginServiceHolder, Properties, TransactionState, WrapperProperty,
    connection_lifetime_error::ConnectionLifetimeError,
    connection_plugin_service::DisposeReason,
    db_method::{self, DBMethod},
    plugins::{
        ExecuteFunc, ExecuteOutput, OpenFunc,
        connection_plugin::{ConnectionPlugin as ConnectionPluginEnum, PluginType},
        connection_plugin_trait::ConnectionPlugin,
    },
};

/// Required when the plugin is enabled; the plugin rejects the connect if it is
/// missing or invalid.
pub const CONNECTION_LIFETIME_MS: WrapperProperty = WrapperProperty::new(
    "connection_lifetime_ms",
    None,
    "Maximum lifetime of a physical connection in milliseconds. Required, must be at least 1.",
);

pub const CONNECTION_LIFETIME_ACTION: WrapperProperty = WrapperProperty::with_choices(
    "connection_lifetime_action",
    Some("reconnect"),
    "Action taken when a connection reaches its maximum lifetime: 'reconnect' or 'close'.",
    &["reconnect", "close"],
);

/// What to do with a connection that has reached its maximum lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifetimeAction {
    Close,
    Reconnect,
}

impl LifetimeAction {
    /// Parses an action name, ignoring case and surrounding whitespace.
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        if value.eq_ignore_ascii_case("close") {
            Some(Self::Close)
        } else if value.eq_ignore_ascii_case("reconnect") {
            Some(Self::Reconnect)
        } else {
            None
        }
    }
}

/// The plugin's configuration, resolved from the connection properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LifetimeConfig {
    lifetime: Duration,
    action: LifetimeAction,
}

impl LifetimeConfig {
    /// Both values are read ignoring surrounding whitespace.
    fn from_properties(props: &Properties) -> Result<Self, Error> {
        let raw_lifetime = props.get(CONNECTION_LIFETIME_MS.name);
        let lifetime_ms = raw_lifetime
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|ms| *ms >= 1)
            .ok_or_else(|| {
                Error::configuration(format!(
                    "The configuration property '{}' is required and must be a positive whole \
                     number of milliseconds. Received: {}.",
                    CONNECTION_LIFETIME_MS.name,
                    raw_lifetime.map_or_else(|| "no value".to_string(), |v| format!("'{v}'"))
                ))
            })?;

        let raw_action = CONNECTION_LIFETIME_ACTION
            .get_string(props)
            .unwrap_or_default();
        let action = LifetimeAction::parse(raw_action).ok_or_else(|| {
            Error::configuration(format!(
                "The configuration property '{}' must be either 'close' or 'reconnect'. \
                 Received: '{raw_action}'.",
                CONNECTION_LIFETIME_ACTION.name
            ))
        })?;

        Ok(Self {
            lifetime: Duration::from_millis(lifetime_ms),
            action,
        })
    }
}

#[derive(Debug, Default)]
struct LifetimeState {
    /// Resolved on the first connect, which is where a bad configuration fails.
    config: Option<LifetimeConfig>,
    /// The host the application connected to. Reconnects go here rather than to a
    /// host that routing or failover picked later.
    original_host: Option<HostSpec>,
    /// Set once the plugin has closed the connection. The connection stays
    /// unusable even if another connection is installed afterwards.
    closed: bool,
}

/// Closes or replaces a physical connection once it has been in use for longer
/// than `connection_lifetime_ms`.
#[derive(Debug)]
pub struct ConnectionLifetimePlugin {
    subscribed_methods: HashSet<&'static str>,
    state: Mutex<LifetimeState>,
}

impl ConnectionLifetimePlugin {
    /// A plugin that checks the lifetime before each of `network_bound_methods`.
    pub fn new(network_bound_methods: &[&'static str]) -> Self {
        let mut subscribed_methods = HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]);
        subscribed_methods.extend(network_bound_methods);
        Self {
            subscribed_methods,
            state: Mutex::new(LifetimeState::default()),
        }
    }

    /// Monitors open their own connections through a chain built from the same
    /// properties, and those connections have their own lifecycle.
    fn serves_monitor<D: DriverDialect>(plugin_service: &PluginServiceHolder<D>) -> bool {
        matches!(plugin_service, PluginServiceHolder::Partial(_))
    }

    fn config<D, P>(&self, ctx: &PipelineContext<'_, D, P>) -> Result<LifetimeConfig, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if let Some(config) = self.state.lock().config {
            return Ok(config);
        }
        let config = LifetimeConfig::from_properties(&ctx.props())?;
        self.state.lock().config = Some(config);
        Ok(config)
    }

    async fn open_tracked<D, P>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if Self::serves_monitor(ctx.plugin_service) {
            return open_func(host_spec).await;
        }
        self.config(ctx)?;
        self.remember_original_host(ctx.plugin_service, host_spec);
        open_func(host_spec).await
    }

    /// Records the application's host on the first connect. The initial host spec
    /// is read before the rest of the chain runs, because a plugin further down
    /// may repoint it at the instance it resolved the endpoint to.
    fn remember_original_host<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
        host_spec: &HostSpec,
    ) {
        let mut state = self.state.lock();
        if state.original_host.is_none() {
            state.original_host = Some(
                plugin_service
                    .initial_connection_host_spec()
                    .unwrap_or_else(|| host_spec.clone()),
            );
        }
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    fn original_host(&self) -> Option<HostSpec> {
        self.state.lock().original_host.clone()
    }

    /// Whether `connection` has reached `lifetime`. A connection that does not
    /// report when it was opened has no age and never expires.
    fn is_expired(connection: &impl ClientWrapper, lifetime: Duration) -> bool {
        connection.created_at().is_some_and(|created_at| {
            Instant::now().saturating_duration_since(created_at) >= lifetime
        })
    }

    fn close<D: DriverDialect + 'static>(&self, plugin_service: &PluginServiceHolder<D>) {
        self.state.lock().closed = true;
        log::info!(
            "[ConnectionLifetimePlugin] The connection has reached its maximum lifetime. Closing it."
        );
        // The service drops the connection when this call unwinds, which closes it,
        // and fails every later call with the same typed error.
        plugin_service.request_dispose_reason(DisposeReason::LifetimeExpired);
    }

    /// Opens a connection to the original host and swaps it into `current`, the
    /// connection the pipeline carries. On failure, `current` is left in place and
    /// the error the pending call fails with is returned.
    async fn reconnect<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        ctx: &PipelineContext<'_, D, P>,
        current: &mut Option<D::Wrapper>,
    ) -> Result<(), Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let Some(original_host) = self.original_host() else {
            return Err(ConnectionLifetimeError::Failed {
                cause: "the original application host is unknown".into(),
            }
            .into());
        };
        log::info!(
            "[ConnectionLifetimePlugin] The connection has reached its maximum lifetime. \
             Reconnecting to the original host '{}'.",
            original_host.host_and_port()
        );

        // Skip this plugin so the replacement is not timed as an ordinary connect;
        // its lifetime starts only once it is installed.
        let plugin_service = ctx.plugin_service;
        let replacement = match plugin_service
            .connect(
                plugins,
                &original_host,
                ctx,
                Some(PluginType::ConnectionLifetime),
            )
            .await
        {
            Ok(replacement) => replacement,
            Err(cause) => {
                log::warn!(
                    "[ConnectionLifetimePlugin] Unable to open a replacement connection to '{}': {cause}",
                    original_host.host_and_port()
                );
                return Err(ConnectionLifetimeError::Failed {
                    cause: Box::new(cause),
                }
                .into());
            }
        };

        // A plugin in the chain may have routed the connection to another host, for
        // example an instance behind the cluster endpoint.
        let connected_host = plugin_service.routed_host_spec().unwrap_or(original_host);
        plugin_service.set_routed_host_spec(None);
        // The switch drops the expired connection, so mark it abandoned first.
        if let Some(expired) = current.as_ref() {
            Self::abandon(expired);
        }
        let _ = plugin_service
            .set_current_connection(
                plugins,
                current,
                replacement,
                connected_host,
                Some(PluginType::ConnectionLifetime),
            )
            .await;
        Ok(())
    }

    /// Dropping a connection that came from an internal pool only returns it to
    /// the pool, which would hand the expired physical connection out again.
    /// Marking it abandoned makes the drop close it instead. A connection opened
    /// outside a pool carries no signal and closes on drop anyway.
    fn abandon(connection: &impl ClientWrapper) {
        if let Some(signal) = connection.abandon_signal() {
            signal.abandon();
            log::debug!(
                "[ConnectionLifetimePlugin] Marked the expired connection to be closed rather \
                 than returned to its connection pool."
            );
        }
    }
}

#[async_trait]
impl ConnectionPlugin for ConnectionLifetimePlugin {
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
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_tracked(host_spec, ctx, open_func).await
    }

    async fn force_open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_tracked(host_spec, ctx, force_open_func).await
    }

    async fn execute<'a, D, P>(
        &'a self,
        plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if Self::serves_monitor(ctx.plugin_service) {
            return execute_func(wrapper).await;
        }
        let config = match self.config(ctx) {
            Ok(config) => config,
            Err(err) => return (Some(wrapper), Err(err)),
        };

        if self.is_closed() {
            return (Some(wrapper), Err(ConnectionLifetimeError::Expired.into()));
        }
        if !Self::is_expired(&wrapper, config.lifetime) {
            return execute_func(wrapper).await;
        }

        // The plugin service cannot report the transaction state while the
        // pipeline holds the connection, so read it off the connection itself.
        if wrapper.transaction_state() == TransactionState::Active {
            log::debug!(
                "[ConnectionLifetimePlugin] The connection has reached its maximum lifetime, but \
                 the lifetime action is deferred while a transaction is active. Executing '{}' on \
                 the current connection.",
                method.name()
            );
            return execute_func(wrapper).await;
        }

        // A close leaves the expired connection for the service to drop when this
        // call unwinds. A successful reconnect replaces it in `current`, and a
        // failed one keeps it attached.
        let mut current = Some(wrapper);
        let err = match config.action {
            LifetimeAction::Close => {
                self.close(ctx.plugin_service);
                if let Some(expired) = current.as_ref() {
                    Self::abandon(expired);
                }
                ConnectionLifetimeError::Expired.into()
            }
            LifetimeAction::Reconnect => match self.reconnect(plugins, ctx, &mut current).await {
                Ok(()) => ConnectionLifetimeError::Success.into(),
                Err(err) => err,
            },
        };
        (current, Err(err))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HostRole;
    use crate::client_wrapper::AbandonSignal;
    use crate::connection_plugin_service::PartialPluginService;
    use crate::connection_provider::{
        ConnectFuture, ConnectionProvider, ConnectionProviderManager,
    };
    use crate::database_dialect::DatabaseDialect;
    use crate::node_change_options::NodeChangeOptions;
    use crate::plugin_manager::{self, run_execute_chain, run_open};
    use crate::tests::mock::{MockParser, MockWrapper, ScriptedDialect};
    use crate::tests::plugin_env::{OpenLog, PluginEnv, driver_error, host, terminal};
    use rstest::rstest;
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    const WRITER_CLUSTER: &str = "cl-db.cluster-xyz.us-east-1.rds.amazonaws.com";
    const INSTANCE_2: &str = "cl-instance-2.xyz.us-east-1.rds.amazonaws.com";
    const LIFETIME_MS: u64 = 1000;

    /// The network-bound methods of the scripted dialect.
    const NETWORK_BOUND: &[&str] = &[
        db_method::EXECUTE,
        db_method::BEGIN,
        db_method::COMMIT,
        db_method::ROLLBACK,
    ];

    /// Every method name that does not reach the database: connection teardown
    /// and state checks, and the host selection and topology notifications.
    const LOCAL_METHODS: &[&str] = &[
        db_method::CONNECTION_CLOSE,
        db_method::CONNECTION_ISCLOSED,
        db_method::CONNECTION_PING,
        db_method::ACCEPTS_STRATEGY,
        db_method::GET_HOST_SPEC_BY_STRATEGY,
        db_method::NOTIFY_NODE_LIST_CHANGED,
    ];

    /// Hands out connections and records which hosts were dialled. Scripted
    /// outcomes are replayed in order; attempts past the end of the script succeed.
    /// Each connection carries its 1-based connect number and its own abandon
    /// signal, so an abandonment can be matched to the connection it targeted.
    #[derive(Default)]
    struct RecordingProvider {
        hosts: parking_lot::Mutex<Vec<String>>,
        outcomes: parking_lot::Mutex<VecDeque<Result<(), Error>>>,
        signals: parking_lot::Mutex<Vec<AbandonSignal>>,
    }

    impl RecordingProvider {
        fn failing_next(&self, err: Error) {
            self.outcomes.lock().push_back(Err(err));
        }

        fn hosts(&self) -> Vec<String> {
            self.hosts.lock().clone()
        }

        /// Connect numbers of the connections marked abandoned so far, in order.
        fn abandoned(&self) -> Vec<u8> {
            self.signals
                .lock()
                .iter()
                .enumerate()
                .filter(|(_, signal)| signal.is_abandoned())
                .map(|(index, _)| u8::try_from(index + 1).expect("tests make few connects"))
                .collect()
        }
    }

    impl ConnectionProvider<ScriptedDialect> for RecordingProvider {
        fn accepts_url(&self, _protocol: &str, _host_spec: &HostSpec, _props: &Properties) -> bool {
            true
        }

        fn accepts_strategy(&self, _role: Option<HostRole>, _strategy: &str) -> bool {
            false
        }

        fn get_host_spec_by_strategy(
            &self,
            _hosts: &[HostSpec],
            _role: Option<HostRole>,
            _strategy: &str,
            _props: &Properties,
        ) -> Result<HostSpec, Error> {
            Err(Error::configuration("not supported"))
        }

        fn connect<'a>(
            &'a self,
            host_spec: &'a HostSpec,
            _props: &'a Properties,
        ) -> ConnectFuture<'a, MockWrapper> {
            // The signal is recorded for every attempt, failed ones included, so a
            // connect number indexes it directly.
            let signal = AbandonSignal::new();
            let connect_number = {
                let mut hosts = self.hosts.lock();
                hosts.push(host_spec.host.clone());
                self.signals.lock().push(signal.clone());
                u8::try_from(hosts.len()).expect("tests make few connects")
            };
            let outcome = self.outcomes.lock().pop_front();
            Box::pin(async move {
                match outcome {
                    Some(Err(err)) => Err(err),
                    Some(Ok(())) | None => {
                        let mut wrapper = MockWrapper::with_abandon_signal(signal);
                        wrapper.inner_mut().push(connect_number);
                        Ok(wrapper)
                    }
                }
            })
        }

        fn target_name(&self) -> &str {
            "recording"
        }
    }

    /// Records the properties the open pipeline hands to the driver step, sorted
    /// by name, one entry per physical connect.
    #[derive(Debug, Default)]
    struct RecordingParser {
        props: parking_lot::Mutex<Vec<Vec<(String, String)>>>,
    }

    impl RecordingParser {
        fn props(&self) -> Vec<Vec<(String, String)>> {
            self.props.lock().clone()
        }
    }

    impl ConnectionStringParser for RecordingParser {
        fn parse(
            &self,
            _url: &str,
        ) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
            Ok(Properties::new())
        }

        fn build_url(&self, props: &Properties, host: &str, port: u16) -> String {
            self.props.lock().push(sorted(props));
            format!("mock://{host}:{port}")
        }
    }

    /// A chain of this plugin and the terminal plugin, over a provider that
    /// records every physical connect.
    struct Harness {
        env: PluginEnv,
        provider: Arc<RecordingProvider>,
        parser: RecordingParser,
    }

    impl Harness {
        fn new(props: &[(&str, &str)]) -> Self {
            let mut env = PluginEnv::new(WRITER_CLUSTER, []);
            for (name, value) in props {
                env = env.prop(name, value);
            }
            let provider = Arc::new(RecordingProvider::default());
            env.providers = ConnectionProviderManager::with_connection_provider(Arc::clone(
                &provider,
            )
                as Arc<dyn ConnectionProvider<ScriptedDialect>>);
            env.plugins.insert(
                0,
                ConnectionPluginEnum::ConnectionLifetimePlugin(ConnectionLifetimePlugin::new(
                    NETWORK_BOUND,
                )),
            );
            Self {
                env,
                provider,
                parser: RecordingParser::default(),
            }
        }

        fn ctx(&self) -> PipelineContext<'_, ScriptedDialect, RecordingParser> {
            PipelineContext::new(
                self.env.props.clone(),
                &self.env.dialect,
                &self.parser,
                &self.env.holder,
                Arc::clone(&self.env.core),
                &self.env.providers,
                #[cfg(feature = "iam")]
                None,
            )
        }

        fn with_action(action: &str) -> Self {
            Self::new(&[
                (CONNECTION_LIFETIME_MS.name, "1000"),
                (CONNECTION_LIFETIME_ACTION.name, action),
            ])
        }

        /// Opens the application's connection and installs it, as connection setup
        /// does.
        async fn connect(&self) -> Result<(), Error> {
            let url_host = self.env.holder.initial_connection_host_spec().unwrap();
            let ctx = self.ctx();
            let wrapper = run_open(&self.env.plugins, &url_host, &ctx, None, true).await?;
            drop(ctx);
            self.env
                .holder
                .set_initial_connection(&self.env.plugins, wrapper, url_host, None)
                .await;
            Ok(())
        }

        /// Runs `method` through the execute pipeline. Returns the outcome and
        /// whether the call reached the connection.
        async fn call(&self, method: &str) -> (Result<(), Error>, bool) {
            self.call_with(method, |_| {}).await
        }

        /// Like `call`, after `prepare` has adjusted the call's context.
        async fn call_with(
            &self,
            method: &str,
            prepare: impl FnOnce(&PipelineContext<'_, ScriptedDialect, RecordingParser>),
        ) -> (Result<(), Error>, bool) {
            let ran = Arc::new(AtomicBool::new(false));
            let ran_in_call = Arc::clone(&ran);
            let ctx = self.ctx();
            prepare(&ctx);
            let method = DBMethod::new(method, false, false, false, false);
            let result = run_execute_chain(
                self.env.plugins.as_slice(),
                &ctx,
                &method,
                move |wrapper| async move {
                    ran_in_call.store(true, Ordering::SeqCst);
                    (wrapper, Ok(()))
                },
            )
            .await;
            (result, ran.load(Ordering::SeqCst))
        }

        fn has_connection(&self) -> bool {
            self.env.holder.expect_full().has_client_wrapper()
        }
    }

    fn sorted(props: &Properties) -> Vec<(String, String)> {
        let mut pairs: Vec<_> = props
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        pairs.sort();
        pairs
    }

    async fn advance_ms(ms: u64) {
        tokio::time::advance(Duration::from_millis(ms)).await;
    }

    fn lifetime_error(result: Result<(), Error>) -> ConnectionLifetimeError {
        match result {
            Err(Error::ConnectionLifetime(err)) => err,
            other => panic!("expected a connection lifetime error, got {other:?}"),
        }
    }

    // ─── Configuration ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn a_missing_lifetime_fails_the_connect() {
        let harness = Harness::new(&[]);

        let err = harness.connect().await.expect_err("connect is rejected");

        assert!(err.to_string().contains("connection_lifetime_ms"), "{err}");
        assert!(harness.provider.hosts().is_empty(), "nothing was dialled");
    }

    #[rstest]
    #[case::zero("0")]
    #[case::negative("-1")]
    #[case::fraction("1.5")]
    #[case::not_a_number("abc")]
    #[case::empty("")]
    #[case::blank("  ")]
    #[tokio::test]
    async fn an_invalid_lifetime_fails_the_connect(#[case] value: &str) {
        let harness = Harness::new(&[(CONNECTION_LIFETIME_MS.name, value)]);

        let err = harness.connect().await.expect_err("connect is rejected");

        assert!(matches!(err, Error::Configuration(_)), "{err:?}");
        assert!(err.to_string().contains(&format!("'{value}'")), "{err}");
        assert!(harness.provider.hosts().is_empty(), "nothing was dialled");
    }

    #[rstest]
    #[case::unknown("open")]
    #[case::empty("")]
    #[case::misspelled("re connect")]
    #[tokio::test]
    async fn an_invalid_action_fails_the_connect(#[case] action: &str) {
        let harness = Harness::with_action(action);

        let err = harness.connect().await.expect_err("connect is rejected");

        assert!(
            err.to_string().contains("connection_lifetime_action"),
            "{err}"
        );
        assert!(harness.provider.hosts().is_empty(), "nothing was dialled");
    }

    #[rstest]
    #[case::default(None, LifetimeAction::Reconnect)]
    #[case::close(Some("close"), LifetimeAction::Close)]
    #[case::upper_case_close(Some(" CLOSE "), LifetimeAction::Close)]
    #[case::mixed_case_reconnect(Some("ReConnect"), LifetimeAction::Reconnect)]
    fn the_action_ignores_case_and_whitespace(
        #[case] action: Option<&str>,
        #[case] expected: LifetimeAction,
    ) {
        let mut props = Properties::new();
        props.set(CONNECTION_LIFETIME_MS.name, "250");
        if let Some(action) = action {
            props.set(CONNECTION_LIFETIME_ACTION.name, action);
        }

        let config = LifetimeConfig::from_properties(&props).unwrap();

        assert_eq!(config.action, expected);
        assert_eq!(config.lifetime, Duration::from_millis(250));
    }

    #[rstest]
    #[case::minimum("1", 1)]
    #[case::plain("300000", 300_000)]
    #[case::surrounding_whitespace(" 300000 ", 300_000)]
    fn a_valid_lifetime_is_parsed(#[case] value: &str, #[case] expected_ms: u64) {
        let mut props = Properties::new();
        props.set(CONNECTION_LIFETIME_MS.name, value);

        let config = LifetimeConfig::from_properties(&props).unwrap();

        assert_eq!(config.lifetime, Duration::from_millis(expected_ms));
    }

    #[test]
    fn subscribes_to_network_bound_methods_and_connection_lifecycle_only() {
        let plugin = ConnectionLifetimePlugin::new(NETWORK_BOUND);

        let expected: HashSet<&str> = NETWORK_BOUND
            .iter()
            .copied()
            .chain([db_method::OPEN, db_method::FORCE_OPEN])
            .collect();
        assert_eq!(plugin.subscribed_methods(), &expected);
    }

    // ─── Expiration ─────────────────────────────────────────────────────────

    #[tokio::test(start_paused = true)]
    async fn a_call_before_expiry_runs_and_the_boundary_is_inclusive() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();

        advance_ms(LIFETIME_MS - 1).await;
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(result.is_ok() && ran, "{result:?}");

        advance_ms(1).await;
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
        assert!(!ran, "the pending call is not executed");
    }

    #[tokio::test(start_paused = true)]
    async fn local_methods_never_trigger_the_action() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS * 2).await;

        for method in LOCAL_METHODS {
            let (result, ran) = harness.call(method).await;
            assert!(result.is_ok() && ran, "{method}: {result:?}");
        }
        assert!(harness.has_connection());

        let (result, _) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
    }

    // ─── Close ──────────────────────────────────────────────────────────────

    #[tokio::test(start_paused = true)]
    async fn close_drops_the_connection_and_every_later_call_fails() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;

        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
        assert!(!ran);
        assert!(
            !harness.has_connection(),
            "the expired connection is closed"
        );

        for method in [db_method::EXECUTE, db_method::BEGIN] {
            let (result, ran) = harness.call(method).await;
            assert!(
                matches!(lifetime_error(result), ConnectionLifetimeError::Expired),
                "{method}"
            );
            assert!(!ran, "{method}");
        }
        assert_eq!(harness.provider.hosts().len(), 1, "close never reconnects");
    }

    #[tokio::test(start_paused = true)]
    async fn close_abandons_the_expired_connection_so_its_pool_closes_it() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();

        advance_ms(LIFETIME_MS - 1).await;
        let _ = harness.call(db_method::EXECUTE).await;
        assert!(harness.provider.abandoned().is_empty(), "not expired yet");

        advance_ms(1).await;
        let _ = harness.call(db_method::EXECUTE).await;
        let _ = harness.call(db_method::EXECUTE).await;

        assert_eq!(
            harness.provider.abandoned(),
            vec![1],
            "abandoned exactly once"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_stays_terminal_if_another_connection_is_installed() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;
        let _ = harness.call(db_method::EXECUTE).await;

        harness.connect().await.unwrap();
        let (result, ran) = harness.call(db_method::EXECUTE).await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
        assert!(!ran);
    }

    // ─── Transactions ───────────────────────────────────────────────────────

    #[rstest]
    #[case::close("close")]
    #[case::reconnect("reconnect")]
    #[tokio::test(start_paused = true)]
    async fn an_open_transaction_defers_the_action_until_it_ends(#[case] action: &str) {
        let harness = Harness::with_action(action);
        harness.connect().await.unwrap();
        harness
            .env
            .holder
            .set_transaction_state(TransactionState::Active);
        advance_ms(LIFETIME_MS).await;

        for method in [db_method::EXECUTE, db_method::COMMIT] {
            let (result, ran) = harness.call(method).await;
            assert!(result.is_ok() && ran, "{method}: {result:?}");
        }
        assert_eq!(harness.provider.hosts().len(), 1, "no reconnect yet");

        // Deferral did not restart the lifetime, so the next call outside a
        // transaction runs the action at once.
        harness
            .env
            .holder
            .set_transaction_state(TransactionState::None);
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        let expected = match action {
            "close" => ConnectionLifetimeError::Expired,
            _ => ConnectionLifetimeError::Success,
        };
        assert_eq!(
            std::mem::discriminant(&lifetime_error(result)),
            std::mem::discriminant(&expected)
        );
        assert!(!ran);
    }

    // ─── Reconnect ──────────────────────────────────────────────────────────

    #[tokio::test(start_paused = true)]
    async fn reconnect_goes_to_the_original_host_and_skips_the_call() {
        let harness = Harness::with_action("reconnect");
        harness.connect().await.unwrap();
        // Later routing moved the connection and the initial host spec to an
        // instance, as stale-DNS handling and failover do.
        harness
            .env
            .holder
            .set_initial_connection_host_spec(host(INSTANCE_2, HostRole::Writer));
        harness
            .env
            .holder
            .set_current_host(host(INSTANCE_2, HostRole::Writer));
        advance_ms(LIFETIME_MS).await;

        let (result, ran) = harness.call(db_method::EXECUTE).await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        assert!(!ran, "the pending call is not executed");
        assert_eq!(
            harness.provider.hosts(),
            vec![WRITER_CLUSTER, WRITER_CLUSTER]
        );
        assert!(harness.has_connection(), "the replacement is installed");
        assert_eq!(
            harness.env.holder.current_host().map(|h| h.host),
            Some(WRITER_CLUSTER.to_string())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reconnect_passes_the_full_original_properties() {
        let harness = Harness::new(&[
            (CONNECTION_LIFETIME_MS.name, "1000"),
            (CONNECTION_LIFETIME_ACTION.name, "reconnect"),
            ("user", "app_user"),
            ("password", "<password>"),
            ("database", "app_db"),
        ]);
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;

        let (result, _) = harness.call(db_method::EXECUTE).await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        let props = harness.parser.props();
        let (initial, reconnect) = (props.first().unwrap(), props.last().unwrap());
        assert_eq!(harness.provider.hosts().len(), 2);
        assert_eq!(reconnect, &sorted(&harness.env.props));
        assert_eq!(reconnect, initial, "same as the initial connect");
    }

    /// A reconnect reads the properties of the call that triggered it, so a
    /// credential another plugin refreshed in them, as IAM authentication does,
    /// reaches the replacement connection.
    #[tokio::test(start_paused = true)]
    async fn reconnect_uses_the_properties_of_the_triggering_call() {
        let harness = Harness::new(&[
            (CONNECTION_LIFETIME_MS.name, "1000"),
            (CONNECTION_LIFETIME_ACTION.name, "reconnect"),
            ("user", "app_user"),
            ("password", "<expired-token>"),
        ]);
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;

        let (result, _) = harness
            .call_with(db_method::EXECUTE, |ctx| {
                ctx.with_props_mut(|props| props.set("password", "<refreshed-token>"));
            })
            .await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        let mut expected = harness.env.props.clone();
        expected.set("password", "<refreshed-token>");
        assert_eq!(harness.parser.props().last(), Some(&sorted(&expected)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_successful_reconnect_restarts_the_lifetime() {
        let harness = Harness::with_action("reconnect");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;
        let (result, _) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));

        advance_ms(LIFETIME_MS - 1).await;
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(result.is_ok() && ran, "{result:?}");

        advance_ms(1).await;
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        assert!(!ran);
        assert_eq!(harness.provider.hosts().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_successful_reconnect_abandons_only_the_superseded_connection() {
        let harness = Harness::with_action("reconnect");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;

        let (result, _) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        assert_eq!(harness.provider.abandoned(), vec![1]);

        advance_ms(LIFETIME_MS).await;
        let _ = harness.call(db_method::EXECUTE).await;
        assert_eq!(
            harness.provider.abandoned(),
            vec![1, 2],
            "the replacement is abandoned once it expires, never while in use"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_reconnect_keeps_the_cause_and_the_expired_lifetime() {
        let harness = Harness::with_action("reconnect");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS).await;
        harness.provider.failing_next(driver_error("08001"));

        let (result, ran) = harness.call(db_method::EXECUTE).await;

        let err = lifetime_error(result);
        assert!(!err.is_connection_dead(), "the expired connection is kept");
        assert!(!err.is_operation_retriable(), "the next call reconnects");
        let ConnectionLifetimeError::Failed { cause } = err else {
            panic!("expected Failed");
        };
        let cause = cause
            .downcast_ref::<Error>()
            .expect("the cause is the connect error");
        assert_eq!(cause.error_info().sql_state.as_deref(), Some("08001"));
        assert!(!ran);
        assert!(
            harness.has_connection(),
            "the expired connection stays attached"
        );
        assert!(
            harness.provider.abandoned().is_empty(),
            "the attached connection stays in its pool"
        );

        // The lifetime was not reset, so the next call tries again, and succeeds.
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Success
        ));
        assert!(!ran);
        assert_eq!(harness.provider.hosts().len(), 3);
    }

    // ─── Connections switched by other plugins ──────────────────────────────

    /// Opens a connection through the chain and installs it while the pipeline
    /// holds the current one, as failover does.
    async fn switch_connection(harness: &Harness, open_to_install_ms: u64) {
        let ctx = harness.ctx();
        let target = host(INSTANCE_2, HostRole::Writer);
        let replacement = run_open(&harness.env.plugins, &target, &ctx, None, false)
            .await
            .unwrap();
        drop(ctx);
        advance_ms(open_to_install_ms).await;
        let holder = &harness.env.holder;
        holder
            .with_client_wrapper_async(|wrapper| async move {
                let mut current = Some(wrapper);
                let _ = holder
                    .set_current_connection(
                        &harness.env.plugins,
                        &mut current,
                        replacement,
                        target,
                        None,
                    )
                    .await;
                (current, ())
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_installed_by_another_plugin_is_timed_from_its_open() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();
        advance_ms(600).await;
        switch_connection(&harness, 300).await;

        // The replacement opened at t=600 and was installed at t=900. It is timed
        // from its open, so it expires at t=1600.
        advance_ms(LIFETIME_MS - 300 - 1).await;
        let (result, ran) = harness.call(db_method::EXECUTE).await;
        assert!(result.is_ok() && ran, "{result:?}");

        advance_ms(1).await;
        let (result, _) = harness.call(db_method::EXECUTE).await;
        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
    }

    /// A connection this plugin never opened, as a parked one is when read/write
    /// splitting hands it back. Its age travels with it, so an already-expired
    /// connection coming back does not get a fresh lifetime.
    #[tokio::test(start_paused = true)]
    async fn a_connection_restored_by_another_plugin_keeps_its_own_age() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();

        // Opened now, installed only after its lifetime has run out.
        let parked = MockWrapper::new();
        advance_ms(LIFETIME_MS).await;

        let holder = &harness.env.holder;
        let plugins = &harness.env.plugins;
        holder
            .with_client_wrapper_async(|wrapper| async move {
                let mut current = Some(wrapper);
                let _ = holder
                    .set_current_connection(
                        plugins,
                        &mut current,
                        parked,
                        host(INSTANCE_2, HostRole::Writer),
                        None,
                    )
                    .await;
                (current, ())
            })
            .await;

        let (result, ran) = harness.call(db_method::EXECUTE).await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
        assert!(!ran, "the expired connection served the call");
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_only_change_keeps_the_age_of_the_connection() {
        let harness = Harness::with_action("close");
        harness.connect().await.unwrap();
        advance_ms(LIFETIME_MS - 1).await;

        plugin_manager::notify_connection_changed(
            &harness.env.plugins,
            NodeChangeOptions::Hostname.into(),
            None,
        );
        advance_ms(1).await;
        let (result, _) = harness.call(db_method::EXECUTE).await;

        assert!(matches!(
            lifetime_error(result),
            ConnectionLifetimeError::Expired
        ));
    }

    // ─── Monitors ───────────────────────────────────────────────────────────

    #[tokio::test]
    async fn monitor_connections_are_not_checked_or_timed() {
        // No lifetime is configured: a monitor chain built from the same properties
        // must still connect.
        let holder = PluginServiceHolder::<ScriptedDialect>::Partial(PartialPluginService::new(
            Properties::new(),
            format!("mock://{WRITER_CLUSTER}:5432"),
            DatabaseDialect::from_code("aurora_pg").unwrap(),
        ));
        let dialect = ScriptedDialect::default();
        let providers = ConnectionProviderManager::new();
        let ctx = PipelineContext::new(
            Properties::new(),
            &dialect,
            &MockParser,
            &holder,
            Arc::new(crate::CoreServicesContainer::new()),
            &providers,
            #[cfg(feature = "iam")]
            None,
        );
        let plugin = ConnectionLifetimePlugin::new(NETWORK_BOUND);
        let log = OpenLog::always_ok();

        let result = ConnectionPlugin::force_open(
            &plugin,
            &[],
            &host(WRITER_CLUSTER, HostRole::Writer),
            &ctx,
            true,
            &*terminal(Arc::clone(&log)),
        )
        .await;

        assert!(result.is_ok(), "{:?}", result.err());
        assert_eq!(log.attempts(), 1);
        assert!(plugin.state.lock().config.is_none());
        assert!(plugin.state.lock().original_host.is_none());
    }
}
