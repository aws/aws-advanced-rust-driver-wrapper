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

//! Failover for a single-region cluster.
//!
//! The pipeline work lives in `FailoverCore` and the choice of replacement host
//! in `RegionalFailover`; this plugin is
//! the pairing of the two. The global-database plugin pairs the same core with a
//! region-aware scope instead.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::{
    ConnectionStringParser, DriverDialect, Error, HostSpec, PipelineContext, WrapperProperty,
    db_method::{self, DBMethod},
    plugins::{
        ExecuteFunc, ExecuteOutput, OpenFunc,
        connection_plugin::ConnectionPlugin as ConnectionPluginEnum,
        connection_plugin_trait::ConnectionPlugin,
        failover::{failover_core::FailoverCore, failover_scope::FailoverScope},
    },
};

pub const FAILOVER_TIMEOUT_MS: WrapperProperty = WrapperProperty::new(
    "failover_timeout_ms",
    Some("300000"),
    "Maximum allowed time for the failover process.",
);

pub const FAILOVER_MODE: WrapperProperty = WrapperProperty::new(
    "failover_mode",
    None,
    "Set node role to follow during failover.",
);

pub const FAILOVER_READER_HOST_SELECTOR_STRATEGY: WrapperProperty = WrapperProperty::new(
    "failover_reader_host_selector_strategy",
    Some("random"),
    "The strategy that should be used to select a new reader host while opening a new connection.",
);

pub const ENABLE_CONNECT_FAILOVER: WrapperProperty = WrapperProperty::with_choices(
    "enable_connect_failover",
    Some("false"),
    "Enable/disable cluster-aware failover if the initial connection to the database fails due to a network exception. Note that this may result in a connection to a different instance in the cluster than was specified by the URL.",
    &["true", "false"],
);

pub const SKIP_FAILOVER_ON_INTERRUPTED_THREAD: WrapperProperty = WrapperProperty::with_choices(
    "skip_failover_on_interrupted_thread",
    Some("false"),
    "Enable to skip failover if the current thread is interrupted.",
    &["true", "false"],
);

/// Failover plugin: reacts to connection failures by switching to a healthy
/// host and reports the outcome as a `FailoverError`.
pub struct FailoverPlugin {
    subscribed_methods: HashSet<&'static str>,
    core: FailoverCore,
    scope: FailoverScope,
}

impl std::fmt::Debug for FailoverPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverPlugin")
            .field("core", &self.core)
            .field("scope", &self.scope)
            .finish()
    }
}

impl Default for FailoverPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl FailoverPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            core: FailoverCore::new(),
            scope: FailoverScope::regional(),
        }
    }
}

#[async_trait]
impl ConnectionPlugin for FailoverPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.core
            .open(
                &self.scope,
                plugins,
                host_spec,
                ctx,
                is_initial_connection,
                open_func,
            )
            .await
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
        self.core
            .execute(&self.scope, plugins, wrapper, method, ctx, execute_func)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HostRole;
    use crate::client_wrapper::{ClientWrapper, TransactionState};
    use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
    use crate::failover_error::FailoverError;
    use crate::plugins::connection_plugin::AnyResult;
    use crate::plugins::failover::failover_mode::FailoverMode;
    use crate::tests::mock::{MockWrapper, ScriptedDialect};
    use crate::tests::plugin_env::{
        OpenLog, PluginEnv, StagedProvider, driver_error, host, terminal,
    };
    use rstest::rstest;
    use std::sync::{Arc, Mutex};
    use tokio::time::Duration;

    const WRITER_CLUSTER: &str = "fo-db.cluster-xyz.us-east-1.rds.amazonaws.com";
    const READER_CLUSTER: &str = "fo-db.cluster-ro-xyz.us-east-1.rds.amazonaws.com";
    const CUSTOM_CLUSTER: &str = "fo-db.cluster-custom-xyz.us-east-1.rds.amazonaws.com";
    const INSTANCE_1: &str = "fo-instance-1.xyz.us-east-1.rds.amazonaws.com";
    const INSTANCE_2: &str = "fo-instance-2.xyz.us-east-1.rds.amazonaws.com";
    const PROXY: &str = "fo-db.proxy-xyz.us-east-1.rds.amazonaws.com";

    // PostgreSQL SQL states, matching PgErrorHandler.
    const SQL_STATE_NETWORK: &str = "08006";
    const SQL_STATE_CONNECTION_REJECTED: &str = "08004";
    const SQL_STATE_LOGIN: &str = "28P01";
    const SQL_STATE_READ_ONLY: &str = "25006";
    const SQL_STATE_SYNTAX: &str = "42601";

    fn two_host_topology() -> Vec<HostSpec> {
        vec![
            host(INSTANCE_1, HostRole::Writer),
            host(INSTANCE_2, HostRole::Reader),
        ]
    }

    /// A plugin whose configuration has been resolved, as it would be after the
    /// first `open`.
    fn initialized(env: &PluginEnv) -> FailoverPlugin {
        let plugin = FailoverPlugin::new();
        plugin
            .core
            .init(&plugin.scope, &env.holder, &env.props)
            .expect("mode resolves");
        plugin
    }

    fn mode_of(plugin: &FailoverPlugin) -> FailoverMode {
        plugin
            .scope
            .as_regional()
            .expect("the single-region plugin uses the regional scope")
            .failover_mode()
    }

    // ─── Subscription and direct execution ───────────────────────────────────

    #[test]
    fn subscribes_to_every_method() {
        let plugin = FailoverPlugin::new();
        let methods = ConnectionPlugin::subscribed_methods(&plugin);
        assert!(methods.contains(&db_method::ALL));
    }

    #[rstest]
    #[case::close(db_method::CONNECTION_CLOSE, true)]
    #[case::is_closed(db_method::CONNECTION_ISCLOSED, true)]
    #[case::ping(db_method::CONNECTION_PING, false)]
    #[case::execute(db_method::EXECUTE, false)]
    #[case::commit("commit", false)]
    fn direct_execute_methods_bypass_failover(#[case] method: &str, #[case] expected: bool) {
        assert_eq!(FailoverCore::can_direct_execute(method), expected);
    }

    // ─── Mode resolution ────────────────────────────────────────────────────

    #[rstest]
    #[case::writer_cluster(WRITER_CLUSTER, FailoverMode::StrictWriter)]
    #[case::reader_cluster(READER_CLUSTER, FailoverMode::ReaderOrWriter)]
    #[case::instance(INSTANCE_1, FailoverMode::StrictWriter)]
    #[case::custom_cluster(CUSTOM_CLUSTER, FailoverMode::StrictWriter)]
    #[case::plain_host("localhost", FailoverMode::StrictWriter)]
    fn mode_is_derived_from_the_endpoint(#[case] url_host: &str, #[case] expected: FailoverMode) {
        let env = PluginEnv::new(url_host, []);
        assert_eq!(mode_of(&initialized(&env)), expected);
    }

    #[rstest]
    #[case::strict_writer("strict_writer", FailoverMode::StrictWriter)]
    #[case::strict_reader("strict_reader", FailoverMode::StrictReader)]
    #[case::reader_or_writer("reader_or_writer", FailoverMode::ReaderOrWriter)]
    #[case::mixed_case("Strict_Reader", FailoverMode::StrictReader)]
    fn an_explicit_mode_overrides_the_endpoint(
        #[case] value: &str,
        #[case] expected: FailoverMode,
    ) {
        // The endpoint would resolve to StrictWriter on its own.
        let env = PluginEnv::new(WRITER_CLUSTER, []).prop(FAILOVER_MODE.name, value);
        assert_eq!(mode_of(&initialized(&env)), expected);
    }

    #[test]
    fn an_unrecognized_mode_is_rejected() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).prop(FAILOVER_MODE.name, "sideways");
        let plugin = FailoverPlugin::new();

        let err = plugin
            .core
            .init(&plugin.scope, &env.holder, &env.props)
            .expect_err("an unknown mode cannot be honoured")
            .to_string();

        assert!(err.contains("sideways"), "{err}");
    }

    #[test]
    fn mode_resolution_runs_once() {
        let env = PluginEnv::new(READER_CLUSTER, []);
        let plugin = initialized(&env);
        assert_eq!(mode_of(&plugin), FailoverMode::ReaderOrWriter);

        // A later call with a conflicting property must not re-resolve: the
        // endpoint type is fixed for the life of the connection.
        let mut later = env.props.clone();
        later.set(FAILOVER_MODE.name, "strict_writer");
        plugin
            .core
            .init(&plugin.scope, &env.holder, &later)
            .unwrap();

        assert_eq!(mode_of(&plugin), FailoverMode::ReaderOrWriter);
    }

    #[test]
    fn mode_resolution_needs_an_initial_host() {
        // A service with no initial host spec cannot classify the endpoint.
        let env = PluginEnv::new(WRITER_CLUSTER, []);
        let service = PluginService::<ScriptedDialect>::new(
            env.props.clone(),
            format!("mock://{WRITER_CLUSTER}:5432"),
            crate::driver_dialect::DatabaseFamily::Postgres,
            None,
        )
        .unwrap();
        let bare = PluginServiceHolder::Full(service);
        let plugin = FailoverPlugin::new();

        let err = plugin
            .core
            .init(&plugin.scope, &bare, &env.props)
            .expect_err("classification is impossible without an endpoint")
            .to_string();

        assert!(err.contains("initial connection host spec"), "{err}");
    }

    #[rstest]
    #[case::strict_writer(WRITER_CLUSTER, true)]
    #[case::reader_cluster(READER_CLUSTER, false)]
    fn strict_writer_mode_is_reported(#[case] url_host: &str, #[case] expected: bool) {
        let env = PluginEnv::new(url_host, []);
        let plugin = initialized(&env);
        assert_eq!(plugin.scope.is_strict_writer_mode(&env.holder), expected);
    }

    // ─── Failover eligibility ───────────────────────────────────────────────

    #[test]
    fn failover_is_enabled_for_a_cluster_with_hosts() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        assert!(initialized(&env).core.is_failover_enabled(&env.holder));
    }

    #[test]
    fn failover_is_disabled_without_a_topology() {
        // An empty host list means there is nowhere to fail over to.
        let env = PluginEnv::new(WRITER_CLUSTER, []);
        assert!(!initialized(&env).core.is_failover_enabled(&env.holder));
    }

    #[test]
    fn failover_is_disabled_behind_rds_proxy() {
        // The proxy handles failover itself; the wrapper must not also switch hosts.
        let env = PluginEnv::new(PROXY, []).topology(two_host_topology());
        assert!(!initialized(&env).core.is_failover_enabled(&env.holder));
    }

    // ─── Which errors trigger a host switch ─────────────────────────────────

    fn triggers_switch(plugin: &FailoverPlugin, env: &PluginEnv, sql_state: &str) -> bool {
        plugin.core.should_err_trigger_connection_switch(
            &plugin.scope,
            &driver_error(sql_state),
            &env.holder,
            &env.props,
        )
    }

    #[rstest]
    #[case::connection_failure(SQL_STATE_NETWORK)]
    // A writer rejecting connections during a failover reports "08004", which is
    // also a login error. It must still trigger a switch.
    #[case::connection_rejected(SQL_STATE_CONNECTION_REJECTED)]
    fn a_network_error_triggers_a_switch(#[case] sql_state: &str) {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        assert!(triggers_switch(&initialized(&env), &env, sql_state));
    }

    #[test]
    fn a_login_only_error_does_not_trigger_a_switch() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        assert!(!triggers_switch(&initialized(&env), &env, SQL_STATE_LOGIN));
    }

    #[test]
    fn an_unrelated_error_does_not_trigger_a_switch() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        assert!(!triggers_switch(&initialized(&env), &env, SQL_STATE_SYNTAX));
    }

    #[rstest]
    // A read-only error means the writer was demoted, so a strict_writer
    // connection has to move. A reader-tolerant mode is already where it wants
    // to be and stays put.
    #[case::strict_writer(WRITER_CLUSTER, true)]
    #[case::reader_or_writer(READER_CLUSTER, false)]
    fn a_read_only_error_triggers_a_switch_only_for_strict_writer(
        #[case] url_host: &str,
        #[case] expected: bool,
    ) {
        let env = PluginEnv::new(url_host, []).topology(two_host_topology());
        assert_eq!(
            triggers_switch(&initialized(&env), &env, SQL_STATE_READ_ONLY),
            expected
        );
    }

    #[test]
    fn no_error_triggers_a_switch_when_the_thread_is_interrupted() {
        let env = PluginEnv::new(WRITER_CLUSTER, [])
            .topology(two_host_topology())
            .prop(SKIP_FAILOVER_ON_INTERRUPTED_THREAD.name, "true");
        assert!(!triggers_switch(
            &initialized(&env),
            &env,
            SQL_STATE_NETWORK
        ));
    }

    #[test]
    fn no_error_triggers_a_switch_when_failover_is_disabled() {
        let env = PluginEnv::new(PROXY, []).topology(two_host_topology());
        assert!(!triggers_switch(
            &initialized(&env),
            &env,
            SQL_STATE_NETWORK
        ));
    }

    // ─── How success is reported ────────────────────────────────────────────

    #[test]
    fn success_outside_a_transaction_asks_for_a_session_reset() {
        let env = PluginEnv::new(WRITER_CLUSTER, []);

        assert!(matches!(
            FailoverCore::return_failover_success(&env.holder, false),
            FailoverError::Success { .. }
        ));
    }

    #[test]
    fn success_mid_transaction_reports_an_unknown_outcome() {
        let env = PluginEnv::new(WRITER_CLUSTER, []);

        assert!(matches!(
            FailoverCore::return_failover_success(&env.holder, true),
            FailoverError::TransactionStateUnknown { .. }
        ));
    }

    /// The failover outcome depends only on the connection that failed. Running a
    /// failover inside a transaction first must not turn a later failover outside
    /// one into `TransactionStateUnknown`.
    #[rstest]
    #[case::outside_transaction(&[false], false)]
    #[case::inside_transaction(&[true], true)]
    #[case::outside_after_inside(&[true, false], false)]
    fn failover_outcome_reflects_only_the_failed_connection(
        #[case] failovers: &[bool],
        #[case] last_is_unknown: bool,
    ) {
        let env = PluginEnv::new(WRITER_CLUSTER, []);

        let last = failovers
            .iter()
            .map(|&was_in_transaction| {
                FailoverCore::return_failover_success(&env.holder, was_in_transaction)
            })
            .last()
            .expect("at least one failover case");

        assert_eq!(
            matches!(last, FailoverError::TransactionStateUnknown { .. }),
            last_is_unknown,
            "unexpected outcome: {last:?}"
        );
    }

    /// The failed connection was not in a transaction, so the outcome depends on
    /// the attached connection's state. `Unknown` counts as in a transaction, and
    /// the state is cleared either way.
    #[rstest]
    #[case::none(TransactionState::None, false)]
    #[case::active(TransactionState::Active, true)]
    #[case::unknown(TransactionState::Unknown, true)]
    #[tokio::test]
    async fn the_attached_transaction_state_decides_the_outcome(
        #[case] attached: TransactionState,
        #[case] expect_unknown: bool,
    ) {
        let env = PluginEnv::new(WRITER_CLUSTER, [])
            .connected(INSTANCE_1, HostRole::Writer, false)
            .await;
        env.holder.set_transaction_state(attached);
        assert_eq!(env.holder.transaction_state(), attached);

        let outcome = FailoverCore::return_failover_success(&env.holder, false);

        assert_eq!(
            matches!(outcome, FailoverError::TransactionStateUnknown { .. }),
            expect_unknown,
            "unexpected outcome: {outcome:?}"
        );
        assert_eq!(env.holder.transaction_state(), TransactionState::None);
    }

    // ─── Open pipeline ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn open_delegates_downstream_when_connect_failover_is_off() {
        let env = PluginEnv::new(INSTANCE_1, []).topology(two_host_topology());
        let plugin = FailoverPlugin::new();
        let log = OpenLog::always_ok();
        let target = host(INSTANCE_1, HostRole::Writer);

        let result = ConnectionPlugin::open(
            &plugin,
            &env.plugins,
            &target,
            &env.ctx(),
            false,
            &*terminal(Arc::clone(&log)),
        )
        .await;

        assert!(result.is_ok(), "{:?}", result.err());
        assert_eq!(log.hosts(), vec![INSTANCE_1.to_string()]);
    }

    #[tokio::test]
    async fn open_reports_a_downstream_failure_when_connect_failover_is_off() {
        // With connect failover off the plugin must not try to rescue a failed
        // initial connection; the caller sees the driver's own error.
        let env = PluginEnv::new(INSTANCE_1, []).topology(two_host_topology());
        let plugin = FailoverPlugin::new();
        let log = OpenLog::new([Err(driver_error(SQL_STATE_NETWORK))]);
        let target = host(INSTANCE_1, HostRole::Writer);

        let result = ConnectionPlugin::open(
            &plugin,
            &env.plugins,
            &target,
            &env.ctx(),
            false,
            &*terminal(Arc::clone(&log)),
        )
        .await;

        assert!(result.is_err());
        assert_eq!(log.attempts(), 1, "no retry is attempted");
    }

    #[tokio::test]
    async fn connect_failover_rescues_a_failed_connect_onto_the_new_writer() {
        // The dialled instance refuses the connect and the election has already
        // moved the writer, so the rescue has one candidate and it is not the
        // host the caller asked for.
        let env = PluginEnv::new(INSTANCE_1, [false])
            .prop(ENABLE_CONNECT_FAILOVER.name, "true")
            .topology(two_host_topology())
            .provider(StagedProvider::fetching(vec![host(
                INSTANCE_2,
                HostRole::Writer,
            )]));
        let log = OpenLog::new([Err(driver_error(SQL_STATE_NETWORK))]);

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(INSTANCE_1, HostRole::Writer),
            &env.ctx(),
            false,
            &*terminal(Arc::clone(&log)),
        )
        .await;

        assert!(result.is_ok(), "{:?}", result.err());
        assert_eq!(
            log.attempts(),
            1,
            "the rescue does not reuse the open chain"
        );
        assert_eq!(env.unread_roles(), 0, "the new writer's role is verified");
        assert_eq!(
            env.holder.routed_host_spec().map(|h| h.host),
            Some(INSTANCE_2.to_string()),
            "the connection is registered against the new writer"
        );
    }

    // ─── Execute pipeline ───────────────────────────────────────────────────

    /// A terminal execute step that reports `outcome` and records that it ran.
    ///
    /// The returned function borrows nothing, so it adopts whatever lifetime the
    /// `execute` call needs — which is tied to the plugin reference.
    fn execute_terminal<'a>(
        outcome: Result<(), Error>,
        ran: Arc<Mutex<bool>>,
    ) -> ExecuteFunc<'a, ScriptedDialect> {
        Box::new(move |wrapper: MockWrapper| {
            Box::pin(async move {
                *ran.lock().unwrap() = true;
                let result: Result<AnyResult, Error> = match outcome {
                    Ok(()) => Ok(Box::new(()) as AnyResult),
                    Err(error) => Err(error),
                };
                (Some(wrapper), result)
            })
        })
    }

    /// A terminal execute step that fails with `error` after closing its
    /// connection, as a call cut off by `socket_timeout` does.
    fn closing_terminal<'a>(error: Error) -> ExecuteFunc<'a, ScriptedDialect> {
        Box::new(move |wrapper: MockWrapper| {
            Box::pin(async move {
                drop(wrapper);
                (None, Err(error))
            })
        })
    }

    /// When the writer is not re-verified in time, writer failover must fail rather than
    /// connect to the writer named by the topology held before the failure.
    #[tokio::test]
    async fn writer_failover_fails_when_the_topology_wait_expires() {
        let provider = StagedProvider::expiring();
        let env = PluginEnv::new(WRITER_CLUSTER, [false])
            .topology(two_host_topology())
            .prop("failover_timeout_ms", "1000")
            .provider(provider.clone())
            .connected(INSTANCE_1, HostRole::Writer, false)
            .await;
        let plugin = initialized(&env);
        let ran = Arc::new(Mutex::new(false));
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);

        let (_wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            MockWrapper::new(),
            &method,
            &env.ctx(),
            execute_terminal(Err(driver_error(SQL_STATE_NETWORK)), Arc::clone(&ran)),
        )
        .await;

        match result {
            Err(Error::Failover(FailoverError::Failed { cause })) => {
                assert!(
                    cause.to_string().contains("unable to refresh host list"),
                    "unexpected cause: {cause}"
                );
            }
            other => panic!("expected FailoverError::Failed, got {other:?}"),
        }
        assert_eq!(provider.wait_calls(), vec![(true, 1000)]);
        // No connection was opened, so the scripted role answer was never read.
        assert_eq!(env.unread_roles(), 1);
    }

    /// A successful failover swaps the new connection into the wrapper the call
    /// carries, so the pipeline stores the new connection, and moves the current
    /// host to the new writer.
    #[tokio::test]
    async fn writer_failover_replaces_the_carried_connection() {
        let env = PluginEnv::new(WRITER_CLUSTER, [false])
            .topology(two_host_topology())
            .provider(StagedProvider::fetching(vec![
                host(INSTANCE_1, HostRole::Reader),
                host(INSTANCE_2, HostRole::Writer),
            ]))
            .connected(INSTANCE_1, HostRole::Writer, false)
            .await;
        let plugin = initialized(&env);
        let ran = Arc::new(Mutex::new(false));
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);
        let mut failed = MockWrapper::new();
        failed.inner_mut().push(1);

        let (mut wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            failed,
            &method,
            &env.ctx(),
            execute_terminal(Err(driver_error(SQL_STATE_NETWORK)), Arc::clone(&ran)),
        )
        .await;

        assert!(
            matches!(result, Err(Error::Failover(FailoverError::Success { .. }))),
            "{result:?}"
        );
        assert!(
            wrapper
                .as_mut()
                .expect("failover installs a connection")
                .inner_mut()
                .is_empty(),
            "the failed connection is replaced by the new one"
        );
        assert_eq!(
            env.holder.current_host().map(|h| h.host),
            Some(INSTANCE_2.to_string())
        );
    }

    /// A call that closed its connection before failing (a socket timeout)
    /// carries no wrapper back; failover still installs the new connection.
    #[tokio::test]
    async fn writer_failover_after_a_closed_call_installs_the_new_connection() {
        let env = PluginEnv::new(WRITER_CLUSTER, [false])
            .topology(two_host_topology())
            .provider(StagedProvider::fetching(vec![
                host(INSTANCE_1, HostRole::Reader),
                host(INSTANCE_2, HostRole::Writer),
            ]))
            .connected(INSTANCE_1, HostRole::Writer, false)
            .await;
        let plugin = initialized(&env);
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);

        let (wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            MockWrapper::new(),
            &method,
            &env.ctx(),
            closing_terminal(driver_error(SQL_STATE_NETWORK)),
        )
        .await;

        assert!(
            matches!(result, Err(Error::Failover(FailoverError::Success { .. }))),
            "{result:?}"
        );
        assert!(wrapper.is_some(), "failover installs the new connection");
        assert_eq!(
            env.holder.current_host().map(|h| h.host),
            Some(INSTANCE_2.to_string())
        );
    }

    #[tokio::test]
    async fn closing_marks_the_connection_closed_explicitly() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        let plugin = initialized(&env);
        let ran = Arc::new(Mutex::new(false));
        let method = DBMethod::new(db_method::CONNECTION_CLOSE, false, false, false, false);

        let (_wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            MockWrapper::new(),
            &method,
            &env.ctx(),
            execute_terminal(Ok(()), Arc::clone(&ran)),
        )
        .await;

        assert!(result.is_ok());
        assert!(*ran.lock().unwrap(), "close reaches the driver");
        // Later failures must not trigger a failover on a connection the user closed.
        assert!(plugin.core.is_closed_explicitly());
    }

    #[tokio::test]
    async fn a_successful_call_passes_straight_through() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        let plugin = initialized(&env);
        let ran = Arc::new(Mutex::new(false));
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);

        let (_wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            MockWrapper::new(),
            &method,
            &env.ctx(),
            execute_terminal(Ok(()), Arc::clone(&ran)),
        )
        .await;

        assert!(result.is_ok());
        assert!(*ran.lock().unwrap());
    }

    #[tokio::test]
    async fn an_unrelated_failure_is_returned_untouched() {
        let env = PluginEnv::new(WRITER_CLUSTER, []).topology(two_host_topology());
        let plugin = initialized(&env);
        let ran = Arc::new(Mutex::new(false));
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);

        let (_wrapper, result) = ConnectionPlugin::execute(
            &plugin,
            &env.plugins,
            MockWrapper::new(),
            &method,
            &env.ctx(),
            execute_terminal(Err(driver_error(SQL_STATE_SYNTAX)), Arc::clone(&ran)),
        )
        .await;

        let err = result.expect_err("a syntax error is still an error");
        // Not wrapped as a failover outcome: no host switch was attempted.
        assert!(
            !matches!(err, Error::Failover(_)),
            "unexpected failover wrapping: {err:?}"
        );
    }

    // ─── Stale DNS on a cluster endpoint ─────────────────────────────────────

    const GLOBAL_WRITER_CLUSTER: &str = "fo-global-db.global-xyz.global.rds.amazonaws.com";

    #[tokio::test]
    async fn instance_endpoint_skips_the_role_verification() {
        let env =
            PluginEnv::new(INSTANCE_1, [true]).topology(vec![host(INSTANCE_1, HostRole::Writer)]);

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(INSTANCE_1, HostRole::Writer),
            &env.ctx(),
            false,
            &*terminal(OpenLog::always_ok()),
        )
        .await;

        assert!(result.is_ok(), "{:?}", result.err());
        // The scripted answer is untouched: a non-cluster endpoint never asks.
        assert_eq!(env.unread_roles(), 1);
    }

    #[tokio::test]
    async fn writer_cluster_landing_on_the_writer_keeps_the_connection() {
        let env = PluginEnv::new(WRITER_CLUSTER, [false]).topology(two_host_topology());

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(WRITER_CLUSTER, HostRole::Writer),
            &env.ctx(),
            false,
            &*terminal(OpenLog::always_ok()),
        )
        .await;

        assert!(result.is_ok(), "{:?}", result.err());
        assert_eq!(env.unread_roles(), 0);
    }

    #[tokio::test]
    async fn writer_cluster_landing_on_a_reader_redirects_to_the_writer() {
        let env = PluginEnv::new(WRITER_CLUSTER, [true]).topology(two_host_topology());

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(WRITER_CLUSTER, HostRole::Writer),
            &env.ctx(),
            true,
            &*terminal(OpenLog::always_ok()),
        )
        .await;

        // The reader connection is discarded and replaced by one to the writer
        // instance. Re-pointing the initial host at that instance only happens on
        // the redirect, so it is what separates this from handing the connection
        // back as-is.
        assert!(result.is_ok(), "{:?}", result.err());
        assert_eq!(env.unread_roles(), 0);
        assert_eq!(
            env.holder.initial_connection_host_spec().map(|h| h.host),
            Some(INSTANCE_1.to_string())
        );
    }

    /// The redirect to the writer reconnects through the full chain, which re-enters
    /// this same failover plugin's `open`. That nested call must not wait on anything
    /// the outer call still holds.
    #[rstest]
    #[case::connect_failover_disabled("false")]
    #[case::connect_failover_enabled("true")]
    #[tokio::test]
    async fn stale_dns_redirect_through_the_chain_does_not_deadlock(
        #[case] connect_failover: &str,
    ) {
        let mut env = PluginEnv::new(WRITER_CLUSTER, [true])
            .prop(ENABLE_CONNECT_FAILOVER.name, connect_failover)
            .topology(two_host_topology());
        env.plugins.insert(
            0,
            ConnectionPluginEnum::FailoverPlugin(FailoverPlugin::new()),
        );
        let ctx = env.ctx();

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            env.plugins[0].open(
                &env.plugins,
                &host(WRITER_CLUSTER, HostRole::Writer),
                &ctx,
                true,
                &*terminal(OpenLog::always_ok()),
            ),
        )
        .await
        .expect("open deadlocked while redirecting to the writer");

        assert!(result.is_ok());
        assert_eq!(env.unread_roles(), 0);
        assert_eq!(
            env.holder.initial_connection_host_spec().map(|h| h.host),
            Some(INSTANCE_1.to_string())
        );
    }

    /// A writer cluster endpoint that resolves to a reader while topology still
    /// reports a cluster-shaped writer leaves nothing to redirect to. The
    /// connection is dropped and the condition surfaces as an error rather than a
    /// panic, on both connect paths.
    #[rstest]
    #[case::connect_failover_disabled("false")]
    #[case::connect_failover_enabled("true")]
    #[tokio::test]
    async fn stale_dns_without_an_instance_writer_is_reported(#[case] connect_failover: &str) {
        let env = PluginEnv::new(GLOBAL_WRITER_CLUSTER, [true])
            .prop(ENABLE_CONNECT_FAILOVER.name, connect_failover)
            .topology(vec![
                host(WRITER_CLUSTER, HostRole::Writer),
                host(INSTANCE_2, HostRole::Reader),
            ]);

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(GLOBAL_WRITER_CLUSTER, HostRole::Writer),
            &env.ctx(),
            false,
            &*terminal(OpenLog::always_ok()),
        )
        .await;

        let error = result.expect_err("expected stale DNS to be reported");
        assert!(matches!(error, Error::HostSelection(_)), "{error:?}");
        assert!(error.to_string().contains("stale DNS"), "{error}");
    }

    /// A timeout that is negative or not a number fails the connect, rather than the first
    /// failover.
    #[rstest]
    #[case::negative("-1")]
    #[case::not_a_number("abc")]
    #[tokio::test]
    async fn invalid_failover_timeout_fails_the_connect(#[case] timeout: &str) {
        let env = PluginEnv::new(INSTANCE_1, [true]).prop(FAILOVER_TIMEOUT_MS.name, timeout);

        let result = ConnectionPlugin::open(
            &FailoverPlugin::new(),
            &env.plugins,
            &host(INSTANCE_1, HostRole::Writer),
            &env.ctx(),
            true,
            &*terminal(OpenLog::always_ok()),
        )
        .await;

        let error = result.expect_err("expected the timeout to be rejected");
        assert!(matches!(error, Error::Configuration(_)), "{error:?}");
        assert!(error.to_string().contains("failover_timeout_ms"), "{error}");
    }
}
