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

//! The half of failover that does not depend on how a replacement host is chosen.
//!
//! Intercepting calls, deciding which errors warrant moving, remembering that the
//! user closed the connection, and reporting the outcome are the same whether the
//! cluster lives in one region or several. [`FailoverCore`] owns that, and defers
//! the three decisions that do differ to a [`FailoverScope`]: what mode to run
//! in, whether that mode insists on a writer, and how to find the next host.

use std::sync::Mutex;
use std::time::Duration;

use crate::{
    ClientWrapper, ConnectionStringParser, DriverDialect, HostAvailability, HostSpec,
    PipelineContext, PluginError, PluginServiceHolder, Properties, RdsUrlType, TransactionState,
    db_method::{self, DBMethod},
    error_handler::ErrorCategory,
    failover_error::FailoverError,
    plugins::{
        ExecuteFunc, ExecuteOutput, OpenFunc,
        connection_plugin::ConnectionPlugin as ConnectionPluginEnum,
        failover::{
            failover_plugin::{
                ENABLE_CONNECT_FAILOVER, FAILOVER_TIMEOUT_MS, SKIP_FAILOVER_ON_INTERRUPTED_THREAD,
            },
            failover_scope::FailoverScope,
        },
        stale_dns::aurora_stale_dns_helper::AuroraStaleDnsHelper,
    },
    rds_utils,
};

/// Reported when a connect through a writer cluster endpoint lands on a reader
/// and the topology offers no instance-level writer to redirect to.
const STALE_DNS_NO_WRITER_MSG: &str = concat!(
    "the cluster writer endpoint resolved to a reader and the topology has no ",
    "instance-level writer to redirect to, which indicates stale DNS after a ",
    "failover. Retry the connection."
);

/// Upper bound on rolling back the failed connection before failing over, so a
/// connection that stopped responding cannot hold up the failover.
const INVALIDATE_ROLLBACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Rolls back an open transaction on the connection a failover is replacing,
/// and returns whether that connection may have been in a transaction.
///
/// A read-only error leaves the old connection alive, so its transaction would
/// otherwise stay open (holding locks) until the connection is dropped after
/// the failover. A network error skips the rollback: the connection is already
/// gone, and the server ends the transaction with the session.
///
/// When the rollback is skipped, fails or times out, the connection is marked
/// `Unknown`. If the failover then fails and this connection is kept, its state
/// no longer claims a transaction the wrapper cannot vouch for.
async fn invalidate_current_connection<W>(failed: &mut W, category: ErrorCategory) -> bool
where
    W: ClientWrapper,
{
    match failed.transaction_state() {
        TransactionState::None => false,
        TransactionState::Unknown => true,
        TransactionState::Active => {
            let rolled_back = category != ErrorCategory::Network
                && matches!(
                    tokio::time::timeout(INVALIDATE_ROLLBACK_TIMEOUT, failed.rollback()).await,
                    Ok(Ok(()))
                );
            if !rolled_back {
                failed.set_transaction_state(TransactionState::Unknown);
            }
            true
        }
    }
}

/// State and behaviour shared by every failover plugin.
pub(crate) struct FailoverCore {
    /// The classified initial endpoint. Doubles as the "configuration has been
    /// resolved" flag, so resolution runs once per connection.
    rds_url_type: Mutex<Option<RdsUrlType>>,
    stale_dns_helper: AuroraStaleDnsHelper,
    closed_explicitly: Mutex<bool>,
}

impl std::fmt::Debug for FailoverCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Printed through each `Mutex`'s own `Debug`, which uses `try_lock`: a
        // `Debug` impl that took these locks would deadlock if anything formatted
        // the core while holding one, since `Mutex` is not reentrant.
        f.debug_struct("FailoverCore")
            .field("rds_url_type", &self.rds_url_type)
            .field("closed_explicitly", &self.closed_explicitly)
            .finish()
    }
}

impl Default for FailoverCore {
    fn default() -> Self {
        Self::new()
    }
}

impl FailoverCore {
    pub(crate) fn new() -> Self {
        Self {
            rds_url_type: None.into(),
            stale_dns_helper: AuroraStaleDnsHelper::default(),
            closed_explicitly: false.into(),
        }
    }

    pub(crate) fn rds_url_type(&self) -> Option<RdsUrlType> {
        *self.rds_url_type.lock().unwrap()
    }

    pub(crate) fn is_closed_explicitly(&self) -> bool {
        *self.closed_explicitly.lock().unwrap()
    }

    /// Whether `method_name` can be executed directly, bypassing failover.
    ///
    /// These must work on an already-failed connection.
    pub(crate) fn can_direct_execute(method_name: &str) -> bool {
        method_name == db_method::CONNECTION_CLOSE || method_name == db_method::CONNECTION_ISCLOSED
    }

    /// Classify the initial endpoint and let `scope` resolve its configuration.
    ///
    /// Guarded so it runs once: the endpoint the user dialled is fixed for the life
    /// of the connection. A scope that rejects its configuration leaves the guard
    /// clear, so the error is reported again rather than being swallowed on a retry.
    pub(crate) fn init<D: DriverDialect + 'static>(
        &self,
        scope: &FailoverScope,
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
    ) -> Result<(), PluginError> {
        if self.rds_url_type().is_some() {
            return Ok(());
        }

        let initial_host_spec = plugin_service
            .initial_connection_host_spec()
            .ok_or_else(|| {
                PluginError::configuration("failover: initial connection host spec is not set")
            })?;
        let url_type = rds_utils::identify_rds_type(&initial_host_spec.host);

        scope.init(url_type, &initial_host_spec.host, props)?;

        *self.rds_url_type.lock().unwrap() = Some(url_type);
        Ok(())
    }

    /// Whether failover can do anything useful for this connection.
    pub(crate) fn is_failover_enabled<D: DriverDialect + 'static>(
        &self,
        plugin_service: &PluginServiceHolder<D>,
    ) -> bool {
        // RDS Proxy fails over on its own; a second mover would fight it.
        Some(RdsUrlType::RdsProxy) != self.rds_url_type()
            && Some(RdsUrlType::RdsProxyEndpoint) != self.rds_url_type()
            && !plugin_service.all_hosts().is_empty()
    }

    pub(crate) fn should_err_trigger_connection_switch<D: DriverDialect + 'static>(
        &self,
        scope: &FailoverScope,
        err: &PluginError,
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
    ) -> bool {
        if !self.is_failover_enabled(plugin_service) {
            log::debug!("[FailoverPlugin] Cluster-aware failover is disabled.");
            return false;
        }

        let skip_failover_on_interrupted_thread =
            SKIP_FAILOVER_ON_INTERRUPTED_THREAD.get_bool(props);

        if skip_failover_on_interrupted_thread {
            log::debug!(
                "[FailoverPlugin] Not starting failover because 'skipFailoverOnInterruptedThread' is set."
            );
            return false;
        }

        let err_cat = plugin_service.classify_plugin_error(err);

        // A read-only error means the host was demoted. Only a mode that insists on
        // a writer has to move; a reader-tolerant mode is already where it wants to be.
        let trigger = err_cat == ErrorCategory::Network
            || (err_cat == ErrorCategory::ReadOnly && scope.is_strict_writer_mode(plugin_service));

        // Which of the two triggers fired is the first thing needed to explain a
        // failover, and nothing else on the path records it.
        log::debug!(
            "failover: error classified {err_cat:?}, {}: {err}",
            if trigger {
                "starting failover"
            } else {
                "not a failover trigger"
            }
        );

        trigger
    }

    /// Report the outcome of a completed failover. `was_in_transaction` is the
    /// state of the failed connection, captured by the caller before the switch;
    /// it is passed in rather than stored so an earlier error cannot leak into a
    /// later failover.
    pub(crate) fn return_failover_success<D>(
        plugin_service: &PluginServiceHolder<D>,
        was_in_transaction: bool,
    ) -> FailoverError
    where
        D: DriverDialect + 'static,
    {
        // `Unknown` counts as in a transaction: the outcome cannot be vouched for.
        if was_in_transaction || plugin_service.transaction_state() != TransactionState::None {
            plugin_service.set_transaction_state(TransactionState::None);
            log::info!(
                "[FailoverPlugin] Transaction resolution unknown. Please re-configure session state if \
                 required and try restarting the transaction."
            );
            FailoverError::TransactionStateUnknown {
                cause: "transaction resolution unknown".into(),
            }
        } else {
            log::info!(
                "[FailoverPlugin] The active SQL connection has changed due to a connection failure. \
                 Please re-configure session state if required."
            );
            FailoverError::Success {
                cause: "connection changed".into(),
            }
        }
    }

    /// Fail over unless the user closed the connection. `None` means no failover
    /// was attempted.
    async fn pick_new_connection<D, P>(
        &self,
        scope: &FailoverScope,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<Option<(D::Wrapper, HostSpec)>, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.is_closed_explicitly() {
            log::debug!(
                "[FailoverPlugin] Unable to failover, the connection has been explicitly closed."
            );
            return Ok(None);
        }

        scope
            .failover(plugins, plugin_service, props, ctx)
            .await
            .map(Some)
    }

    /// Fails over when `err` warrants a connection switch, otherwise returns
    /// `err` unchanged. `wrapper` is the connection the call failed on.
    // Each parameter is a distinct piece of the failing call's context; bundling
    // them into a struct would only move the argument list elsewhere.
    #[allow(clippy::too_many_arguments)]
    async fn deal_with_original_error<D, P>(
        &self,
        scope: &FailoverScope,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
        wrapper: &mut Option<D::Wrapper>,
        err: PluginError,
    ) -> PluginError
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.should_err_trigger_connection_switch(scope, &err, plugin_service, props) {
            // A call that already closed its connection leaves nothing to roll back.
            let was_in_transaction = match wrapper.as_mut() {
                Some(failed) => {
                    invalidate_current_connection(
                        failed,
                        plugin_service.classify_plugin_error(&err),
                    )
                    .await
                }
                None => false,
            };
            plugin_service.set_availability(
                plugins,
                &plugin_service.current_host().unwrap(),
                HostAvailability::NotAvailable,
            );
            match self
                .pick_new_connection(scope, plugins, plugin_service, props, ctx)
                .await
            {
                Ok(Some((conn, host_spec))) => {
                    // The failed connection is of no further use to failover, so a
                    // preserved old connection is dropped (closed) here.
                    let _ = plugin_service
                        .set_current_connection(plugins, wrapper, conn, host_spec, None)
                        .await;
                    return PluginError::Failover(Self::return_failover_success(
                        plugin_service,
                        was_in_transaction,
                    ));
                }
                Ok(None) => {}
                Err(e) => return e,
            }
        }
        err
    }

    /// Failover while opening a connection and return the new connection as the
    /// opened one. The failover target is recorded as the routed host so the open
    /// pipeline's caller registers the connection against the host it reached.
    async fn connect_by_failover<D, P>(
        &self,
        scope: &FailoverScope,
        plugins: &[ConnectionPluginEnum],
        plugin_service: &PluginServiceHolder<D>,
        props: &Properties,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let (conn, host_spec) = scope.failover(plugins, plugin_service, props, ctx).await?;
        plugin_service.set_routed_host_spec(Some(host_spec));
        // Clears the service's in-transaction flag and logs the switch; the open
        // call itself succeeds with the new connection.
        let _ = Self::return_failover_success(plugin_service, false);
        Ok(conn)
    }

    // ─── Pipelines ───────────────────────────────────────────────────────────

    pub(crate) async fn open<D, P>(
        &self,
        scope: &FailoverScope,
        plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let props = &ctx.props();
        self.init(scope, ctx.plugin_service, props)?;

        // Reject negative failover timeout values on connect.
        if FAILOVER_TIMEOUT_MS.get_u64(props).is_none() {
            return Err(PluginError::configuration(format!(
                "Parameter '{}' must be a non-negative number of milliseconds.",
                FAILOVER_TIMEOUT_MS.name
            )));
        }

        if !ENABLE_CONNECT_FAILOVER.get_bool(props) {
            let conn = self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    host_spec.clone(),
                    props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await?;
            if let Some(conn) = conn {
                return Ok(conn);
            } else {
                return Err(PluginError::HostSelection(
                    STALE_DNS_NO_WRITER_MSG.to_string(),
                ));
            }
        }

        let plugin_service = ctx.plugin_service;
        let hosts = plugin_service.hosts(&ctx.core_services);
        let host_spec_with_availability = hosts
            .iter()
            .find(|x| x.host_and_port() == host_spec.host_and_port());

        let conn: Option<D::Wrapper> = if host_spec_with_availability.is_none()
            || host_spec_with_availability.unwrap().availability() != HostAvailability::NotAvailable
        {
            match self
                .stale_dns_helper
                .get_verified_connection(
                    is_initial_connection,
                    host_spec.clone(),
                    props,
                    plugins,
                    ctx,
                    open_func,
                )
                .await
            {
                Ok(c) => c,
                Err(e) => {
                    if !self.should_err_trigger_connection_switch(scope, &e, plugin_service, props)
                    {
                        return Err(e);
                    }

                    // Only reached when the direct connect failed with a switch-worthy
                    // error. Marking the host unavailable and failing over must stay
                    // scoped to this arm: doing it after a successful connect would
                    // move every connection off the host the caller asked for.
                    plugin_service.set_availability(
                        plugins,
                        host_spec,
                        HostAvailability::NotAvailable,
                    );

                    Some(
                        self.connect_by_failover(scope, plugins, plugin_service, props, ctx)
                            .await?,
                    )
                }
            }
        } else {
            plugin_service.refresh_host_list(plugins, props).await?;
            Some(
                self.connect_by_failover(scope, plugins, plugin_service, props, ctx)
                    .await?,
            )
        };

        // A successful connect can still yield no connection: the stale-DNS helper
        // reports "writer cluster endpoint resolved to a reader, and topology has no
        // instance-level writer to redirect to" that way. Report it instead of
        // unwrapping, so callers can retry rather than take a panic.
        let Some(conn) = conn else {
            return Err(PluginError::HostSelection(
                STALE_DNS_NO_WRITER_MSG.to_string(),
            ));
        };

        if is_initial_connection {
            plugin_service.refresh_host_list(plugins, props).await?;
        }

        Ok(conn)
    }

    pub(crate) async fn execute<'a, D, P>(
        &'a self,
        scope: &'a FailoverScope,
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
        let plugin_service = ctx.plugin_service;
        let props = &ctx.props();

        if Self::can_direct_execute(method.name()) {
            if db_method::CONNECTION_CLOSE == method.name() {
                *self.closed_explicitly.lock().unwrap() = true;
            }
            return execute_func(wrapper).await;
        }

        match execute_func(wrapper).await {
            (w, Ok(out)) => (w, Ok(out)),
            (mut w, Err(err)) => {
                // On a successful failover `w` is replaced by the new connection,
                // which the pipeline then stores as the current one. `w` is `None`
                // when the call already closed its connection (e.g. a socket
                // timeout); failover then installs the new one in its place.
                let err = self
                    .deal_with_original_error(
                        scope,
                        plugins,
                        plugin_service,
                        props,
                        ctx,
                        &mut w,
                        err,
                    )
                    .await;
                (w, Err(err))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_wrapper::{RollbackFuture, SessionStateMutable, SessionValues};
    use rstest::rstest;

    /// A connection being invalidated: records rollbacks, and can be made to
    /// never answer one.
    #[derive(Debug)]
    struct FailedConnection {
        inner: Vec<u8>,
        state: TransactionState,
        session_values: SessionValues,
        rollbacks: usize,
        rollback_hangs: bool,
    }

    impl FailedConnection {
        fn new(state: TransactionState) -> Self {
            Self {
                inner: Vec::new(),
                state,
                session_values: SessionValues::default(),
                rollbacks: 0,
                rollback_hangs: false,
            }
        }
    }

    impl SessionStateMutable for FailedConnection {
        fn session_values(&self) -> &SessionValues {
            &self.session_values
        }
        fn session_values_mut(&mut self) -> &mut SessionValues {
            &mut self.session_values
        }
    }

    impl ClientWrapper for FailedConnection {
        type Inner = Vec<u8>;
        fn inner_mut(&mut self) -> &mut Self::Inner {
            &mut self.inner
        }
        fn transaction_state(&self) -> TransactionState {
            self.state
        }
        fn set_transaction_state(&mut self, state: TransactionState) {
            self.state = state;
        }
        fn rollback(&mut self) -> RollbackFuture<'_> {
            Box::pin(async move {
                if self.rollback_hangs {
                    std::future::pending::<()>().await;
                }
                self.rollbacks += 1;
                self.state = TransactionState::None;
                Ok(())
            })
        }
    }

    /// The failed connection's transaction is rolled back only when the
    /// connection is still alive (a read-only error). A transaction that was not
    /// rolled back is left `Unknown`, and an `Unknown` one stays `Unknown`.
    #[rstest]
    #[case::read_only_in_transaction(
        TransactionState::Active,
        ErrorCategory::ReadOnly,
        1,
        true,
        TransactionState::None
    )]
    #[case::network_in_transaction(
        TransactionState::Active,
        ErrorCategory::Network,
        0,
        true,
        TransactionState::Unknown
    )]
    #[case::already_unknown(
        TransactionState::Unknown,
        ErrorCategory::ReadOnly,
        0,
        true,
        TransactionState::Unknown
    )]
    #[case::no_transaction(
        TransactionState::None,
        ErrorCategory::ReadOnly,
        0,
        false,
        TransactionState::None
    )]
    #[tokio::test]
    async fn invalidate_rolls_back_only_a_live_connection(
        #[case] state: TransactionState,
        #[case] category: ErrorCategory,
        #[case] expected_rollbacks: usize,
        #[case] expected_in_transaction: bool,
        #[case] expected_state: TransactionState,
    ) {
        let mut conn = FailedConnection::new(state);

        let in_transaction = invalidate_current_connection(&mut conn, category).await;

        assert_eq!(in_transaction, expected_in_transaction);
        assert_eq!(conn.rollbacks, expected_rollbacks);
        assert_eq!(conn.state, expected_state);
    }

    /// A rollback that never answers gives up after the timeout instead of
    /// holding up the failover, and leaves the transaction `Unknown`.
    #[tokio::test(start_paused = true)]
    async fn invalidate_gives_up_on_a_rollback_that_hangs() {
        let mut conn = FailedConnection::new(TransactionState::Active);
        conn.rollback_hangs = true;

        let in_transaction =
            invalidate_current_connection(&mut conn, ErrorCategory::ReadOnly).await;

        assert!(in_transaction);
        assert_eq!(conn.rollbacks, 0);
        assert_eq!(conn.state, TransactionState::Unknown);
    }
}
