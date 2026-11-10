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
    property_definition, rds_utils,
};

/// Reported when a connect through a writer cluster endpoint lands on a reader
/// and the topology offers no instance-level writer to redirect to.
const STALE_DNS_NO_WRITER_MSG: &str = concat!(
    "the cluster writer endpoint resolved to a reader and the topology has no ",
    "instance-level writer to redirect to, which indicates stale DNS after a ",
    "failover. Retry the connection."
);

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
        if was_in_transaction || plugin_service.is_in_transaction() {
            plugin_service.set_in_transaction(false);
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

    /// Abandon the failed connection, rolling back an open transaction when
    /// `rollbackOnSwitch` is set. Returns whether that connection was in a
    /// transaction. The connection itself is closed when it is swapped out and
    /// dropped. A call that already closed its connection leaves nothing to roll
    /// back.
    async fn invalidate_current_connection<D>(
        plugin_service: &PluginServiceHolder<D>,
        conn: &mut Option<D::Wrapper>,
    ) -> bool
    where
        D: DriverDialect + 'static,
    {
        let Some(conn) = conn.as_mut() else {
            return false;
        };
        if conn.transaction_state() != TransactionState::Active {
            return false;
        }
        // `rollbackOnSwitch=false` leaves the abandoned transaction to the server,
        // which rolls it back when the old connection closes.
        if property_definition::ROLLBACK_ON_SWITCH.get_bool(&plugin_service.props()) {
            let _ = conn.rollback().await;
        }
        true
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
    /// `err` unchanged. `was_in_transaction` is the state of the failed
    /// connection before the call and decides whether a successful failover is
    /// reported as `TransactionStateUnknown`.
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
        was_in_transaction: bool,
    ) -> PluginError
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if self.should_err_trigger_connection_switch(scope, &err, plugin_service, props) {
            let invalidated_in_transaction =
                Self::invalidate_current_connection(plugin_service, wrapper).await;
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
                        was_in_transaction || invalidated_in_transaction,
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

        // Capture whether the connection is mid-transaction before the call can
        // change it. The value is only used if this error triggers a failover, so
        // an error that does not switch connections leaves no trace.
        let in_transaction = wrapper.transaction_state() == TransactionState::Active;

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
                        in_transaction,
                    )
                    .await;
                (w, Err(err))
            }
        }
    }
}
