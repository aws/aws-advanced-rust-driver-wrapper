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

//! DefaultConnectionPlugin — terminal plugin in the chain.
//!
//! For open, connects to the HostSpec it receives (topology is resolved upstream
//! by the host list provider before the open pipeline runs).
//! For execute, calls the provided execute_func directly on the wrapper.
//! Subscribes to all methods ("*").
//!
//! This plugin is stateless — all services come from `PipelineContext` at call time.

use std::collections::HashSet;

use super::connection_plugin::{ConnectionPlugin, ExecuteFunc, ExecuteOutput, OpenFunc};
use crate::client_wrapper::{
    ClientWrapper as ClientWrapperTrait, SessionStateMutable, TransactionState,
};
use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::host_selector::HostSelector;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::sql_method_analyzer;
use crate::timeouts;
use async_trait::async_trait;

/// Terminal plugin in the chain. Stateless — gets driver dialect and parser
/// from PipelineContext at call time.
#[derive(Debug, PartialEq, Eq)]
pub struct DefaultConnectionPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPluginTrait for DefaultConnectionPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Terminal open: ignores open_func — being last in the chain, there is
    /// nothing downstream to delegate to.
    /// Builds a connection URL from the HostSpec and Properties, then connects.
    /// After the initial connection, confirms/upgrades the dialect by probing the live connection
    async fn open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(plugins, host_spec, ctx, open_func, false)
            .await
    }

    /// Terminal execute: calls execute_func directly on the wrapper, then
    /// tracks transaction state via sql_method_analyzer.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPlugin],
        wrapper: D::Wrapper,
        method_name: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        log::trace!(
            "[DefaultConnectionPlugin] execute() called for method=\"{}\"",
            method_name
        );

        // Capture autocommit switch *before* the call executes (state may change after).
        let execute_methods = ctx.driver_dialect.execute_sql_methods();
        let open_txn_methods = ctx.driver_dialect.open_transaction_methods();
        let close_txn_methods = ctx.driver_dialect.close_transaction_methods();
        let current_autocommit = wrapper.get_auto_commit();

        let does_switch_ac = sql_method_analyzer::does_switch_autocommit_false_true(
            method_name.name(),
            ctx.sql,
            current_autocommit,
            None,
            &execute_methods,
        );

        // Execute the actual operation
        let (mut wrapper, result) = execute_func(wrapper).await;

        // Track transaction state after execution (only if the call succeeded,
        // which also means the wrapper came back)
        if result.is_ok()
            && let Some(wrapper) = wrapper.as_mut()
        {
            // Record an autocommit change before deciding on transaction state,
            // so the next statement sees the value this one established.
            if let Some(new_ac) = sql_method_analyzer::autocommit_value_set_by(
                method_name.name(),
                ctx.sql,
                &execute_methods,
            ) {
                // The statement itself set autocommit, so only the local value is
                // recorded; the async setter would apply it a second time.
                wrapper.session_values_mut().auto_commit = Some(new_ac);
            }

            if sql_method_analyzer::does_open_transaction(
                method_name.name(),
                ctx.sql,
                current_autocommit,
                &execute_methods,
                &open_txn_methods,
            ) {
                wrapper.set_transaction_state(TransactionState::Active);
            } else if sql_method_analyzer::does_close_transaction(
                method_name.name(),
                ctx.sql,
                current_autocommit,
                &execute_methods,
                &close_txn_methods,
            ) || does_switch_ac
            {
                wrapper.set_transaction_state(TransactionState::None);
            }
        } else if let Some(wrapper) = wrapper.as_mut()
            && sql_method_analyzer::does_open_transaction_before_later_statements(
                method_name.name(),
                ctx.sql,
                &execute_methods,
            )
        {
            // A batch such as `BEGIN; INSERT ...; <failing statement>` reports an
            // error, but its BEGIN ran, leaving the session in an aborted
            // transaction. Track it so rollbacks reach the server.
            wrapper.set_transaction_state(TransactionState::Active);
        }

        log::trace!(
            "[DefaultConnectionPlugin] execute() method=\"{}\" done",
            method_name
        );
        (wrapper, result)
    }

    async fn force_open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(plugins, host_spec, ctx, force_open_func, true)
            .await
    }

    fn accepts_strategy<D, P>(
        &self,
        role: Option<&HostRole>,
        strategy: &str,
        _ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if role.copied() == Some(HostRole::Unknown) {
            return false;
        }
        HostSelector::from_strategy_name(strategy).is_some()
    }

    fn get_host_spec_by_strategy_from_hosts<D, P>(
        &self,
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        if role.copied() == Some(HostRole::Unknown) {
            return Err(PluginError::configuration(
                "Host selection requires a Writer or Reader role, not Unknown.",
            ));
        }

        if hosts.is_empty() {
            return Err(PluginError::configuration(
                "No hosts available for host selection.",
            ));
        }

        let selector = HostSelector::from_strategy_name(strategy).ok_or_else(|| {
            PluginError::configuration(format!("Unsupported host selection strategy: {}", strategy))
        })?;

        selector.get_host(hosts, role.copied(), &ctx.props())
    }
}

impl Default for DefaultConnectionPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultConnectionPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
        }
    }

    async fn open_internal<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _open_func: &OpenFunc<'_, D>,
        force: bool,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::trace!(
            "[DefaultConnectionPlugin] open() called for host={}, port={}",
            host_spec.host,
            host_spec.port
        );

        let props = ctx.props();
        let connect_timeout = timeouts::connect_timeout(&props);
        let url = ctx
            .parser
            .build_url(&props, &host_spec.host, host_spec.port);
        log::trace!(
            "[DefaultConnectionPlugin] open() - built connection URL, connecting via driver dialect"
        );
        let connect_props = ctx.parser.parse(&url).map_err(|e| {
            PluginError::configuration(format!("failed to parse connection URL: {e}"))
        })?;

        let manager = ctx.connection_provider_manager;
        let mut wrapper = if force {
            timeouts::with_connect_timeout(
                connect_timeout,
                manager.force_connect(ctx.driver_dialect, host_spec, &connect_props),
            )
            .await?
        } else {
            timeouts::with_connect_timeout(
                connect_timeout,
                manager.connect(
                    ctx.driver_dialect,
                    ctx.plugin_service.protocol(),
                    host_spec,
                    &connect_props,
                ),
            )
            .await?
        };

        log::debug!(
            "[DefaultConnectionPlugin] open() - connected to {}:{}",
            host_spec.host,
            host_spec.port
        );

        if !ctx.plugin_service.is_dialect_confirmed() {
            log::trace!("[DefaultConnectionPlugin] open() - querying database to confirm dialect");
            let mut executor = ctx.driver_dialect.query_executor(&mut wrapper);
            ctx.plugin_service
                .update_dialect(plugins, &mut executor, ctx.core_services.clone())
                .await?;
            log::trace!(
                "[DefaultConnectionPlugin] open() - dialect confirmed: {}",
                ctx.plugin_service.dialect().code()
            );
        }

        ctx.plugin_service
            .set_availability(plugins, host_spec, HostAvailability::Available);

        Ok(wrapper)
    }
}
