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

//! Connection plugin manager — builds the plugin chain and provides pipeline
//! free functions for open and execute.
//!
//! The plugin chain is a `Vec<Box<dyn ConnectionPlugin<D>>>` (type-aliased as
//! `PluginChain<D>`). Once built, it lives in `FullServiceContainer` and is
//! passed to pipeline functions by reference. This keeps pipeline execution as
//! free functions with no back-references — plugins that need to open new
//! connections (e.g. during failover) receive the chain as a parameter and call
//! the free function directly.
//!
//! Monitors create their own independent plugin chain and services, so shared
//! ownership (`Arc`) is not needed.
//!
//! All services are provided to plugins at call time via `PipelineContext`,
//! eliminating the need for plugins to store `Arc` references.
//!
//! The execute pipeline uses ownership passing: the wrapper is taken out of
//! PluginService, moved through the plugin chain, and put back after.

use crate::ConfigurationProfile;
use crate::client_wrapper::{ClientWrapper, SessionStateMutable, SessionValues};
use crate::connection_props::ConnectionStringParser;
use crate::db_method::{self, DBMethod};
use crate::driver_dialect::DriverDialect;
use crate::errors::Error;
use crate::host_info::{HostRole, HostSpec};
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::parser::session_change::{SessionChange, detect_session_changes};
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{
    AnyResult, ConnectionPlugin, ExecuteFunc, ExecuteOutput, PluginType,
};
use crate::plugins::connection_plugin_chain_builder::{
    ConnectionPluginChainBuilder, enforce_plugin_ordering,
};
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::properties::Properties;
use crate::sql_method_analyzer;
use crate::states::session_state_tracking::{
    SessionChangeUndo, record_session_changes, undo_session_changes,
};
use crate::timeouts;
use enumset::EnumSet;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Boxed future for execute chain results.
type ChainFuture<'a, D> = Pin<Box<dyn Future<Output = ExecuteOutput<D>> + Send + 'a>>;

/// The plugin chain: an owned, ordered list of plugins built once per
/// connection (or per monitor). Monitors create their own independent chain via
/// `build_plugin_chain()`.
///
/// Opaque so the set of plugin kinds the chain can hold may grow without
/// changing the public API. The plugin interface and the chain's element type
/// are crate-private:
///
/// ```compile_fail
/// use aws_advanced_rust_wrapper_core::plugins::connection_plugin_trait::ConnectionPlugin;
/// ```
///
/// ```compile_fail
/// use aws_advanced_rust_wrapper_core::plugins::connection_plugin::ConnectionPlugin;
/// ```
#[derive(Debug)]
pub struct PluginChain(Vec<ConnectionPlugin>);

impl PluginChain {
    pub(crate) fn new(plugins: Vec<ConnectionPlugin>) -> Self {
        Self(plugins)
    }

    /// Number of plugins in the chain, including the terminal plugin.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the chain holds no plugins. A built chain always holds at least
    /// the terminal plugin.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn as_slice(&self) -> &[ConnectionPlugin] {
        &self.0
    }
}

/// Build the plugin chain from configuration.
///
/// Creates a `ConnectionPluginChainBuilder`, reads plugin codes from properties,
/// resolves them against the registry, sorts by weight, and appends
/// `DefaultConnectionPlugin` as the terminal plugin.
pub fn build_plugin_chain<D>(
    props: &Properties,
    configuration_profile: Option<&ConfigurationProfile<D>>,
    network_bound_methods: &[&'static str],
) -> Result<PluginChain, Error> {
    log::trace!("[plugin_manager] build_plugin_chain() called");
    let builder = ConnectionPluginChainBuilder::new();
    let plugins = if let Some(profile) = configuration_profile
        && let Some(factories) = &profile.plugin_factories
    {
        let mut plugins = factories
            .iter()
            .map(|factory| factory(network_bound_methods))
            .collect::<Result<Vec<ConnectionPlugin>, Error>>()?;
        if crate::property_definition::AUTO_SORT_PLUGIN_ORDER.get_bool(props) {
            plugins = builder.sort_plugins(plugins);
        }
        plugins.push(ConnectionPlugin::DefaultConnectionPlugin(
            DefaultConnectionPlugin::new(),
        ));
        // Same dependency checks as the property path (`get_plugins`), so a profile
        // cannot build a chain whose consumers run without the SQL parser ahead of them.
        enforce_plugin_ordering(&plugins)?;
        plugins
    } else {
        builder.get_plugins(props, network_bound_methods)?
    };

    log::trace!(
        "[plugin_manager] plugin chain built with {} plugin(s)",
        plugins.len()
    );
    for (i, p) in plugins.iter().enumerate() {
        log::trace!(
            "[plugin_manager] plugin[{}] subscribed_methods={:?}",
            i,
            p.subscribed_methods()
        );
    }
    Ok(PluginChain::new(plugins))
}

// ===== Public pipeline free functions =====

/// Run the open pipeline: creates a new connection through the plugin chain.
///
/// This is the core function for establishing connections. It can be called from:
/// - Driver-level clients for the initial connection
/// - `PluginService::connect()` / `force_connect()` when plugins need reconnection
/// - Monitors that own their own plugin chain and services
pub(crate) async fn run_open<D, P>(
    plugins: &[ConnectionPlugin],
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Result<D::Wrapper, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    log::trace!(
        "[pipeline] run_open() for {}:{} role={:?}",
        host_spec.host,
        host_spec.port,
        host_spec.role
    );
    let result = run_open_chain::<D, P>(plugins, host_spec, ctx, skip, is_initial_connection).await;
    match &result {
        // Success is reported with the host by the terminal plugin; a failure is
        // reported nowhere else, so it stays at debug.
        Ok(_) => log::trace!("[pipeline] run_open() - connection established"),
        Err(e) => log::debug!("[pipeline] run_open() - failed: {}", e),
    }
    result
}

/// Run the force-open pipeline: creates a new connection through the plugin
/// chain, bypassing any custom connection provider.
///
/// Differs from `run_open` in that the terminal plugin always uses the default
/// connection provider even if a custom one is configured. Subscribed plugins
/// handle `force_open` instead of `open`.
///
/// `skip` names a plugin to bypass in the chain (typically the plugin initiating
/// the reconnection, so it isn't re-entered). The terminal
/// `DefaultConnectionPlugin` is never skipped.
pub(crate) async fn run_force_open<D, P>(
    plugins: &[ConnectionPlugin],
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Result<D::Wrapper, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    log::trace!(
        "[pipeline] run_force_open() for {}:{} role={:?}",
        host_spec.host,
        host_spec.port,
        host_spec.role
    );
    let result =
        run_force_open_chain::<D, P>(plugins, host_spec, ctx, skip, is_initial_connection).await;
    match &result {
        Ok(_) => log::trace!("[pipeline] run_force_open() - connection established"),
        Err(e) => log::debug!("[pipeline] run_force_open() - failed: {}", e),
    }
    result
}

/// Run the execute pipeline: executes an async closure through the plugin chain.
///
/// Takes the wrapper out of PluginService, moves it through the chain, and
/// puts it back after — regardless of success or failure.
///
/// Cancelling the returned future closes the connection. Later calls fail with
/// a dispose reason saying so, until a new connection is installed.
pub async fn run_execute<'a, D, P, F, Fut, R>(
    plugins: &'a PluginChain,
    ctx: &'a PipelineContext<'a, D, P>,
    method: &'a DBMethod,
    f: F,
) -> Result<R, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, Result<R, Error>)> + Send + 'a,
    R: Send + 'static,
{
    run_execute_chain(plugins.as_slice(), ctx, method, f).await
}

/// Like [`run_execute`], for a call that may consume its connection.
///
/// The closure returns `None` in place of the wrapper when it closed the
/// connection, so there is nothing to put back into the plugin service.
pub async fn run_execute_closing<'a, D, P, F, Fut, R>(
    plugins: &'a PluginChain,
    ctx: &'a PipelineContext<'a, D, P>,
    method: &'a DBMethod,
    f: F,
) -> Result<R, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (Option<D::Wrapper>, Result<R, Error>)> + Send + 'a,
    R: Send + 'static,
{
    run_execute_closing_chain(plugins.as_slice(), ctx, method, f).await
}

/// [`run_execute`] over a plugin slice.
pub(crate) async fn run_execute_chain<'a, D, P, F, Fut, R>(
    plugins: &'a [ConnectionPlugin],
    ctx: &'a PipelineContext<'a, D, P>,
    method: &'a DBMethod,
    f: F,
) -> Result<R, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, Result<R, Error>)> + Send + 'a,
    R: Send + 'static,
{
    run_execute_closing_chain(plugins, ctx, method, |wrapper| async move {
        let (wrapper, result) = f(wrapper).await;
        (Some(wrapper), result)
    })
    .await
}

/// [`run_execute_closing`] over a plugin slice.
pub(crate) async fn run_execute_closing_chain<'a, D, P, F, Fut, R>(
    plugins: &'a [ConnectionPlugin],
    ctx: &'a PipelineContext<'a, D, P>,
    method: &'a DBMethod,
    f: F,
) -> Result<R, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (Option<D::Wrapper>, Result<R, Error>)> + Send + 'a,
    R: Send + 'static,
{
    log::trace!("[pipeline] run_execute() called for method=\"{}\"", method);
    log::trace!(
        "[pipeline] run_execute() - borrowing client wrapper for {} plugin(s)",
        plugins.len()
    );

    // Record the session-state changes this statement makes before the chain runs, so
    // plugins see the session as the statement will leave it: a plugin that switches
    // connections during the call carries the new values to the new connection.
    let detected = detect_statement_session_changes(ctx, method);
    let undo = match &detected {
        Some(detected) => {
            ctx.plugin_service
                .with_session_state_service(|service| {
                    record_session_changes(service, detected.auto_commit, &detected.changes)
                })
                .await
        }
        None => None,
    };
    let recorded_switch_counter = undo.as_ref().map(SessionChangeUndo::switch_counter);
    let wrapper_changes: &[SessionChange] = detected.as_ref().map_or(&[], |d| &d.changes);

    // Borrow the wrapper through the combinator. If this future is cancelled,
    // the combinator records why the connection is gone.
    let outcome = ctx
        .plugin_service
        .with_client_wrapper_async(|mut wrapper| async move {
            // Record the same changes in the wrapper's local values. Autocommit is left
            // out: `DefaultConnectionPlugin` records it after the statement succeeds,
            // because transaction tracking needs the value from before the statement.
            let snapshot = (!wrapper_changes.is_empty()).then(|| {
                let snapshot = wrapper.session_values().clone();
                wrapper.session_values_mut().record(wrapper_changes);
                snapshot
            });

            let (mut wrapper, result) =
                execute_inner::<D, P, F, Fut, R>(plugins, method, ctx, f, wrapper).await;

            // An abandoned call returns no wrapper, so there are no local values to restore.
            if result.is_err()
                && let Some(snapshot) = snapshot
                && let Some(wrapper) = wrapper.as_mut()
                && !connection_changed_since(ctx, recorded_switch_counter).await
            {
                let auto_commit = wrapper.session_values().auto_commit;
                *wrapper.session_values_mut() = SessionValues {
                    auto_commit,
                    ..snapshot
                };
            }
            (wrapper, result)
        })
        .await;

    let result = match outcome {
        Some(result) => result,
        // No wrapper. Either the connection was never opened, or a plugin disposed
        // of it — the latter carries an error worth surfacing instead.
        None => Err(match ctx.plugin_service.dispose_error() {
            Some(err) => err,
            None => Error::configuration("connection not established; call open first"),
        }),
    };

    // A failed statement did not change the session, so its recorded changes are undone.
    // `undo_session_changes` keeps them if the connection changed during the call.
    if result.is_err()
        && let Some(undo) = undo
    {
        ctx.plugin_service
            .with_session_state_service(|service| undo_session_changes(service, undo))
            .await;
    }

    match &result {
        Ok(_) => log::trace!(
            "[pipeline] run_execute() method=\"{}\" completed OK",
            method
        ),
        // The error reaches the caller, and failover logs it with its classification.
        Err(e) => log::trace!(
            "[pipeline] run_execute() method=\"{}\" failed: {}",
            method,
            e
        ),
    }
    result
}

/// The session changes a statement makes.
struct StatementSessionChanges {
    /// The autocommit value the statement sets, if any.
    auto_commit: Option<bool>,
    /// Every other session change.
    changes: Vec<SessionChange>,
}

/// Detect the session changes the statement on `ctx` makes, or `None` if it makes none.
///
/// Only the driver's SQL execute methods are considered. Auto-commit is detected by
/// [`sql_method_analyzer`], the same detection that tracks transaction state, so the
/// two never disagree; everything else by [`detect_session_changes`]. Nothing is done
/// to the connection: the statement itself changes the server.
fn detect_statement_session_changes<D, P>(
    ctx: &PipelineContext<'_, D, P>,
    method: &DBMethod,
) -> Option<StatementSessionChanges>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let sql = ctx.sql?;
    let execute_methods = ctx.driver_dialect.execute_sql_methods();
    if !execute_methods.iter().any(|m| m.name() == method.name()) {
        return None;
    }

    let auto_commit =
        sql_method_analyzer::autocommit_value_set_by(method.name(), Some(sql), &execute_methods);
    let changes = detect_session_changes(sql, ctx.driver_dialect.database_family());
    if auto_commit.is_none() && changes.is_empty() {
        return None;
    }
    Some(StatementSessionChanges {
        auto_commit,
        changes,
    })
}

/// Whether the session moved to another connection since `recorded_switch_counter` was
/// read from the session-state service. Without a recorded switch counter (no
/// session-state service) there is nothing to compare, so the connection is treated
/// as unchanged.
async fn connection_changed_since<D, P>(
    ctx: &PipelineContext<'_, D, P>,
    recorded_switch_counter: Option<u64>,
) -> bool
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let Some(recorded_switch_counter) = recorded_switch_counter else {
        return false;
    };
    ctx.plugin_service
        .with_session_state_service(|service| service.switch_counter())
        .await
        .is_some_and(|switch_counter| switch_counter != recorded_switch_counter)
}

/// Check whether any subscribed plugin accepts the given host selection strategy.
///
/// Iterates the plugin chain in order. Returns `true` as soon as any
/// subscribed plugin reports that it supports the strategy for the given role.
pub(crate) fn accepts_strategy<D, P>(
    plugins: &[ConnectionPlugin],
    role: Option<&HostRole>,
    strategy: &str,
    ctx: &PipelineContext<'_, D, P>,
) -> bool
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    for plugin in plugins {
        if is_subscribed(plugin.subscribed_methods(), db_method::ACCEPTS_STRATEGY)
            && plugin.accepts_strategy(role, strategy, ctx)
        {
            return true;
        }
    }
    false
}

/// Select a host from a provided host list using the specified strategy.
///
/// Iterates subscribed plugins in order. The first plugin that returns a
/// successful result wins. Plugins that don't support the strategy return an
/// error, which is caught and the next plugin is tried.
///
/// If no plugin returns a host, the error of the last plugin that accepts the
/// strategy is returned (for example "no eligible hosts" when every reader is
/// unavailable); only when none accepts it is the strategy reported unsupported.
pub(crate) fn get_host_spec_by_strategy_from_hosts<D, P>(
    plugins: &[ConnectionPlugin],
    hosts: &[HostSpec],
    role: Option<&HostRole>,
    strategy: &str,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<HostSpec, Error>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let mut accepted_error = None;
    for plugin in plugins {
        if is_subscribed(
            plugin.subscribed_methods(),
            db_method::GET_HOST_SPEC_BY_STRATEGY,
        ) {
            match plugin.get_host_spec_by_strategy_from_hosts(hosts, role, strategy, ctx) {
                Ok(host) => return Ok(host),
                Err(error) if plugin.accepts_strategy(role, strategy, ctx) => {
                    accepted_error = Some(error);
                }
                Err(_) => continue,
            }
        }
    }
    Err(accepted_error.unwrap_or_else(|| {
        Error::configuration(format!(
            "No plugin supports the requested host selection strategy: {}",
            strategy
        ))
    }))
}

pub(crate) fn notify_node_list_changed(
    plugins: &[ConnectionPlugin],
    changes: HashMap<String, EnumSet<NodeChangeOptions>>,
) {
    notify_subscribed_plugins(
        plugins,
        db_method::NOTIFY_NODE_LIST_CHANGED,
        |plugin| plugin.notify_node_list_changed(&changes),
        None,
    )
}

/// Notify subscribed plugins that the current connection changed, aggregating
/// each plugin's [`OldConnectionSuggestedAction`] opinion about the old
/// connection.
pub(crate) fn notify_connection_changed(
    plugins: &[ConnectionPlugin],
    changes: EnumSet<NodeChangeOptions>,
    skip: Option<PluginType>,
) -> EnumSet<OldConnectionSuggestedAction> {
    let mut result: EnumSet<OldConnectionSuggestedAction> = EnumSet::empty();
    for plugin in plugins {
        if Some(plugin.plugin_type()) == skip {
            continue;
        }
        if is_subscribed(
            plugin.subscribed_methods(),
            db_method::NOTIFY_CONNECTION_CHANGED,
        ) {
            result.insert(plugin.notify_connection_changed(changes));
        }
    }
    result
}

// ===== Internal pipeline helpers =====

/// Inner execute logic using ownership passing.
async fn execute_inner<'a, D, P, F, Fut, R>(
    plugins: &'a [ConnectionPlugin],
    method: &'a DBMethod,
    ctx: &'a PipelineContext<'a, D, P>,
    f: F,
    wrapper: D::Wrapper,
) -> (Option<D::Wrapper>, Result<R, Error>)
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (Option<D::Wrapper>, Result<R, Error>)> + Send + 'a,
    R: Send + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), method.name()))
        .map(|(i, _)| i)
        .collect();

    log::trace!(
        "[pipeline] execute_inner: {} plugin(s) subscribed to \"{}\"",
        subscribed.len(),
        method.name()
    );

    let socket_timeout = if ctx
        .driver_dialect
        .network_bound_methods()
        .contains(&method.name())
    {
        timeouts::socket_timeout(&ctx.props())
    } else {
        None
    };

    if subscribed.is_empty() {
        log::trace!(
            "[pipeline] execute_inner: no subscribed plugins, calling user closure directly"
        );
        return call_with_socket_timeout(ctx, socket_timeout, f, wrapper).await;
    }

    // Wrap the user closure as the terminal function.
    let terminal: ExecuteFunc<'_, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'_, D> {
        Box::pin(async move {
            let (w, result) = call_with_socket_timeout(ctx, socket_timeout, f, w).await;
            (w, result.map(|v| Box::new(v) as AnyResult))
        })
    });

    let (wrapper, chain_result) =
        call_execute_at::<D, P>(plugins, &subscribed, 0, wrapper, method, ctx, terminal).await;

    match chain_result {
        Ok(any) => match any.downcast::<R>() {
            Ok(b) => (wrapper, Ok(*b)),
            Err(_) => (
                wrapper,
                Err(Error::configuration(
                    "execute chain: failed to downcast result to expected type",
                )),
            ),
        },
        Err(e) => (wrapper, Err(e)),
    }
}

/// Runs the user's driver call, bounded by `socket_timeout` when one applies.
///
/// On expiry the call is abandoned: its wrapper's abandon signal is set so the
/// connection is closed rather than pooled or kept alive, the wrapper is
/// dropped, and the plugin service is told to dispose of the connection. The
/// returned wrapper is then `None` and the error carries SQLSTATE 08006, so
/// failover treats it like a severed socket.
async fn call_with_socket_timeout<D, P, F, Fut, R>(
    ctx: &PipelineContext<'_, D, P>,
    socket_timeout: Option<Duration>,
    f: F,
    wrapper: D::Wrapper,
) -> (Option<D::Wrapper>, Result<R, Error>)
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut,
    Fut: Future<Output = (Option<D::Wrapper>, Result<R, Error>)>,
{
    let signal = wrapper.abandon_signal();
    // A dropped transaction guard leaves the rollback owed, because `Drop` cannot
    // await. Sending it from the chain's terminal keeps it inside the plugin chain
    // and the socket timeout, so a failure is classified like any other statement
    // failure. A no-op for every driver that ends its transaction inside `Drop`.
    let call = async move {
        let mut wrapper = wrapper;
        if let Err(e) = wrapper.settle_abandoned_transaction().await {
            return (Some(wrapper), Err(e));
        }
        f(wrapper).await
    };

    let Some(limit) = socket_timeout else {
        return call.await;
    };

    let call = std::pin::pin!(call);
    match tokio::time::timeout(limit, call).await {
        Ok(output) => output,
        Err(_) => {
            // The flag must be set before the call (and the wrapper it owns) is
            // dropped, so the drop sees it. `timeout` only borrowed the pinned
            // call, which stays alive until this function returns.
            if let Some(signal) = signal {
                signal.abandon();
            }
            let err = timeouts::socket_timeout_error(limit);
            log::warn!("[pipeline] {err}; closing the connection");
            ctx.plugin_service.request_dispose(err.to_string());
            (None, Err(err))
        }
    }
}

fn call_execute_at<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    subscribed: &'a [usize],
    pos: usize,
    wrapper: D::Wrapper,
    method: &'a DBMethod,
    ctx: &'a PipelineContext<'a, D, P>,
    terminal: ExecuteFunc<'a, D>,
) -> ChainFuture<'a, D>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            log::trace!("[PluginManager] execute chain: reached terminal, invoking user closure");
            return terminal(wrapper).await;
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        log::trace!(
            "[PluginManager] execute chain step {}: plugin[{}] handling method=\"{}\"",
            pos,
            plugin_idx,
            method
        );

        let next_pos = pos + 1;
        let next_func: ExecuteFunc<'a, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'a, D> {
            call_execute_at::<D, P>(plugins, subscribed, next_pos, w, method, ctx, terminal)
        });

        plugin
            .execute(plugins, wrapper, method, ctx, next_func)
            .await
    })
}

fn run_open_chain<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    // The terminal DefaultConnectionPlugin can never be skipped — it is what
    // actually opens the physical connection.
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), db_method::OPEN))
        .filter(|(_, p)| {
            Some(p.plugin_type()) != skip
                || matches!(p, ConnectionPlugin::DefaultConnectionPlugin(_))
        })
        .map(|(i, _)| i)
        .collect();

    Box::pin(async move {
        if subscribed.is_empty() {
            return Err("no plugins subscribed to open".into());
        }
        call_open_at::<D, P>(
            plugins,
            &subscribed,
            0,
            host_spec,
            ctx,
            is_initial_connection,
        )
        .await
    })
}

fn call_open_at<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    subscribed: &'a [usize],
    pos: usize,
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
    is_initial_connection: bool,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            log::trace!("[PluginManager] open chain: exhausted without terminal plugin");
            return Err("open chain exhausted without terminal plugin".into());
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        log::trace!(
            "[PluginManager] open chain step {}: plugin[{}] handling open for {}:{}",
            pos,
            plugin_idx,
            host_spec.host,
            host_spec.port
        );

        let next_func = |h: &HostSpec| -> Pin<
            Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + '_>,
        > {
            let h_clone = h.clone();
            Box::pin(async move {
                call_open_at::<D, P>(
                    plugins,
                    subscribed,
                    pos + 1,
                    &h_clone,
                    ctx,
                    is_initial_connection,
                )
                .await
            })
        };

        plugin
            .open(plugins, host_spec, ctx, is_initial_connection, &next_func)
            .await
    })
}

fn run_force_open_chain<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    // The terminal DefaultConnectionPlugin can never be skipped — it is what
    // actually opens the physical connection.
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), db_method::FORCE_OPEN))
        .filter(|(_, p)| {
            Some(p.plugin_type()) != skip
                || matches!(p, ConnectionPlugin::DefaultConnectionPlugin(_))
        })
        .map(|(i, _)| i)
        .collect();

    Box::pin(async move {
        if subscribed.is_empty() {
            return Err("no plugins subscribed to force_open".into());
        }
        call_force_open_at::<D, P>(
            plugins,
            &subscribed,
            0,
            host_spec,
            ctx,
            is_initial_connection,
        )
        .await
    })
}

fn call_force_open_at<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    subscribed: &'a [usize],
    pos: usize,
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
    is_initial_connection: bool,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            log::trace!("[PluginManager] force_open chain: exhausted without terminal plugin");
            return Err("force_open chain exhausted without terminal plugin".into());
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        log::trace!(
            "[PluginManager] force_open chain step {}: plugin[{}] handling force_open for {}:{}",
            pos,
            plugin_idx,
            host_spec.host,
            host_spec.port
        );

        let next_func = |h: &HostSpec| -> Pin<
            Box<dyn Future<Output = Result<D::Wrapper, Error>> + Send + '_>,
        > {
            let h_clone = h.clone();
            Box::pin(async move {
                call_force_open_at::<D, P>(
                    plugins,
                    subscribed,
                    pos + 1,
                    &h_clone,
                    ctx,
                    is_initial_connection,
                )
                .await
            })
        };

        plugin
            .force_open(plugins, host_spec, ctx, is_initial_connection, &next_func)
            .await
    })
}

fn is_subscribed(subscribed: &HashSet<&'static str>, method: &str) -> bool {
    subscribed.contains(&db_method::ALL) || subscribed.contains(method)
}

fn notify_subscribed_plugins(
    plugins: &[ConnectionPlugin],
    method_name: &str,
    plugin_pipeline: impl Fn(&ConnectionPlugin),
    skip_notification_for_this_plugin: Option<PluginType>,
) {
    for plugin in plugins {
        if Some(plugin.plugin_type()) == skip_notification_for_this_plugin {
            continue;
        }
        let plugin_subscribed_methods: &HashSet<&'static str> = plugin.subscribed_methods();
        let is_subscribed = is_subscribed(plugin_subscribed_methods, method_name);

        if is_subscribed {
            plugin_pipeline(plugin)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::failover::failover_plugin::FailoverPlugin;
    use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;
    use crate::profile::builder::Builder;
    use crate::tests::mock::MockDialect;

    mod socket_timeout {
        use super::*;
        use crate::client_wrapper::AbandonSignal;
        use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
        use crate::connection_provider::manager::ConnectionProviderManager;
        use crate::core_services_container::CoreServicesContainer;
        use crate::driver_dialect::DatabaseFamily;
        use crate::errors::sql_state;
        use crate::host_info::HostRole;
        use crate::tests::mock::{MockParser, MockWrapper};
        use rstest::rstest;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        /// Records, when dropped, whether the abandon signal was already set.
        pub(super) struct DropProbe {
            pub(super) signal: AbandonSignal,
            pub(super) abandoned_at_drop: Arc<AtomicBool>,
        }

        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.abandoned_at_drop
                    .store(self.signal.is_abandoned(), Ordering::SeqCst);
            }
        }

        pub(super) struct Fixture {
            dialect: MockDialect,
            parser: MockParser,
            pub(super) holder: PluginServiceHolder<MockDialect>,
            cpm: ConnectionProviderManager<MockDialect>,
            props: Properties,
            pub(super) plugins: PluginChain,
        }

        impl Fixture {
            pub(super) fn new(socket_timeout: Option<&str>, with_plugins: bool) -> Self {
                let mut props = Properties::new();
                if let Some(ms) = socket_timeout {
                    props.set("socket_timeout", ms);
                }
                let plugin_service = PluginService::<MockDialect>::new(
                    props.clone(),
                    "mock://db:5432".to_string(),
                    DatabaseFamily::Postgres,
                    None,
                )
                .expect("plugin service");
                let plugins = if with_plugins {
                    build_plugin_chain::<MockDialect>(&props, None, &[]).expect("plugin chain")
                } else {
                    PluginChain::new(Vec::new())
                };
                Self {
                    dialect: MockDialect,
                    parser: MockParser,
                    holder: PluginServiceHolder::Full(plugin_service),
                    cpm: ConnectionProviderManager::new(),
                    props,
                    plugins,
                }
            }

            pub(super) async fn install(&self, wrapper: MockWrapper) {
                let host = HostSpec::new("h".into(), "h".into(), 5432, HostRole::Writer, 0);
                self.holder
                    .set_initial_connection(self.plugins.as_slice(), wrapper, host, None)
                    .await;
            }

            pub(super) fn ctx(&self) -> PipelineContext<'_, MockDialect, MockParser> {
                PipelineContext::new(
                    self.props.clone(),
                    &self.dialect,
                    &self.parser,
                    &self.holder,
                    Arc::new(CoreServicesContainer::new()),
                    &self.cpm,
                    #[cfg(feature = "iam")]
                    None,
                )
            }
        }

        pub(super) fn method(name: &'static str) -> DBMethod {
            DBMethod::new(name, false, false, false, false)
        }

        #[rstest]
        #[case::through_plugins(true)]
        #[case::no_subscribed_plugins(false)]
        #[tokio::test]
        async fn test_run_execute_call_exceeding_socket_timeout_closes_connection(
            #[case] with_plugins: bool,
        ) {
            let fixture = Fixture::new(Some("20"), with_plugins);
            let signal = AbandonSignal::new();
            fixture
                .install(MockWrapper::with_abandon_signal(signal.clone()))
                .await;
            let abandoned_at_drop = Arc::new(AtomicBool::new(false));
            let probe = DropProbe {
                signal: signal.clone(),
                abandoned_at_drop: Arc::clone(&abandoned_at_drop),
            };

            let ctx = fixture.ctx();
            let result: Result<(), Error> = run_execute(
                &fixture.plugins,
                &ctx,
                &method(db_method::EXECUTE),
                |w| async move {
                    let _probe = probe;
                    std::future::pending::<()>().await;
                    (w, Ok(()))
                },
            )
            .await;

            let err = result.expect_err("the socket timeout should fire");
            assert_eq!(
                err.error_info().sql_state.as_deref(),
                Some(sql_state::CONNECTION_FAILURE)
            );
            assert!(signal.is_abandoned());
            assert!(
                abandoned_at_drop.load(Ordering::SeqCst),
                "the signal must be set before the wrapper is dropped"
            );
            assert!(
                !fixture.holder.has_client_wrapper(),
                "the abandoned wrapper must not be restored"
            );
            assert!(
                fixture
                    .holder
                    .dispose_error()
                    .is_some_and(|e| e.to_string().contains("socket_timeout"))
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_run_execute_after_socket_timeout_reports_the_reason() {
            let fixture = Fixture::new(Some("20"), true);
            fixture.install(MockWrapper::new()).await;
            let ctx = fixture.ctx();
            let first: Result<(), Error> = run_execute(
                &fixture.plugins,
                &ctx,
                &method(db_method::EXECUTE),
                |w| async move {
                    std::future::pending::<()>().await;
                    (w, Ok(()))
                },
            )
            .await;
            assert!(first.is_err());

            let second: Result<(), Error> = run_execute(
                &fixture.plugins,
                &ctx,
                &method(db_method::EXECUTE),
                |w| async move { (w, Ok(())) },
            )
            .await;
            assert!(
                matches!(&second, Err(Error::Configuration(r)) if r.contains("socket_timeout")),
                "got {second:?}"
            );
        }

        #[rstest]
        #[case::not_network_bound(Some("20"), db_method::CONNECTION_CLOSE)]
        #[case::unset(None, db_method::EXECUTE)]
        #[case::zero_disables(Some("0"), db_method::EXECUTE)]
        #[tokio::test]
        async fn test_run_execute_unbounded_call_keeps_its_connection(
            #[case] socket_timeout: Option<&str>,
            #[case] name: &'static str,
        ) {
            let fixture = Fixture::new(socket_timeout, true);
            fixture.install(MockWrapper::new()).await;
            let ctx = fixture.ctx();
            let result: Result<u8, Error> =
                run_execute(&fixture.plugins, &ctx, &method(name), |w| async move {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    (w, Ok(7))
                })
                .await;
            assert_eq!(result.ok(), Some(7));
            assert!(fixture.holder.has_client_wrapper());
            assert!(fixture.holder.dispose_error().is_none());
        }

        #[rstest]
        #[case::closed(false)]
        #[case::kept(true)]
        #[tokio::test]
        async fn test_run_execute_closing_restores_only_a_returned_wrapper(#[case] keep: bool) {
            let fixture = Fixture::new(None, true);
            fixture.install(MockWrapper::new()).await;
            let ctx = fixture.ctx();
            let result: Result<(), Error> = run_execute_closing(
                &fixture.plugins,
                &ctx,
                &method(db_method::CONNECTION_CLOSE),
                |w| async move { (keep.then_some(w), Ok(())) },
            )
            .await;
            assert!(result.is_ok());
            assert_eq!(fixture.holder.has_client_wrapper(), keep);
        }
    }

    mod cancelled_execute {
        use super::socket_timeout::{DropProbe, Fixture, method};
        use super::*;
        use crate::client_wrapper::AbandonSignal;
        use crate::connection_plugin_service::full::CANCELLED_CALL_REASON;
        use crate::tests::mock::MockWrapper;
        use rstest::rstest;
        use std::panic::AssertUnwindSafe;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{Context, Waker};

        #[derive(Debug, Clone, Copy)]
        enum Cancellation {
            Timeout,
            Select,
        }

        /// Cancel `fut` while it is still pending, the way a caller would.
        async fn cancel(how: Cancellation, fut: impl Future) {
            match how {
                Cancellation::Timeout => {
                    let timed_out = tokio::time::timeout(Duration::from_millis(20), fut).await;
                    assert!(timed_out.is_err(), "the call should still be pending");
                }
                Cancellation::Select => {
                    let mut fut = std::pin::pin!(fut);
                    tokio::select! {
                        biased;
                        _ = &mut fut => panic!("the call should still be pending"),
                        _ = std::future::ready(()) => {}
                    }
                }
            }
        }

        async fn execute_ok(fixture: &Fixture) -> Result<u8, Error> {
            let ctx = fixture.ctx();
            run_execute(
                &fixture.plugins,
                &ctx,
                &method(db_method::EXECUTE),
                |w| async move { (w, Ok(7)) },
            )
            .await
        }

        #[rstest]
        #[tokio::test]
        async fn test_run_execute_cancelled_closes_connection_and_reports_reason(
            #[values(true, false)] with_plugins: bool,
            #[values(Cancellation::Timeout, Cancellation::Select)] how: Cancellation,
        ) {
            let fixture = Fixture::new(None, with_plugins);
            let signal = AbandonSignal::new();
            fixture
                .install(MockWrapper::with_abandon_signal(signal.clone()))
                .await;
            let abandoned_at_drop = Arc::new(AtomicBool::new(false));
            let probe = DropProbe {
                signal: signal.clone(),
                abandoned_at_drop: Arc::clone(&abandoned_at_drop),
            };

            let ctx = fixture.ctx();
            cancel(
                how,
                run_execute::<_, _, _, _, ()>(
                    &fixture.plugins,
                    &ctx,
                    &method(db_method::EXECUTE),
                    |w| async move {
                        let _probe = probe;
                        std::future::pending::<()>().await;
                        (w, Ok(()))
                    },
                ),
            )
            .await;

            assert!(
                abandoned_at_drop.load(Ordering::SeqCst),
                "the signal must be set before the wrapper is dropped"
            );
            let next = execute_ok(&fixture).await;
            assert!(
                matches!(&next, Err(Error::Configuration(r)) if r == CANCELLED_CALL_REASON),
                "got {next:?}"
            );

            // Opening a new connection clears the reason.
            fixture.install(MockWrapper::new()).await;
            assert_eq!(execute_ok(&fixture).await.ok(), Some(7));
            assert!(fixture.holder.dispose_error().is_none());
        }

        #[rstest]
        #[tokio::test]
        async fn test_run_execute_cancelled_after_mid_call_switch_abandons_switched_in_connection()
        {
            let fixture = Fixture::new(None, true);
            let original_signal = AbandonSignal::new();
            fixture
                .install(MockWrapper::with_abandon_signal(original_signal.clone()))
                .await;
            let switched_signal = AbandonSignal::new();
            let abandoned_at_drop = Arc::new(AtomicBool::new(false));
            let probe = DropProbe {
                signal: switched_signal.clone(),
                abandoned_at_drop: Arc::clone(&abandoned_at_drop),
            };
            let switched_in = MockWrapper::with_abandon_signal(switched_signal.clone());

            let ctx = fixture.ctx();
            let fixture_ref = &fixture;
            cancel(
                Cancellation::Select,
                run_execute::<_, _, _, _, ()>(
                    &fixture.plugins,
                    &ctx,
                    &method(db_method::EXECUTE),
                    |w| async move {
                        let _probe = probe;
                        // A plugin (e.g. failover) switches the carried connection.
                        let mut carried = Some(w);
                        let new_host =
                            HostSpec::new("h2".into(), "h2".into(), 5432, HostRole::Writer, 0);
                        let _ = fixture_ref
                            .holder
                            .set_current_connection(
                                fixture_ref.plugins.as_slice(),
                                &mut carried,
                                switched_in,
                                new_host,
                                None,
                            )
                            .await;
                        std::future::pending::<()>().await;
                        (carried.expect("the switch keeps a carried wrapper"), Ok(()))
                    },
                ),
            )
            .await;

            assert!(
                abandoned_at_drop.load(Ordering::SeqCst),
                "the switched-in connection must be abandoned before it is dropped"
            );
            assert!(
                !original_signal.is_abandoned(),
                "the connection switched out before the cancel was not in flight"
            );
            assert_eq!(
                fixture
                    .holder
                    .dispose_error()
                    .map(|e| e.to_string())
                    .as_deref(),
                Some(CANCELLED_CALL_REASON),
                "the switched-in connection was carried by the cancelled call"
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_run_execute_panicked_records_no_reason() {
            let fixture = Fixture::new(None, true);
            fixture.install(MockWrapper::new()).await;

            let ctx = fixture.ctx();
            let execute = method(db_method::EXECUTE);
            let mut call = std::pin::pin!(run_execute::<_, _, _, _, ()>(
                &fixture.plugins,
                &ctx,
                &execute,
                |_w| async move { panic!("driver call panicked") },
            ));
            let mut cx = Context::from_waker(Waker::noop());
            let polled = std::panic::catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(&mut cx)));
            assert!(polled.is_err(), "the call should panic");

            assert!(
                fixture.holder.dispose_error().is_none(),
                "a panic is a bug and must not be reported as a cancellation"
            );
        }
    }

    /// A profile with an empty plugin list (e.g. preset A0) must still yield a
    /// chain ending in the terminal DefaultConnectionPlugin, otherwise nothing
    /// is subscribed to `open` and connecting fails.
    #[test]
    fn build_plugin_chain_with_empty_profile_appends_default_plugin() {
        let profile = Builder::<MockDialect, _>::new()
            .name("empty".to_string())
            .plugin_factories(vec![])
            .build()
            .unwrap();

        let props = Properties::new();
        let chain = build_plugin_chain(&props, Some(&profile), &[]).unwrap();

        assert_eq!(
            chain.len(),
            1,
            "empty profile should yield only the terminal plugin"
        );
        assert!(
            matches!(
                chain.as_slice()[0],
                ConnectionPlugin::DefaultConnectionPlugin(_)
            ),
            "the sole plugin must be DefaultConnectionPlugin, got: {:?}",
            chain.as_slice()[0]
        );
    }

    /// A profile with explicit plugins keeps them in order and appends the
    /// terminal DefaultConnectionPlugin last.
    #[test]
    fn build_plugin_chain_with_profile_plugins_appends_default_plugin_last() {
        let profile = Builder::<MockDialect, _>::new()
            .name("explicit".to_string())
            .plugin_factories(vec![
                Box::new(|_| {
                    Ok(ConnectionPlugin::InitialConnectionPlugin(
                        InitialConnectionPlugin::new(),
                    ))
                }),
                Box::new(|_| Ok(ConnectionPlugin::FailoverPlugin(FailoverPlugin::new()))),
            ])
            .build()
            .unwrap();

        let props = Properties::new();
        let chain = build_plugin_chain(&props, Some(&profile), &[]).unwrap();

        // 2 configured plugins + terminal DefaultConnectionPlugin.
        assert_eq!(chain.len(), 3);
        assert!(matches!(
            chain.as_slice()[0],
            ConnectionPlugin::InitialConnectionPlugin(_)
        ));
        assert!(matches!(
            chain.as_slice()[1],
            ConnectionPlugin::FailoverPlugin(_)
        ));
        assert!(
            matches!(
                chain.as_slice()[2],
                ConnectionPlugin::DefaultConnectionPlugin(_)
            ),
            "the last plugin must be DefaultConnectionPlugin, got: {:?}",
            chain.as_slice()[2]
        );
    }

    /// A profile whose `plugin_factories` is `None` falls back to the
    /// property-based path, which also appends the terminal plugin.
    #[test]
    fn build_plugin_chain_with_profile_without_factories_uses_property_path() {
        let profile = Builder::<MockDialect, _>::new()
            .name("no-factories".to_string())
            .build()
            .unwrap();

        let props = Properties::new();
        let chain = build_plugin_chain(&props, Some(&profile), &[]).unwrap();

        // Default set (initial_connection, failover) + terminal DefaultConnectionPlugin.
        assert_eq!(chain.len(), 3);
        assert!(matches!(
            chain.as_slice()[2],
            ConnectionPlugin::DefaultConnectionPlugin(_)
        ));
    }

    // ─── Session-state tracking in run_execute ──────────────────────────────

    use crate::tests::plugin_env::PluginEnv;

    const HOST: &str = "writer.example.com";

    async fn connected_env() -> PluginEnv {
        PluginEnv::new(HOST, [])
            .connected(HOST, HostRole::Writer, false)
            .await
    }

    fn execute_method() -> DBMethod {
        DBMethod::new("execute", false, false, false, false)
    }

    async fn tracked_schema(env: &PluginEnv) -> Option<String> {
        env.holder
            .with_session_state_service(|service| service.session_values().schema)
            .await
            .flatten()
    }

    #[tokio::test]
    async fn a_successful_statement_records_its_session_changes() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_ok());
        assert_eq!(tracked_schema(&env).await.as_deref(), Some("tenant_a"));
    }

    #[tokio::test]
    async fn auto_commit_is_recorded_from_the_same_detection_as_transaction_state() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET autocommit = 0");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_ok());
        let auto_commit = env
            .holder
            .with_session_state_service(|service| service.session_values().auto_commit)
            .await
            .flatten();
        assert_eq!(auto_commit, Some(false));
    }

    /// The change is recorded before the chain runs, so a plugin (or anything else)
    /// looking at the session during the call already sees the value the statement sets.
    #[tokio::test]
    async fn the_change_is_visible_while_the_statement_runs() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();
        let holder = &env.holder;

        let seen: Result<Option<String>, Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                let schema = holder
                    .with_session_state_service(|service| service.session_values().schema)
                    .await
                    .flatten();
                (w, Ok(schema))
            })
            .await;

        assert_eq!(seen.unwrap().as_deref(), Some("tenant_a"));
    }

    #[tokio::test]
    async fn a_failed_statement_undoes_its_session_changes() {
        let env = connected_env().await;
        env.holder
            .with_session_state_service(|service| {
                service.set_session_values(SessionValues {
                    schema: Some("public".to_string()),
                    ..SessionValues::default()
                })
            })
            .await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Err(Error::configuration("statement failed")))
            })
            .await;

        assert!(result.is_err());
        assert_eq!(tracked_schema(&env).await.as_deref(), Some("public"));
    }

    /// When the session moves to another connection during the call, the recorded value
    /// has already been carried there, so a failure afterwards must not undo it.
    #[tokio::test]
    async fn a_connection_switch_during_the_call_keeps_the_changes() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();
        let holder = &env.holder;

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                // What a switch does to the session-state service.
                holder
                    .with_session_state_service(|service| {
                        service.begin().expect("begin succeeds");
                        service.complete();
                    })
                    .await;
                (w, Err(Error::configuration("statement failed")))
            })
            .await;

        assert!(result.is_err());
        assert_eq!(tracked_schema(&env).await.as_deref(), Some("tenant_a"));
    }

    /// With no connection the statement never runs, so its changes are undone.
    #[tokio::test]
    async fn a_statement_without_a_connection_records_nothing() {
        let env = PluginEnv::new(HOST, []);
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_err());
        assert_eq!(tracked_schema(&env).await, None);
    }

    /// Only the driver's SQL execute methods carry statements that run; anything else
    /// (here a prepare) does not change the session.
    #[tokio::test]
    async fn methods_that_do_not_execute_sql_are_not_tracked() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = DBMethod::new("prepare", false, false, false, false);

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_ok());
        assert_eq!(tracked_schema(&env).await, None);
    }

    // ─── Wrapper-local session values ───────────────────────────────────────

    fn wrapper_values(env: &PluginEnv) -> SessionValues {
        env.holder
            .with_client_wrapper_mut(|w| w.session_values().clone())
            .expect("connected")
    }

    #[tokio::test]
    async fn a_successful_statement_records_its_changes_in_the_wrapper() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_ok());
        let values = wrapper_values(&env);
        assert_eq!(values.schema.as_deref(), Some("tenant_a"));
        assert_eq!(
            env.holder.with_client_wrapper_mut(|w| w.get_schema()),
            Some("tenant_a".to_string())
        );
    }

    /// Like the service, the wrapper holds the new value before the chain runs.
    #[tokio::test]
    async fn the_wrapper_holds_the_change_while_the_statement_runs() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let seen: Result<Option<String>, Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                let schema = w.session_values().schema.clone();
                (w, Ok(schema))
            })
            .await;

        assert_eq!(seen.unwrap().as_deref(), Some("tenant_a"));
    }

    #[tokio::test]
    async fn a_failed_statement_restores_the_wrapper_values() {
        let env = connected_env().await;
        env.holder.with_client_wrapper_mut(|w| {
            w.session_values_mut().schema = Some("public".to_string());
        });
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                (w, Err(Error::configuration("statement failed")))
            })
            .await;

        assert!(result.is_err());
        assert_eq!(wrapper_values(&env).schema.as_deref(), Some("public"));
    }

    #[tokio::test]
    async fn a_connection_switch_during_the_call_keeps_the_wrapper_values() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET search_path TO tenant_a");
        let method = execute_method();
        let holder = &env.holder;

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                holder
                    .with_session_state_service(|service| {
                        service.begin().expect("begin succeeds");
                        service.complete();
                    })
                    .await;
                (w, Err(Error::configuration("statement failed")))
            })
            .await;

        assert!(result.is_err());
        assert_eq!(wrapper_values(&env).schema.as_deref(), Some("tenant_a"));
    }

    /// Autocommit reaches the wrapper only after the statement succeeds, so transaction
    /// tracking still compares against the value from before the statement.
    #[tokio::test]
    async fn auto_commit_reaches_the_wrapper_after_success() {
        let env = connected_env().await;
        let ctx = env.ctx().with_sql("SET autocommit = 0");
        let method = execute_method();

        let seen: Result<Option<bool>, Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move {
                let auto_commit = w.session_values().auto_commit;
                (w, Ok(auto_commit))
            })
            .await;

        assert_eq!(seen.unwrap(), None);
        assert_eq!(wrapper_values(&env).auto_commit, Some(false));
    }

    /// `SET autocommit = 1` with autocommit off ends the open transaction. This depends
    /// on the wrapper still reporting autocommit off when `DefaultConnectionPlugin`
    /// reads it before the statement.
    #[tokio::test]
    async fn turning_autocommit_back_on_closes_the_open_transaction() {
        use crate::client_wrapper::{ClientWrapper, TransactionState};

        let env = connected_env().await;
        env.holder.with_client_wrapper_mut(|w| {
            w.session_values_mut().auto_commit = Some(false);
            w.set_transaction_state(TransactionState::Active);
        });
        let ctx = env.ctx().with_sql("SET autocommit = 1");
        let method = execute_method();

        let result: Result<(), Error> =
            run_execute_chain(&env.plugins, &ctx, &method, |w| async move { (w, Ok(())) }).await;

        assert!(result.is_ok());
        let (auto_commit, transaction_state) = env
            .holder
            .with_client_wrapper_mut(|w| (w.session_values().auto_commit, w.transaction_state()))
            .expect("connected");
        assert_eq!(auto_commit, Some(true));
        assert_eq!(transaction_state, TransactionState::None);
    }

    /// The profile path enforces the same plugin dependencies as the property path:
    /// a profile with `auto_read_write_splitting` but no `sql_parser` is rejected.
    #[test]
    fn build_plugin_chain_with_profile_rejects_rw_split_without_sql_parser() {
        use crate::plugins::read_write_splitting::auto_rw_plugin::AutoReadWriteSplittingPlugin;

        let profile = Builder::<MockDialect, _>::new()
            .name("rw-without-parser".to_string())
            .plugin_factories(vec![Box::new(|_| {
                Ok(ConnectionPlugin::AutoReadWriteSplittingPlugin(
                    AutoReadWriteSplittingPlugin::new(),
                ))
            })])
            .build()
            .unwrap();

        let props = Properties::new();
        let err = build_plugin_chain(&props, Some(&profile), &[])
            .expect_err("the chain must be rejected");

        assert!(
            matches!(err, Error::Configuration(_)),
            "expected a configuration error, got: {err:?}"
        );
        let message = err.to_string();
        assert!(message.contains("auto_read_write_splitting"), "{message}");
        assert!(message.contains("sql_parser"), "{message}");
    }
}
