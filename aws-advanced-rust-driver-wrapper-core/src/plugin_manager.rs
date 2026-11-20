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
use crate::connection_props::ConnectionStringParser;
use crate::db_method::{self, DBMethod};
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, PluginType};
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
use crate::plugins::default_connection_plugin::DefaultConnectionPlugin;
use crate::properties::Properties;
use enumset::EnumSet;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;

/// Boxed future for execute chain results.
type ChainFuture<'a, D> = Pin<
    Box<
        dyn Future<
                Output = (
                    <D as DriverDialect>::Wrapper,
                    Result<AnyResult, PluginError>,
                ),
            > + Send
            + 'a,
    >,
>;

/// The plugin chain — an owned list of plugins built once per connection (or
/// per monitor). Monitors create their own independent chain via
/// `build_plugin_chain()`.
pub type PluginChain = Vec<ConnectionPlugin>;

/// Build the plugin chain from configuration.
///
/// Creates a `ConnectionPluginChainBuilder`, reads plugin codes from properties,
/// resolves them against the registry, sorts by weight, and appends
/// `DefaultConnectionPlugin` as the terminal plugin.
pub fn build_plugin_chain<D>(
    props: &Properties,
    configuration_profile: Option<&ConfigurationProfile<D>>,
    network_bound_methods: &[&'static str],
) -> Result<PluginChain, PluginError> {
    log::trace!("[plugin_manager] build_plugin_chain() called");
    let builder = ConnectionPluginChainBuilder::new();
    let plugins = if let Some(profile) = configuration_profile
        && let Some(factories) = &profile.plugin_factories
    {
        let mut plugins = factories
            .iter()
            .map(|factory| factory(network_bound_methods))
            .collect::<Result<Vec<ConnectionPlugin>, PluginError>>()?;
        if crate::property_definition::AUTO_SORT_PLUGIN_ORDER.get_bool(props) {
            plugins = builder.sort_plugins(plugins);
        }
        plugins.push(ConnectionPlugin::DefaultConnectionPlugin(
            DefaultConnectionPlugin::new(),
        ));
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
    Ok(plugins)
}

// ===== Public pipeline free functions =====

/// Run the open pipeline: creates a new connection through the plugin chain.
///
/// This is the core function for establishing connections. It can be called from:
/// - Driver-level clients for the initial connection
/// - `PluginService::connect()` / `force_connect()` when plugins need reconnection
/// - Monitors that own their own plugin chain and services
pub async fn run_open<D, P>(
    plugins: &[ConnectionPlugin],
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Result<D::Wrapper, PluginError>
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
pub async fn run_force_open<D, P>(
    plugins: &[ConnectionPlugin],
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
    skip: Option<PluginType>,
    is_initial_connection: bool,
) -> Result<D::Wrapper, PluginError>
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
pub async fn run_execute<'a, D, P, F, Fut, R>(
    plugins: &'a PluginChain,
    ctx: &'a PipelineContext<'a, D, P>,
    method: &'a DBMethod,
    f: F,
) -> Result<R, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, Result<R, PluginError>)> + Send + 'a,
    R: Send + 'static,
{
    log::trace!("[pipeline] run_execute() called for method=\"{}\"", method);
    log::trace!(
        "[pipeline] run_execute() - borrowing client wrapper for {} plugin(s)",
        plugins.len()
    );

    // Borrow the wrapper through the combinator.
    // TODO: Investigate how to add drop guard to `with_client_wrapper_async`
    let outcome = ctx
        .plugin_service
        .with_client_wrapper_async(|wrapper| async move {
            execute_inner::<D, P, F, Fut, R>(plugins, method, ctx, f, wrapper).await
        })
        .await;

    let result = match outcome {
        Some(result) => result,
        // No wrapper. Either the connection was never opened, or a plugin disposed
        // of it — the latter carries a reason worth surfacing instead.
        None => match ctx.plugin_service.dispose_reason() {
            Some(reason) => return Err(PluginError::configuration(reason)),
            None => {
                return Err(PluginError::configuration(
                    "connection not established; call open first",
                ));
            }
        },
    };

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

/// Check whether any subscribed plugin accepts the given host selection strategy.
///
/// Iterates the plugin chain in order. Returns `true` as soon as any
/// subscribed plugin reports that it supports the strategy for the given role.
pub fn accepts_strategy<D, P>(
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
/// If no plugin can handle the strategy, returns an error.
pub fn get_host_spec_by_strategy_from_hosts<D, P>(
    plugins: &[ConnectionPlugin],
    hosts: &[HostSpec],
    role: Option<&HostRole>,
    strategy: &str,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<HostSpec, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    for plugin in plugins {
        if is_subscribed(
            plugin.subscribed_methods(),
            db_method::GET_HOST_SPEC_BY_STRATEGY,
        ) {
            match plugin.get_host_spec_by_strategy_from_hosts(hosts, role, strategy, ctx) {
                Ok(host) => return Ok(host),
                Err(_) => continue,
            }
        }
    }
    Err(PluginError::configuration(format!(
        "No plugin supports the requested host selection strategy: {}",
        strategy
    )))
}

pub fn notify_node_list_changed(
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
pub fn notify_connection_changed(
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
) -> (D::Wrapper, Result<R, PluginError>)
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, Result<R, PluginError>)> + Send + 'a,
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

    if subscribed.is_empty() {
        log::trace!(
            "[pipeline] execute_inner: no subscribed plugins, calling user closure directly"
        );
        let (wrapper, result) = f(wrapper).await;
        return (wrapper, result);
    }

    // Wrap the user closure as the terminal function.
    let terminal: ExecuteFunc<'_, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'_, D> {
        Box::pin(async move {
            let (w, result) = f(w).await;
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
                Err(PluginError::configuration(
                    "execute chain: failed to downcast result to expected type",
                )),
            ),
        },
        Err(e) => (wrapper, Err(e)),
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
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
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
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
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
            Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + '_>,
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
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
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
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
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
            Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + '_>,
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
            matches!(chain[0], ConnectionPlugin::DefaultConnectionPlugin(_)),
            "the sole plugin must be DefaultConnectionPlugin, got: {:?}",
            chain[0]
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
            chain[0],
            ConnectionPlugin::InitialConnectionPlugin(_)
        ));
        assert!(matches!(chain[1], ConnectionPlugin::FailoverPlugin(_)));
        assert!(
            matches!(chain[2], ConnectionPlugin::DefaultConnectionPlugin(_)),
            "the last plugin must be DefaultConnectionPlugin, got: {:?}",
            chain[2]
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

        // Default set (initialConnection, failover) + terminal DefaultConnectionPlugin.
        assert_eq!(chain.len(), 3);
        assert!(matches!(
            chain[2],
            ConnectionPlugin::DefaultConnectionPlugin(_)
        ));
    }
}
