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

use crate::connection_props::ConnectionStringParser;
use crate::db_method::{DBMethod, MethodName};
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::node_change_options::NodeChangeOptions;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, PluginError};
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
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
pub fn build_plugin_chain(props: &Properties) -> Result<PluginChain, PluginError> {
    log::debug!("[plugin_manager] build_plugin_chain() called");
    let builder = ConnectionPluginChainBuilder::new();
    let plugins = builder.get_plugins(props)?;
    log::debug!(
        "[plugin_manager] plugin chain built with {} plugin(s)",
        plugins.len()
    );
    for (i, p) in plugins.iter().enumerate() {
        log::debug!(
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
    plugins: &PluginChain,
    host_spec: &HostSpec,
    ctx: &PipelineContext<'_, D, P>,
) -> Result<D::Wrapper, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    log::debug!(
        "[pipeline] run_open() for {}:{} role={:?}",
        host_spec.host,
        host_spec.port,
        host_spec.role
    );
    let result = run_open_chain::<D, P>(plugins, host_spec, ctx).await;
    match &result {
        Ok(_) => log::debug!("[pipeline] run_open() - connection established"),
        Err(e) => log::debug!("[pipeline] run_open() - failed: {}", e),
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
    method_name: &'a str,
    f: F,
) -> Result<R, PluginError>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
    R: Send + 'static,
{
    log::debug!(
        "[pipeline] run_execute() called for method=\"{}\"",
        method_name
    );
    log::debug!("[pipeline] run_execute() - taking client wrapper from PluginService");
    let wrapper = ctx
        .plugin_service
        .take_client_wrapper()
        .ok_or_else(|| PluginError::configuration("connection not established; call open first"))?;

    log::debug!(
        "[pipeline] run_execute() - running execute chain through {} plugin(s)",
        plugins.len()
    );
    let (wrapper, result) =
        execute_inner::<D, P, F, Fut, R>(plugins, method_name, ctx, f, wrapper).await;

    // Always restore the wrapper, regardless of success or failure.
    log::debug!("[pipeline] run_execute() - restoring client wrapper to PluginService");
    ctx.plugin_service.set_client_wrapper(wrapper);

    match &result {
        Ok(_) => log::debug!(
            "[pipeline] run_execute() method=\"{}\" completed OK",
            method_name
        ),
        Err(e) => log::debug!(
            "[pipeline] run_execute() method=\"{}\" failed: {}",
            method_name,
            e
        ),
    }
    result
}

pub fn notify_node_list_changed(
    plugins: &[ConnectionPlugin],
    changes: HashMap<String, EnumSet<NodeChangeOptions>>,
) {
    notify_subscribed_plugins(
        plugins,
        DBMethod::new(MethodName::NotifyNodeListChanged),
        |plugin| plugin.notify_node_list_changed(&changes),
        None,
    )
}

// ===== Internal pipeline helpers =====

/// Inner execute logic using ownership passing.
async fn execute_inner<'a, D, P, F, Fut, R>(
    plugins: &'a [ConnectionPlugin],
    method_name: &'a str,
    ctx: &'a PipelineContext<'a, D, P>,
    f: F,
    wrapper: D::Wrapper,
) -> (D::Wrapper, Result<R, PluginError>)
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
    R: Send + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(&p.subscribed_methods(), method_name))
        .map(|(i, _)| i)
        .collect();

    log::debug!(
        "[pipeline] execute_inner: {} plugin(s) subscribed to \"{}\"",
        subscribed.len(),
        method_name
    );

    if subscribed.is_empty() {
        log::debug!(
            "[pipeline] execute_inner: no subscribed plugins, calling user closure directly"
        );
        let (wrapper, result) = f(wrapper).await;
        return (wrapper, Ok(result));
    }

    // Wrap the user closure as the terminal function.
    let terminal: ExecuteFunc<'_, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'_, D> {
        Box::pin(async move {
            let (w, result) = f(w).await;
            (w, Ok(Box::new(result) as AnyResult))
        })
    });

    let (wrapper, chain_result) =
        call_execute_at::<D, P>(plugins, &subscribed, 0, wrapper, method_name, ctx, terminal).await;

    let any_result = match chain_result {
        Ok(any) => any,
        Err(e) => return (wrapper, Err(e)),
    };

    match any_result.downcast::<R>() {
        Ok(b) => (wrapper, Ok(*b)),
        Err(_) => (
            wrapper,
            Err(PluginError::configuration(
                "execute chain: failed to downcast result to expected type",
            )),
        ),
    }
}

fn call_execute_at<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    subscribed: &'a [usize],
    pos: usize,
    wrapper: D::Wrapper,
    method_name: &'a str,
    ctx: &'a PipelineContext<'a, D, P>,
    terminal: ExecuteFunc<'a, D>,
) -> ChainFuture<'a, D>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            log::debug!("[PluginManager] execute chain: reached terminal, invoking user closure");
            return terminal(wrapper).await;
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        log::debug!(
            "[PluginManager] execute chain step {}: plugin[{}] handling method=\"{}\"",
            pos,
            plugin_idx,
            method_name
        );

        let next_pos = pos + 1;
        let next_func: ExecuteFunc<'a, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'a, D> {
            call_execute_at::<D, P>(plugins, subscribed, next_pos, w, method_name, ctx, terminal)
        });

        plugin.execute(wrapper, method_name, ctx, next_func).await
    })
}

fn run_open_chain<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(&p.subscribed_methods(), "open"))
        .map(|(i, _)| i)
        .collect();

    Box::pin(async move {
        if subscribed.is_empty() {
            return Err("no plugins subscribed to open".into());
        }
        call_open_at::<D, P>(plugins, &subscribed, 0, host_spec, ctx).await
    })
}

fn call_open_at<'a, D, P>(
    plugins: &'a [ConnectionPlugin],
    subscribed: &'a [usize],
    pos: usize,
    host_spec: &'a HostSpec,
    ctx: &'a PipelineContext<'a, D, P>,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    Box::pin(async move {
        if pos >= subscribed.len() {
            log::debug!("[PluginManager] open chain: exhausted without terminal plugin");
            return Err("open chain exhausted without terminal plugin".into());
        }

        let plugin_idx = subscribed[pos];
        let plugin = &plugins[plugin_idx];

        log::debug!(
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
                call_open_at::<D, P>(plugins, subscribed, pos + 1, &h_clone, ctx).await
            })
        };

        plugin.open(plugins, host_spec, ctx, &next_func).await
    })
}

fn is_subscribed(subscribed: &HashSet<DBMethod>, method_name: &str) -> bool {
    subscribed
        .iter()
        .any(|m| m.to_string() == "*" || m.to_string() == method_name)
}

fn notify_subscribed_plugins(
    plugins: &[ConnectionPlugin],
    db_method: DBMethod,
    plugin_pipeline: impl Fn(&ConnectionPlugin),
    skip_notification_for_this_plugin: Option<ConnectionPlugin>,
) {
    for plugin in plugins {
        if Some(plugin) == skip_notification_for_this_plugin.as_ref() {
            continue;
        }
        let plugin_subscribed_methods: HashSet<DBMethod> = plugin.subscribed_methods();
        let is_subscribed = plugin_subscribed_methods.contains(&DBMethod::new(MethodName::All))
            || plugin_subscribed_methods.contains(&db_method);

        if is_subscribed {
            plugin_pipeline(plugin)
        }
    }
}
