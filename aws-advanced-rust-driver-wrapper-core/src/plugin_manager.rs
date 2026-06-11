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
//! The plugin chain is an `Arc<Vec<Box<dyn ConnectionPlugin<D>>>>` (type-aliased
//! as `PluginChain<D>`). Once built, it lives in `FullServiceContainer` and is
//! passed to pipeline functions. This keeps pipeline execution as free functions
//! with no back-references — plugins that need to open new connections (e.g.
//! during failover) receive the chain as a parameter and call the free function
//! directly.
//!
//! The execute pipeline uses ownership passing: the wrapper is taken out of
//! PluginService, moved through the plugin chain, and put back after.
//! No unsafe code is needed.

use crate::connection_props::ConnectionStringParser;
use crate::host_info::HostSpec;
use crate::plugin_context::PluginContext;
use crate::plugins::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, PluginError};
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
use crate::properties::Properties;
use crate::plugin_service::PluginService;
use crate::driver_dialect::DriverDialect;
use crate::property_definition;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Boxed future for execute chain results, used to reduce type complexity
/// in recursive async chain functions.
type ChainFuture<'a, D> = Pin<Box<dyn Future<Output = (<D as DriverDialect>::Wrapper, Result<AnyResult, PluginError>)> + Send + 'a>>;

/// The plugin chain — a reference-counted list of plugins that can be cheaply
/// cloned and shared with background tasks (e.g. topology monitors).
pub type PluginChain<D> = Arc<Vec<Box<dyn ConnectionPlugin<D>>>>;

/// Build the plugin chain from configuration.
///
/// Creates a `ConnectionPluginChainBuilder`, reads plugin codes from properties,
/// resolves them against the registry, sorts by weight, and appends
/// `DefaultConnectionPlugin` as the terminal plugin.
///
/// The returned `PluginChain<D>` is stored in `FullServiceContainer` and passed
/// to pipeline functions as needed.
pub fn build_plugin_chain<D>(
    ctx: &PluginContext<'_, D>,
    parser: impl ConnectionStringParser + 'static,
) -> Result<PluginChain<D>, PluginError>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    log::debug!("[plugin_manager] build_plugin_chain() called");
    let builder = ConnectionPluginChainBuilder::new();
    let plugins = builder.get_plugins(ctx, parser)?;
    log::debug!("[plugin_manager] plugin chain built with {} plugin(s)", plugins.len());
    for (i, p) in plugins.iter().enumerate() {
        log::debug!("[plugin_manager] plugin[{}] subscribed_methods={:?}", i, p.subscribed_methods());
    }
    Ok(Arc::new(plugins))
}

// ===== Public pipeline free functions =====

/// Run the open pipeline: creates a new connection through the plugin chain.
///
/// This is the core function for establishing connections. It can be called from:
/// - `FullServiceContainer::open()` for the initial connection
/// - `PluginService::connect()` / `force_connect()` when plugins need reconnection
/// - Background tasks (e.g. topology monitors) that hold a clone of the plugin chain
pub async fn run_open<D>(
    plugins: &PluginChain<D>,
    host_spec: &HostSpec,
    props: &Properties,
) -> Result<D::Wrapper, PluginError>
where
    D: DriverDialect + 'static,
{
    log::debug!(
        "[pipeline] run_open() for {}:{} role={:?}",
        host_spec.host, host_spec.port, host_spec.role
    );
    let result = run_open_chain::<D>(plugins, host_spec, props).await;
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
pub async fn run_execute<'a, D, F, Fut, R>(
    plugins: &'a PluginChain<D>,
    plugin_service: &'a PluginService<D>,
    method_name: &'a str,
    f: F,
) -> Result<R, PluginError>
where
    D: DriverDialect + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
    R: Send + 'static,
{
    log::debug!("[pipeline] run_execute() called for method=\"{}\"", method_name);
    log::debug!("[pipeline] run_execute() - taking client wrapper from PluginService");
    let wrapper = plugin_service
        .take_client_wrapper()
        .ok_or_else(|| -> PluginError { "connection not established; call open first".into() })?;

    log::debug!("[pipeline] run_execute() - running execute chain through {} plugin(s)", plugins.len());
    let (wrapper, result) = execute_inner::<D, F, Fut, R>(
        plugins, method_name, f, wrapper,
    )
    .await;

    // Always restore the wrapper, regardless of success or failure.
    log::debug!("[pipeline] run_execute() - restoring client wrapper to PluginService");
    plugin_service.set_client_wrapper(wrapper);

    match &result {
        Ok(_) => log::debug!("[pipeline] run_execute() method=\"{}\" completed OK", method_name),
        Err(e) => log::debug!("[pipeline] run_execute() method=\"{}\" failed: {}", method_name, e),
    }
    result
}

// ===== Internal pipeline helpers =====

/// Inner execute logic using ownership passing.
async fn execute_inner<'a, D, F, Fut, R>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    method_name: &'a str,
    f: F,
    wrapper: D::Wrapper,
) -> (D::Wrapper, Result<R, PluginError>)
where
    D: DriverDialect + 'static,
    F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
    Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
    R: Send + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), method_name))
        .map(|(i, _)| i)
        .collect();

    log::debug!("[pipeline] execute_inner: {} plugin(s) subscribed to \"{}\"", subscribed.len(), method_name);

    if subscribed.is_empty() {
        log::debug!("[pipeline] execute_inner: no subscribed plugins, calling user closure directly");
        let (wrapper, result) = f(wrapper).await;
        return (wrapper, Ok(result));
    }

    // Wrap the user closure as the terminal function that takes/returns owned wrapper.
    let terminal: ExecuteFunc<'_, D> = Box::new(
        move |w: D::Wrapper| -> ChainFuture<'_, D> {
        Box::pin(async move {
            let (w, result) = f(w).await;
            (w, Ok(Box::new(result) as AnyResult))
        })
    });

    let (wrapper, chain_result) = call_execute_at::<D>(
        plugins,
        &subscribed,
        0,
        wrapper,
        method_name,
        terminal,
    )
    .await;

    let any_result = match chain_result {
        Ok(any) => any,
        Err(e) => return (wrapper, Err(e)),
    };

    match any_result.downcast::<R>() {
        Ok(b) => (wrapper, Ok(*b)),
        Err(_) => (wrapper, Err("execute chain: failed to downcast result to expected type".into())),
    }
}

/// Build a fallback HostSpec from HOST/PORT properties when no topology is available.
pub fn host_spec_from_props(props: &Properties) -> HostSpec {
    let host = property_definition::HOST
        .get_string(props)
        .unwrap_or("localhost")
        .to_string();
    let port = property_definition::PORT
        .get_i64(props)
        .map(|p| p as u16)
        .unwrap_or(5432);
    HostSpec::new(
        host.clone(),
        host,
        port,
        crate::host_info::HostRole::Writer,
        0,
    )
}

fn call_execute_at<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    subscribed: &'a [usize],
    pos: usize,
    wrapper: D::Wrapper,
    method_name: &'a str,
    terminal: ExecuteFunc<'a, D>,
) -> ChainFuture<'a, D>
where
    D: DriverDialect + 'static,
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
            pos, plugin_idx, method_name
        );

        let next_pos = pos + 1;
        let next_func: ExecuteFunc<'a, D> = Box::new(
            move |w: D::Wrapper| -> ChainFuture<'a, D> {
                call_execute_at::<D>(plugins, subscribed, next_pos, w, method_name, terminal)
            },
        );

        plugin.execute(wrapper, method_name, next_func).await
    })
}

fn run_open_chain<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    host_spec: &'a HostSpec,
    props: &'a Properties,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
{
    let subscribed: Vec<usize> = plugins
        .iter()
        .enumerate()
        .filter(|(_, p)| is_subscribed(p.subscribed_methods(), "open"))
        .map(|(i, _)| i)
        .collect();

    Box::pin(async move {
        if subscribed.is_empty() {
            return Err("no plugins subscribed to open".into());
        }
        call_open_at::<D>(plugins, &subscribed, 0, host_spec, props).await
    })
}

fn call_open_at<'a, D>(
    plugins: &'a [Box<dyn ConnectionPlugin<D>>],
    subscribed: &'a [usize],
    pos: usize,
    host_spec: &'a HostSpec,
    props: &'a Properties,
) -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + 'a>>
where
    D: DriverDialect + 'static,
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
            pos, plugin_idx, host_spec.host, host_spec.port
        );

        let next_func = |h: &HostSpec, p: &Properties| -> Pin<Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + '_>> {
            let h_clone = h.clone();
            let p_clone = p.clone();
            Box::pin(async move {
                call_open_at::<D>(plugins, subscribed, pos + 1, &h_clone, &p_clone).await
            })
        };

        plugin.open(host_spec, props, &next_func).await
    })
}

fn is_subscribed(subscribed: &[&str], method_name: &str) -> bool {
    subscribed.iter().any(|&m| m == "*" || m == method_name)
}
