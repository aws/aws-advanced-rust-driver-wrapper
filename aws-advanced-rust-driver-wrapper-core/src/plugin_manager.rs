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

//! Connection plugin manager with Open and Execute pipelines.
//!
//! Owns the plugin chain only. Connection state lives in PluginService,
//! which is passed in by the caller. This avoids circular ownership:
//! plugins can hold a reference to PluginService independently.
//!
//! The execute pipeline uses ownership passing: the wrapper is taken out of
//! PluginService, moved through the plugin chain, and put back after.
//! No unsafe code is needed.

use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::host_list_provider::HostListProviderService;
use crate::plugin_service::PluginService;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, PluginError};
use crate::plugins::connection_plugin_chain_builder::ConnectionPluginChainBuilder;
use crate::properties::Properties;
use crate::property_definition;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Boxed future for execute chain results, used to reduce type complexity
/// in recursive async chain functions.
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

/// Connection plugin manager. Generic over the driver dialect D.
/// Owns the plugin chain and the chain builder (which owns the registry).
/// Connection state is in PluginService (owned by the caller).
pub struct ConnectionPluginManager<D>
where
    D: DriverDialect,
{
    chain_builder: ConnectionPluginChainBuilder<D>,
    plugins: Arc<Vec<Box<dyn ConnectionPlugin<D>>>>,
}

impl<D> std::fmt::Debug for ConnectionPluginManager<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionPluginManager")
            .field("plugin_count", &self.plugins.len())
            .finish()
    }
}

impl<D> Default for ConnectionPluginManager<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<D> ConnectionPluginManager<D>
where
    D: DriverDialect + std::fmt::Debug + 'static,
{
    pub fn new() -> Self {
        Self {
            chain_builder: ConnectionPluginChainBuilder::new(),
            plugins: Arc::new(Vec::new()),
        }
    }

    /// Build the plugin chain. Delegates to `ConnectionPluginChainBuilder` which
    /// reads `wrapperPlugins` from PluginService props, resolves plugin codes,
    /// sorts by weight, and appends DefaultConnectionPlugin as the terminal plugin.
    pub fn init_plugins(
        &mut self,
        driver_dialect: Arc<D>,
        parser: impl ConnectionStringParser + 'static,
        plugin_service: &PluginService<D>,
    ) -> Result<(), PluginError> {
        log::debug!("[PluginManager] init_plugins() called");
        let props = plugin_service.props();
        let plugins =
            self.chain_builder
                .get_plugins(&props, driver_dialect, parser, plugin_service)?;
        log::debug!(
            "[PluginManager] plugin chain built with {} plugin(s)",
            plugins.len()
        );
        for (i, p) in plugins.iter().enumerate() {
            log::debug!(
                "[PluginManager] plugin[{}] subscribed_methods={:?}",
                i,
                p.subscribed_methods()
            );
        }
        self.plugins = Arc::new(plugins);
        log::debug!("[PluginManager] init_plugins() done");
        Ok(())
    }

    /// Open pipeline: resolves the target HostSpec from PluginService, then runs
    /// the plugin chain to create a connection. Returns the wrapper so the caller
    /// can set both the connection and current host atomically.
    ///
    /// The HostSpec comes from `initial_connection_host_spec` (set by the caller
    /// after topology refresh), falling back to HOST/PORT from properties.
    pub async fn open(&self, plugin_service: &PluginService<D>) -> Result<D::Wrapper, PluginError> {
        log::debug!("[PluginManager] open() - starting open pipeline");
        let props = plugin_service.props();

        let host_spec = plugin_service
            .initial_connection_host_spec()
            .unwrap_or_else(|| host_spec_from_props(&props));
        log::debug!(
            "[PluginManager] open() - target host: {}:{} role={:?}",
            host_spec.host,
            host_spec.port,
            host_spec.role
        );

        let plugins = Arc::clone(&self.plugins);
        let result = run_open_chain::<D>(&plugins, &host_spec, &props).await;
        match &result {
            Ok(_) => log::debug!("[PluginManager] open() - connection established"),
            Err(e) => log::debug!("[PluginManager] open() - failed: {}", e),
        }
        result
    }

    /// Execute pipeline: runs an async closure through the plugin chain using
    /// ownership passing. The wrapper is taken out of PluginService, moved through
    /// the chain, and put back after — no unsafe needed.
    pub async fn execute<'a, F, Fut, R>(
        &'a self,
        plugin_service: &'a PluginService<D>,
        method_name: &'a str,
        f: F,
    ) -> Result<R, ExecuteError>
    where
        F: FnOnce(D::Wrapper) -> Fut + Send + 'a,
        Fut: Future<Output = (D::Wrapper, R)> + Send + 'a,
        R: Send + 'static,
    {
        log::debug!(
            "[PluginManager] execute() called for method=\"{}\"",
            method_name
        );
        log::debug!("[PluginManager] execute() - taking client wrapper from PluginService");
        let wrapper = plugin_service
            .take_client_wrapper()
            .ok_or(ExecuteError::NotConnected)?;

        log::debug!(
            "[PluginManager] execute() - running execute chain through {} plugin(s)",
            self.plugins.len()
        );
        let (wrapper, result) = Self::execute_inner(&self.plugins, method_name, f, wrapper).await;

        // Always restore the wrapper, regardless of success or failure.
        log::debug!("[PluginManager] execute() - restoring client wrapper to PluginService");
        plugin_service.set_client_wrapper(wrapper);

        match &result {
            Ok(_) => log::debug!(
                "[PluginManager] execute() method=\"{}\" completed OK",
                method_name
            ),
            Err(e) => log::debug!(
                "[PluginManager] execute() method=\"{}\" failed: {}",
                method_name,
                e
            ),
        }
        result
    }

    /// Inner execute logic using ownership passing.
    async fn execute_inner<'a, F, Fut, R>(
        plugins: &'a [Box<dyn ConnectionPlugin<D>>],
        method_name: &'a str,
        f: F,
        wrapper: D::Wrapper,
    ) -> (D::Wrapper, Result<R, ExecuteError>)
    where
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

        log::debug!(
            "[PluginManager] execute_inner: {} plugin(s) subscribed to \"{}\"",
            subscribed.len(),
            method_name
        );

        if subscribed.is_empty() {
            log::debug!(
                "[PluginManager] execute_inner: no subscribed plugins, calling user closure directly"
            );
            let (wrapper, result) = f(wrapper).await;
            return (wrapper, Ok(result));
        }

        // Wrap the user closure as the terminal function that takes/returns owned wrapper.
        let terminal: ExecuteFunc<'_, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'_, D> {
            Box::pin(async move {
                let (w, result) = f(w).await;
                (w, Ok(Box::new(result) as AnyResult))
            })
        });

        let (wrapper, chain_result) =
            call_execute_at::<D>(plugins, &subscribed, 0, wrapper, method_name, terminal).await;

        let any_result = match chain_result {
            Ok(any) => any,
            Err(e) => return (wrapper, Err(ExecuteError::PluginError(e))),
        };

        match any_result.downcast::<R>() {
            Ok(b) => (wrapper, Ok(*b)),
            Err(_) => (wrapper, Err(ExecuteError::DowncastFailed)),
        }
    }
}

/// Build a fallback HostSpec from HOST/PORT properties when no topology is available.
fn host_spec_from_props(props: &Properties) -> HostSpec {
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
            pos,
            plugin_idx,
            method_name
        );

        let next_pos = pos + 1;
        let next_func: ExecuteFunc<'a, D> = Box::new(move |w: D::Wrapper| -> ChainFuture<'a, D> {
            call_execute_at::<D>(plugins, subscribed, next_pos, w, method_name, terminal)
        });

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
            pos,
            plugin_idx,
            host_spec.host,
            host_spec.port
        );

        let next_func = |h: &HostSpec,
                         p: &Properties|
         -> Pin<
            Box<dyn Future<Output = Result<D::Wrapper, PluginError>> + Send + '_>,
        > {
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

#[derive(Debug, thiserror::Error)]
pub enum ExecuteError {
    #[error("connection not established; call open first")]
    NotConnected,
    #[error("plugin error: {0}")]
    PluginError(PluginError),
    #[error("execute chain: failed to downcast result to expected type")]
    DowncastFailed,
}
