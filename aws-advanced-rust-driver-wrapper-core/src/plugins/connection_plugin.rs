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

//! ConnectionPlugin trait — plugin chain interface for open and execute pipelines.
//!
//! Each plugin declares which methods it subscribes to via `subscribed_methods()`.
//! The plugin chain calls only subscribed plugins for a given method name.
//! Plugins receive a "next" callable to delegate downstream, enabling
//! pre/post hooks, short-circuiting, and error interception (like JDBC).
//!
//! All services are accessed through `PipelineContext` passed at call time,
//! eliminating the need for plugins to store `Arc` references.
//!
//! The execute pipeline uses ownership passing: each plugin receives the owned
//! wrapper and an owned next-function, passes them downstream, and gets the
//! wrapper back as part of the return tuple. The wrapper is always returned,
//! even on error, so the connection is never lost.

use crate::DefaultConnectionPlugin;
use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::failover_error::FailoverError;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::plugins::failover_plugin::FailoverPlugin;
use crate::plugins::initial_connection_plugin::InitialConnectionPlugin;
use crate::properties::Properties;
use enumset::EnumSet;
use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use thiserror::Error;

/// Structured error type used across the plugin chain.
#[derive(Debug, Error)]
pub enum PluginError {
    /// A failover event occurred during the operation.
    #[error(transparent)]
    Failover(#[from] FailoverError),

    /// A driver-level error (query failure, connection refused, etc.).
    #[error("driver error: {0}")]
    Driver(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),

    /// A configuration or infrastructure error.
    #[error("{0}")]
    Configuration(String),

    /// A connection string parsing error.
    #[error("connection string parse error: {0}")]
    ParseError(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
}

impl PluginError {
    /// Create a driver error from any error type that implements Error + Send + Sync.
    pub fn driver(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        PluginError::Driver(Box::new(err))
    }

    /// Create a configuration error from a string message.
    pub fn configuration(msg: impl Into<String>) -> Self {
        PluginError::Configuration(msg.into())
    }

    /// Create a parse error from any error type.
    pub fn parse_error(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        PluginError::ParseError(Box::new(err))
    }
}

impl From<String> for PluginError {
    fn from(s: String) -> Self {
        PluginError::Configuration(s)
    }
}

impl From<&str> for PluginError {
    fn from(s: &str) -> Self {
        PluginError::Configuration(s.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync + 'static>> for PluginError {
    fn from(err: Box<dyn std::error::Error + Send + Sync + 'static>) -> Self {
        PluginError::ParseError(err)
    }
}

impl From<crate::connection_url_parser::ConnectionUrlParseError> for PluginError {
    fn from(err: crate::connection_url_parser::ConnectionUrlParseError) -> Self {
        PluginError::ParseError(Box::new(err))
    }
}

/// Type-erased return value flowing through the execute pipeline.
pub type AnyResult = Box<dyn Any + Send>;

/// A factory function that creates [`ConnectionPlugin`] instances.
///
/// Used by the [`PluginRegistry`](super::plugin_registry::PluginRegistry) to
/// construct plugins on demand.
pub type PluginFactory = fn() -> Result<ConnectionPlugin, PluginError>;

/// Next-callable for the open pipeline.
/// Receives the target host; plugins call this to delegate downstream.
/// The `PipelineContext` is captured in the closure's environment.
pub type OpenFunc<'a, D> = dyn Fn(
        &HostSpec,
    ) -> Pin<
        Box<dyn Future<Output = Result<<D as DriverDialect>::Wrapper, PluginError>> + Send + 'a>,
    > + Send
    + Sync
    + 'a;

/// Owned next-callable for the execute pipeline. Takes owned Wrapper, returns
/// (Wrapper, Result) — the wrapper is always returned so the connection is never lost.
pub type ExecuteFunc<'a, D> = Box<
    dyn FnOnce(
            <D as DriverDialect>::Wrapper,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = (
                            <D as DriverDialect>::Wrapper,
                            Result<AnyResult, PluginError>,
                        ),
                    > + Send
                    + 'a,
            >,
        > + Send
        + 'a,
>;

// ─── Delegation macro ────────────────────────────────────────────────────────

/// Delegates a method call to the inner dialect struct for all variants.
macro_rules! delegate {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            ConnectionPlugin::DefaultConnectionPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::FailoverPlugin(d) => d.$method($($arg),*),
            ConnectionPlugin::InitialConnectionPlugin(d) => d.$method($($arg),*),
        }
    };
}

/// Same as `delegate!` but for async methods — appends `.await`.
macro_rules! delegate_async {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            ConnectionPlugin::DefaultConnectionPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::FailoverPlugin(d) => d.$method($($arg),*).await,
            ConnectionPlugin::InitialConnectionPlugin(d) => d.$method($($arg),*).await,
        }
    };
}

// ─── ConnectionPlugin Enum ────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionPlugin {
    DefaultConnectionPlugin(DefaultConnectionPlugin),
    FailoverPlugin(FailoverPlugin),
    InitialConnectionPlugin(InitialConnectionPlugin),
}

impl ConnectionPlugin {
    /// Method names this plugin subscribes to. Use `"*"` to subscribe to all methods.
    pub(crate) fn subscribed_methods(&self) -> HashSet<DBMethod> {
        delegate!(self, subscribed_methods)
    }

    /// Open pipeline: create a new connection (ClientWrapper) to the given host.
    /// Default: delegate to the next plugin via `open_func`.
    pub(crate) async fn open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(self, open, plugins, host_spec, ctx, open_func)
    }

    /// Execute pipeline: run an operation on the existing connection.
    /// Takes owned wrapper and owned next-function. Always returns the wrapper
    /// alongside the result so the connection is never lost, even on error.
    /// Default: delegate to the next plugin via `execute_func`.
    pub(crate) async fn execute<'a, D, P>(
        &'a self,
        wrapper: D::Wrapper,
        method_name: &str,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        D::Wrapper: 'a,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(self, execute, wrapper, method_name, ctx, execute_func)
    }

    #[allow(dead_code)]
    pub(crate) async fn force_connect<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        force_connect_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        delegate_async!(
            self,
            force_connect,
            plugins,
            host_spec,
            ctx,
            force_connect_func
        )
    }

    #[allow(dead_code)]
    pub(crate) fn accepts_strategy(&self, role: Option<&HostRole>, strategy: &str) -> bool {
        delegate!(self, accepts_strategy, role, strategy)
    }

    #[allow(dead_code)]
    pub(crate) fn get_host_spec_by_strategy(
        &self,
        role: Option<&HostRole>,
        strategy: &str,
    ) -> Result<HostSpec, PluginError> {
        delegate!(self, get_host_spec_by_strategy, role, strategy)
    }

    #[allow(dead_code)]
    pub(crate) fn get_host_spec_by_strategy_from_hosts(
        &self,
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
    ) -> Result<HostSpec, PluginError> {
        delegate!(
            self,
            get_host_spec_by_strategy_from_hosts,
            hosts,
            role,
            strategy
        )
    }

    #[allow(dead_code)]
    pub(crate) fn init_host_provider<D>(
        &mut self,
        initial_url: &str,
        props: &Properties,
        host_list_provider_service: &dyn HostListProviderService<D>,
        init_host_provider_func: &dyn Fn() -> Result<(), PluginError>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
    {
        delegate!(
            self,
            init_host_provider,
            initial_url,
            props,
            host_list_provider_service,
            init_host_provider_func
        )
    }

    #[allow(dead_code)]
    pub(crate) fn notify_connection_changed(
        &self,
        changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        delegate!(self, notify_connection_changed, changes)
    }

    pub(crate) fn notify_node_list_changed(
        &self,
        changes: &HashMap<String, EnumSet<NodeChangeOptions>>,
    ) {
        delegate!(self, notify_node_list_changed, changes)
    }
}
