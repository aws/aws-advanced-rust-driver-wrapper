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

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use enumset::EnumSet;

use crate::{
    AnyResult, ConnectionStringParser, DriverDialect, HostRole, HostSpec, PipelineContext,
    PluginError, Properties,
    db_method::DBMethod,
    host_list_provider::HostListProviderService,
    node_change_options::NodeChangeOptions,
    old_connection_suggested_action::OldConnectionSuggestedAction,
    plugins::{ExecuteFunc, OpenFunc, connection_plugin::ConnectionPlugin as ConnectionPluginEnum},
};

/// Plugin interface for the connection plugin chain.
///
/// Mirrors Java's `ConnectionPlugin` with two pipelines:
/// - `open`: creates a new `ClientWrapper` (connection establishment)
/// - `execute`: runs an operation on an existing `ClientWrapper` (ownership-passing)
///
/// Default implementations pass through to the next callable.
/// All services are available through `ctx: &PipelineContext`.
#[async_trait]
pub trait ConnectionPlugin: Send + Sync {
    /// Method names this plugin subscribes to. Use `"*"` to subscribe to all methods.
    fn subscribed_methods(&self) -> &HashSet<&'static str>;

    /// Open pipeline: create a new connection (ClientWrapper) to the given host.
    /// Default: delegate to the next plugin via `open_func`.
    async fn open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        _ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        open_func(host_spec).await
    }

    /// Execute pipeline: run an operation on the existing connection.
    /// Takes owned wrapper and owned next-function. Always returns the wrapper
    /// alongside the result so the connection is never lost, even on error.
    /// Default: delegate to the next plugin via `execute_func`.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        _method: &DBMethod,
        _ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        execute_func(wrapper).await
    }

    async fn force_open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        _ctx: &PipelineContext<'_, D, P>,
        _is_initial_connection: bool,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        force_open_func(host_spec).await
    }

    fn accepts_strategy<D, P>(
        &self,
        _role: Option<&HostRole>,
        _strategy: &str,
        _ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        false
    }

    fn get_host_spec_by_strategy_from_hosts<D, P>(
        &self,
        _hosts: &[HostSpec],
        _role: Option<&HostRole>,
        _strategy: &str,
        _ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        Err(PluginError::configuration(
            "get_host_spec_by_strategy_from_hosts is not supported by this plugin.",
        ))
    }

    fn init_host_provider(
        &mut self,
        _initial_url: &str,
        _props: &Properties,
        _host_list_provider_service: &'static dyn HostListProviderService,
        init_host_provider_func: &dyn Fn() -> Result<(), PluginError>,
    ) -> Result<(), PluginError> {
        init_host_provider_func()
    }

    fn notify_connection_changed(
        &self,
        _changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        OldConnectionSuggestedAction::NoOpinion
    }

    fn notify_node_list_changed(&self, _changes: &HashMap<String, EnumSet<NodeChangeOptions>>) {}
}
