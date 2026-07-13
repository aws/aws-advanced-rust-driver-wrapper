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
//! Subscribes to all methods ("*"), same as Java's DefaultConnectionPlugin.
//!
//! This plugin is stateless — all services come from `PipelineContext` at call time.

use std::collections::HashSet;

use super::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, OpenFunc};
use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::host_selector::HostSelector;
use crate::pipeline_context::PipelineContext;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;
use crate::{Properties, db_method};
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

    /// Terminal open: ignores open_func (like Java's DefaultConnectionPlugin ignores connectFunc).
    /// Builds a connection URL from the HostSpec and Properties, then connects.
    async fn open<D, P>(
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
        self.open_internal(plugins, host_spec, ctx, open_func).await
    }

    /// Terminal execute: calls execute_func directly on the wrapper.
    async fn execute<'a, D, P>(
        &'a self,
        wrapper: D::Wrapper,
        method_name: &DBMethod,
        _ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        log::debug!(
            "[DefaultConnectionPlugin] execute() called for method=\"{}\"",
            method_name
        );
        log::debug!("[DefaultConnectionPlugin] execute() - terminal plugin, delegating to driver");
        let result = execute_func(wrapper).await;
        log::debug!(
            "[DefaultConnectionPlugin] execute() method=\"{}\" done",
            method_name
        );
        result
    }

    async fn force_open<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(plugins, host_spec, ctx, force_open_func)
            .await
    }

    fn init_host_provider<D>(
        &mut self,
        _initial_url: &str,
        _props: &Properties,
        _host_list_provider_service: &dyn HostListProviderService<D>,
        _init_host_provider_func: &dyn Fn() -> Result<(), PluginError>,
    ) -> Result<(), PluginError>
    where
        D: DriverDialect + 'static,
    {
        // do nothing
        // It's guaranteed that this plugin is always the last in plugin chain so init_host_provider_func
        // can be omitted.
        Ok(())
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

        selector.get_host(hosts, role.copied(), &ctx.props)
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
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::debug!(
            "[DefaultConnectionPlugin] open() called for host={}, port={}",
            host_spec.host,
            host_spec.port
        );

        let url = ctx
            .parser
            .build_url(&ctx.props, &host_spec.host, host_spec.port);
        log::debug!(
            "[DefaultConnectionPlugin] open() - built connection URL, connecting via driver dialect"
        );
        let connect_props = ctx.parser.parse(&url).map_err(|e| {
            PluginError::configuration(format!("failed to parse connection URL: {e}"))
        })?;

        let wrapper = ctx
            .driver_dialect
            .create_client_wrapper(&connect_props)
            .await?;

        log::debug!(
            "[DefaultConnectionPlugin] open() - connected to {}:{}",
            host_spec.host,
            host_spec.port
        );

        ctx.plugin_service
            .set_availability(plugins, host_spec, HostAvailability::Available);

        Ok(wrapper)
    }
}
