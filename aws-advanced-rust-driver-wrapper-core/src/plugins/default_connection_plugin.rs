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

use super::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, OpenFunc, PluginError};
use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugin_service_trait::PluginServiceTrait;
use async_trait::async_trait;

/// Terminal plugin in the chain. Stateless — gets driver dialect and parser
/// from PipelineContext at call time.
#[derive(Debug, Default)]
pub struct DefaultConnectionPlugin;

#[async_trait]
impl<D, P> ConnectionPlugin<D, P> for DefaultConnectionPlugin
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser + 'static,
{
    fn subscribed_methods(&self) -> &[&str] {
        &["*"]
    }

    /// Terminal open: ignores open_func (like Java's DefaultConnectionPlugin ignores connectFunc).
    /// Builds a connection URL from the HostSpec and Properties, then connects.
    /// After the initial connection, confirms/upgrades the dialect by probing the live connection
    /// (mirrors Java's `DefaultConnectionPlugin.connectInternal` calling `updateDialect`).
    async fn open(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        _open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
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

        let mut wrapper = ctx
            .driver_dialect
            .create_client_wrapper(&connect_props)
            .await
            .map_err(PluginError::driver)?;

        log::debug!(
            "[DefaultConnectionPlugin] open() - connected to {}:{}",
            host_spec.host,
            host_spec.port
        );

        if !ctx.plugin_service.is_dialect_confirmed() {
            log::debug!(
                "[DefaultConnectionPlugin] open() - dialect not yet confirmed, running Phase 2 probe"
            );
            let mut executor = ctx.driver_dialect.query_executor(&mut wrapper);
            ctx.plugin_service.update_dialect(&mut executor).await?;
            log::debug!("[DefaultConnectionPlugin] open() - dialect confirmed");
        }

        Ok(wrapper)
    }

    /// Terminal execute: calls execute_func directly on the wrapper.
    async fn execute<'a>(
        &'a self,
        wrapper: D::Wrapper,
        method_name: &str,
        _ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> (D::Wrapper, Result<AnyResult, PluginError>)
    where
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
}
