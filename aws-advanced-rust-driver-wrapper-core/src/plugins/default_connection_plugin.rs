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

use super::connection_plugin::{AnyResult, ConnectionPlugin, ExecuteFunc, OpenFunc, PluginError};
use crate::connection_props::ConnectionStringParser;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::properties::Properties;
use async_trait::async_trait;
use enumset::EnumSet;
use std::collections::HashMap;
use std::sync::Arc;

/// Terminal plugin in the chain. Owns the driver dialect and connection string
/// parser needed to create connections.
#[derive(Debug)]
pub struct DefaultConnectionPlugin<D: DriverDialect, P> {
    driver_dialect: Arc<D>,
    parser: P,
}

impl<D: DriverDialect, P: ConnectionStringParser> DefaultConnectionPlugin<D, P> {
    pub fn new(driver_dialect: Arc<D>, parser: P) -> Self {
        Self {
            driver_dialect,
            parser,
        }
    }
}

#[async_trait]
impl<D, P> ConnectionPlugin<D> for DefaultConnectionPlugin<D, P>
where
    D: DriverDialect + std::fmt::Debug + 'static,
    P: ConnectionStringParser,
{
    fn subscribed_methods(&self) -> &[&str] {
        &["*"]
    }

    /// Terminal open: ignores open_func (like Java's DefaultConnectionPlugin ignores connectFunc).
    /// Builds a connection URL from the HostSpec and Properties, then connects.
    async fn open(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
        _open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        log::debug!(
            "[DefaultConnectionPlugin] open() called for host={}, port={}",
            host_spec.host,
            host_spec.port
        );

        let url = self
            .parser
            .build_url(props, &host_spec.host, host_spec.port);
        log::debug!(
            "[DefaultConnectionPlugin] open() - built connection URL, connecting via driver dialect"
        );
        let connect_props = self.parser.parse(&url).map_err(|e| {
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("failed to parse connection URL: {e}"),
            )) as PluginError
        })?;

        let wrapper = self
            .driver_dialect
            .create_client_wrapper(&connect_props)
            .await
            .map_err(|e| Box::new(e) as PluginError)?;

        log::debug!(
            "[DefaultConnectionPlugin] open() - connected to {}:{}",
            host_spec.host,
            host_spec.port
        );
        Ok(wrapper)
    }

    /// Terminal execute: calls execute_func directly on the wrapper.
    async fn execute<'a>(
        &'a self,
        wrapper: D::Wrapper,
        method_name: &str,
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

    async fn force_connect(
        &self,
        _host_spec: &HostSpec,
        _props: &Properties,
        _is_initial_connection: bool,
        _open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        todo!()
    }

    fn accepts_strategy(&self, _role: Option<&HostRole>, _strategy: &str) -> bool {
        todo!()
    }

    fn get_host_spec_by_strategy(
        &self,
        _role: Option<&HostRole>,
        _strategy: &str,
    ) -> Result<HostSpec, PluginError> {
        todo!()
    }

    fn get_host_spec_by_strategy_from_hosts(
        &self,
        _hosts: &[HostSpec],
        _role: Option<&HostRole>,
        _strategy: &str,
    ) -> Result<HostSpec, PluginError> {
        todo!()
    }

    fn init_host_provider(
        &mut self,
        _initial_url: &str,
        _props: &Properties,
        _host_list_provider_service: &dyn HostListProviderService,
        _init_host_provider_func: &dyn Fn() -> Result<(), PluginError>,
    ) -> Result<(), PluginError> {
        todo!()
    }

    fn notify_connection_changed(
        &self,
        _changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        todo!()
    }

    fn notify_node_list_changed(&self, _changes: HashMap<String, EnumSet<NodeChangeOptions>>) {
        todo!()
    }
}
