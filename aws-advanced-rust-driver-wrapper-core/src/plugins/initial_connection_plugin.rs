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

//! Stub implementation of the initial connection plugin.
//!
//! Full Aurora initial connection strategy is future work. This stub subscribes
//! to all methods and relies on the trait's default pass-through implementations
//! for `open` and `execute`.

use std::sync::Arc;

use async_trait::async_trait;

use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::plugin_service::PluginService;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};
use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
use crate::properties::Properties;
use enumset::EnumSet;
use std::collections::HashMap;

/// Stub initial connection plugin.
///
/// Subscribes to all methods but performs no custom logic — delegates entirely
/// to the next plugin in the chain via the trait's default implementations.
/// Full Aurora initial connection strategy is future work.
#[derive(Debug)]
pub struct InitialConnectionPlugin;

#[async_trait]
impl<D: DriverDialect + std::fmt::Debug + 'static> ConnectionPlugin<D> for InitialConnectionPlugin {
    fn subscribed_methods(&self) -> &[&str] {
        &["*"]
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

/// Factory for creating [`InitialConnectionPlugin`] instances.
///
/// Stub implementation. Full Aurora initial connection strategy is future work.
#[derive(Debug)]
pub struct InitialConnectionPluginFactory;

impl<D: DriverDialect + std::fmt::Debug + 'static> ConnectionPluginFactory<D>
    for InitialConnectionPluginFactory
{
    fn create_plugin(
        &self,
        _plugin_service: &PluginService<D>,
        _props: &Properties,
        _driver_dialect: Arc<D>,
    ) -> Result<Box<dyn ConnectionPlugin<D>>, PluginError> {
        Ok(Box::new(InitialConnectionPlugin))
    }
}
