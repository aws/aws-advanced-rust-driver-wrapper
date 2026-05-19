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
use crate::plugin_service::PluginService;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginError};
use crate::plugins::connection_plugin_factory::ConnectionPluginFactory;
use crate::properties::Properties;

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
