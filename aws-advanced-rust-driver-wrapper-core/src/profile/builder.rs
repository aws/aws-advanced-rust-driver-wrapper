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

use std::sync::Arc;

use crate::{
    ConfigurationProfile, DatabaseDialect, Error, Properties,
    connection_provider::ConnectionProvider, error_handler::ErrorHandler,
    plugins::plugin_registry::PluginFactory, profile::preset_codes,
};

struct ProfileState<D> {
    property_presets: Option<Properties>,
    plugin_factories: Option<Vec<PluginFactory>>,
    dialect: Option<DatabaseDialect>,
    error_handler: Option<Box<dyn ErrorHandler>>,
    connection_provider: Option<Arc<dyn ConnectionProvider<D>>>,
}

pub struct Builder<D, S: State> {
    profile_state: ProfileState<D>,
    state: S,
}

impl<D> Default for Builder<D, Unnamed> {
    fn default() -> Self {
        Self::new()
    }
}

impl<D> Builder<D, Unnamed> {
    pub fn new() -> Self {
        Self {
            profile_state: ProfileState {
                property_presets: None,
                plugin_factories: None,
                dialect: None,
                error_handler: None,
                connection_provider: None,
            },
            state: Unnamed,
        }
    }

    pub fn name(self, name: String) -> Builder<D, Named> {
        Builder {
            profile_state: self.profile_state,
            state: Named { name },
        }
    }
}

impl<D, S: State> Builder<D, S> {
    pub fn property_presets(mut self, property_presets: Properties) -> Self {
        self.profile_state.property_presets = Some(property_presets);
        self
    }

    #[cfg(test)]
    pub(crate) fn plugin_factories(mut self, plugin_factories: Vec<PluginFactory>) -> Self {
        self.profile_state.plugin_factories = Some(plugin_factories);
        self
    }

    pub fn dialect(mut self, dialect: DatabaseDialect) -> Self {
        self.profile_state.dialect = Some(dialect);
        self
    }

    pub fn error_handler(mut self, error_handler: Box<dyn ErrorHandler>) -> Self {
        self.profile_state.error_handler = Some(error_handler);
        self
    }

    /// Set the shared connection provider instance (the effective slot). One
    /// `Arc` is shared by every connection resolving this profile.
    pub fn with_connection_provider(mut self, provider: Arc<dyn ConnectionProvider<D>>) -> Self {
        self.profile_state.connection_provider = Some(provider);
        self
    }
}

impl<D> Builder<D, Named> {
    pub fn build(self) -> Result<ConfigurationProfile<D>, Error> {
        if preset_codes::is_known_preset(&self.state.name) {
            return Err(Error::Configuration(
                "Can't add or update a built-in preset configuration profile.".to_string(),
            ));
        }
        Ok(ConfigurationProfile {
            name: self.state.name,
            property_presets: self.profile_state.property_presets,
            plugin_factories: self.profile_state.plugin_factories,
            dialect: self.profile_state.dialect,
            error_handler: self.profile_state.error_handler,
            connection_provider: self.profile_state.connection_provider,
        })
    }
}

mod private {
    pub trait Sealed {}
}

pub trait State: private::Sealed {}
pub struct Unnamed;
pub struct Named {
    name: String,
}

impl State for Unnamed {}
impl State for Named {}
impl private::Sealed for Unnamed {}
impl private::Sealed for Named {}
