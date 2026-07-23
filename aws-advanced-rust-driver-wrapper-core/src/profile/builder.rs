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

use crate::{
    ConfigurationProfile, DatabaseDialect, DriverDialect, Properties, error_handler::ErrorHandler,
    plugins::plugin_registry::PluginFactory,
};

pub type ConfigurationProfileBuilder = Builder<Unnamed>;

pub struct Builder<S: State> {
    state: S,
}

impl Builder<Unnamed> {
    pub fn new() -> Self {
        Self { state: Unnamed }
    }

    pub fn name<D, E>(self, name: String) -> Builder<Named<D, E>> {
        Builder {
            state: Named {
                profile: ConfigurationProfile {
                    name,
                    plugin_codes: None,
                    property_presets: None,
                    plugin_factories: None,
                    dialect: None,
                    target_driver_dialect: None,
                    error_handler: None,
                },
            },
        }
    }
}

impl<D: DriverDialect, E: ErrorHandler> Builder<Named<D, E>> {
    pub fn plugin_codes(mut self, plugin_codes: Vec<String>) -> Self {
        self.state.profile.plugin_codes = Some(plugin_codes);
        self
    }

    pub fn property_presets(mut self, property_presets: Properties) -> Self {
        self.state.profile.property_presets = Some(property_presets);
        self
    }

    pub fn plugin_factories(mut self, plugin_factories: Vec<PluginFactory>) -> Self {
        self.state.profile.plugin_factories = Some(plugin_factories);
        self
    }

    pub fn dialect(mut self, dialect: DatabaseDialect) -> Self {
        self.state.profile.dialect = Some(dialect);
        self
    }

    pub fn target_driver_dialect(mut self, target_driver_dialect: D) -> Self {
        self.state.profile.target_driver_dialect = Some(target_driver_dialect);
        self
    }

    pub fn error_handler(mut self, error_handler: E) -> Self {
        self.state.profile.error_handler = Some(error_handler);
        self
    }

    // TODO: Add proper error type here
    pub fn build(self) -> Result<ConfigurationProfile<D, E>, String> {
        Ok(self.state.profile)
    }
}

pub trait State {}
pub struct Unnamed;
pub struct Named<D, E> {
    profile: ConfigurationProfile<D, E>,
}

impl State for Unnamed {}
impl<D, E> State for Named<D, E> {}
