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

//! Configuration profile — named bundles of plugin factories and property presets.

use crate::{
    DatabaseDialect, connection_provider::ConnectionProvider, error_handler::ErrorHandler,
    errors::plugin_error::PluginError, plugins::plugin_registry::PluginFactory,
    properties::Properties,
};

/// Factory that builds a fresh non-default [`ConnectionProvider`] on demand.
pub type ConnectionProviderFactory =
    Box<dyn Fn() -> Result<Box<dyn ConnectionProvider>, PluginError> + Send + Sync>;

/// A named configuration profile that bundles plugin factories and property presets.
#[allow(dead_code)]
pub struct ConfigurationProfile {
    /// Profile name (e.g., "aurora-pg", "rds-mysql").
    pub(crate) name: String,

    /// Property presets applied as defaults (user-supplied props take precedence).
    pub(crate) property_presets: Option<Properties>,

    pub(crate) plugin_factories: Option<Vec<PluginFactory>>,

    pub(crate) dialect: Option<DatabaseDialect>,

    pub(crate) error_handler: Option<Box<dyn ErrorHandler>>,


    pub(crate) connection_provider_factory: Option<ConnectionProviderFactory>,
}
