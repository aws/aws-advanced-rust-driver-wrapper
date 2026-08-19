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

use std::sync::Arc;

use crate::{
    DatabaseDialect, connection_provider::ConnectionProvider, error_handler::ErrorHandler,
    plugins::plugin_registry::PluginFactory, properties::Properties,
};

/// Factory that produces a connection provider for this profile.
pub type ConnectionProviderFactory<D> =
    Arc<dyn Fn() -> Box<dyn ConnectionProvider<D>> + Send + Sync>;

/// A named configuration profile that bundles plugin factories and property presets.
///
/// Generic over `D: DriverDialect` because it holds a driver-specific
/// connection provider factory. Trait bounds are kept off the struct definition
/// (placed on impl blocks) per project conventions.
pub struct ConfigurationProfile<D> {
    /// Profile name (e.g., "aurora-pg", "rds-mysql").
    pub(crate) name: String,

    /// Property presets applied as defaults (user-supplied props take precedence).
    pub(crate) property_presets: Option<Properties>,

    pub(crate) plugin_factories: Option<Vec<PluginFactory>>,

    pub(crate) dialect: Option<DatabaseDialect>,

    // Stored by the profile builder but not yet consumed; the allow is scoped to
    // this field so it still warns once a consumer is wired in.
    #[allow(dead_code)]
    pub(crate) error_handler: Option<Box<dyn ErrorHandler>>,

    /// Factory producing a driver-specific connection provider for this profile.
    pub(crate) connection_provider_factory: Option<ConnectionProviderFactory<D>>,
}
