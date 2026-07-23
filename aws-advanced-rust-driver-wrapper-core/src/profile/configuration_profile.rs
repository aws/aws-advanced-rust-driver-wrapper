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
//!
//! Full implementation in TICKET-020.

use crate::{DatabaseDialect, plugins::plugin_registry::PluginFactory, properties::Properties};

/// A named configuration profile that bundles plugin factories and property presets.
///
/// In Java this is `ConfigurationProfile` — users select a profile by name
/// (via the `wrapperProfileName` property) to get a pre-configured set of
/// plugins and default settings appropriate for their use case.

//#[derive(Debug, Clone)]
pub struct ConfigurationProfile<D, E> {
    /// Profile name (e.g., "aurora-pg", "rds-mysql").
    pub name: String,

    /// Plugin codes to use (overrides `wrapperPlugins` property when present).
    pub plugin_codes: Option<Vec<String>>,

    /// Property presets applied as defaults (user-supplied props take precedence).
    pub property_presets: Option<Properties>,

    pub plugin_factories: Option<Vec<PluginFactory>>,

    pub dialect: Option<DatabaseDialect>,

    pub target_driver_dialect: Option<D>,

    pub error_handler: Option<E>,
}

impl<D, E> ConfigurationProfile<D, E> {}
