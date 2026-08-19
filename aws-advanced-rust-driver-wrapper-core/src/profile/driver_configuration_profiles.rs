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

//! Registry of named configuration profiles, owned by `App<D>`.
//!
//! Holds built-in presets (immutable after construction) and user-registered
//! active profiles (mutable at runtime). Resolution checks active profiles
//! first, then presets.

use std::collections::HashMap;
use std::sync::Arc;

use crate::{
    Properties,
    driver_dialect::DriverDialect,
    profile::{configuration_profile::ConfigurationProfile, preset_codes},
    property_definition,
};

const MONITORING_CONNECTION_PREFIX: &str = "monitoring-";

/// Registry of named configuration profiles owned by `App<D>`.
///
/// Replaces the previous global `LazyLock<DashMap>` statics: the `App` provides
/// the synchronization boundary, so plain `HashMap`s are sufficient.
///
/// Profiles are stored behind `Arc` so a resolved profile can be shared cheaply
/// with the connection container (which needs `Arc<ConfigurationProfile<D>>`)
/// without requiring `ConfigurationProfile<D>` to be `Clone`.
pub struct DriverConfigurationProfiles<D> {
    presets: HashMap<String, Arc<ConfigurationProfile<D>>>,
    active_profiles: HashMap<String, Arc<ConfigurationProfile<D>>>,
}

impl<D: DriverDialect> Default for DriverConfigurationProfiles<D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<D: DriverDialect> DriverConfigurationProfiles<D> {
    /// Seed the built-in presets (A0, A1, A2, B, C0, ...). Active profiles start empty.
    pub fn new() -> Self {
        Self {
            presets: get_configuration_profile_presets(),
            active_profiles: HashMap::new(),
        }
    }

    /// Register or replace a named active profile (last-write-wins by name).
    ///
    /// Accepts the profile by value for a simple public API; it is wrapped in an
    /// `Arc` internally so it can be shared out cheaply on resolution.
    pub fn add_or_replace_profile(&mut self, profile: ConfigurationProfile<D>) {
        self.active_profiles
            .insert(profile.name.clone(), Arc::new(profile));
    }

    /// Resolve a profile by name. Active profiles take precedence over presets.
    ///
    /// Returns a clone of the shared `Arc` so the profile can be applied by the
    /// connection container without cloning the profile itself.
    pub fn get_profile_configuration(&self, name: &str) -> Option<Arc<ConfigurationProfile<D>>> {
        self.active_profiles
            .get(name)
            .or_else(|| self.presets.get(name))
            .map(Arc::clone)
    }

    /// Remove an active profile by name.
    pub fn remove(&mut self, name: &str) {
        self.active_profiles.remove(name);
    }

    /// Whether an active profile with the given name is registered.
    pub fn contains(&self, name: &str) -> bool {
        self.active_profiles.contains_key(name)
    }

    /// Clear all active profiles (presets are retained).
    pub fn clear(&mut self) {
        self.active_profiles.clear();
    }
}

/// Build the built-in preset profiles. Presets carry no connection provider factory.
///
/// Each preset is wrapped in an `Arc` so it can be shared out on resolution
/// alongside the active profiles.
pub fn get_configuration_profile_presets<D>() -> HashMap<String, Arc<ConfigurationProfile<D>>> {
    let mut presets = HashMap::new();

    presets.insert(
        preset_codes::A0.to_string(),
        Arc::new(ConfigurationProfile {
            name: preset_codes::A0.to_string(),
            plugin_factories: Some(vec![]), // empty Vec is important here! it shouldn't be a None.
            property_presets: Some(get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "5000"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ])),
            dialect: None,
            error_handler: None,
            connection_provider_factory: None,
        }),
    );

    presets.insert(
        preset_codes::A1.to_string(),
        Arc::new(ConfigurationProfile {
            name: preset_codes::A1.to_string(),
            plugin_factories: Some(vec![]), // empty Vec is important here! it shouldn't be a None.
            property_presets: Some(get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "30000"),
                (property_definition::SOCKET_TIMEOUT.name, "30000"),
                (property_definition::LOGIN_TIMEOUT.name, "30000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ])),
            dialect: None,
            error_handler: None,
            connection_provider_factory: None,
        }),
    );

    presets.insert(
        preset_codes::A2.to_string(),
        Arc::new(ConfigurationProfile {
            name: preset_codes::A2.to_string(),
            plugin_factories: Some(vec![]), // empty Vec is important here! it shouldn't be a None.
            property_presets: Some(get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "3000"),
                (property_definition::SOCKET_TIMEOUT.name, "3000"),
                (property_definition::LOGIN_TIMEOUT.name, "3000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ])),
            dialect: None,
            error_handler: None,
            connection_provider_factory: None,
        }),
    );

    presets.insert(
        preset_codes::B.to_string(),
        Arc::new(ConfigurationProfile {
            name: preset_codes::B.to_string(),
            plugin_factories: Some(vec![]), // empty Vec is important here! it shouldn't be a None.
            property_presets: Some(get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "0"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "true"),
            ])),
            dialect: None,
            error_handler: None,
            connection_provider_factory: None,
        }),
    );

    presets.insert(
        preset_codes::C0.to_string(),
        Arc::new(ConfigurationProfile {
            name: preset_codes::C0.to_string(),
            plugin_factories: Some(vec![]), // TODO: Add HostMonitoringConnectionPluginFactory
            property_presets: Some(get_properties(&[
                // TODO: Add HostMonitoringConnectionPlugin FAILURE properties
                (
                    &format!(
                        "{}{}",
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::CONNECT_TIMEOUT.name
                    ),
                    "10000",
                ),
                (
                    &format!(
                        "{}{}",
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::SOCKET_TIMEOUT.name
                    ),
                    "5000",
                ),
                (
                    &format!(
                        "{}{}",
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::LOGIN_TIMEOUT.name
                    ),
                    "10000",
                ),
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "0"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ])),
            dialect: None,
            error_handler: None,
            connection_provider_factory: None,
        }),
    );

    presets
}

fn get_properties(args: &[(&str, &str)]) -> Properties {
    let mut props = Properties::new();

    for (k, v) in args {
        props.set(*k, *v);
    }

    props
}
