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

use dashmap::{DashMap, mapref::one::Ref};

use crate::{
    Properties,
    profile::{configuration_profile::ConfigurationProfile, preset_codes},
    property_definition,
};
use std::sync::LazyLock;

static PRESETS: LazyLock<DashMap<String, ConfigurationProfile>> =
    LazyLock::new(get_configuration_profile_presets);

static ACTIVE_PROFILES: LazyLock<DashMap<String, ConfigurationProfile>> =
    LazyLock::new(DashMap::new);

const MONITORING_CONNECTION_PREFIX: &str = "monitoring-";

pub fn clear() {
    ACTIVE_PROFILES.clear();
}

pub fn add_or_replace_profile(profile_name: &str, configuration_profile: ConfigurationProfile) {
    ACTIVE_PROFILES.insert(profile_name.to_string(), configuration_profile);
}

pub fn remove(profile_name: &str) {
    let _ = ACTIVE_PROFILES.remove(profile_name);
}

pub fn contains(profile_name: &str) -> bool {
    ACTIVE_PROFILES.contains_key(profile_name)
}

pub fn get_profile_configuration(
    profile_name: &str,
) -> Option<Ref<'static, String, ConfigurationProfile>> {
    let profile = ACTIVE_PROFILES.get(profile_name);

    profile.or_else(|| PRESETS.get(profile_name))
}

pub fn get_configuration_profile_presets() -> DashMap<String, ConfigurationProfile> {
    let presets = DashMap::new();

    presets.insert(
        preset_codes::A0.to_string(),
        ConfigurationProfile {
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
        },
    );

    presets.insert(
        preset_codes::A1.to_string(),
        ConfigurationProfile {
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
        },
    );

    presets.insert(
        preset_codes::A2.to_string(),
        ConfigurationProfile {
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
        },
    );

    presets.insert(
        preset_codes::B.to_string(),
        ConfigurationProfile {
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
        },
    );

    presets.insert(
        preset_codes::C0.to_string(),
        ConfigurationProfile {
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
        },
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
