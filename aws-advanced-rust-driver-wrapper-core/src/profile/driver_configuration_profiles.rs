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

use crate::profile::{configuration_profile::ConfigurationProfile, preset_codes};
use std::sync::LazyLock;

static PRESETS: LazyLock<DashMap<String, ConfigurationProfile>> =
    LazyLock::new(get_configuration_profile_presets);

static ACTIVE_PROFILES: LazyLock<DashMap<String, ConfigurationProfile>> =
    LazyLock::new(DashMap::new);

const MONITORING_CONNECTION_PREFIX: &str = "monitoring-";

fn get_configuration_profile_presets() -> DashMap<String, ConfigurationProfile> {
    let mut presets = DashMap::new();

    presets.insert(
        preset_codes::A0,
        ConfigurationProfile {
            name: preset_codes::A0,
            plugin_factories: vec![], // empty Vec is important here! it shouldn't be a None.
            property_presets: get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "5000"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ]),
            dialect: None,
            target_driver_dialect: None,
            error_handler: None,
        },
    );

    presets.insert(
        preset_codes::A1,
        ConfigurationProfile {
            name: preset_codes::A1,
            plugin_factories: vec![], // empty Vec is important here! it shouldn't be a None.
            plugin_codes: None,
            property_presets: get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "30000"),
                (property_definition::SOCKET_TIMEOUT.name, "30000"),
                (property_definition::LOGIN_TIMEOUT.name, "30000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ]),
            dialect: None,
            target_driver_dialect: None,
            error_handler: None,
        },
    );

    presets.insert(
        preset_codes::A2,
        ConfigurationProfile {
            name: preset_codes::A2,
            plugin_factories: vec![], // empty Vec is important here! it shouldn't be a None.
            plugin_codes: None,
            property_presets: get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "3000"),
                (property_definition::SOCKET_TIMEOUT.name, "3000"),
                (property_definition::LOGIN_TIMEOUT.name, "3000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ]),
            dialect: None,
            target_driver_dialect: None,
            error_handler: None,
        },
    );

    presets.insert(
        preset_codes::B,
        ConfigurationProfile {
            name: preset_codes::B,
            plugin_factories: vec![], // empty Vec is important here! it shouldn't be a None.
            plugin_codes: None,
            property_presets: get_properties(&[
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "0"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "true"),
            ]),
            dialect: None,
            target_driver_dialect: None,
            error_handler: None,
        },
    );

    presets.insert(
        preset_codes::C0,
        ConfigurationProfile {
            name: preset_codes::C0,
            plugin_factories: vec![], // TODO: Add HostMonitoringConnectionPluginFactory
            plugin_codes: None,
            property_presets: get_properties(&[
                // TODO: Add HostMonitoringConnectionPlugin FAILURE properties
                (
                    concat!(
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::CONNECT_TIMEOUT.name
                    ),
                    "10000",
                ),
                (
                    concat!(
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::SOCKECT_TIMEOUT.name
                    ),
                    "5000",
                ),
                (
                    concat!(
                        MONITORING_CONNECTION_PREFIX,
                        property_definition::LOGIN_TIMEOUT.name
                    ),
                    "10000",
                ),
                (property_definition::CONNECT_TIMEOUT.name, "10000"),
                (property_definition::SOCKET_TIMEOUT.name, "0"),
                (property_definition::LOGIN_TIMEOUT.name, "10000"),
                (property_definition::TCP_KEEP_ALIVE.name, "false"),
            ]),
            dialect: None,
            target_driver_dialect: None,
            error_handler: None,
        },
    );
}

fn get_properties(args: &[(&str, &str)]) -> Properties {
    let props = Properties::new();

    for (k, v) in args {
        props.set(k, v);
    }

    props
}
