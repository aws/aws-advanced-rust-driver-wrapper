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

//! Host list provider infrastructure — topology discovery strategies.

pub mod aurora_topology_utils;
pub mod cluster_topology_monitor;
pub mod cluster_topology_monitor_impl;
pub mod connection_string_host_list_provider;
pub mod host_list_provider_service;
pub mod rds_host_list_provider;
pub mod topology_utils;
pub mod traits;

pub use aurora_topology_utils::AuroraTopologyUtils;
pub use cluster_topology_monitor::ClusterTopologyMonitor;
pub use connection_string_host_list_provider::ConnectionStringHostListProvider;
pub use host_list_provider_service::HostListProviderService;
pub use rds_host_list_provider::RdsHostListProvider;
pub use topology_utils::TopologyUtils;
pub use traits::{DynamicHostListProvider, HostListProvider, StaticHostListProvider};

use crate::database_dialect::{DatabaseDialect, HostListProviderType};
use crate::errors::plugin_error::PluginError;
use crate::properties::Properties;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Create the host list provider based on the dialect's declared type, register
/// it on the service, and set the initial connection host spec.
pub fn init_host_list_provider(
    service: &impl HostListProviderService,
    dialect: DatabaseDialect,
    props: &Properties,
    original_url: &str,
    dialect_confirmed: Arc<AtomicBool>,
) -> Result<(), PluginError> {
    let provider: Arc<dyn HostListProvider> = match dialect.host_list_provider_type() {
        HostListProviderType::Rds => {
            let topology_query = dialect.topology_query().ok_or_else(|| {
                PluginError::configuration("Rds provider type requires a topology query")
            })?;

            Arc::new(RdsHostListProvider::new(
                topology_query.to_string(),
                props.clone(),
                original_url,
                dialect_confirmed,
            )?)
        }
        HostListProviderType::ConnectionString => {
            let single_writer =
                crate::property_definition::SINGLE_WRITER_CONNECTION_STRING.get_bool(props);

            // Prefer parsing the (possibly multi-host) connection URL. Fall back
            // to the host/port from properties when the URL yields no hosts.
            match ConnectionStringHostListProvider::from_url(original_url, single_writer) {
                Ok(provider) => Arc::new(provider),
                Err(_) => {
                    let host = props.get("host").ok_or_else(|| {
                        PluginError::configuration(format!(
                            "Could not determine a host from '{original_url}' or the connection properties"
                        ))
                    })?;
                    let port = props
                        .get("port")
                        .and_then(|p| p.parse::<u16>().ok())
                        .unwrap_or_else(|| dialect.default_port());
                    Arc::new(ConnectionStringHostListProvider::from_host_port(
                        host.to_string(),
                        port,
                    ))
                }
            }
        }
    };

    service.set_initial_connection_host_spec(provider.initial_host_spec().clone());
    service.set_host_list_provider(provider);
    Ok(())
}
