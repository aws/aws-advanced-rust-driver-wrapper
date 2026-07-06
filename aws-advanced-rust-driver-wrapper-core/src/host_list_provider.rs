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
use crate::driver_dialect::DriverDialect;
use crate::properties::Properties;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Create the host list provider based on the dialect's declared type.
pub fn create_host_list_provider<D: DriverDialect + 'static>(
    dialect: DatabaseDialect,
    props: &Properties,
    original_url: &str,
    dialect_confirmed: Arc<AtomicBool>,
) -> Box<dyn HostListProvider<D>> {
    match dialect.host_list_provider_type() {
        HostListProviderType::Rds => {
            let topology_query = dialect
                .topology_query()
                .expect("Rds provider type requires topology_query");

            Box::new(
                RdsHostListProvider::new(
                    topology_query.to_string(),
                    props.clone(),
                    original_url,
                    dialect_confirmed,
                )
                .expect("Failed to create RdsHostListProvider"),
            )
        }
        HostListProviderType::ConnectionString => {
            let host = props.get("host").unwrap_or("localhost").to_string();
            let port = props
                .get("port")
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or_else(|| dialect.default_port());

            Box::new(ConnectionStringHostListProvider::from_host_port(host, port))
        }
    }
}
