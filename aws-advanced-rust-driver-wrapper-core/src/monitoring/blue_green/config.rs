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
use std::time::Duration;

use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::host_info::HostSpec;
use crate::host_list_provider::MonitoringConnectFn;
use crate::properties::Properties;

use super::interval_map::StatusCheckIntervalMap;
use super::traits::{MonitorConnectFn, StatusProvider};
use super::types::BlueGreenRole;

pub struct BlueGreenMonitorConfig {
    pub role: BlueGreenRole,
    pub interval_map: StatusCheckIntervalMap,
    pub shutdown_timeout: Duration,
    pub connection_timeout: Duration,
    /// Upper bound on a single status availability probe or status query. Prevents a
    /// wedged connection from stalling the monitoring loop indefinitely.
    pub status_query_timeout: Duration,
    pub topology_query_timeout: Duration,
    pub status_provider: Arc<dyn StatusProvider>,
    pub connection_provider: MonitorConnectFn,
    pub database_dialect: DatabaseDialect,
    pub initial_hosts: Vec<HostSpec>,
    pub props: Properties,
    pub collect_ip_addresses: bool,
    pub collect_topology: bool,
    pub use_ip_address: bool,
    /// BGD identifier, used to build a unique cluster ID for the topology provider.
    pub bgd_id: String,
    /// Connect function for creating a dedicated topology HostListProvider.
    /// The monitor will lazily create an RdsHostListProvider after
    /// confirming connection correctness, enabling real topology refresh.
    pub monitoring_connect_fn: MonitoringConnectFn,
    /// Shared services container for topology provider creation.
    pub core_services: Arc<CoreServicesContainer>,
}
