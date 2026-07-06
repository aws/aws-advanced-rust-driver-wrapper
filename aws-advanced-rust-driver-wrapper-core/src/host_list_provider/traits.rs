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

//! HostListProvider trait — topology discovery strategy.
//!
//! Generic over `D: DriverDialect` so providers can receive `&D` at call time
//! for creating connections to query topology, without needing to own the dialect.

use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::properties::Properties;
use async_trait::async_trait;

/// Marker trait for static host list providers that don't dynamically discover hosts.
pub trait StaticHostListProvider<D: DriverDialect>: HostListProvider<D> {}

/// Marker trait for dynamic host list providers that discover hosts at runtime.
pub trait DynamicHostListProvider<D: DriverDialect>: HostListProvider<D> {}

#[async_trait]
pub trait HostListProvider<D: DriverDialect>: Send + Sync {
    /// Refresh the host list. Returns cached topology if still valid,
    /// or queries the database for fresh topology.
    async fn refresh(&self, dialect: &D, props: &Properties) -> Result<Vec<HostSpec>, PluginError>;

    /// Force a topology refresh, ignoring any cached data.
    async fn force_refresh(
        &self,
        dialect: &D,
        props: &Properties,
    ) -> Result<Vec<HostSpec>, PluginError>;

    /// Force a topology refresh with verification and timeout options.
    async fn force_refresh_with_timeout(
        &self,
        dialect: &D,
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, PluginError>;

    /// Get the cluster identifier for this provider.
    fn cluster_id(&self) -> &str;

    /// Query topology using an existing connection's executor.
    ///
    /// Used by failover handlers to refresh topology without opening a new connection.
    /// Static providers return their fixed host list; dynamic providers query the database.
    async fn get_current_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, PluginError>;

    /// Stop the topology monitor. No-op for static providers.
    fn stop_monitor(&self) {}
}
