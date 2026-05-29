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

//! Internal Dialect trait — implemented by each dialect struct.
//! Not exposed publicly; only used via `DatabaseDialect` enum dispatch.

use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::{HostRole, HostSpec};
use crate::plugins::PluginError;
use crate::properties::Properties;

use super::DatabaseDialect;

pub trait TopologyDialect: Send + Sync
{
    /// SQL query for discovering cluster topology.
    fn topology_query(&self) -> &'static str;

    /// SQL query for identifying the current writer instance ID.
    fn writer_id_query(&self) -> &'static str;
}

/// Internal trait for dialect implementations.
/// Each dialect struct implements this; the `DatabaseDialect` enum delegates to them.
pub(crate) trait Dialect {
    /// Probe whether this dialect matches the connection.
    async fn is_dialect(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<bool, PluginError>;

    /// Determine the role of the connected host (Writer or Reader).
    async fn host_role(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<HostRole, PluginError>;

    /// Retrieve the instance identifier of the connected host.
    async fn host_id(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError>;

    /// Default port for this database engine.
    fn default_port(&self) -> u16;

    /// Dialect codes to try upgrading to after initial connection.
    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect];

    /// SQL query returning the host alias.
    fn host_alias_query(&self) -> &'static str;

    /// SQL query returning the database server version.
    fn server_version_query(&self) -> &'static str;

    /// Whether this dialect supports topology discovery.
    fn supports_topology(&self) -> bool {
        false
    }

    /// Get the topology dialect component, if this dialect supports topology.
    /// Returns `None` for non-topology dialects.
    fn topology_dialect(&self) -> Option<Box<dyn TopologyDialect>> {
        None
    }

    /// Mutate connection properties with dialect-specific settings before connecting.
    fn prepare_connect_properties(&self, _properties: &mut Properties, _host_spec: &HostSpec) {}
}
