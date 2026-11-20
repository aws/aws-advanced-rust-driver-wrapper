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

use crate::driver_dialect::query_executor::{ProbeOutcome, QueryExecutor, classify_probe_failure};
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::properties::Properties;

use super::DatabaseDialect;

/// Run a boolean probe, treating an unreadable object as a negative answer the way
/// `check_exists` does for existence probes.
///
/// A dialect probe runs engine-specific SQL before it knows which engine answered, so a
/// statement the server cannot parse is an answer about the deployment rather than a
/// fault. Only a failure outside class 42 — a dead connection, a server fault — is
/// returned as an error, so a broken connection is never read as "not this dialect".
pub(crate) async fn probe_bool(
    executor: &mut dyn QueryExecutor,
    query: &'static str,
) -> Result<Option<bool>, PluginError> {
    match executor.query_bool(query).await {
        Ok(value) => Ok(value),
        Err(e) => match classify_probe_failure(e.info.sql_state.as_deref()) {
            ProbeOutcome::Absent => Ok(None),
            ProbeOutcome::Unusable => {
                log::warn!(
                    "boolean probe ({query}) is answering \"no\" because it could not be \
                     read, which is not the same as a negative result — check privileges: {e}"
                );
                Ok(None)
            }
            ProbeOutcome::Failure => Err(e.into()),
        },
    }
}

/// Run an integer probe, treating an unreadable object as no answer the way `check_exists`
/// does for existence probes.
///
/// A dialect probe runs engine-specific SQL before it knows which engine answered, so a
/// statement the server cannot parse is an answer about the deployment rather than a
/// fault. Only a failure outside class 42 — a dead connection, a server fault — is
/// returned as an error, so a broken connection is never read as "not this dialect".
///
/// `None` covers both an empty result and an unreadable object, which callers read as
/// "the deployment did not answer" rather than as a value.
pub(crate) async fn probe_int(
    executor: &mut dyn QueryExecutor,
    query: &'static str,
) -> Result<Option<i64>, PluginError> {
    match executor.query_int(query).await {
        Ok(value) => Ok(value),
        Err(e) => match classify_probe_failure(e.info.sql_state.as_deref()) {
            ProbeOutcome::Absent => Ok(None),
            ProbeOutcome::Unusable => {
                log::warn!(
                    "integer probe ({query}) is answering \"no\" because it could not be \
                     read, which is not the same as a negative result — check privileges: {e}"
                );
                Ok(None)
            }
            ProbeOutcome::Failure => Err(e.into()),
        },
    }
}

/// Topology information for Aurora dialects — the SQL queries needed for topology discovery.
/// Returned by `Dialect::topology_info()` for dialects that support topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopologyInfo {
    /// SQL query for discovering cluster topology (all instances).
    pub topology_query: &'static str,
    /// SQL query for identifying the current writer instance ID.
    pub writer_id_query: &'static str,
}

/// Topology information for Aurora Global Database clusters.
///
/// The topology query returns four columns — instance id, writer flag, visibility lag in
/// milliseconds, and AWS region. It has no last-update column, so callers timestamp each
/// host at the moment the row is read.
///
/// `Some` is the marker for a global dialect: only dialects backed by a multi-region
/// global cluster return it, and the Global Aurora host list provider requires it.
///
/// This carries the same fields as [`TopologyInfo`] but is deliberately a separate type.
/// The two query sets are not interchangeable — the cross-region query returns a region
/// where the regional one returns a last-update timestamp — so keeping them distinct makes
/// handing one to the other's parser a compile error rather than a silent misread. Prefer
/// `DatabaseDialect::spans_regions()` when all you need is the global/regional question.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GlobalTopologyInfo {
    /// SQL query returning the four-column cross-region topology.
    pub topology_query: &'static str,
    /// SQL query for identifying the current writer instance ID.
    pub writer_id_query: &'static str,
}

/// Blue/Green deployment information — the SQL queries needed for BG status checking.
/// Returned by `Dialect::blue_green_info()` for dialects that support Blue/Green deployments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlueGreenInfo {
    /// SQL query to check whether BG metadata is available.
    pub status_exists_query: &'static str,
    /// SQL query to fetch the BG deployment status.
    pub status_query: String,
}

/// Identifies which host list provider a dialect uses.
///
/// Returned by `Dialect::host_list_provider_type()`. The `DatabaseDialect` enum
/// uses this to construct the appropriate provider without needing generics on the trait.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostListProviderType {
    /// Static host list parsed from the connection URL. Used by non-Aurora dialects.
    ConnectionString,
    /// Dynamic topology discovery via Aurora system tables.
    Rds,
    /// Dynamic cross-region topology discovery for Aurora Global Databases.
    GlobalAurora,
    /// Dynamic topology discovery for multi-AZ clusters.
    MultiAzCluster,
}

/// Internal trait for dialect implementations.
/// Each dialect struct implements this; the `DatabaseDialect` enum delegates to them.
pub(crate) trait Dialect {
    /// Probe whether this dialect matches the connection.
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError>;

    /// Determine the role of the connected host (Writer or Reader).
    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError>;

    /// Retrieve the instance identifier of the connected host.
    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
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

    /// Get topology info if this dialect supports topology discovery.
    /// Returns `None` for non-topology dialects.
    fn topology_info(&self) -> Option<TopologyInfo> {
        None
    }

    /// Get cross-region topology info if this dialect is backed by an Aurora Global
    /// Database. Returns `None` for every regional dialect.
    fn global_topology_info(&self) -> Option<GlobalTopologyInfo> {
        None
    }

    /// Get Blue/Green deployment info if this dialect supports it.
    /// Returns `None` for dialects that don't support Blue/Green deployments.
    fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        None
    }

    /// Which host list provider this dialect uses.
    /// Defaults to `ConnectionString` (static). Aurora dialects override to `Rds`.
    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::ConnectionString
    }

    /// Mutate connection properties with dialect-specific settings before connecting.
    fn prepare_connect_properties(&self, _properties: &mut Properties, _host_spec: &HostSpec) {}
}
