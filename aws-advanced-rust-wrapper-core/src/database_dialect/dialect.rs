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

//! Dialect traits — database-engine-specific queries and configuration.
//!
//! - **Dialect**: base trait with probing, host role/ID detection, and static config.
//! - **TopologyDialect**: extends Dialect with Aurora topology discovery query strings.
//!
//! The Dialect uses `&mut dyn QueryExecutor` for methods that need to run SQL,
//! keeping the core crate datasource-agnostic.

use async_trait::async_trait;

use crate::database_dialect::query_executor::QueryExecutor;
use crate::host_info::{HostRole, HostSpec};
use crate::plugins::PluginError;
use crate::properties::Properties;

// ─── Dialect Trait ───────────────────────────────────────────────────────────

/// Database dialect: provides engine-specific queries, probing logic, and configuration.
///
/// Uses `&mut dyn QueryExecutor` for methods that need to run SQL.
/// Object-safe via `#[async_trait]`.
///
/// # Design
///
/// - Async methods (`is_dialect`, `get_host_role`, `get_host_id`) own the validation logic
///   and delegate query execution to the QueryExecutor.
/// - Pure methods return query strings or static configuration.
/// - `prepare_connect_properties` has a default no-op implementation.
#[async_trait]
pub trait Dialect: Send + Sync + std::fmt::Debug {
    // ─── Async methods (use QueryExecutor) ───

    /// Probe whether this dialect matches the connection.
    /// Owns the validation logic — decides which queries to run and what values to check.
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError>;

    /// Determine the role of the connected host (Writer or Reader).
    async fn get_host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError>;

    /// Retrieve the instance identifier of the connected host.
    /// Returns `(instance_id, instance_name)` or `None` if not available.
    async fn get_host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError>;

    // ─── Pure methods (no I/O) ───

    /// Default port for this database engine (e.g., 5432 for PostgreSQL, 3306 for MySQL).
    fn get_default_port(&self) -> u16;

    /// Dialect codes to try upgrading to after initial connection.
    /// Returns an empty slice if no upgrade candidates exist.
    fn get_dialect_update_candidates(&self) -> &[&str];

    /// SQL query returning the host alias (typically IP:port).
    fn get_host_alias_query(&self) -> &str;

    /// SQL query returning the database server version.
    fn get_server_version_query(&self) -> &str;

    /// Mutate connection properties with dialect-specific settings before connecting.
    /// Default implementation is a no-op.
    fn prepare_connect_properties(&self, _properties: &mut Properties, _host_spec: &HostSpec) {}
}

// ─── TopologyDialect Trait ───────────────────────────────────────────────────

/// Extends Dialect with Aurora topology discovery query strings.
///
/// The actual execution of these queries is done via `QueryExecutor::query_topology`.
/// This trait just provides the SQL strings.
#[async_trait]
pub trait TopologyDialect: Dialect {
    /// SQL query for discovering cluster topology (all instances).
    fn topology_query(&self) -> &str;

    /// SQL query for identifying the current writer instance ID.
    fn writer_id_query(&self) -> &str;
}

// ─── Shared PostgreSQL Constants ─────────────────────────────────────────────

pub(crate) const PG_PROC_EXISTS_QUERY: &str = "SELECT 1 FROM pg_catalog.pg_proc LIMIT 1";
pub(crate) const PG_HOST_ROLE_QUERY: &str = "SELECT pg_catalog.pg_is_in_recovery()";
pub(crate) const PG_HOST_ALIAS_QUERY: &str =
    "SELECT pg_catalog.CONCAT(pg_catalog.inet_server_addr(), ':', pg_catalog.inet_server_port())";
pub(crate) const PG_SERVER_VERSION_QUERY: &str = "SELECT 'version', pg_catalog.VERSION()";
pub(crate) const PG_HOST_ID_QUERY: &str =
    "SELECT pg_catalog.inet_server_addr() AS host, \
     pg_catalog.CONCAT(pg_catalog.inet_server_addr(), ':', pg_catalog.inet_server_port()) AS host_id";

// ─── Shared MySQL Constants ──────────────────────────────────────────────────

pub(crate) const MYSQL_VERSION_QUERY: &str = "SHOW VARIABLES LIKE 'version_comment'";
pub(crate) const MYSQL_HOST_ALIAS_QUERY: &str =
    "SELECT CONCAT(@@hostname, ':', @@port) AS host_alias";
pub(crate) const MYSQL_HOST_ID_QUERY: &str =
    "SELECT @@hostname AS host, CONCAT(@@hostname, ':', @@port) AS host_id";
pub(crate) const MYSQL_IS_READER_QUERY: &str = "SELECT @@read_only";

// ─── Re-export of AURORA_PG_TOPOLOGY_QUERY ───────────────────────────────────
// This constant is used by plugin_service.rs via crate::database_dialect::dialect::AURORA_PG_TOPOLOGY_QUERY
pub(crate) use super::aurora_pg_dialect::AURORA_PG_TOPOLOGY_QUERY;
