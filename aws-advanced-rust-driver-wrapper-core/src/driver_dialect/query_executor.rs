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

//! QueryExecutor — object-safe async trait for all query execution.
//!
//! This is the single interface for executing SQL queries against a database connection.
//! Each driver crate implements this as a zero-cost struct wrapping `&mut Client`.
//! The Dialect trait uses `&mut dyn QueryExecutor` for methods that need to run SQL.
//! All methods return `Result<T, DriverError>` — the core auto-converts at the
//! plugin chain boundary via `From<DriverError> for PluginError`.

use async_trait::async_trait;

use crate::host_info::HostSpec;
use crate::exceptions::plugin_error::DriverError;

#[cfg(test)]
use mockall::automock;

/// Object-safe async query executor.
///
/// The single interface for all query execution — scalar primitives and domain-specific queries.
/// Implemented per driver crate as a struct wrapping a mutable reference to the driver's
/// native client/connection (e.g., `&mut tokio_postgres::Client`).
///
/// # Design
///
/// - **Object-safe**: usable as `&mut dyn QueryExecutor` in Dialect methods.
/// - **Zero-cost creation**: implementations are just reference wrappers, no heap allocation.
/// - **Driver-specific parsing**: each implementation knows how to parse its native row types
///   into the generic return types.
///
/// # Scalar Methods
///
/// The 5 scalar methods cover all query patterns used by dialect probing, host role detection,
/// and host ID retrieval across all supported database engines.
///
/// # Domain Methods
///
/// `query_topology` handles multi-row topology queries that return `Vec<HostSpec>`.
/// Future domain methods (e.g., blue/green status, limitless endpoints) will be added here.
#[cfg_attr(test, automock)]
#[async_trait]
pub trait QueryExecutor: Send {
    /// Execute a query and return true if it returns at least one row.
    async fn check_exists(&mut self, sql: &str) -> Result<bool, DriverError>;

    /// Execute a query and return the first column of the first row as a boolean.
    /// Returns `Ok(None)` if the query returns no rows.
    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, DriverError>;

    /// Execute a query and return the first column of the first row as an i64.
    /// Returns `Ok(None)` if the query returns no rows.
    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, DriverError>;

    /// Execute a query and return a string column value from the first row.
    /// Returns `Ok(None)` if the query returns no rows or the value is NULL.
    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, DriverError>;

    /// Execute a query and return the first two string columns from the first row.
    /// Returns `Ok(None)` if the query returns no rows.
    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, DriverError>;

    /// Execute a topology query and parse results into HostSpec entries.
    ///
    /// # Arguments
    /// * `sql` — the topology SQL query (from `TopologyDialect::topology_query()`)
    /// * `instance_host_pattern` — pattern for constructing hostnames (e.g., `?.cluster-xyz.us-east-1.rds.amazonaws.com`)
    /// * `default_port` — default port to use if not specified in the topology result
    async fn query_topology(
        &mut self,
        sql: &str,
        instance_host_pattern: &str,
        default_port: u16,
    ) -> Result<Vec<HostSpec>, DriverError>;
}
