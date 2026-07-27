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

use crate::errors::plugin_error::DriverError;
use crate::host_info::HostSpec;

#[cfg(test)]
use mockall::automock;

/// A single column value read from a query result row.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum SqlValue {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
}

impl SqlValue {
    /// Interpret this value as a boolean.
    ///
    /// Accepts a native `Bool`, or an `Int` where non-zero is `true` (covers engines
    /// like MySQL that return `0`/`1` for boolean-style columns such as `@@read_only`).
    /// Returns `None` for `Null` or non-coercible types.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            SqlValue::Bool(b) => Some(*b),
            SqlValue::Int(i) => Some(*i != 0),
            _ => None,
        }
    }

    /// Interpret this value as an integer. Returns `None` for `Null` or non-integer types.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            SqlValue::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Interpret this value as a string slice. Returns `None` for `Null` or non-text types.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            SqlValue::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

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
/// The scalar methods (`query_bool`, `query_int`, `query_string`, `query_string_pair`) cover
/// the common single-value and simple-pair query patterns used by dialect probing, host role
/// detection, and host ID retrieval.
///
/// # Row Queries
///
/// `query_rows` is the general-purpose escape hatch for result shapes the scalar methods don't
/// cover (e.g. multiple typed columns in one row). It returns each row as a `Vec<SqlValue>`,
/// and callers extract columns via the `SqlValue` accessors (`as_bool`, `as_int`, `as_str`),
/// so a new result shape needs no new trait method or driver implementation.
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

    // TODO: remove `query_string_pair` and read `(host, host_id)` via `query_rows` instead.
    // It returns two columns, so it belongs with the multi-column `query_rows` path rather than
    // the scalar methods. Kept for now to keep the current change small.
    /// Execute a query and return the first two string columns from the first row.
    /// Returns `Ok(None)` if the query returns no rows.
    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, DriverError>;

    /// Execute a query and return all rows, each as a vector of typed column values.
    /// Returns an empty vector if the query returns no rows.
    ///
    /// This is the general-purpose escape hatch for result shapes not covered by the
    /// scalar accessors above (e.g. multiple typed columns in one row). Callers extract
    /// columns via the `SqlValue` accessors, so new shapes need no new trait method.
    async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError>;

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
