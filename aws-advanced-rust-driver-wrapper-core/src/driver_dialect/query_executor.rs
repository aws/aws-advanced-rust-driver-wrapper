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

use crate::database_dialect::dialect::DatabaseDialectType;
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

/// SQLSTATEs that name the missing object outright, so the probe's answer is a plain
/// "no" rather than a symptom of something else.
const OBJECT_ABSENT_SQLSTATES: &[&str] = &[
    "42883", // PostgreSQL undefined_function
    "42P01", // PostgreSQL undefined_table
    "42704", // PostgreSQL undefined_object
    "42S02", // MySQL base table or view not found
];

/// How a failed existence probe should be interpreted.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The object is absent. The probe's answer is a plain "no".
    Absent,
    /// Class 42 for another reason, most often insufficient privilege. The object is
    /// still unusable, so the answer is "no", but it warrants surfacing: unlike
    /// absence, it usually points at a misconfiguration or a malformed probe.
    Unusable,
    /// Any other class: a real failure that must be returned as an error.
    Failure,
}

/// Interpret the SQLSTATE of a failed existence probe.
///
/// Class 42 is "syntax error or access rule violation". Only some of its codes name a
/// missing object; the rest cover insufficient privilege and malformed SQL. Both mean
/// the caller cannot use the object, so both answer "no", but they are distinguished so
/// the second kind can be logged loudly instead of passing for absence.
///
/// Every other class is a real failure: a closed connection, exhausted resources, a
/// server-side fault. Reporting one of those as absence would silently disable whatever
/// feature ran the probe, and leave no error to explain why.
pub fn classify_probe_failure(sqlstate: Option<&str>) -> ProbeOutcome {
    match sqlstate {
        Some(state) if OBJECT_ABSENT_SQLSTATES.contains(&state) => ProbeOutcome::Absent,
        Some(state) if state.starts_with("42") => ProbeOutcome::Unusable,
        _ => ProbeOutcome::Failure,
    }
}

/// Object-safe async query executor.
///
/// The single interface for all query execution — scalar primitives and domain-specific queries.
/// Implemented per driver crate as a struct wrapping a mutable reference to the driver's
/// native client/connection (e.g., `&mut tokio_postgres::Client`).
#[cfg_attr(test, automock)]
#[async_trait]
pub trait QueryExecutor: Send {
    /// Execute a query and return true if it returns at least one row.
    ///
    /// A query that fails because the object it probes for is absent or unusable
    /// returns `Ok(false)`, judged by [`classify_probe_failure`]. Any other failure is
    /// returned as an error, so callers are not left treating a broken connection as
    /// a negative answer.
    async fn check_exists(&mut self, sql: &str) -> Result<bool, DriverError>;

    /// Execute a writer ID query and return true if it returns at least one row.
    /// Writer ID queries are dialect dependent.
    ///
    /// A query that fails because the object it probes for is absent or unusable
    /// returns `Ok(false)`, judged by [`classify_probe_failure`]. Any other failure is
    /// returned as an error, so callers are not left treating a broken connection as
    /// a negative answer.
    async fn check_writer_id_exists(
        &mut self,
        sql: &str,
        dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError>;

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
    async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError>;

    /// Execute a topology query and parse results into HostSpec entries.
    ///
    /// # Arguments
    /// * `topology_info` — topology info containing the topology SQL query and writer ID SQL query
    /// * `instance_host_pattern` — pattern for constructing hostnames (e.g., `?.cluster-xyz.us-east-1.rds.amazonaws.com`)
    /// * `default_port` — default port to use if not specified in the topology result
    /// * `dialect_type` — database dialect type used to create hosts
    async fn query_topology(
        &mut self,
        topology_info: crate::database_dialect::TopologyInfo,
        instance_host_pattern: &str,
        default_port: u16,
        dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    // The codes the existence probes actually rely on: the regproc casts and
    // `aurora_replica_status()` raise undefined_function when the object is missing.
    #[rstest]
    #[case::pg_undefined_function("42883")]
    #[case::pg_undefined_table("42P01")]
    #[case::pg_undefined_object("42704")]
    #[case::mysql_table_not_found("42S02")]
    fn codes_naming_a_missing_object_are_absent(#[case] sqlstate: &str) {
        assert_eq!(classify_probe_failure(Some(sqlstate)), ProbeOutcome::Absent);
    }

    // Both still answer "no", but these are misconfiguration or a malformed probe rather
    // than a deployment without the feature, so they must not pass for absence.
    #[rstest]
    #[case::pg_insufficient_privilege("42501")]
    #[case::mysql_access_or_syntax("42000")]
    #[case::pg_syntax_error("42601")]
    #[case::pg_undefined_column("42703")]
    fn other_class_42_codes_are_unusable(#[case] sqlstate: &str) {
        assert_eq!(
            classify_probe_failure(Some(sqlstate)),
            ProbeOutcome::Unusable
        );
    }

    // A broken connection or a server fault must surface as an error: reporting it as a
    // negative answer would disable a feature and cache that decision.
    #[rstest]
    #[case::connection_failure("08006")]
    #[case::connection_does_not_exist("08003")]
    #[case::query_canceled("57014")]
    #[case::out_of_memory("53200")]
    #[case::invalid_schema_name("3F000")]
    fn other_classes_are_failures(#[case] sqlstate: &str) {
        assert_eq!(
            classify_probe_failure(Some(sqlstate)),
            ProbeOutcome::Failure
        );
    }

    // An error with no SQLSTATE cannot be shown to mean absence, so it stays an error.
    #[test]
    fn a_missing_sqlstate_is_a_failure() {
        assert_eq!(classify_probe_failure(None), ProbeOutcome::Failure);
    }

    // Class 42 is matched by prefix, so a code that merely starts with the digits of an
    // absent code must not be promoted to Absent.
    #[test]
    fn absent_codes_are_matched_exactly_not_by_prefix() {
        assert_eq!(
            classify_probe_failure(Some("42883X")),
            ProbeOutcome::Unusable
        );
    }
}
