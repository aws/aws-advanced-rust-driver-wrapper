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

//! SqlxMySqlQueryExecutor — zero-cost QueryExecutor wrapping a `&mut sqlx::mysql::MySqlConnection`.
//!
//! Implements all 6 QueryExecutor methods by delegating to the sqlx connection
//! and parsing native `MySqlRow` types into the generic return types.
//! Converts `sqlx::Error` to `DriverError` internally via `sqlx_driver_error`.

use async_trait::async_trait;
use aws_advanced_rust_wrapper_core::database_dialect::TopologyInfo;
use aws_advanced_rust_wrapper_core::database_dialect::dialect::DatabaseDialectType;
use aws_advanced_rust_wrapper_core::driver_dialect::query_executor::{
    ProbeOutcome, QueryExecutor, SqlValue, classify_probe_failure,
};
use aws_advanced_rust_wrapper_core::errors::sql_state;
use aws_advanced_rust_wrapper_core::host_info::{HostRole, HostSpec};
use aws_advanced_rust_wrapper_core::{
    DriverError, Error, ErrorInfo, HostAvailability, HostSpecBuilder,
};
use jiff::Timestamp;
use sqlx::mysql::{MySqlConnection, MySqlRow};
use sqlx::types::time::PrimitiveDateTime;
use sqlx::{AssertSqlSafe, Column, Row};

/// Position of the column named `name`, matched case-insensitively.
///
/// Name lookup through `Row::try_get` fails on prepared `SHOW` statements such as
/// `SHOW REPLICA STATUS`: the server reports no columns when the statement is
/// prepared, so sqlx has no name map, even though each row carries its columns.
fn column_index(row: &MySqlRow, name: &str) -> Result<usize, sqlx::Error> {
    row.columns()
        .iter()
        .position(|c| c.name().eq_ignore_ascii_case(name))
        .ok_or_else(|| sqlx::Error::ColumnNotFound(name.to_string()))
}

/// Read a server-id column as a string. Depending on the server version and the
/// query, MySQL reports server ids as unsigned or signed integers, or as text.
fn get_id_string<I>(row: &MySqlRow, index: I) -> Result<String, sqlx::Error>
where
    I: sqlx::ColumnIndex<MySqlRow> + Copy,
{
    if let Ok(id) = row.try_get::<u64, _>(index) {
        return Ok(id.to_string());
    }
    if let Ok(id) = row.try_get::<i64, _>(index) {
        return Ok(id.to_string());
    }
    row.try_get::<String, _>(index)
}

/// Decode a single column into a `SqlValue` by attempting typed decodes in order.
/// MySQL returns boolean-style columns as integers, so integers are captured as
/// `SqlValue::Int` and coerced to bool at the call site via `SqlValue::as_bool`.
/// Falls back to `Null` for SQL NULL or any type we don't model.
fn decode_column(row: &MySqlRow, i: usize) -> SqlValue {
    if let Ok(v) = row.try_get::<Option<bool>, _>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Bool);
    }
    if let Ok(v) = row.try_get::<Option<i64>, _>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Int);
    }
    if let Ok(v) = row.try_get::<Option<String>, _>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Text);
    }
    SqlValue::Null
}

/// Derive a SQL state for a transport-level failure that carries none.
///
/// A dropped connection surfaces as `Io`, `Tls`, or `Protocol` rather than a
/// database error, so it has no server SQL state. Map those to the MySQL
/// communication-link-failure state (`08S01`) so error classification treats
/// them as network errors and failover can react. Returns `None` for errors
/// that are not transport failures.
fn transport_sql_state(err: &sqlx::Error) -> Option<&'static str> {
    match err {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => {
            Some(sql_state::COMMUNICATION_ERROR)
        }
        _ => None,
    }
}

/// Convert a sqlx::Error into a DriverError with extracted ErrorInfo.
///
/// Prefers the server SQL state when the error came from the database. When it
/// did not (a transport-level drop), falls back to a derived communication-link
/// state so the failure is still classifiable as a network error.
pub fn sqlx_driver_error(err: sqlx::Error) -> DriverError {
    let info = err
        .as_database_error()
        .map(|db_err| ErrorInfo {
            sql_state: db_err.code().map(|c| c.into_owned()),
            // The numeric MySQL error code lives on the concrete driver error,
            // not the generic `DatabaseError`. It is required to classify
            // read-only violations (HY000 + 1290/1836), so downcast to recover it.
            error_code: db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number() as u32),
        })
        .or_else(|| {
            transport_sql_state(&err).map(|state| ErrorInfo {
                sql_state: Some(state.to_string()),
                error_code: None,
            })
        })
        .unwrap_or_default();
    DriverError::new(err, info)
}

/// Convert a sqlx::Error directly into an Error with extracted ErrorInfo.
/// Convenience helper combining `sqlx_driver_error` + `Error::from`.
pub fn sqlx_wrapper_error(err: sqlx::Error) -> Error {
    Error::from(sqlx_driver_error(err))
}

/// Zero-cost QueryExecutor wrapping a `sqlx::mysql::MySqlConnection` reference.
///
/// Creating this struct is free — it's just a reference wrapper with no heap allocation.
/// Each method delegates to the underlying connection and parses the native `MySqlRow` type.
/// Converts native errors to `DriverError` internally.
pub struct SqlxMySqlQueryExecutor<'a> {
    conn: &'a mut MySqlConnection,
}

impl<'a> SqlxMySqlQueryExecutor<'a> {
    /// Create a new executor wrapping the given connection reference.
    pub fn new(conn: &'a mut MySqlConnection) -> Self {
        Self { conn }
    }
}

#[async_trait]
impl QueryExecutor for SqlxMySqlQueryExecutor<'_> {
    async fn check_exists(&mut self, sql: &str) -> Result<bool, DriverError> {
        match sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
        {
            Ok(rows) => Ok(!rows.is_empty()),
            Err(e) => {
                match classify_probe_failure(
                    e.as_database_error().and_then(|db| db.code()).as_deref(),
                ) {
                    // Logged because a false here is indistinguishable from a genuine
                    // "not found", and a probe aimed at the wrong object would otherwise
                    // disable a whole feature with no trace of why.
                    ProbeOutcome::Absent => {
                        log::debug!("check_exists({sql}) reported the object as absent: {e}");
                        Ok(false)
                    }
                    // Answered as "no" like absence, but louder: MySQL reports insufficient
                    // privilege and malformed SQL alike under the 42000 catch-all, so this
                    // points at privileges or at the probe query rather than the deployment.
                    ProbeOutcome::Unusable => {
                        log::warn!(
                            "check_exists({sql}) is answering \"no\" because the object could \
                             not be used, which is not the same as it being absent — check \
                             privileges and the probe query: {e}"
                        );
                        Ok(false)
                    }
                    // Any other outcome is a real failure rather than a "no".
                    _ => Err(sqlx_driver_error(e)),
                }
            }
        }
    }

    async fn check_writer_id_exists(
        &mut self,
        sql: &str,
        dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        match dialect_type {
            DatabaseDialectType::MultiAzClusterMysql(_) => {
                // `SHOW REPLICA STATUS` returns a row only on a reader, so the row's
                // presence is the answer; its columns are not needed.
                let row = sqlx::query(AssertSqlSafe(sql))
                    .fetch_optional(&mut *self.conn)
                    .await
                    .map_err(sqlx_driver_error)?;
                Ok(row.is_some())
            }
            _ => self.check_exists(sql).await,
        }
    }

    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<bool, _>(0).map_err(sqlx_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<i64, _>(0).map_err(sqlx_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => Ok(row
                .try_get::<Option<String>, _>(0)
                .map_err(sqlx_driver_error)?),
            None => Ok(None),
        }
    }

    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => {
                // Column 0 is a host id, which a Multi-AZ DB cluster reports as an integer.
                let col0 = get_id_string(row, 0).map_err(sqlx_driver_error)?;
                let col1: String = row.try_get(1).map_err(sqlx_driver_error)?;
                Ok(Some((col0, col1)))
            }
            None => Ok(None),
        }
    }

    async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(sql))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        Ok(rows
            .iter()
            .map(|row| (0..row.len()).map(|i| decode_column(row, i)).collect())
            .collect())
    }

    async fn query_topology(
        &mut self,
        topology_info: TopologyInfo,
        instance_host_pattern: &str,
        default_port: u16,
        dialect_type: DatabaseDialectType,
    ) -> Result<Vec<HostSpec>, DriverError> {
        let rows = sqlx::query(AssertSqlSafe(topology_info.topology_query))
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        let mut hosts = Vec::with_capacity(rows.len());
        match dialect_type {
            DatabaseDialectType::MultiAzClusterMysql(host_id_query) => {
                let row = sqlx::query(AssertSqlSafe(topology_info.writer_id_query))
                    .fetch_optional(&mut *self.conn)
                    .await
                    .map_err(sqlx_driver_error)?;
                let writer_id = row
                    .map(|r| {
                        column_index(&r, "Source_Server_Id").and_then(|i| get_id_string(&r, i))
                    })
                    .transpose()
                    .map_err(sqlx_driver_error)?;
                let writer_id = match writer_id {
                    Some(id) if !id.is_empty() => Some(id),
                    _ => self
                        .query_string_pair(host_id_query)
                        .await?
                        .map(|(id, _)| id),
                };

                for row in &rows {
                    let endpoint: String = row.try_get(1).map_err(sqlx_driver_error)?; // "instance-name.XYZ.us-west-2.rds.amazonaws.com"
                    let instance_name: &str =
                        &endpoint[0..endpoint.find(".").ok_or_else(|| {
                            DriverError::without_info(Error::from(format!(
                                "Endpoint malformed: could not extract instance name from {}",
                                endpoint
                            )))
                        })?]; // "instance-name"
                    let host_id = get_id_string(row, 0).map_err(sqlx_driver_error)?; // "1034958454"
                    let is_writer = Some(host_id.clone()) == writer_id;
                    let host = instance_host_pattern.replace('?', instance_name);

                    let host_spec: HostSpec = HostSpecBuilder::new()
                        .host_id(host_id)
                        .host(host)
                        .port(default_port)
                        .role(if is_writer {
                            HostRole::Writer
                        } else {
                            HostRole::Reader
                        })
                        .availability(HostAvailability::Available)
                        .weight(0)
                        .last_update_time(Timestamp::now())
                        .build()
                        .expect("host is always set");

                    hosts.push(host_spec);
                }
            }
            _ => {
                for row in &rows {
                    let server_id: String = row.try_get(0).map_err(sqlx_driver_error)?;
                    let is_writer: bool = row.try_get(1).map_err(sqlx_driver_error)?;
                    let cpu_utilization: f32 = row
                        .try_get::<Option<f32>, _>(2)
                        .map_err(sqlx_driver_error)?
                        .unwrap_or(0.0);
                    let replica_lag: f32 = row
                        .try_get::<Option<f32>, _>(3)
                        .map_err(sqlx_driver_error)?
                        .unwrap_or(0.0);
                    let last_update_time: Timestamp = row
                        .try_get::<Option<PrimitiveDateTime>, _>(4)
                        .ok()
                        .flatten()
                        .and_then(|dt| {
                            // Aurora topology timestamps are UTC, so interpret as UTC explicitly.
                            Timestamp::from_nanosecond(dt.assume_utc().unix_timestamp_nanos()).ok()
                        })
                        .unwrap_or_else(|| {
                            log::warn!(
                                "Failed to parse last_update_time for server_id='{}'; using Timestamp::now()",
                                server_id
                            );
                            Timestamp::now()
                        });
                    let host = instance_host_pattern.replace('?', &server_id);
                    let role = if is_writer {
                        HostRole::Writer
                    } else {
                        HostRole::Reader
                    };
                    let weight =
                        (replica_lag.round() as i64) * 100 + (cpu_utilization.round() as i64);

                    let host_spec = HostSpecBuilder::new()
                        .host(host)
                        .host_id(server_id)
                        .port(default_port)
                        .role(role)
                        .weight(weight)
                        .last_update_time(last_update_time)
                        .build()
                        .expect("host is always set");

                    hosts.push(host_spec);
                }
            }
        }
        Ok(hosts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    // =========================================================================
    // sqlx_driver_error — ErrorInfo extraction
    // =========================================================================

    #[rstest]
    fn sqlx_driver_error_no_database_error_returns_default_info() {
        // RowNotFound has no database error, so ErrorInfo should be default
        let err = sqlx::Error::RowNotFound;
        let driver_err = sqlx_driver_error(err);
        assert_eq!(driver_err.info, ErrorInfo::default());
    }

    #[rstest]
    fn sqlx_driver_error_preserves_source_error() {
        let err = sqlx::Error::RowNotFound;
        let driver_err = sqlx_driver_error(err);
        // The source should be a sqlx::Error that we can downcast back
        let source = driver_err.source.downcast::<sqlx::Error>().unwrap();
        assert!(matches!(*source, sqlx::Error::RowNotFound));
    }

    #[rstest]
    fn sqlx_driver_error_pool_timed_out_returns_default_info() {
        let err = sqlx::Error::PoolTimedOut;
        let driver_err = sqlx_driver_error(err);
        assert_eq!(driver_err.info.sql_state, None);
        assert_eq!(driver_err.info.error_code, None);
    }

    #[rstest]
    fn sqlx_driver_error_configuration_returns_default_info() {
        let err = sqlx::Error::Configuration("bad config".into());
        let driver_err = sqlx_driver_error(err);
        assert_eq!(driver_err.info, ErrorInfo::default());
    }

    // =========================================================================
    // sqlx_wrapper_error — wraps into Error::Driver
    // =========================================================================

    #[rstest]
    fn sqlx_wrapper_error_returns_driver_variant() {
        let err = sqlx::Error::RowNotFound;
        let plugin_err = sqlx_wrapper_error(err);
        assert!(matches!(plugin_err, Error::Driver(_)));
    }

    #[rstest]
    fn sqlx_wrapper_error_preserves_source() {
        let err = sqlx::Error::PoolTimedOut;
        let plugin_err = sqlx_wrapper_error(err);
        match plugin_err {
            Error::Driver(de) => {
                let source = de.source.downcast::<sqlx::Error>().unwrap();
                assert!(matches!(*source, sqlx::Error::PoolTimedOut));
            }
            other => panic!("expected Driver, got: {:?}", other),
        }
    }

    #[rstest]
    fn sqlx_wrapper_error_default_error_info_for_non_db_error() {
        let err = sqlx::Error::RowNotFound;
        let plugin_err = sqlx_wrapper_error(err);
        assert_eq!(plugin_err.error_info(), &ErrorInfo::default());
    }

    // =========================================================================
    // Transport failures derive the communication-link state (08S01)
    // =========================================================================

    #[rstest]
    #[case::io(sqlx::Error::Io(std::io::Error::other("socket closed")))]
    #[case::tls(sqlx::Error::Tls("peer closed connection without close_notify".into()))]
    #[case::protocol(sqlx::Error::Protocol("unexpected end of stream".into()))]
    fn transport_errors_map_to_communication_error(#[case] err: sqlx::Error) {
        let driver_err = sqlx_driver_error(err);
        assert_eq!(
            driver_err.info.sql_state.as_deref(),
            Some(sql_state::COMMUNICATION_ERROR)
        );
    }

    #[rstest]
    #[case::row_not_found(sqlx::Error::RowNotFound)]
    #[case::pool_timed_out(sqlx::Error::PoolTimedOut)]
    #[case::configuration(sqlx::Error::Configuration("bad".into()))]
    fn non_transport_errors_derive_no_state(#[case] err: sqlx::Error) {
        let driver_err = sqlx_driver_error(err);
        assert_eq!(driver_err.info.sql_state, None);
    }
}
