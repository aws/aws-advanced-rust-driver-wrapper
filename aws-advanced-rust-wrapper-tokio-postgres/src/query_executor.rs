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

//! TokioPgQueryExecutor — zero-cost QueryExecutor wrapping a `&mut tokio_postgres::Client`.
//!
//! Implements all 6 QueryExecutor methods by delegating to the tokio-postgres client
//! and parsing native `Row` types into the generic return types.
//! Converts `tokio_postgres::Error` to `DriverError` internally via `pg_driver_error`.

use async_trait::async_trait;
use aws_advanced_rust_wrapper_core::database_dialect::TopologyInfo;
use aws_advanced_rust_wrapper_core::database_dialect::dialect::DatabaseDialectType;
use aws_advanced_rust_wrapper_core::driver_dialect::query_executor::{
    ProbeOutcome, QueryExecutor, SqlValue, classify_probe_failure,
};
use aws_advanced_rust_wrapper_core::errors::sql_state;
use aws_advanced_rust_wrapper_core::host_info::{HostRole, HostSpec, HostSpecBuilder};
use aws_advanced_rust_wrapper_core::{DriverError, Error, ErrorInfo, HostAvailability};
use jiff::Timestamp;
use tokio_postgres::Row;

/// Decode a single column into a `SqlValue` by attempting typed decodes in order.
/// Postgres is strongly typed, so we try bool, then integer widths, then text,
/// falling back to `Null` for SQL NULL or any type we don't model.
fn decode_column(row: &Row, i: usize) -> SqlValue {
    if let Ok(v) = row.try_get::<_, Option<bool>>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Bool);
    }
    if let Ok(v) = row.try_get::<_, Option<i64>>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Int);
    }
    if let Ok(v) = row.try_get::<_, Option<i32>>(i) {
        return v.map_or(SqlValue::Null, |n| SqlValue::Int(n as i64));
    }
    if let Ok(v) = row.try_get::<_, Option<i16>>(i) {
        return v.map_or(SqlValue::Null, |n| SqlValue::Int(n as i64));
    }
    if let Ok(v) = row.try_get::<_, Option<String>>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Text);
    }
    SqlValue::Null
}

/// True if the error chain contains an I/O error whose kind indicates a
/// transport-level connection failure (refused, reset, timed out, or the host
/// being unreachable). A failed initial connect carries no `DbError` and is not
/// `is_closed()`, so this is the only signal that the failure was a network one.
fn is_connect_level_io_failure(err: &tokio_postgres::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = source {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>()
            && is_transport_failure_kind(io_err.kind())
        {
            return true;
        }
        source = e.source();
    }
    false
}

/// Whether an [`std::io::ErrorKind`] denotes a transport-level connection
/// failure that failover should react to.
fn is_transport_failure_kind(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind;
    matches!(
        kind,
        ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::TimedOut
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::BrokenPipe
            | ErrorKind::NotConnected
    )
}

/// Convert a tokio_postgres::Error into a DriverError with extracted ErrorInfo.
///
/// Prefers the server SQL state when the error came from the database. A dropped
/// connection carries no `DbError`; detect it via `is_closed()` and derive the
/// connection-failure state (`08006`) so classification treats it as a network
/// error and failover can react. A failed *initial* connect is neither a
/// `DbError` nor `is_closed()`, so inspect the I/O error chain and map a
/// transport-level failure to the unable-to-connect state (`08001`), which also
/// classifies as a network error.
pub fn pg_driver_error(err: tokio_postgres::Error) -> DriverError {
    let info = derive_error_info(
        err.as_db_error().map(|e| e.code().code()),
        err.is_closed(),
        is_connect_level_io_failure(&err),
    );
    DriverError::new(err, info)
}

/// The SQL-state decision for a `tokio_postgres::Error`, as a pure function of
/// the three signals it can carry.
///
/// Extracted so the mapping is testable.
fn derive_error_info(
    db_sql_state: Option<&str>,
    is_closed: bool,
    is_connect_level_io_failure: bool,
) -> ErrorInfo {
    let sql_state = if let Some(state) = db_sql_state {
        Some(state.to_string())
    } else if is_closed {
        Some(sql_state::CONNECTION_FAILURE.to_string())
    } else if is_connect_level_io_failure {
        Some(sql_state::CONNECTION_UNABLE_TO_CONNECT.to_string())
    } else {
        None
    };
    ErrorInfo {
        sql_state,
        error_code: None,
    }
}

/// Convert a tokio_postgres::Error directly into an Error with extracted ErrorInfo.
/// Convenience helper combining `pg_driver_error` + `Error::from`.
pub fn pg_wrapper_error(err: tokio_postgres::Error) -> Error {
    Error::from(pg_driver_error(err))
}

/// Report why a spawned connection task ended.
///
/// `Ok(())` is the clean shutdown after the Client drops. An `Err` is the only
/// report of a mid-session failure, and the next call on the Client reduces it
/// to a bare "connection closed", so record the cause while it still exists.
pub(crate) fn log_connection_end(result: Result<(), tokio_postgres::Error>) {
    let Err(err) = result else {
        return;
    };
    match err.as_db_error() {
        // The server named the reason, so report its code: 57P01 for an
        // administrator shutdown, 57P02 for a crash shutdown.
        Some(db) => log::warn!(
            "connection task ended, server reported {}: {}",
            db.code().code(),
            db.message()
        ),
        None => log::warn!("connection task ended: {err}"),
    }
}

/// Zero-cost QueryExecutor wrapping a `tokio_postgres::Client` reference.
///
/// Creating this struct is free — it's just a reference wrapper with no heap allocation.
/// Each method delegates to the underlying client and parses the native `Row` type.
/// Converts native errors to `DriverError` internally.
pub struct TokioPgQueryExecutor<'a> {
    client: &'a mut tokio_postgres::Client,
}

impl<'a> TokioPgQueryExecutor<'a> {
    /// Create a new executor wrapping the given client reference.
    pub fn new(client: &'a mut tokio_postgres::Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl QueryExecutor for TokioPgQueryExecutor<'_> {
    async fn check_exists(&mut self, sql: &str) -> Result<bool, DriverError> {
        match self.client.query(sql, &[]).await {
            Ok(rows) => Ok(!rows.is_empty()),
            Err(e) => match classify_probe_failure(e.as_db_error().map(|db| db.code().code())) {
                // Logged because a false here is indistinguishable from a genuine
                // "not found", and a probe aimed at the wrong object would otherwise
                // disable a whole feature with no trace of why.
                ProbeOutcome::Absent => {
                    log::debug!("check_exists({sql}) reported the object as absent: {e}");
                    Ok(false)
                }
                // Answered as "no" like absence, but louder: the object exists as far as
                // the probe can tell and still cannot be used, which points at privileges
                // or at the probe query itself rather than at the deployment.
                ProbeOutcome::Unusable => {
                    log::warn!(
                        "check_exists({sql}) is answering \"no\" because the object could not \
                         be used, which is not the same as it being absent — check privileges \
                         and the probe query: {e}"
                    );
                    Ok(false)
                }
                // Any other outcome is a real failure rather than a "no".
                _ => Err(pg_driver_error(e)),
            },
        }
    }

    async fn check_writer_id_exists(
        &mut self,
        sql: &str,
        dialect_type: DatabaseDialectType,
    ) -> Result<bool, DriverError> {
        match dialect_type {
            DatabaseDialectType::MultiAzClusterPg(_) => {
                let writer_id = self.query_string(sql).await?;
                Ok(writer_id.is_some())
            }
            _ => self.check_exists(sql).await,
        }
    }

    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<_, bool>(0).map_err(pg_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<_, i64>(0).map_err(pg_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
        match rows.first() {
            Some(row) => Ok(row
                .try_get::<_, Option<String>>(0)
                .map_err(pg_driver_error)?),
            None => Ok(None),
        }
    }

    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
        match rows.first() {
            Some(row) => {
                let col0: String = row.try_get(0).map_err(pg_driver_error)?;
                let col1: String = row.try_get(1).map_err(pg_driver_error)?;
                Ok(Some((col0, col1)))
            }
            None => Ok(None),
        }
    }

    async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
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
        let rows = self
            .client
            .query(topology_info.topology_query, &[])
            .await
            .map_err(pg_driver_error)?;
        let mut hosts = Vec::with_capacity(rows.len());
        match dialect_type {
            DatabaseDialectType::MultiAzClusterPg(host_id_query) => {
                let writer_id = match self.query_string(topology_info.writer_id_query).await? {
                    Some(id) if !id.is_empty() => Some(id),
                    _ => self
                        .query_string_pair(host_id_query)
                        .await?
                        .map(|(id, _)| id),
                };

                for row in &rows {
                    let endpoint: String = row.try_get(1).map_err(pg_driver_error)?; // "instance-name.XYZ.us-west-2.rds.amazonaws.com"
                    let instance_name: &str =
                        &endpoint[0..endpoint.find(".").ok_or_else(|| {
                            DriverError::without_info(Error::from(format!(
                                "Endpoint malformed: could not extract instance name from {}",
                                endpoint
                            )))
                        })?]; // "instance-name"
                    let host_id: String = row.try_get(0).map_err(pg_driver_error)?; // "1034958454"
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
                    let server_id: String = row.try_get(0).map_err(pg_driver_error)?;
                    let is_writer: bool = row.try_get(1).map_err(pg_driver_error)?;
                    let cpu_utilization: f32 = row.try_get(2).map_err(pg_driver_error)?;
                    let replica_lag: f32 = row.try_get(3).map_err(pg_driver_error)?;
                    let last_update_time: Timestamp = row
                        .try_get::<_, Timestamp>(4)
                        .unwrap_or_else(|_| Timestamp::now());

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
    // pg_driver_error — ErrorInfo extraction
    // =========================================================================

    #[rstest]
    fn pg_driver_error_no_db_error_returns_default_info() {
        // A tokio-postgres timeout error carries no DbError and no io::Error in
        // its chain, so no SQL state is derived.
        let err = tokio_postgres::Error::__private_api_timeout();
        let driver_err = pg_driver_error(err);
        assert_eq!(driver_err.info, ErrorInfo::default());
    }

    // =========================================================================
    // derive_error_info — the SQL-state decision, independent of the error type
    // =========================================================================

    #[rstest]
    #[case::db_error_wins_over_closed(Some("40001"), true, false, Some("40001"))]
    #[case::db_error_wins_over_io(Some("40001"), false, true, Some("40001"))]
    #[case::closed_derives_connection_failure(None, true, false, Some("08006"))]
    #[case::closed_wins_over_io(None, true, true, Some("08006"))]
    #[case::io_derives_unable_to_connect(None, false, true, Some("08001"))]
    #[case::no_signal_derives_nothing(None, false, false, None)]
    fn derive_error_info_maps_signals_to_sql_state(
        #[case] db_sql_state: Option<&str>,
        #[case] is_closed: bool,
        #[case] io_failure: bool,
        #[case] expected: Option<&str>,
    ) {
        let info = derive_error_info(db_sql_state, is_closed, io_failure);
        assert_eq!(info.sql_state.as_deref(), expected);
        // Postgres carries no vendor code; only the SQL state is populated.
        assert_eq!(info.error_code, None);
    }

    #[rstest]
    fn derived_states_match_the_shared_constants() {
        // Guards against the constants and this mapping drifting apart: the
        // literals in the case table above would still pass if a constant
        // changed underneath them.
        assert_eq!(sql_state::CONNECTION_FAILURE, "08006");
        assert_eq!(sql_state::CONNECTION_UNABLE_TO_CONNECT, "08001");
    }

    // =========================================================================
    // is_transport_failure_kind — connect-level network detection
    // =========================================================================

    #[rstest]
    #[case::refused(std::io::ErrorKind::ConnectionRefused)]
    #[case::reset(std::io::ErrorKind::ConnectionReset)]
    #[case::aborted(std::io::ErrorKind::ConnectionAborted)]
    #[case::timed_out(std::io::ErrorKind::TimedOut)]
    #[case::host_unreachable(std::io::ErrorKind::HostUnreachable)]
    #[case::network_unreachable(std::io::ErrorKind::NetworkUnreachable)]
    #[case::broken_pipe(std::io::ErrorKind::BrokenPipe)]
    #[case::not_connected(std::io::ErrorKind::NotConnected)]
    fn transport_failure_kinds_are_network(#[case] kind: std::io::ErrorKind) {
        assert!(is_transport_failure_kind(kind));
    }

    #[rstest]
    #[case::not_found(std::io::ErrorKind::NotFound)]
    #[case::permission_denied(std::io::ErrorKind::PermissionDenied)]
    #[case::already_exists(std::io::ErrorKind::AlreadyExists)]
    #[case::invalid_data(std::io::ErrorKind::InvalidData)]
    fn non_transport_kinds_are_not_network(#[case] kind: std::io::ErrorKind) {
        assert!(!is_transport_failure_kind(kind));
    }

    #[rstest]
    fn pg_driver_error_preserves_source_error() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let expected = err.to_string();
        let driver_err = pg_driver_error(err);
        // Source should be a tokio_postgres::Error
        // Downcasting the boxed source back to a tokio_postgres::Error proves the
        // original error is preserved through DriverError.
        let source = driver_err
            .source
            .downcast::<tokio_postgres::Error>()
            .unwrap();
        assert!(!expected.is_empty());
        assert_eq!(source.to_string(), expected);
    }

    // =========================================================================
    // pg_wrapper_error — wraps into Error::Driver
    // =========================================================================

    #[rstest]
    fn pg_wrapper_error_returns_driver_variant() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_wrapper_error(err);
        assert!(matches!(plugin_err, Error::Driver(_)));
    }

    #[rstest]
    fn pg_wrapper_error_preserves_source() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_wrapper_error(err);
        match plugin_err {
            Error::Driver(de) => {
                let source = de.source.downcast::<tokio_postgres::Error>().unwrap();
                // Verify it's a valid error
                assert!(!format!("{}", source).is_empty());
            }
            other => panic!("expected Driver, got: {:?}", other),
        }
    }

    #[rstest]
    fn pg_wrapper_error_default_error_info_for_non_db_error() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_wrapper_error(err);
        assert_eq!(plugin_err.error_info(), &ErrorInfo::default());
    }
}
