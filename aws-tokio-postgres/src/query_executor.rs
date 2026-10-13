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
use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::{
    ProbeOutcome, QueryExecutor, SqlValue, classify_probe_failure,
};
use aws_advanced_rust_driver_wrapper_core::errors::sql_state;
use aws_advanced_rust_driver_wrapper_core::host_info::{HostRole, HostSpec, HostSpecBuilder};
use aws_advanced_rust_driver_wrapper_core::{DriverError, ErrorInfo, PluginError};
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
    if let Ok(v) = row.try_get::<_, Option<String>>(i) {
        return v.map_or(SqlValue::Null, SqlValue::Text);
    }
    SqlValue::Null
}

/// Convert a tokio_postgres::Error into a DriverError with extracted ErrorInfo.
///
/// Prefers the server SQL state when the error came from the database. A dropped
/// connection carries no `DbError`; detect it via `is_closed()` and derive the
/// connection-failure state (`08006`) so classification treats it as a network
/// error and failover can react.
pub fn pg_driver_error(err: tokio_postgres::Error) -> DriverError {
    let info = err
        .as_db_error()
        .map(|db_err| ErrorInfo {
            sql_state: Some(db_err.code().code().to_string()),
            error_code: None,
        })
        .or_else(|| {
            err.is_closed().then(|| ErrorInfo {
                sql_state: Some(sql_state::CONNECTION_FAILURE.to_string()),
                error_code: None,
            })
        })
        .unwrap_or_default();
    DriverError::new(err, info)
}

/// Convert a tokio_postgres::Error directly into a PluginError with extracted ErrorInfo.
/// Convenience helper combining `pg_driver_error` + `PluginError::from`.
pub fn pg_plugin_error(err: tokio_postgres::Error) -> PluginError {
    PluginError::from(pg_driver_error(err))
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
                ProbeOutcome::Failure => Err(pg_driver_error(e)),
            },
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
        sql: &str,
        instance_host_pattern: &str,
        default_port: u16,
    ) -> Result<Vec<HostSpec>, DriverError> {
        let rows = self.client.query(sql, &[]).await.map_err(pg_driver_error)?;
        let mut hosts = Vec::with_capacity(rows.len());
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
            let weight = (replica_lag.round() as i64) * 100 + (cpu_utilization.round() as i64);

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
        // Create a non-database error (connection refused style)
        let err = tokio_postgres::Error::__private_api_timeout();
        let driver_err = pg_driver_error(err);
        assert_eq!(driver_err.info, ErrorInfo::default());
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
    // pg_plugin_error — wraps into PluginError::Driver
    // =========================================================================

    #[rstest]
    fn pg_plugin_error_returns_driver_variant() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_plugin_error(err);
        assert!(matches!(plugin_err, PluginError::Driver(_)));
    }

    #[rstest]
    fn pg_plugin_error_preserves_source() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_plugin_error(err);
        match plugin_err {
            PluginError::Driver(de) => {
                let source = de.source.downcast::<tokio_postgres::Error>().unwrap();
                // Verify it's a valid error
                assert!(!format!("{}", source).is_empty());
            }
            other => panic!("expected Driver, got: {:?}", other),
        }
    }

    #[rstest]
    fn pg_plugin_error_default_error_info_for_non_db_error() {
        let err = tokio_postgres::Error::__private_api_timeout();
        let plugin_err = pg_plugin_error(err);
        assert_eq!(plugin_err.error_info(), &ErrorInfo::default());
    }
}
