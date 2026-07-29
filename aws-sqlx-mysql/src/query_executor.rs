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
use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::{
    QueryExecutor, SqlValue,
};
use aws_advanced_rust_driver_wrapper_core::host_info::{HostRole, HostSpec};
use aws_advanced_rust_driver_wrapper_core::{DriverError, ErrorInfo, HostSpecBuilder, PluginError};
use jiff::Timestamp;
use sqlx::Row;
use sqlx::mysql::{MySqlConnection, MySqlRow};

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

/// Convert a sqlx::Error into a DriverError with extracted ErrorInfo.
pub fn sqlx_driver_error(err: sqlx::Error) -> DriverError {
    let info = err
        .as_database_error()
        .and_then(|db_err| db_err.code())
        .map(|code| ErrorInfo {
            sql_state: Some(code.into_owned()),
            error_code: None,
        })
        .unwrap_or_default();
    DriverError::new(err, info)
}

/// Convert a sqlx::Error directly into a PluginError with extracted ErrorInfo.
/// Convenience helper combining `sqlx_driver_error` + `PluginError::from`.
pub fn sqlx_plugin_error(err: sqlx::Error) -> PluginError {
    PluginError::from(sqlx_driver_error(err))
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
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        Ok(!rows.is_empty())
    }

    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, DriverError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<bool, _>(0).map_err(sqlx_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, DriverError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<i64, _>(0).map_err(sqlx_driver_error)?)),
            None => Ok(None),
        }
    }

    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, DriverError> {
        let rows = sqlx::query(sql)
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
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        match rows.first() {
            Some(row) => {
                let col0: String = row.try_get(0).map_err(sqlx_driver_error)?;
                let col1: String = row.try_get(1).map_err(sqlx_driver_error)?;
                Ok(Some((col0, col1)))
            }
            None => Ok(None),
        }
    }

    async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<SqlValue>>, DriverError> {
        let rows = sqlx::query(sql)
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
        sql: &str,
        instance_host_pattern: &str,
        default_port: u16,
    ) -> Result<Vec<HostSpec>, DriverError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(sqlx_driver_error)?;
        let mut hosts = Vec::with_capacity(rows.len());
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
                .try_get::<String, _>(4)
                .ok()
                .and_then(|s| {
                    // Aurora topology timestamps are UTC, so interpret as UTC explicitly.
                    let dt: jiff::civil::DateTime = s.parse().ok()?;
                    dt.to_zoned(jiff::tz::TimeZone::UTC)
                        .ok()
                        .map(|z| z.timestamp())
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
