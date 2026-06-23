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

//! SqlxPgQueryExecutor — zero-cost QueryExecutor wrapping a `&mut sqlx::postgres::PgConnection`.
//!
//! Implements all 6 QueryExecutor methods by delegating to the sqlx connection
//! and parsing native `PgRow` types into the generic return types.

use async_trait::async_trait;
use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_advanced_rust_driver_wrapper_core::driver_dialect::query_executor::QueryExecutor;
use aws_advanced_rust_driver_wrapper_core::host_info::{HostRole, HostSpec, HostSpecBuilder};
use jiff::Timestamp;
use sqlx::Row;
use sqlx::postgres::PgConnection;

/// Zero-cost QueryExecutor wrapping a `sqlx::postgres::PgConnection` reference.
///
/// Creating this struct is free — it's just a reference wrapper with no heap allocation.
/// Each method delegates to the underlying connection and parses the native `PgRow` type.
pub struct SqlxPgQueryExecutor<'a> {
    conn: &'a mut PgConnection,
}

impl<'a> SqlxPgQueryExecutor<'a> {
    /// Create a new executor wrapping the given connection reference.
    pub fn new(conn: &'a mut PgConnection) -> Self {
        Self { conn }
    }
}

#[async_trait]
impl QueryExecutor for SqlxPgQueryExecutor<'_> {
    async fn check_exists(&mut self, sql: &str) -> Result<bool, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        Ok(!rows.is_empty())
    }

    async fn query_bool(&mut self, sql: &str) -> Result<Option<bool>, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        match rows.first() {
            Some(row) => Ok(Some(
                row.try_get::<bool, _>(0).map_err(PluginError::driver)?,
            )),
            None => Ok(None),
        }
    }

    async fn query_int(&mut self, sql: &str) -> Result<Option<i64>, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        match rows.first() {
            Some(row) => Ok(Some(row.try_get::<i64, _>(0).map_err(PluginError::driver)?)),
            None => Ok(None),
        }
    }

    async fn query_string(&mut self, sql: &str) -> Result<Option<String>, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        match rows.first() {
            Some(row) => Ok(row
                .try_get::<Option<String>, _>(0)
                .map_err(PluginError::driver)?),
            None => Ok(None),
        }
    }

    async fn query_string_pair(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String)>, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        match rows.first() {
            Some(row) => {
                let col0: String = row.try_get(0).map_err(PluginError::driver)?;
                let col1: String = row.try_get(1).map_err(PluginError::driver)?;
                Ok(Some((col0, col1)))
            }
            None => Ok(None),
        }
    }

    async fn query_topology(
        &mut self,
        sql: &str,
        instance_host_pattern: &str,
        default_port: u16,
    ) -> Result<Vec<HostSpec>, PluginError> {
        let rows = sqlx::query(sql)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(PluginError::driver)?;
        let mut hosts = Vec::with_capacity(rows.len());
        for row in rows {
            let server_id: String = row.try_get(0).map_err(PluginError::driver)?;
            let is_writer: bool = row.try_get(1).map_err(PluginError::driver)?;
            let cpu_utilization: f64 = row.try_get(2).map_err(PluginError::driver)?;
            let replica_lag: f64 = row.try_get(3).map_err(PluginError::driver)?;
            let last_update_time: Timestamp = row
                .try_get::<time::OffsetDateTime, _>(4)
                .ok()
                .and_then(|odt| Timestamp::new(odt.unix_timestamp(), odt.nanosecond() as i32).ok())
                .unwrap_or_else(Timestamp::now);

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
