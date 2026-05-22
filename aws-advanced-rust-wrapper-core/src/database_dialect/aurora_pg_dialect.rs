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

//! Aurora PostgreSQL dialect implementation.

use async_trait::async_trait;

use crate::database_dialect::dialect::{
    Dialect, TopologyDialect, PG_HOST_ALIAS_QUERY, PG_HOST_ROLE_QUERY, PG_PROC_EXISTS_QUERY,
    PG_SERVER_VERSION_QUERY,
};
use crate::database_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

// ─── Aurora PG Constants ─────────────────────────────────────────────────────

const AURORA_UTILS_EXIST_QUERY: &str =
    "SELECT (setting LIKE '%aurora_stat_utils%') AS aurora_stat_utils \
     FROM pg_catalog.pg_settings \
     WHERE name = 'rds.extensions'";
const AURORA_TOPOLOGY_EXISTS_QUERY: &str =
    "SELECT 1 FROM pg_catalog.aurora_replica_status() LIMIT 1";
const AURORA_PG_HOST_ID_QUERY: &str =
    "SELECT pg_catalog.aurora_db_instance_identifier(), \
     pg_catalog.aurora_db_instance_identifier()";
pub(crate) const AURORA_PG_TOPOLOGY_QUERY: &str =
    "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CPU, COALESCE(REPLICA_LAG_IN_MSEC, 0), LAST_UPDATE_TIMESTAMP \
     FROM pg_catalog.aurora_replica_status() \
     WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300 \
        OR SESSION_ID = 'MASTER_SESSION_ID' \
        OR LAST_UPDATE_TIMESTAMP IS NULL";
const AURORA_PG_WRITER_ID_QUERY: &str =
    "SELECT SERVER_ID FROM pg_catalog.aurora_replica_status() \
     WHERE SESSION_ID = 'MASTER_SESSION_ID' \
     AND SERVER_ID = pg_catalog.aurora_db_instance_identifier()";

// ─── AuroraPgDialect ─────────────────────────────────────────────────────────

/// Aurora PostgreSQL dialect.
#[derive(Debug, Default, Clone)]
pub struct AuroraPgDialect;

#[async_trait]
impl Dialect for AuroraPgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        // Step 1: Check it's PostgreSQL
        if !executor.check_exists(PG_PROC_EXISTS_QUERY).await? {
            return Ok(false);
        }
        // Step 2: Check aurora_stat_utils extension
        let has_aurora_utils = executor.query_bool(AURORA_UTILS_EXIST_QUERY).await?;
        if has_aurora_utils != Some(true) {
            return Ok(false);
        }
        // Step 3: Check topology function exists
        executor.check_exists(AURORA_TOPOLOGY_EXISTS_QUERY).await
    }

    async fn get_host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(PG_HOST_ROLE_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn get_host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        executor.query_string_pair(AURORA_PG_HOST_ID_QUERY).await
    }

    fn get_default_port(&self) -> u16 {
        5432
    }

    fn get_dialect_update_candidates(&self) -> &[&str] {
        &["aurora_pg", "rds_multi_az_pg_cluster", "rds_pg"]
    }

    fn get_host_alias_query(&self) -> &str {
        PG_HOST_ALIAS_QUERY
    }

    fn get_server_version_query(&self) -> &str {
        PG_SERVER_VERSION_QUERY
    }
}

#[async_trait]
impl TopologyDialect for AuroraPgDialect {
    fn topology_query(&self) -> &str {
        AURORA_PG_TOPOLOGY_QUERY
    }

    fn writer_id_query(&self) -> &str {
        AURORA_PG_WRITER_ID_QUERY
    }
}
