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

//! Base PostgreSQL dialect implementation (non-Aurora, non-RDS).

use async_trait::async_trait;

use crate::database_dialect::dialect::{
    Dialect, PG_HOST_ALIAS_QUERY, PG_HOST_ID_QUERY, PG_HOST_ROLE_QUERY, PG_PROC_EXISTS_QUERY,
    PG_SERVER_VERSION_QUERY,
};
use crate::database_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

// ─── PgDialect ───────────────────────────────────────────────────────────────

/// Base PostgreSQL dialect (non-Aurora, non-RDS).
#[derive(Debug, Default, Clone)]
pub struct PgDialect;

#[async_trait]
impl Dialect for PgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        executor.check_exists(PG_PROC_EXISTS_QUERY).await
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
        executor.query_string_pair(PG_HOST_ID_QUERY).await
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
