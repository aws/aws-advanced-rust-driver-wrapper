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

//! RDS PostgreSQL dialect (non-Aurora).

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::{BlueGreenInfo, Dialect};
use crate::database_dialect::global_aurora_pg_dialect::GlobalAuroraPgDialect;
use crate::database_dialect::multi_az_cluster_pg_dialect::MultiAzClusterPgDialect;
use crate::driver_dialect::query_executor::{QueryExecutor, SqlValue};
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RdsPgDialect;

impl Dialect for RdsPgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        // Step 1: Check it's PostgreSQL
        if !executor.check_exists(PG_PROC_EXISTS_QUERY).await? {
            return Ok(false);
        }
        // Step 2: Check rds_tools extension exists but aurora_stat_utils does not
        match executor
            .query_rows(RDS_PG_EXTENSIONS_EXIST_QUERY)
            .await?
            .first()
        {
            Some(row) => {
                let rds_tools = row.first().and_then(SqlValue::as_bool).unwrap_or(false);
                let aurora_stat_utils = row.get(1).and_then(SqlValue::as_bool).unwrap_or(false);
                Ok(rds_tools && !aurora_stat_utils)
            }
            None => Ok(false),
        }
    }

    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(PG_HOST_ROLE_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Ok(executor.query_string_pair(RDS_PG_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[
            DatabaseDialect::MultiAzClusterPg(MultiAzClusterPgDialect),
            DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect),
            DatabaseDialect::AuroraPg(AuroraPgDialect),
        ]
    }

    fn host_alias_query(&self) -> &'static str {
        PG_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        PG_SERVER_VERSION_QUERY
    }

    fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        Some(BlueGreenInfo {
            status_exists_query: BG_RDS_PG_STATUS_EXISTS_QUERY,
            status_query: format!(
                "SELECT version, endpoint, port, status, role FROM rds_tools.show_topology('aws_rust_driver-{}')",
                env!("CARGO_PKG_VERSION")
            ),
        })
    }
}
