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

//! Aurora PostgreSQL dialect.

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::{
    BlueGreenInfo, Dialect, HostListProviderType, TopologyInfo,
};
use crate::database_dialect::global_aurora_pg_dialect::GlobalAuroraPgDialect;
use crate::database_dialect::multi_az_cluster_pg_dialect::MultiAzClusterPgDialect;
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AuroraPgDialect;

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
        Ok(executor.check_exists(AURORA_TOPOLOGY_EXISTS_QUERY).await?)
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
        Ok(executor.query_string_pair(AURORA_PG_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[
            DatabaseDialect::GlobalAuroraPg(GlobalAuroraPgDialect),
            DatabaseDialect::MultiAzClusterPg(MultiAzClusterPgDialect),
            DatabaseDialect::RdsPg(RdsPgDialect),
        ]
    }

    fn host_alias_query(&self) -> &'static str {
        PG_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        PG_SERVER_VERSION_QUERY
    }

    fn supports_topology(&self) -> bool {
        true
    }

    fn topology_info(&self) -> Option<TopologyInfo> {
        Some(TopologyInfo {
            topology_query: AURORA_PG_TOPOLOGY_QUERY,
            writer_id_query: AURORA_PG_WRITER_ID_QUERY,
        })
    }

    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::Rds
    }

    fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        Some(BlueGreenInfo {
            status_exists_query: BG_AURORA_PG_STATUS_EXISTS_QUERY,
            status_query: format!(
                "SELECT version, endpoint, port, status, role FROM pg_catalog.get_blue_green_fast_switchover_metadata('aws_rust_driver-{}')",
                env!("CARGO_PKG_VERSION")
            ),
        })
    }
}
