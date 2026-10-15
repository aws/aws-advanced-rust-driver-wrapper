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

//! Global Aurora PostgreSQL dialect — Aurora PostgreSQL backed by a multi-region
//! Aurora Global Database.

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::{
    self, BlueGreenInfo, Dialect, GlobalTopologyInfo, HostListProviderType,
};
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GlobalAuroraPgDialect;

impl Dialect for GlobalAuroraPgDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        // Step 1: Check aurora_stat_utils extension. This query is PostgreSQL-only and the
        // global dialect is probed ahead of every MySQL candidate, so a server that cannot
        // parse it must read as "not a global PostgreSQL database" rather than a failure.
        if dialect_trait::probe_bool(executor, AURORA_UTILS_EXIST_QUERY).await? != Some(true) {
            return Ok(false);
        }
        // Step 2: Check both global status functions exist
        if !executor
            .check_exists(GLOBAL_AURORA_PG_STATUS_EXISTS_QUERY)
            .await?
        {
            return Ok(false);
        }
        if !executor
            .check_exists(GLOBAL_AURORA_PG_INSTANCE_STATUS_EXISTS_QUERY)
            .await?
        {
            return Ok(false);
        }
        // Step 3: A global-capable cluster is only a global database once it spans
        // more than one region.
        let region_count =
            dialect_trait::probe_int(executor, GLOBAL_AURORA_PG_REGION_COUNT_QUERY).await?;
        Ok(region_count.is_some_and(|count| count > 1))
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

    /// Terminal: there is no more specific PostgreSQL dialect to upgrade to.
    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[]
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

    // `topology_info` is deliberately left at its `None` default. Answering it hands the
    // caller the regional topology parser, and the cross-region query has a different
    // column set — the region would be read where the regional parser expects a number.
    // Callers able to read the cross-region view go through `global_topology_info`.

    /// The writer-id query is the regional one, which resolves correctly against any
    /// global cluster member.
    fn global_topology_info(&self) -> Option<GlobalTopologyInfo> {
        Some(GlobalTopologyInfo {
            topology_query: GLOBAL_AURORA_PG_TOPOLOGY_QUERY,
            writer_id_query: AURORA_PG_WRITER_ID_QUERY,
        })
    }

    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::GlobalAurora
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
