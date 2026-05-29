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

use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::{Dialect, TopologyDialect};
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AuroraPgDialect;

impl Dialect for AuroraPgDialect {
    async fn is_dialect(&self, executor: &mut impl QueryExecutor) -> Result<bool, PluginError> {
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

    async fn host_role(&self, executor: &mut impl QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(PG_HOST_ROLE_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        executor.query_string_pair(AURORA_PG_HOST_ID_QUERY).await
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[DatabaseDialect::RdsPg(RdsPgDialect)]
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

    fn topology_dialect(&self) -> Option<Box<dyn TopologyDialect>> {
        Some(Box::new(AuroraPgDialect))
    }
}

impl TopologyDialect for AuroraPgDialect {
    fn topology_query(&self) -> &'static str {
        AURORA_PG_TOPOLOGY_QUERY
    }

    fn writer_id_query(&self) -> &'static str {
        AURORA_PG_WRITER_ID_QUERY
    }
}
