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

//! Aurora MySQL dialect implementation.

use async_trait::async_trait;

use crate::database_dialect::dialect::{
    Dialect, TopologyDialect, MYSQL_HOST_ALIAS_QUERY, MYSQL_IS_READER_QUERY, MYSQL_VERSION_QUERY,
};
use crate::database_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

// ─── Aurora MySQL Constants ──────────────────────────────────────────────────

const AURORA_MYSQL_VERSION_EXISTS_QUERY: &str = "SHOW VARIABLES LIKE 'aurora_version'";
const AURORA_MYSQL_HOST_ID_QUERY: &str =
    "SELECT @@aurora_server_id, @@aurora_server_id";
const AURORA_MYSQL_TOPOLOGY_QUERY: &str =
    "SELECT SERVER_ID, \
     CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
     CPU, COALESCE(REPLICA_LAG_IN_MSEC, 0), LAST_UPDATE_TIMESTAMP \
     FROM information_schema.replica_host_status";
const AURORA_MYSQL_WRITER_ID_QUERY: &str =
    "SELECT SERVER_ID FROM information_schema.replica_host_status \
     WHERE SESSION_ID = 'MASTER_SESSION_ID'";

// ─── AuroraMysqlDialect ──────────────────────────────────────────────────────

/// Aurora MySQL dialect.
#[derive(Debug, Default, Clone)]
pub struct AuroraMysqlDialect;

#[async_trait]
impl Dialect for AuroraMysqlDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        executor.check_exists(AURORA_MYSQL_VERSION_EXISTS_QUERY).await
    }

    async fn get_host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(MYSQL_IS_READER_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn get_host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        executor.query_string_pair(AURORA_MYSQL_HOST_ID_QUERY).await
    }

    fn get_default_port(&self) -> u16 {
        3306
    }

    fn get_dialect_update_candidates(&self) -> &[&str] {
        &[]
    }

    fn get_host_alias_query(&self) -> &str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn get_server_version_query(&self) -> &str {
        MYSQL_VERSION_QUERY
    }
}

#[async_trait]
impl TopologyDialect for AuroraMysqlDialect {
    fn topology_query(&self) -> &str {
        AURORA_MYSQL_TOPOLOGY_QUERY
    }

    fn writer_id_query(&self) -> &str {
        AURORA_MYSQL_WRITER_ID_QUERY
    }
}
