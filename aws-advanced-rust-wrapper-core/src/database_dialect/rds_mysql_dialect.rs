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

//! RDS MySQL dialect implementation (non-Aurora).

use async_trait::async_trait;

use crate::database_dialect::dialect::{
    Dialect, MYSQL_HOST_ALIAS_QUERY, MYSQL_IS_READER_QUERY, MYSQL_VERSION_QUERY,
};
use crate::database_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

// ─── RDS MySQL Constants ─────────────────────────────────────────────────────

const RDS_MYSQL_VERSION_CHECK_QUERY: &str = "SHOW VARIABLES LIKE 'version_comment'";
const RDS_MYSQL_REPORT_HOST_QUERY: &str = "SHOW VARIABLES LIKE 'report_host'";
const RDS_MYSQL_HOST_ID_QUERY: &str =
    "SELECT id, SUBSTRING_INDEX(endpoint, '.', 1) FROM mysql.rds_topology WHERE id = @@server_id";

// ─── RdsMysqlDialect ─────────────────────────────────────────────────────────

/// RDS MySQL dialect (non-Aurora).
#[derive(Debug, Default, Clone)]
pub struct RdsMysqlDialect;

#[async_trait]
impl Dialect for RdsMysqlDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        // Step 1: Check version_comment equals "Source distribution"
        match executor.query_string(RDS_MYSQL_VERSION_CHECK_QUERY).await? {
            Some(version) => {
                if !version.eq_ignore_ascii_case("Source distribution") {
                    return Ok(false);
                }
            }
            None => return Ok(false),
        }
        // Step 2: Check report_host is empty/null
        match executor.query_string(RDS_MYSQL_REPORT_HOST_QUERY).await? {
            Some(report_host) => Ok(report_host.is_empty()),
            None => Ok(true),
        }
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
        executor.query_string_pair(RDS_MYSQL_HOST_ID_QUERY).await
    }

    fn get_default_port(&self) -> u16 {
        3306
    }

    fn get_dialect_update_candidates(&self) -> &[&str] {
        &["aurora_mysql", "rds_multi_az_mysql_cluster"]
    }

    fn get_host_alias_query(&self) -> &str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn get_server_version_query(&self) -> &str {
        MYSQL_VERSION_QUERY
    }
}
