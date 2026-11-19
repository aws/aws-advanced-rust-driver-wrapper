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

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::{BlueGreenInfo, Dialect};
use crate::database_dialect::global_aurora_mysql_dialect::GlobalAuroraMysqlDialect;
use crate::database_dialect::multi_az_cluster_mysql_dialect::MultiAzClusterMysqlDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RdsMysqlDialect;

impl Dialect for RdsMysqlDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        match executor.query_string(RDS_MYSQL_VERSION_CHECK_QUERY).await? {
            Some(version) => {
                if !version.eq_ignore_ascii_case("Source distribution") {
                    return Ok(false);
                }
            }
            None => return Ok(false),
        }
        match executor.query_string(RDS_MYSQL_REPORT_HOST_QUERY).await? {
            Some(report_host) => Ok(report_host.is_empty()),
            None => Ok(true),
        }
    }

    async fn host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(MYSQL_IS_READER_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Ok(executor.query_string_pair(RDS_MYSQL_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        3306
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[
            DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
            DatabaseDialect::AuroraMysql(AuroraMysqlDialect),
            DatabaseDialect::MultiAzClusterMysql(MultiAzClusterMysqlDialect),
        ]
    }

    fn host_alias_query(&self) -> &'static str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        MYSQL_VERSION_QUERY
    }

    fn blue_green_info(&self) -> Option<BlueGreenInfo> {
        Some(BlueGreenInfo {
            status_exists_query: BG_MYSQL_STATUS_EXISTS_QUERY,
            status_query: BG_MYSQL_STATUS_QUERY.to_string(),
        })
    }
}
