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

//! Base MySQL dialect (non-Aurora, non-RDS).

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::Dialect;
use crate::database_dialect::global_aurora_mysql_dialect::GlobalAuroraMysqlDialect;
use crate::database_dialect::multi_az_cluster_mysql_dialect::MultiAzClusterMysqlDialect;
use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
use crate::driver_dialect::query_executor::{QueryExecutor, SqlValue};
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MysqlDialect;

impl Dialect for MysqlDialect {
    async fn is_dialect(&self, executor: &mut dyn QueryExecutor) -> Result<bool, PluginError> {
        // `SHOW VARIABLES` returns `(Variable_name, Value)` rows; the value is column 1.
        let rows = executor.query_rows(MYSQL_VERSION_QUERY).await?;
        Ok(rows.iter().any(|row| {
            matches!(
                row.get(1),
                Some(SqlValue::Text(comment)) if comment.to_lowercase().contains("mysql")
            )
        }))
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
        Ok(executor.query_string_pair(MYSQL_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        3306
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[
            DatabaseDialect::GlobalAuroraMysql(GlobalAuroraMysqlDialect),
            DatabaseDialect::AuroraMysql(AuroraMysqlDialect),
            DatabaseDialect::MultiAzClusterMysql(MultiAzClusterMysqlDialect),
            DatabaseDialect::RdsMysql(RdsMysqlDialect),
        ]
    }

    fn host_alias_query(&self) -> &'static str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        MYSQL_VERSION_QUERY
    }
}
