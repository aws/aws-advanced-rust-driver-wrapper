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

//! Unknown dialect — placeholder for unidentified database engines.
//!
//! Used when the initial connection URL does not match any known pattern.
//! All candidate dialects are tried during confirmation; if none matches,
//! the dialect remains Unknown and confirmation fails with an error.

use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
use crate::database_dialect::dialect_trait::{Dialect, HostListProviderType};
use crate::database_dialect::mysql_dialect::MysqlDialect;
use crate::database_dialect::pg_dialect::PgDialect;
use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::plugins::PluginError;

/// Placeholder dialect for unidentified database engines.
///
/// `is_dialect()` always returns `false` — this is never a valid match.
/// `dialect_update_candidates()` returns all known dialects so confirmation tries everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UnknownDialect;

impl Dialect for UnknownDialect {
    async fn is_dialect(&self, _executor: &mut impl QueryExecutor) -> Result<bool, PluginError> {
        Ok(false)
    }

    async fn host_role(
        &self,
        _executor: &mut impl QueryExecutor,
    ) -> Result<HostRole, PluginError> {
        Err(PluginError::Configuration(
            "Cannot determine host role: dialect has not been confirmed".to_string(),
        ))
    }

    async fn host_id(
        &self,
        _executor: &mut impl QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Err(PluginError::Configuration(
            "Cannot determine host ID: dialect has not been confirmed".to_string(),
        ))
    }

    fn default_port(&self) -> u16 {
        0
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[
            DatabaseDialect::AuroraPg(AuroraPgDialect),
            DatabaseDialect::RdsPg(RdsPgDialect),
            DatabaseDialect::Pg(PgDialect),
            DatabaseDialect::AuroraMysql(AuroraMysqlDialect),
            DatabaseDialect::RdsMysql(RdsMysqlDialect),
            DatabaseDialect::Mysql(MysqlDialect),
        ]
    }

    fn host_alias_query(&self) -> &'static str {
        ""
    }

    fn server_version_query(&self) -> &'static str {
        ""
    }

    fn host_list_provider_type(&self) -> HostListProviderType {
        HostListProviderType::ConnectionString
    }
}
