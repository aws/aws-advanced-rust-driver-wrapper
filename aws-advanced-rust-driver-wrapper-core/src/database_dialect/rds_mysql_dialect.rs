use crate::database_dialect::DatabaseDialect;
use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
use crate::database_dialect::constants::*;
use crate::database_dialect::dialect_trait::Dialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::HostRole;
use crate::exceptions::plugin_error::PluginError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RdsMysqlDialect;

impl Dialect for RdsMysqlDialect {
    async fn is_dialect(&self, executor: &mut impl QueryExecutor) -> Result<bool, PluginError> {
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

    async fn host_role(&self, executor: &mut impl QueryExecutor) -> Result<HostRole, PluginError> {
        match executor.query_bool(MYSQL_IS_READER_QUERY).await? {
            Some(true) => Ok(HostRole::Reader),
            Some(false) => Ok(HostRole::Writer),
            None => Err("Host role query returned no rows".into()),
        }
    }

    async fn host_id(
        &self,
        executor: &mut impl QueryExecutor,
    ) -> Result<Option<(String, String)>, PluginError> {
        Ok(executor.query_string_pair(RDS_MYSQL_HOST_ID_QUERY).await?)
    }

    fn default_port(&self) -> u16 {
        3306
    }

    fn dialect_update_candidates(&self) -> &'static [DatabaseDialect] {
        &[DatabaseDialect::AuroraMysql(AuroraMysqlDialect)]
    }

    fn host_alias_query(&self) -> &'static str {
        MYSQL_HOST_ALIAS_QUERY
    }

    fn server_version_query(&self) -> &'static str {
        MYSQL_VERSION_QUERY
    }
}
