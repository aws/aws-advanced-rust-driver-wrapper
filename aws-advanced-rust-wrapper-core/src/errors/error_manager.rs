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

//! Error manager — delegates error classification to the appropriate dialect handler.
//!
//! Implemented as free functions following the project convention for stateless utilities.
//! Uses `DatabaseDialect` enum dispatch — no heap allocation, no vtable.
//! Adding a new dialect handler requires only a new match arm.

use crate::database_dialect::DatabaseDialect;
use crate::errors::error_handler::{ErrorCategory, ErrorHandler};
use crate::errors::multi_az_pg_error_handler::MultiAzPgErrorHandler;
use crate::errors::mysql_error_handler::MySqlErrorHandler;
use crate::errors::pg_error_handler::PgErrorHandler;

/// Classify a SQL state code (+ optional error code) into an [`ErrorCategory`]
/// using the dialect-appropriate error handler.
pub fn classify(
    dialect: DatabaseDialect,
    sql_state: &str,
    error_code: Option<u32>,
) -> ErrorCategory {
    handler_for(dialect).classify(sql_state, error_code)
}

/// Whether the SQL state is a network error for the dialect, even if it is also
/// in another category.
pub fn is_network_error(
    dialect: DatabaseDialect,
    sql_state: &str,
    error_code: Option<u32>,
) -> bool {
    handler_for(dialect).is_network_error(sql_state, error_code)
}

/// Whether the SQL state is a login error for the dialect, even if it is also
/// in another category.
pub fn is_login_error(dialect: DatabaseDialect, sql_state: &str, error_code: Option<u32>) -> bool {
    handler_for(dialect).is_login_error(sql_state, error_code)
}

/// Whether the SQL state (+ error code on MySQL) is a read-only error for the dialect.
pub fn is_read_only_error(
    dialect: DatabaseDialect,
    sql_state: &str,
    error_code: Option<u32>,
) -> bool {
    handler_for(dialect).is_read_only_error(sql_state, error_code)
}

/// Route a dialect to its corresponding error handler.
fn handler_for(dialect: DatabaseDialect) -> &'static dyn ErrorHandler {
    match dialect {
        DatabaseDialect::Pg(_)
        | DatabaseDialect::AuroraPg(_)
        | DatabaseDialect::GlobalAuroraPg(_)
        | DatabaseDialect::RdsPg(_) => &PgErrorHandler,
        DatabaseDialect::MultiAzClusterPg(_) => &MultiAzPgErrorHandler,
        DatabaseDialect::Mysql(_)
        | DatabaseDialect::AuroraMysql(_)
        | DatabaseDialect::GlobalAuroraMysql(_)
        | DatabaseDialect::MultiAzClusterMysql(_)
        | DatabaseDialect::RdsMysql(_) => &MySqlErrorHandler,
        DatabaseDialect::Unknown => &PgErrorHandler, // TODO: proper handler for unknown dialect
    }
}

#[cfg(test)]
mod tests {
    use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
    use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
    use crate::database_dialect::dialect::DatabaseDialect;
    use crate::database_dialect::multi_az_cluster_pg_dialect::MultiAzClusterPgDialect;
    use crate::database_dialect::mysql_dialect::MysqlDialect;
    use crate::database_dialect::pg_dialect::PgDialect;
    use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
    use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
    use crate::errors::error_handler::ErrorCategory;
    use crate::errors::error_manager;
    use rstest::rstest;

    // ─── Pg variants route to PgErrorHandler behavior ────────────────────────────

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_network_errors(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::Network
        );
        assert_eq!(
            error_manager::classify(dialect, "57P01", None),
            ErrorCategory::Network
        );
        // "08004" is login, not network for Pg
        assert_eq!(
            error_manager::classify(dialect, "08004", None),
            ErrorCategory::Login
        );
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_login_errors(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            error_manager::classify(dialect, "28P01", None),
            ErrorCategory::Login
        );
        assert_eq!(
            error_manager::classify(dialect, "28000", None),
            ErrorCategory::Login
        );
        assert_eq!(
            error_manager::classify(dialect, "08004", None),
            ErrorCategory::Login
        );
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_read_only(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            error_manager::classify(dialect, "25006", None),
            ErrorCategory::ReadOnly
        );
        assert_eq!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::Network
        );
    }

    // ─── MySQL variants route to MySqlErrorHandler behavior ──────────────────────

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_classify_network_errors(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::Network
        );
        assert_eq!(
            error_manager::classify(dialect, "08S01", None),
            ErrorCategory::Network
        );
        // "08004" is neither network nor login for MySQL
        assert_eq!(
            error_manager::classify(dialect, "08004", None),
            ErrorCategory::None
        );
        // "57P01" is Pg-only, not MySQL
        assert_eq!(
            error_manager::classify(dialect, "57P01", None),
            ErrorCategory::None
        );
    }

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_classify_login_errors(#[case] dialect: DatabaseDialect) {
        assert_eq!(
            error_manager::classify(dialect, "28000", None),
            ErrorCategory::Login
        );
        // "28P01" is Pg-only
        assert_eq!(
            error_manager::classify(dialect, "28P01", None),
            ErrorCategory::None
        );
    }

    // ─── MySQL read-only with error_code via error_manager ───────────────────────

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_read_only_with_error_code(#[case] dialect: DatabaseDialect) {
        // HY000 + 1290 → read-only
        assert_eq!(
            error_manager::classify(dialect, "HY000", Some(1290)),
            ErrorCategory::ReadOnly
        );
        // HY000 + 1836 → read-only
        assert_eq!(
            error_manager::classify(dialect, "HY000", Some(1836)),
            ErrorCategory::ReadOnly
        );
        // HY000 + other code → none
        assert_eq!(
            error_manager::classify(dialect, "HY000", Some(999)),
            ErrorCategory::None
        );
        // HY000 + no code → none
        assert_eq!(
            error_manager::classify(dialect, "HY000", None),
            ErrorCategory::None
        );
        // Wrong state with valid code → network (08001 prefix match)
        assert_eq!(
            error_manager::classify(dialect, "08001", Some(1290)),
            ErrorCategory::Network
        );
    }

    // ─── Predicates route to the dialect's handler ─────────────────────────────

    /// "08004" is both network and login on PostgreSQL, and neither on MySQL.
    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect), true, true)]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect), true, true)]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect), true, true)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), false, false)]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect), false, false)]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect), false, false)]
    fn connection_rejected_predicates(
        #[case] dialect: DatabaseDialect,
        #[case] network: bool,
        #[case] login: bool,
    ) {
        assert_eq!(
            error_manager::is_network_error(dialect, "08004", None),
            network
        );
        assert_eq!(error_manager::is_login_error(dialect, "08004", None), login);
        assert!(!error_manager::is_read_only_error(dialect, "08004", None));
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect), "25006", None)]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect), "HY000", Some(1290))]
    fn read_only_predicate(
        #[case] dialect: DatabaseDialect,
        #[case] sql_state: &str,
        #[case] error_code: Option<u32>,
    ) {
        assert!(error_manager::is_read_only_error(
            dialect, sql_state, error_code
        ));
        assert!(!error_manager::is_network_error(
            dialect, sql_state, error_code
        ));
        assert!(!error_manager::is_login_error(
            dialect, sql_state, error_code
        ));
    }

    // ─── Multi-AZ PostgreSQL routes to its own handler ────────────────────────

    #[rstest]
    #[case::access_denied_during_reboot("28000", ErrorCategory::Network)]
    #[case::internal_error("XX000", ErrorCategory::Network)]
    #[case::connection_rejected("08004", ErrorCategory::Network)]
    #[case::invalid_password("28P01", ErrorCategory::Login)]
    fn multi_az_pg_dialect_uses_its_handler(
        #[case] sql_state: &str,
        #[case] expected: ErrorCategory,
    ) {
        let dialect = DatabaseDialect::MultiAzClusterPg(MultiAzClusterPgDialect);
        assert_eq!(error_manager::classify(dialect, sql_state, None), expected);
    }

    // ─── Direct classify usage ─────────────────────────────────────────────────

    #[test]
    fn classify_pg_network() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        assert_eq!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::Network
        );
        assert_ne!(
            error_manager::classify(dialect, "08004", None),
            ErrorCategory::Network
        );
    }

    #[test]
    fn classify_pg_login() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        assert_eq!(
            error_manager::classify(dialect, "08004", None),
            ErrorCategory::Login
        );
        assert_ne!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::Login
        );
    }

    #[test]
    fn classify_pg_read_only() {
        let dialect = DatabaseDialect::Pg(PgDialect);
        assert_eq!(
            error_manager::classify(dialect, "25006", None),
            ErrorCategory::ReadOnly
        );
        assert_ne!(
            error_manager::classify(dialect, "08001", None),
            ErrorCategory::ReadOnly
        );
    }
}
