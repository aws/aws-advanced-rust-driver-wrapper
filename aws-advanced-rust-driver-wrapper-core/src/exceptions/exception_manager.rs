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

//! ExceptionManager — delegates error classification to the appropriate dialect handler.
//!
//! Implemented as free functions following the project convention for stateless utilities.
//! Uses `DatabaseDialect` enum dispatch — no heap allocation, no vtable.
//! Adding a new dialect handler requires only a new match arm.

use crate::database_dialect::DatabaseDialect;
use crate::exceptions::exception_handler::ExceptionHandler;
use crate::exceptions::mysql_exception_handler::MySQLExceptionHandler;
use crate::exceptions::pg_exception_handler::PgExceptionHandler;

/// Classify whether a SQL state code represents a network error
/// using the dialect-appropriate exception handler.
pub fn is_network_error(dialect: DatabaseDialect, sql_state: &str) -> bool {
    handler_for(dialect).is_network_error(sql_state)
}

/// Classify whether a SQL state code represents a login error
/// using the dialect-appropriate exception handler.
pub fn is_login_error(dialect: DatabaseDialect, sql_state: &str) -> bool {
    handler_for(dialect).is_login_error(sql_state)
}

/// Classify whether a SQL state code (+ optional error code) represents a
/// read-only connection error using the dialect-appropriate exception handler.
///
/// For MySQL, the `error_code` is required for accurate classification.
/// For PostgreSQL, only the SQL state is needed (error_code is ignored).
pub fn is_read_only_connection_error(
    dialect: DatabaseDialect,
    sql_state: &str,
    error_code: Option<u32>,
) -> bool {
    match dialect {
        DatabaseDialect::Mysql(_)
        | DatabaseDialect::AuroraMysql(_)
        | DatabaseDialect::RdsMysql(_) => {
            MySQLExceptionHandler.is_read_only_connection_error_with_code(sql_state, error_code)
        }
        _ => handler_for(dialect).is_read_only_connection_error(sql_state),
    }
}

/// Route a dialect to its corresponding exception handler.
fn handler_for(dialect: DatabaseDialect) -> &'static dyn ExceptionHandler {
    match dialect {
        DatabaseDialect::Pg(_) | DatabaseDialect::AuroraPg(_) | DatabaseDialect::RdsPg(_) => {
            &PgExceptionHandler
        }
        DatabaseDialect::Mysql(_)
        | DatabaseDialect::AuroraMysql(_)
        | DatabaseDialect::RdsMysql(_) => &MySQLExceptionHandler,
    }
}

#[cfg(test)]
mod tests {
    use crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect;
    use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
    use crate::database_dialect::dialect::DatabaseDialect;
    use crate::database_dialect::mysql_dialect::MysqlDialect;
    use crate::database_dialect::pg_dialect::PgDialect;
    use crate::database_dialect::rds_mysql_dialect::RdsMysqlDialect;
    use crate::database_dialect::rds_pg_dialect::RdsPgDialect;
    use crate::exceptions::exception_manager;
    use rstest::rstest;

    // ─── Pg variants route to PgExceptionHandler behavior ────────────────────────

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_network_errors(#[case] dialect: DatabaseDialect) {
        // "08001" is a Pg network error
        assert!(exception_manager::is_network_error(dialect, "08001"));
        // "57P01" is a Pg network error (admin shutdown)
        assert!(exception_manager::is_network_error(dialect, "57P01"));
        // "08004" is login, not network for Pg
        assert!(!exception_manager::is_network_error(dialect, "08004"));
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_login_errors(#[case] dialect: DatabaseDialect) {
        assert!(exception_manager::is_login_error(dialect, "28P01"));
        assert!(exception_manager::is_login_error(dialect, "28000"));
        assert!(exception_manager::is_login_error(dialect, "08004"));
    }

    #[rstest]
    #[case::pg(DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg(DatabaseDialect::AuroraPg(AuroraPgDialect))]
    #[case::rds_pg(DatabaseDialect::RdsPg(RdsPgDialect))]
    fn pg_dialects_classify_read_only(#[case] dialect: DatabaseDialect) {
        assert!(exception_manager::is_read_only_connection_error(
            dialect, "25006", None
        ));
        assert!(!exception_manager::is_read_only_connection_error(
            dialect, "08001", None
        ));
    }

    // ─── MySQL variants route to MySQLExceptionHandler behavior ──────────────────

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_classify_network_errors(#[case] dialect: DatabaseDialect) {
        assert!(exception_manager::is_network_error(dialect, "08001"));
        assert!(exception_manager::is_network_error(dialect, "08S01"));
        // "08004" is excluded for MySQL
        assert!(!exception_manager::is_network_error(dialect, "08004"));
        // "57P01" is Pg-only, not MySQL
        assert!(!exception_manager::is_network_error(dialect, "57P01"));
    }

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_classify_login_errors(#[case] dialect: DatabaseDialect) {
        assert!(exception_manager::is_login_error(dialect, "28000"));
        // "28P01" is Pg-only
        assert!(!exception_manager::is_login_error(dialect, "28P01"));
    }

    // ─── MySQL read-only with error_code via ExceptionManager ────────────────────

    #[rstest]
    #[case::mysql(DatabaseDialect::Mysql(MysqlDialect))]
    #[case::aurora_mysql(DatabaseDialect::AuroraMysql(AuroraMysqlDialect))]
    #[case::rds_mysql(DatabaseDialect::RdsMysql(RdsMysqlDialect))]
    fn mysql_dialects_read_only_with_error_code(#[case] dialect: DatabaseDialect) {
        // HY000 + 1290 → read-only
        assert!(exception_manager::is_read_only_connection_error(
            dialect,
            "HY000",
            Some(1290)
        ));
        // HY000 + 1836 → read-only
        assert!(exception_manager::is_read_only_connection_error(
            dialect,
            "HY000",
            Some(1836)
        ));
        // HY000 + other code → not read-only
        assert!(!exception_manager::is_read_only_connection_error(
            dialect,
            "HY000",
            Some(999)
        ));
        // HY000 + no code → not read-only
        assert!(!exception_manager::is_read_only_connection_error(
            dialect, "HY000", None
        ));
        // Wrong state with valid code → not read-only
        assert!(!exception_manager::is_read_only_connection_error(
            dialect,
            "08001",
            Some(1290)
        ));
    }
}
