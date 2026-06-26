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

//! PostgreSQL-specific error classification.
//!
//! Uses prefix matching for network errors and exact matching for login/read-only errors.
//! Login errors take priority over network errors when codes overlap (e.g., "08004").

use super::exception_handler::ExceptionHandler;
use super::sql_state;

/// PostgreSQL network error prefixes.
/// A SQL state starting with any of these is a network error
/// (unless it's an exact login code like "08004").
const NETWORK_PREFIXES: &[&str] = &[
    "08",    // connection exception class
    "57P01", // admin shutdown
    "57P02", // crash shutdown
    "57P03", // cannot connect now
    "58",    // system error class
    "99",    // unexpected error class
    "F0",    // configuration file error class
];

/// PostgreSQL login error codes (exact match).
const LOGIN_CODES: &[&str] = &[
    sql_state::CONNECTION_REJECTED, // "08004" — server rejected connection
    sql_state::INVALID_PASSWORD,    // "28P01"
    sql_state::INVALID_AUTHORIZATION, // "28000"
];

/// PostgreSQL-specific error classification.
#[derive(Debug, Default, Clone, Copy)]
pub struct PgExceptionHandler;

impl ExceptionHandler for PgExceptionHandler {
    fn is_network_error(&self, sql_state: &str) -> bool {
        if sql_state.is_empty() {
            return false;
        }
        // Login codes take priority — "08004" is login, not network.
        if LOGIN_CODES.contains(&sql_state) {
            return false;
        }
        NETWORK_PREFIXES
            .iter()
            .any(|prefix| sql_state.starts_with(prefix))
    }

    fn is_login_error(&self, sql_state: &str) -> bool {
        if sql_state.is_empty() {
            return false;
        }
        LOGIN_CODES.contains(&sql_state)
    }

    fn is_read_only_connection_error(&self, sql_state: &str) -> bool {
        sql_state == sql_state::READ_ONLY_SQL_TRANSACTION
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exceptions::exception_handler::ExceptionHandler;
    use rstest::rstest;

    // ─── PgExceptionHandler: Network errors ──────────────────────────────────────

    #[rstest]
    #[case::connection_exception("08000")]
    #[case::unable_to_connect("08001")]
    #[case::connection_not_open("08003")]
    #[case::connection_failure("08006")]
    #[case::connection_failure_during_txn("08007")]
    #[case::communication_error("08S01")]
    #[case::admin_shutdown("57P01")]
    #[case::crash_shutdown("57P02")]
    #[case::cannot_connect_now("57P03")]
    #[case::system_error("58000")]
    #[case::unexpected_error("99001")]
    #[case::config_file_error("F0001")]
    fn pg_network_errors_return_true(#[case] sql_state: &str) {
        let handler = PgExceptionHandler;
        assert!(
            handler.is_network_error(sql_state),
            "Expected is_network_error=true for '{sql_state}'"
        );
    }

    // ─── PgExceptionHandler: Login errors ────────────────────────────────────────

    #[rstest]
    #[case::connection_rejected("08004")]
    #[case::invalid_password("28P01")]
    #[case::invalid_authorization("28000")]
    fn pg_login_errors_return_true(#[case] sql_state: &str) {
        let handler = PgExceptionHandler;
        assert!(
            handler.is_login_error(sql_state),
            "Expected is_login_error=true for '{sql_state}'"
        );
    }

    // ─── PgExceptionHandler: "08004" priority — login NOT network ────────────────

    #[test]
    fn pg_08004_is_login_not_network() {
        let handler = PgExceptionHandler;
        assert!(handler.is_login_error("08004"));
        assert!(
            !handler.is_network_error("08004"),
            "08004 must NOT be classified as network error"
        );
    }

    // ─── PgExceptionHandler: Read-only ──────────────────────────────────────────

    #[test]
    fn pg_read_only_25006() {
        let handler = PgExceptionHandler;
        assert!(handler.is_read_only_connection_error("25006"));
    }

    // ─── Edge cases ──────────────────────────────────────────────────────────────

    #[rstest]
    #[case::empty("")]
    #[case::unknown_5_char("12345")]
    #[case::unknown_alpha("XXXXX")]
    fn pg_edge_cases_all_false(#[case] sql_state: &str) {
        let handler = PgExceptionHandler;
        assert!(!handler.is_network_error(sql_state));
        assert!(!handler.is_login_error(sql_state));
        assert!(!handler.is_read_only_connection_error(sql_state));
    }
}
