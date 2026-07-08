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

use super::error_handler::{ErrorCategory, ErrorHandler};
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
pub struct PgErrorHandler;

impl ErrorHandler for PgErrorHandler {
    fn classify(&self, sql_state: &str, _error_code: Option<u32>) -> ErrorCategory {
        if sql_state.is_empty() {
            return ErrorCategory::None;
        }

        // Login codes take priority — "08004" is login, not network.
        if LOGIN_CODES.contains(&sql_state) {
            return ErrorCategory::Login;
        }

        if sql_state == sql_state::READ_ONLY_SQL_TRANSACTION {
            return ErrorCategory::ReadOnly;
        }

        if NETWORK_PREFIXES
            .iter()
            .any(|prefix| sql_state.starts_with(prefix))
        {
            return ErrorCategory::Network;
        }

        ErrorCategory::None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    // ─── PgErrorHandler: Network errors ──────────────────────────────────────────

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
    fn pg_network_errors(#[case] sql_state: &str) {
        let handler = PgErrorHandler;
        assert_eq!(
            handler.classify(sql_state, None),
            ErrorCategory::Network,
            "Expected Network for '{sql_state}'"
        );
    }

    // ─── PgErrorHandler: Login errors ────────────────────────────────────────────

    #[rstest]
    #[case::connection_rejected("08004")]
    #[case::invalid_password("28P01")]
    #[case::invalid_authorization("28000")]
    fn pg_login_errors(#[case] sql_state: &str) {
        let handler = PgErrorHandler;
        assert_eq!(
            handler.classify(sql_state, None),
            ErrorCategory::Login,
            "Expected Login for '{sql_state}'"
        );
    }

    // ─── PgErrorHandler: "08004" priority — login NOT network ────────────────────

    #[test]
    fn pg_08004_is_login_not_network() {
        let handler = PgErrorHandler;
        assert_eq!(handler.classify("08004", None), ErrorCategory::Login);
    }

    // ─── PgErrorHandler: Read-only ──────────────────────────────────────────────

    #[test]
    fn pg_read_only_25006() {
        let handler = PgErrorHandler;
        assert_eq!(handler.classify("25006", None), ErrorCategory::ReadOnly);
    }

    // ─── Edge cases ──────────────────────────────────────────────────────────────

    #[rstest]
    #[case::empty("")]
    #[case::unknown_5_char("12345")]
    #[case::unknown_alpha("XXXXX")]
    fn pg_edge_cases_all_none(#[case] sql_state: &str) {
        let handler = PgErrorHandler;
        assert_eq!(
            handler.classify(sql_state, None),
            ErrorCategory::None,
            "Expected None for '{sql_state}'"
        );
    }
}
