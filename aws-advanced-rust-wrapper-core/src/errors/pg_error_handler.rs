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
//! The network and login sets overlap: "08004" is in both.

use super::error_handler::{ErrorCategory, ErrorHandler};
use super::sql_state;

/// PostgreSQL network error prefixes.
/// A SQL state starting with any of these is a network error, even if it is
/// also a login code (e.g. "08004").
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
    fn classify(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory {
        if self.is_login_error(sql_state, error_code) {
            ErrorCategory::Login
        } else if self.is_read_only_error(sql_state, error_code) {
            ErrorCategory::ReadOnly
        } else if self.is_network_error(sql_state, error_code) {
            ErrorCategory::Network
        } else {
            ErrorCategory::None
        }
    }

    fn is_network_error(&self, sql_state: &str, _error_code: Option<u32>) -> bool {
        !sql_state.is_empty()
            && NETWORK_PREFIXES
                .iter()
                .any(|prefix| sql_state.starts_with(prefix))
    }

    fn is_login_error(&self, sql_state: &str, _error_code: Option<u32>) -> bool {
        LOGIN_CODES.contains(&sql_state)
    }

    fn is_read_only_error(&self, sql_state: &str, _error_code: Option<u32>) -> bool {
        sql_state == sql_state::READ_ONLY_SQL_TRANSACTION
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

    // ─── PgErrorHandler: predicates ──────────────────────────────────────────────

    /// Each predicate answers for its own category, so a SQL state in several
    /// categories ("08004" is both network and login) satisfies each of them.
    #[rstest]
    #[case::connection_rejected("08004", true, true, false)]
    #[case::unable_to_connect("08001", true, false, false)]
    #[case::connection_failure("08006", true, false, false)]
    #[case::admin_shutdown("57P01", true, false, false)]
    #[case::config_file_error("F0001", true, false, false)]
    #[case::invalid_password("28P01", false, true, false)]
    #[case::invalid_authorization("28000", false, true, false)]
    #[case::read_only("25006", false, false, true)]
    #[case::syntax_error("42601", false, false, false)]
    #[case::empty("", false, false, false)]
    fn pg_predicates(
        #[case] sql_state: &str,
        #[case] network: bool,
        #[case] login: bool,
        #[case] read_only: bool,
    ) {
        let handler = PgErrorHandler;
        assert_eq!(handler.is_network_error(sql_state, None), network);
        assert_eq!(handler.is_login_error(sql_state, None), login);
        assert_eq!(handler.is_read_only_error(sql_state, None), read_only);
    }

    /// `classify` reports one category, and Login wins for "08004".
    #[test]
    fn pg_08004_classifies_as_login() {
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
