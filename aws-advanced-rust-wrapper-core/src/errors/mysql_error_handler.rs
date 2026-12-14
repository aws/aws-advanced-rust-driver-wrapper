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

//! MySQL-specific error classification.
//!
//! The categories do not overlap, so the default predicates on [`ErrorHandler`]
//! (derived from `classify`) are exact.
//!
//! Network errors: "08" prefix excluding "08004".
//! Login errors: "28000" exact match.
//! Read-only errors: "HY000" + error codes 1290/1836.

use super::error_handler::{ErrorCategory, ErrorHandler};
use super::sql_state;

/// MySQL error code: server running with --read-only option.
const MYSQL_READ_ONLY_ERROR_CODE: u32 = 1290;

/// MySQL error code: running in read-only mode.
const MYSQL_READ_ONLY_MODE_ERROR_CODE: u32 = 1836;

/// MySQL generic SQL state used for many different errors.
const MYSQL_GENERIC_STATE: &str = "HY000";

/// MySQL-specific error classification.
#[derive(Debug, Default, Clone, Copy)]
pub struct MySqlErrorHandler;

impl ErrorHandler for MySqlErrorHandler {
    fn classify(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory {
        if sql_state.is_empty() {
            return ErrorCategory::None;
        }

        // Login: "28000" (access denied).
        if sql_state == sql_state::INVALID_AUTHORIZATION {
            return ErrorCategory::Login;
        }

        // Read-only: "HY000" with specific error codes.
        if sql_state == MYSQL_GENERIC_STATE
            && matches!(
                error_code,
                Some(MYSQL_READ_ONLY_ERROR_CODE) | Some(MYSQL_READ_ONLY_MODE_ERROR_CODE)
            )
        {
            return ErrorCategory::ReadOnly;
        }

        // Network: "08" prefix, except "08004". MySQL reports "08004" when the
        // server refuses the connection (e.g. too many connections), which is
        // neither a network failure nor a credentials problem.
        if sql_state.starts_with("08") && sql_state != sql_state::CONNECTION_REJECTED {
            return ErrorCategory::Network;
        }

        ErrorCategory::None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    // ─── MySqlErrorHandler: Network errors ───────────────────────────────────────

    #[rstest]
    #[case::connection_exception("08000")]
    #[case::unable_to_connect("08001")]
    #[case::connection_not_open("08003")]
    #[case::connection_failure("08006")]
    #[case::communication_error("08S01")]
    fn mysql_network_errors(#[case] sql_state: &str) {
        let handler = MySqlErrorHandler;
        assert_eq!(
            handler.classify(sql_state, None),
            ErrorCategory::Network,
            "Expected Network for '{sql_state}'"
        );
    }

    #[test]
    fn mysql_08004_is_neither_login_nor_network() {
        let handler = MySqlErrorHandler;
        assert_eq!(handler.classify("08004", None), ErrorCategory::None);
        assert!(!handler.is_network_error("08004", None));
        assert!(!handler.is_login_error("08004", None));
    }

    // ─── MySqlErrorHandler: Login errors ─────────────────────────────────────────

    #[test]
    fn mysql_login_28000() {
        let handler = MySqlErrorHandler;
        assert_eq!(handler.classify("28000", None), ErrorCategory::Login);
    }

    // ─── MySqlErrorHandler: Read-only with error code ────────────────────────────

    #[rstest]
    #[case::read_only_flag("HY000", Some(1290), ErrorCategory::ReadOnly)]
    #[case::read_only_mode("HY000", Some(1836), ErrorCategory::ReadOnly)]
    #[case::other_hy000_code("HY000", Some(999), ErrorCategory::None)]
    #[case::hy000_no_code("HY000", None, ErrorCategory::None)]
    #[case::wrong_state_with_code("08001", Some(1290), ErrorCategory::Network)]
    fn mysql_read_only_with_code(
        #[case] sql_state: &str,
        #[case] error_code: Option<u32>,
        #[case] expected: ErrorCategory,
    ) {
        let handler = MySqlErrorHandler;
        assert_eq!(
            handler.classify(sql_state, error_code),
            expected,
            "sql_state={sql_state}, error_code={error_code:?} should be {expected:?}"
        );
    }

    // ─── Edge cases ──────────────────────────────────────────────────────────────

    #[rstest]
    #[case::empty("")]
    #[case::unknown_5_char("12345")]
    #[case::unknown_alpha("XXXXX")]
    fn mysql_edge_cases_all_none(#[case] sql_state: &str) {
        let handler = MySqlErrorHandler;
        assert_eq!(
            handler.classify(sql_state, None),
            ErrorCategory::None,
            "Expected None for '{sql_state}'"
        );
    }
}
