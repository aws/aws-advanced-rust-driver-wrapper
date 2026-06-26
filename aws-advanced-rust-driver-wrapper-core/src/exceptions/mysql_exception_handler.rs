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
//! Network errors: "08" prefix excluding "08004".
//! Login errors: "28000" exact match.
//! Read-only errors: "HY000" + error codes 1290/1836 (requires extended method).

use super::exception_handler::ExceptionHandler;
use super::sql_state;

/// MySQL error code: server running with --read-only option.
const MYSQL_READ_ONLY_ERROR_CODE: u32 = 1290;

/// MySQL error code: running in read-only mode.
const MYSQL_READ_ONLY_MODE_ERROR_CODE: u32 = 1836;

/// MySQL generic SQL state used for many different errors.
const MYSQL_GENERIC_STATE: &str = "HY000";

/// MySQL-specific error classification.
#[derive(Debug, Default, Clone, Copy)]
pub struct MySQLExceptionHandler;

impl ExceptionHandler for MySQLExceptionHandler {
    fn is_network_error(&self, sql_state: &str) -> bool {
        if sql_state.is_empty() {
            return false;
        }
        // "08004" is connection rejected (auth issue), not network.
        sql_state.starts_with("08") && sql_state != sql_state::CONNECTION_REJECTED
    }

    fn is_login_error(&self, sql_state: &str) -> bool {
        if sql_state.is_empty() {
            return false;
        }
        sql_state == sql_state::INVALID_AUTHORIZATION
    }

    fn is_read_only_connection_error(&self, _sql_state: &str) -> bool {
        // MySQL read-only detection requires error code.
        // Use `is_read_only_connection_error_with_code` instead.
        false
    }
}

impl MySQLExceptionHandler {
    /// MySQL read-only classification requires an error code in addition to SQL state.
    ///
    /// MySQL uses the generic "HY000" state for many errors — the specific error code
    /// distinguishes read-only violations (1290: --read-only flag, 1836: read-only mode).
    pub fn is_read_only_connection_error_with_code(
        &self,
        sql_state: &str,
        error_code: Option<u32>,
    ) -> bool {
        if sql_state != MYSQL_GENERIC_STATE {
            return false;
        }
        matches!(
            error_code,
            Some(MYSQL_READ_ONLY_ERROR_CODE) | Some(MYSQL_READ_ONLY_MODE_ERROR_CODE)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exceptions::exception_handler::ExceptionHandler;
    use rstest::rstest;

    // ─── MySQLExceptionHandler: Network errors ───────────────────────────────────

    #[rstest]
    #[case::connection_exception("08000")]
    #[case::unable_to_connect("08001")]
    #[case::connection_not_open("08003")]
    #[case::connection_failure("08006")]
    #[case::communication_error("08S01")]
    fn mysql_network_errors_return_true(#[case] sql_state: &str) {
        let handler = MySQLExceptionHandler;
        assert!(
            handler.is_network_error(sql_state),
            "Expected is_network_error=true for '{sql_state}'"
        );
    }

    #[test]
    fn mysql_08004_is_not_network() {
        let handler = MySQLExceptionHandler;
        assert!(
            !handler.is_network_error("08004"),
            "08004 must NOT be classified as network error for MySQL"
        );
    }

    // ─── MySQLExceptionHandler: Login errors ─────────────────────────────────────

    #[test]
    fn mysql_login_28000() {
        let handler = MySQLExceptionHandler;
        assert!(handler.is_login_error("28000"));
    }

    // ─── MySQLExceptionHandler: Read-only with error code ────────────────────────

    #[rstest]
    #[case::read_only_flag("HY000", Some(1290), true)]
    #[case::read_only_mode("HY000", Some(1836), true)]
    #[case::other_hy000_code("HY000", Some(999), false)]
    #[case::hy000_no_code("HY000", None, false)]
    #[case::wrong_state_with_code("08001", Some(1290), false)]
    fn mysql_read_only_with_code(
        #[case] sql_state: &str,
        #[case] error_code: Option<u32>,
        #[case] expected: bool,
    ) {
        let handler = MySQLExceptionHandler;
        assert_eq!(
            handler.is_read_only_connection_error_with_code(sql_state, error_code),
            expected,
            "sql_state={sql_state}, error_code={error_code:?} should be {expected}"
        );
    }

    // ─── Edge cases ──────────────────────────────────────────────────────────────

    #[rstest]
    #[case::empty("")]
    #[case::unknown_5_char("12345")]
    #[case::unknown_alpha("XXXXX")]
    fn mysql_edge_cases_all_false(#[case] sql_state: &str) {
        let handler = MySQLExceptionHandler;
        assert!(!handler.is_network_error(sql_state));
        assert!(!handler.is_login_error(sql_state));
        assert!(!handler.is_read_only_connection_error(sql_state));
    }
}
