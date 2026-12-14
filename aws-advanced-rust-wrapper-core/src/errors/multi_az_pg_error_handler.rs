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

//! Error classification for PostgreSQL Multi-AZ DB clusters.
//!
//! A Multi-AZ DB cluster reports "28000" (access denied) while an instance
//! reboots, so it is a temporary network failure here rather than a login
//! error. Only "28P01" (invalid password) is a login error.

use super::error_handler::{ErrorCategory, ErrorHandler};
use super::sql_state;

/// Network error prefixes. A SQL state starting with any of these is a network error.
const NETWORK_PREFIXES: &[&str] = &[
    sql_state::INVALID_AUTHORIZATION, // "28000", access denied during reboot
    "53",                             // insufficient resources class
    "57P01",                          // admin shutdown
    "57P02",                          // crash shutdown
    "57P03",                          // cannot connect now
    "58",                             // system error class
    "08",                             // connection exception class
    "99",                             // unexpected error class
    "F0",                             // configuration file error class
    "XX",                             // internal error class
];

/// Error classification for PostgreSQL Multi-AZ DB clusters.
#[derive(Debug, Default, Clone, Copy)]
pub struct MultiAzPgErrorHandler;

impl ErrorHandler for MultiAzPgErrorHandler {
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
        sql_state == sql_state::INVALID_PASSWORD
    }

    fn is_read_only_error(&self, sql_state: &str, _error_code: Option<u32>) -> bool {
        sql_state == sql_state::READ_ONLY_SQL_TRANSACTION
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::access_denied_during_reboot("28000", true, false, false, ErrorCategory::Network)]
    #[case::insufficient_resources("53000", true, false, false, ErrorCategory::Network)]
    #[case::too_many_connections("53300", true, false, false, ErrorCategory::Network)]
    #[case::admin_shutdown("57P01", true, false, false, ErrorCategory::Network)]
    #[case::crash_shutdown("57P02", true, false, false, ErrorCategory::Network)]
    #[case::cannot_connect_now("57P03", true, false, false, ErrorCategory::Network)]
    #[case::system_error("58000", true, false, false, ErrorCategory::Network)]
    #[case::unable_to_connect("08001", true, false, false, ErrorCategory::Network)]
    #[case::connection_rejected("08004", true, false, false, ErrorCategory::Network)]
    #[case::connection_failure("08006", true, false, false, ErrorCategory::Network)]
    #[case::unexpected_error("99001", true, false, false, ErrorCategory::Network)]
    #[case::config_file_error("F0001", true, false, false, ErrorCategory::Network)]
    #[case::internal_error("XX000", true, false, false, ErrorCategory::Network)]
    #[case::invalid_password("28P01", false, true, false, ErrorCategory::Login)]
    #[case::read_only("25006", false, false, true, ErrorCategory::ReadOnly)]
    #[case::syntax_error("42601", false, false, false, ErrorCategory::None)]
    #[case::unknown_alpha("XXXXX", true, false, false, ErrorCategory::Network)]
    #[case::empty("", false, false, false, ErrorCategory::None)]
    fn multi_az_pg_classification(
        #[case] sql_state: &str,
        #[case] network: bool,
        #[case] login: bool,
        #[case] read_only: bool,
        #[case] category: ErrorCategory,
    ) {
        let handler = MultiAzPgErrorHandler;
        assert_eq!(handler.is_network_error(sql_state, None), network);
        assert_eq!(handler.is_login_error(sql_state, None), login);
        assert_eq!(handler.is_read_only_error(sql_state, None), read_only);
        assert_eq!(handler.classify(sql_state, None), category);
    }
}
