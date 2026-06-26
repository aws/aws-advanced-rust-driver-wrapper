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

//! ExceptionHandler trait — classifies SQL state codes into error categories.
//!
//! Each database dialect provides its own implementation to classify errors
//! as network, login, or read-only connection errors.

/// Classifies SQL state codes into error categories.
///
/// Object-safe to allow future dynamic dispatch if needed.
/// Current implementation uses enum dispatch via `DatabaseDialect`.
pub trait ExceptionHandler: Send + Sync {
    /// Returns true if the SQL state code indicates a network/connectivity failure.
    ///
    /// Examples: connection refused, timeout, server shutdown, crash.
    fn is_network_error(&self, sql_state: &str) -> bool;

    /// Returns true if the SQL state code indicates an authentication/authorization failure.
    ///
    /// Examples: invalid password, access denied, connection rejected for auth reasons.
    fn is_login_error(&self, sql_state: &str) -> bool;

    /// Returns true if the SQL state code indicates a write on a read-only connection.
    ///
    /// Note: For MySQL, this may always return false since read-only detection
    /// requires both SQL state AND error code. Use the extended method on
    /// `MySQLExceptionHandler` when error code is available.
    fn is_read_only_connection_error(&self, sql_state: &str) -> bool;
}
