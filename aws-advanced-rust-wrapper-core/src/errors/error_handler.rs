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

//! ErrorHandler trait — classifies SQL state codes into error categories.
//!
//! Each database dialect provides its own implementation to classify errors
//! into one of the defined [`ErrorCategory`] variants.

/// The category of a classified database error.
///
/// A SQL state can belong to more than one category: PostgreSQL "08004" is both
/// a network and a login error. [`ErrorHandler::classify`] reports a single
/// category with Login taking priority, so code that acts on one category should
/// use the matching predicate (e.g. [`ErrorHandler::is_network_error`]) instead.
/// If a SQL state doesn't match any known category, returns [`ErrorCategory::None`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCategory {
    /// The error indicates a network/connectivity failure
    /// (connection refused, timeout, server shutdown, crash).
    Network,

    /// The error indicates an authentication/authorization failure
    /// (invalid password, access denied, connection rejected for auth reasons).
    Login,

    /// The error indicates a write was attempted on a read-only connection.
    ReadOnly,

    /// The SQL state code does not match any known error category.
    None,
}

/// Classifies SQL state codes into error categories.
///
/// Each database dialect provides its own implementation.
/// Object-safe to allow future dynamic dispatch if needed.
/// Current implementation uses enum dispatch via `DatabaseDialect`.
pub trait ErrorHandler: Send + Sync {
    /// Classify a SQL state code into an [`ErrorCategory`].
    ///
    /// For MySQL read-only detection, `error_code` is required (MySQL uses
    /// the generic "HY000" state with specific error codes for read-only violations).
    /// For PostgreSQL, `error_code` is ignored.
    ///
    /// When a SQL state belongs to several categories, Login wins.
    fn classify(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory;

    /// Whether the error is a network/connectivity failure, regardless of any
    /// other category it also belongs to.
    fn is_network_error(&self, sql_state: &str, error_code: Option<u32>) -> bool {
        self.classify(sql_state, error_code) == ErrorCategory::Network
    }

    /// Whether the error is an authentication/authorization failure, regardless
    /// of any other category it also belongs to.
    fn is_login_error(&self, sql_state: &str, error_code: Option<u32>) -> bool {
        self.classify(sql_state, error_code) == ErrorCategory::Login
    }

    /// Whether the error is a write attempted on a read-only connection.
    fn is_read_only_error(&self, sql_state: &str, error_code: Option<u32>) -> bool {
        self.classify(sql_state, error_code) == ErrorCategory::ReadOnly
    }
}

fn _assert_dyn_compatible(_: &dyn ErrorHandler) {}
