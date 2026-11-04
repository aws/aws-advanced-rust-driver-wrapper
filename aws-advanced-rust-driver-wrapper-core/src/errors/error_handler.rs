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
/// Priority: Login > Network (e.g., "08004" is Login, not Network).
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
    fn classify(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory;
}

fn _assert_dyn_compatible(_: &dyn ErrorHandler) {}
