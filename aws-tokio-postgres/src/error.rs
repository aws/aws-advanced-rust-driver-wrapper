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

//! Error type for the AWS tokio-postgres wrapper.
//!
//! `WrapError` is the user-facing error type. It wraps:
//! - Driver errors (normal tokio_postgres failures)
//! - Failover outcomes (from the failover plugin via FailoverError in core)
//! - Plugin/infrastructure errors
//!
//! Users pattern-match on `WrapError` to determine the appropriate response,
//! especially after failover events. This replaces JDBC's exception-based
//! control flow with Rust's explicit Result + match pattern.

use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
use aws_advanced_rust_wrapper_core::plugin_manager::ExecuteError;
use aws_advanced_rust_wrapper_core::PluginError;
use std::fmt;

/// Wrapper error returned to the user from all AWS wrapper operations.
///
/// # Failover handling
///
/// When the failover plugin detects a network error and attempts reconnection,
/// the outcome is communicated via the `Failover` variant. Users should match
/// on this to decide whether to retry, reconfigure, or reconnect:
///
/// ```ignore
/// match client.query("SELECT 1", &[]).await {
///     Ok(rows) => { /* success */ }
///     Err(WrapError::Failover(ref e)) if e.is_operation_retriable() => {
///         // Connection switched to new host — retry the operation
///     }
///     Err(WrapError::Failover(ref e)) if e.is_connection_dead() => {
///         // Connection is dead — must obtain a new one
///     }
///     Err(WrapError::Driver(e)) => { /* normal driver error */ }
///     Err(e) => { /* other error */ }
/// }
/// ```
#[derive(Debug)]
pub enum WrapError {
    /// A normal driver error (no failover occurred). The connection is still
    /// valid and pointing to the same host.
    Driver(tokio_postgres::Error),

    /// A failover event occurred. Inspect the inner `FailoverError` to determine
    /// whether the connection is still usable and what action to take.
    Failover(FailoverError),

    /// A plugin or infrastructure error (configuration, initialization, etc.).
    Plugin(PluginError),

    /// The transaction is not active (e.g., commit/rollback called outside a transaction).
    TransactionNotActive,
}

impl WrapError {
    /// Returns true if the connection is still valid after this error.
    /// True for `Driver` errors (query syntax, constraint violations) and
    /// successful failover outcomes.
    pub fn is_connection_valid(&self) -> bool {
        match self {
            WrapError::Driver(_) => true,
            WrapError::Failover(e) => e.is_connection_valid(),
            WrapError::Plugin(_) => false,
            WrapError::TransactionNotActive => true,
        }
    }

    /// Returns true if the connection is dead and must be replaced.
    pub fn is_connection_dead(&self) -> bool {
        matches!(self, WrapError::Failover(e) if e.is_connection_dead())
    }
}

impl fmt::Display for WrapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WrapError::Driver(e) => write!(f, "driver error: {e}"),
            WrapError::Failover(e) => write!(f, "{e}"),
            WrapError::Plugin(e) => write!(f, "plugin error: {e}"),
            WrapError::TransactionNotActive => write!(f, "transaction is not active"),
        }
    }
}

impl std::error::Error for WrapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WrapError::Driver(e) => Some(e),
            WrapError::Failover(e) => Some(e),
            WrapError::Plugin(e) => Some(e.as_ref()),
            WrapError::TransactionNotActive => None,
        }
    }
}

impl From<tokio_postgres::Error> for WrapError {
    fn from(e: tokio_postgres::Error) -> Self {
        WrapError::Driver(e)
    }
}

impl From<FailoverError> for WrapError {
    fn from(e: FailoverError) -> Self {
        WrapError::Failover(e)
    }
}

impl From<ExecuteError> for WrapError {
    fn from(e: ExecuteError) -> Self {
        match e {
            ExecuteError::PluginError(pe) => {
                // Try to downcast to FailoverError
                match pe.downcast::<FailoverError>() {
                    Ok(fe) => WrapError::Failover(*fe),
                    Err(other) => WrapError::Plugin(other),
                }
            }
            _ => WrapError::Plugin(e.to_string().into()),
        }
    }
}
