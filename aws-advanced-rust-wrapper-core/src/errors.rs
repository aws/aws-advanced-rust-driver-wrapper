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

//! Core error types, error handlers, and SQL state constants.
//!
//! `Error` is the structured error type flowing through the plugin chain.
//! `DriverError` wraps driver-specific errors with extracted `ErrorInfo` metadata.

pub mod error_handler;
pub mod error_manager;
pub mod mysql_error_handler;
pub mod pg_error_handler;
pub mod sql_state;

use crate::connection_lifetime_error::ConnectionLifetimeError;
use crate::connection_url_parser::ConnectionUrlParseError;
use crate::failover_error::FailoverError;
#[cfg(feature = "kms")]
use crate::plugins::kms_encryption::{EncryptionError, KeyManagementError};
use thiserror::Error;

/// Extracted error metadata from a driver-specific error.
/// Carried alongside the boxed error inside `DriverError` and `Error::Driver`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErrorInfo {
    /// SQL state code (e.g., "08001", "28000"). None if not available.
    pub sql_state: Option<String>,
    /// Vendor-specific error code (e.g., MySQL 1290). None if not available.
    pub error_code: Option<u32>,
}

/// Error from driver operations (connection creation, query execution).
/// Always carries `ErrorInfo` with optional SQL state and error code.
/// This type enforces at compile time that driver impls always extract error metadata.
#[derive(Debug)]
pub struct DriverError {
    /// The underlying driver error.
    pub source: Box<dyn std::error::Error + Send + Sync + 'static>,
    /// Pre-extracted SQL state and error code.
    pub info: ErrorInfo,
}

impl DriverError {
    /// Create a new DriverError with extracted error info.
    pub fn new(err: impl std::error::Error + Send + Sync + 'static, info: ErrorInfo) -> Self {
        DriverError {
            source: Box::new(err),
            info,
        }
    }

    /// Create a DriverError with no error info (for errors without SQL state).
    pub fn without_info(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        DriverError {
            source: Box::new(err),
            info: ErrorInfo::default(),
        }
    }
}

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = self.source.to_string();
        write!(f, "driver error: {shown}")?;
        // Some drivers keep the server's message only in the source chain,
        // so we need to append the chain to keep the reason of the failure visible.
        let mut cause = self.source.source();
        while let Some(err) = cause {
            let msg = err.to_string();
            if !shown.contains(&msg) {
                write!(f, ": {msg}")?;
            }
            shown = msg;
            cause = err.source();
        }
        Ok(())
    }
}

impl std::error::Error for DriverError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Structured error type used across the plugin chain.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum Error {
    /// A failover event occurred during the operation.
    #[error(transparent)]
    Failover(#[from] FailoverError),

    /// A driver-level error (always carries ErrorInfo).
    #[error(transparent)]
    Driver(#[from] DriverError),

    /// A connection reached its configured maximum lifetime and the pending
    /// operation was not executed.
    #[error(transparent)]
    ConnectionLifetime(#[from] ConnectionLifetimeError),

    /// A configuration or infrastructure error.
    #[error("{0}")]
    Configuration(String),

    /// A connection string parsing error.
    #[error("connection string parse error: {0}")]
    ParseError(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),

    /// A host selection error (no eligible hosts, invalid configuration).
    #[error("host selection error: {0}")]
    HostSelection(String),

    /// A timeout expired before the operation could complete.
    #[error("timeout: {0}")]
    Timeout(String),

    /// A client-side column encryption error.
    #[cfg(feature = "kms")]
    #[error(transparent)]
    Encryption(#[from] EncryptionError),
}

/// Key management failures surface through `Error::Encryption` so callers
/// see one encryption error type.
#[cfg(feature = "kms")]
impl From<KeyManagementError> for Error {
    fn from(err: KeyManagementError) -> Self {
        Error::Encryption(EncryptionError::from(err))
    }
}

impl Error {
    /// Create a driver error from any error type that implements Error + Send + Sync.
    pub fn driver(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Error::Driver(DriverError::without_info(err))
    }

    /// Create a driver error with extracted error info.
    #[cold]
    #[inline(never)]
    pub fn driver_with_info(
        err: impl std::error::Error + Send + Sync + 'static,
        info: ErrorInfo,
    ) -> Self {
        Error::Driver(DriverError::new(err, info))
    }

    /// Extract ErrorInfo from this error (returns default if not a Driver variant).
    pub fn error_info(&self) -> &ErrorInfo {
        match self {
            Error::Driver(de) => &de.info,
            _ => {
                static DEFAULT: ErrorInfo = ErrorInfo {
                    sql_state: None,
                    error_code: None,
                };
                &DEFAULT
            }
        }
    }

    /// Create a configuration error from a string message.
    pub fn configuration(msg: impl Into<String>) -> Self {
        Error::Configuration(msg.into())
    }

    /// Create a parse error from any error type.
    pub fn parse_error(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Error::ParseError(Box::new(err))
    }

    /// Create a timeout error from a string message.
    pub fn timeout(msg: impl Into<String>) -> Self {
        Error::Timeout(msg.into())
    }
}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error::Configuration(s)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error::Configuration(s.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync + 'static>> for Error {
    fn from(err: Box<dyn std::error::Error + Send + Sync + 'static>) -> Self {
        Error::Driver(DriverError {
            source: err,
            info: ErrorInfo::default(),
        })
    }
}

impl From<ConnectionUrlParseError> for Error {
    fn from(err: ConnectionUrlParseError) -> Self {
        Error::ParseError(Box::new(err))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Inner(&'static str, Option<Box<Inner>>);

    impl std::fmt::Display for Inner {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Inner {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|e| e as _)
        }
    }

    #[test]
    fn driver_error_display_includes_the_source_chain() {
        let server = Inner(r#"FATAL: database "test_database" does not exist"#, None);
        let err = DriverError::without_info(Inner("db error", Some(Box::new(server))));
        assert_eq!(
            err.to_string(),
            r#"driver error: db error: FATAL: database "test_database" does not exist"#
        );
    }

    #[test]
    fn driver_error_display_does_not_repeat_a_source_already_in_the_message() {
        let server = Inner("boom", None);
        let err = DriverError::without_info(Inner(
            "error returned from database: boom",
            Some(Box::new(server)),
        ));
        assert_eq!(
            err.to_string(),
            "driver error: error returned from database: boom"
        );
    }

    #[test]
    fn driver_error_display_without_a_source_is_unchanged() {
        let err = DriverError::without_info(Inner("connection refused", None));
        assert_eq!(err.to_string(), "driver error: connection refused");
    }
}
