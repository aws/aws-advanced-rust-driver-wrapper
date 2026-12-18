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

//! Connection lifetime error types.
//!
//! The connection lifetime plugin returns one of these variants inside
//! `Error::ConnectionLifetime` when a connection reaches its configured
//! maximum lifetime. In every case the call that triggered the check was not
//! executed. `aws-advanced-rust-wrapper-tokio-postgres` returns the `Error` as
//! is; the sqlx crates box it into `sqlx::Error`, and their
//! `as_connection_lifetime_error` recovers it. No SQLSTATE is attached to them.

use thiserror::Error;

/// Outcome of the action the connection lifetime plugin took on an expired
/// connection.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum ConnectionLifetimeError {
    /// The expired connection was closed. The connection cannot be used again and
    /// every later call on it fails with this error; discard it and open a new one.
    #[error("the connection has reached its maximum lifetime and is closed")]
    Expired,

    /// The expired connection was replaced by a new connection to the host the
    /// application originally connected to. The connection is valid, but session
    /// state (schema, isolation level, prepared statements) does not carry over.
    /// The original operation was not executed; retry it.
    #[error(
        "the connection reached its maximum lifetime and was replaced by a new connection; \
         re-create prepared statements and session state, then retry the operation"
    )]
    Success,

    /// The replacement connection could not be opened. The expired connection is
    /// still attached and its lifetime is not reset, so the next network-bound
    /// call on it tries the reconnect again. The original operation was not
    /// executed, and retrying it runs the reconnect first.
    #[error(
        "unable to open a replacement connection after the connection reached its maximum \
         lifetime: {cause}"
    )]
    Failed {
        #[source]
        cause: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl ConnectionLifetimeError {
    /// Returns true if the connection is still attached after this error and can
    /// be used for the next call.
    pub fn is_connection_valid(&self) -> bool {
        matches!(self, Self::Success | Self::Failed { .. })
    }

    /// Returns true if the operation that was not executed can be retried on the
    /// same connection. Only true for `Success`: after `Failed`, the next call
    /// attempts the reconnect again before anything runs.
    pub fn is_operation_retriable(&self) -> bool {
        matches!(self, Self::Success)
    }

    /// Returns true if the connection is closed and must be replaced.
    pub fn is_connection_dead(&self) -> bool {
        matches!(self, Self::Expired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;

    #[rstest]
    #[case::expired(
        ConnectionLifetimeError::Expired,
        false, // is_connection_valid
        false, // is_operation_retriable
        true,  // is_connection_dead
    )]
    #[case::success(
        ConnectionLifetimeError::Success,
        true,  // is_connection_valid
        true,  // is_operation_retriable
        false, // is_connection_dead
    )]
    #[case::failed(
        ConnectionLifetimeError::Failed { cause: "connection refused".into() },
        true,  // is_connection_valid
        false, // is_operation_retriable
        false, // is_connection_dead
    )]
    fn test_connection_lifetime_error_properties(
        #[case] err: ConnectionLifetimeError,
        #[case] expected_valid: bool,
        #[case] expected_retriable: bool,
        #[case] expected_dead: bool,
    ) {
        assert_eq!(err.is_connection_valid(), expected_valid);
        assert_eq!(err.is_operation_retriable(), expected_retriable);
        assert_eq!(err.is_connection_dead(), expected_dead);
    }

    #[test]
    fn test_reconnect_failure_keeps_its_cause() {
        let err = ConnectionLifetimeError::Failed {
            cause: "connection refused".into(),
        };
        let source = std::error::Error::source(&err).expect("cause is the source");
        assert_eq!(source.to_string(), "connection refused");
    }
}
