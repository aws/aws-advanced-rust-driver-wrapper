//! Failover error types — replaces JDBC's exception-based control flow.
//!
//! In JDBC, failover outcomes are signaled via exception subclasses:
//! - `FailoverSuccessSQLException` (08S02) — connection switched, session state may differ
//! - `TransactionStateUnknownSQLException` (08007) — transaction outcome unknown
//! - `FailoverFailedSQLException` (08001) — connection dead
//!
//! In Rust, these become variants of a structured error enum. The failover plugin
//! catches downstream network errors, performs failover, and returns the appropriate
//! variant. The driver crate boundary downcasts `PluginError` into the user-facing
//! `WrapError` type.

use thiserror::Error;

/// Failover outcome communicated from the failover plugin to the user.
/// Defined in core so all driver crates share the same semantics.
#[derive(Debug, Error)]
pub enum FailoverError {
    /// Failover succeeded. The connection is valid but now points to a different host.
    /// Session state (schema, isolation level, etc.) may need reconfiguration.
    /// The original operation was NOT completed — retry it.
    #[error(
        "failover succeeded (new host: {new_host}), reconfigure session state. Original error: {cause}"
    )]
    Success {
        #[source]
        cause: Box<dyn std::error::Error + Send + Sync>,
        new_host: String,
    },

    /// Failover succeeded during an active transaction. The transaction's
    /// commit/rollback outcome is unknown. The connection is valid.
    /// The user should retry the entire transaction from the beginning.
    #[error(
        "failover succeeded (new host: {new_host}), but transaction outcome is unknown. Retry the transaction. Original error: {cause}"
    )]
    TransactionStateUnknown {
        #[source]
        cause: Box<dyn std::error::Error + Send + Sync>,
        new_host: String,
    },

    /// Failover failed. The connection is dead and cannot be reused.
    /// The user must obtain a new connection.
    #[error("failover failed, connection is dead. Original error: {cause}")]
    Failed {
        #[source]
        cause: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl FailoverError {
    /// Returns true if the connection is still valid after this error.
    pub fn is_connection_valid(&self) -> bool {
        matches!(
            self,
            Self::Success { .. } | Self::TransactionStateUnknown { .. }
        )
    }

    /// Returns true if the failed operation can be retried on the same connection.
    /// Only true for `Success` — `TransactionStateUnknown` requires a full tx retry.
    pub fn is_operation_retriable(&self) -> bool {
        matches!(self, Self::Success { .. })
    }

    /// Returns true if the connection is dead and must be replaced.
    pub fn is_connection_dead(&self) -> bool {
        matches!(self, Self::Failed { .. })
    }

    /// Returns the new host if failover succeeded, or None if it failed.
    pub fn new_host(&self) -> Option<&str> {
        match self {
            Self::Success { new_host, .. } => Some(new_host),
            Self::TransactionStateUnknown { new_host, .. } => Some(new_host),
            Self::Failed { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn success_is_connection_valid() {
        let err = FailoverError::Success {
            cause: "connection reset".into(),
            new_host: "reader-1.cluster.rds.amazonaws.com".into(),
        };
        assert!(err.is_connection_valid());
        assert!(err.is_operation_retriable());
        assert!(!err.is_connection_dead());
        assert_eq!(err.new_host(), Some("reader-1.cluster.rds.amazonaws.com"));
    }

    #[test]
    fn transaction_unknown_is_valid_but_not_retriable() {
        let err = FailoverError::TransactionStateUnknown {
            cause: "connection reset".into(),
            new_host: "writer-2.cluster.rds.amazonaws.com".into(),
        };
        assert!(err.is_connection_valid());
        assert!(!err.is_operation_retriable());
        assert!(!err.is_connection_dead());
    }

    #[test]
    fn failed_is_dead() {
        let err = FailoverError::Failed {
            cause: "all hosts unreachable".into(),
        };
        assert!(!err.is_connection_valid());
        assert!(!err.is_operation_retriable());
        assert!(err.is_connection_dead());
        assert_eq!(err.new_host(), None);
    }
}
