//! Error type for the AWS tokio-postgres wrapper.
//!
//! Wraps connect/topology errors (TopologyQueryError), plugin/execute errors (ExecuteError),
//! and driver errors (tokio_postgres::Error).

use aws_advanced_rust_wrapper_core::plugin_manager::ExecuteError;
use std::fmt;

use crate::dialect::TopologyQueryError;

/// Wrapper error: connect/topology, plugin layer (e.g. not connected), or driver.
#[derive(Debug)]
pub enum WrapError {
    Connect(TopologyQueryError),
    Execute(ExecuteError),
    Driver(tokio_postgres::Error),
    TransactionStateUnknown,
    TransactionNotActive,
}

impl fmt::Display for WrapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WrapError::Connect(e) => write!(f, "{}", e),
            WrapError::Execute(e) => write!(f, "{}", e),
            WrapError::Driver(e) => write!(f, "{}", e),
            WrapError::TransactionStateUnknown => {
                write!(f, "transaction state is unknown due to failover/disconnect")
            }
            WrapError::TransactionNotActive => write!(f, "transaction is not active"),
        }
    }
}

impl std::error::Error for WrapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WrapError::Connect(e) => Some(e),
            WrapError::Execute(e) => Some(e),
            WrapError::Driver(e) => Some(e),
            WrapError::TransactionStateUnknown => None,
            WrapError::TransactionNotActive => None,
        }
    }
}

impl From<TopologyQueryError> for WrapError {
    fn from(e: TopologyQueryError) -> Self {
        WrapError::Connect(e)
    }
}

impl From<tokio_postgres::Error> for WrapError {
    fn from(e: tokio_postgres::Error) -> Self {
        WrapError::Driver(e)
    }
}
