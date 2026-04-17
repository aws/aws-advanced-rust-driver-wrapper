//! Error type for the AWS tokio-postgres wrapper.
//!
//! Wraps plugin chain errors (PluginError), plugin/execute errors (ExecuteError),
//! and driver errors (tokio_postgres::Error).

use aws_advanced_rust_wrapper_core::plugin_manager::ExecuteError;
use aws_advanced_rust_wrapper_core::PluginError;
use std::fmt;

/// Wrapper error: plugin chain, plugin layer (e.g. not connected), or driver.
#[derive(Debug)]
pub enum WrapError {
    PluginChain(PluginError),
    Execute(ExecuteError),
    Driver(tokio_postgres::Error),
    TransactionStateUnknown,
    TransactionNotActive,
}

impl fmt::Display for WrapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WrapError::PluginChain(e) => write!(f, "plugin chain: {}", e),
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
            WrapError::PluginChain(e) => Some(e.as_ref()),
            WrapError::Execute(e) => Some(e),
            WrapError::Driver(e) => Some(e),
            WrapError::TransactionStateUnknown => None,
            WrapError::TransactionNotActive => None,
        }
    }
}

impl From<tokio_postgres::Error> for WrapError {
    fn from(e: tokio_postgres::Error) -> Self {
        WrapError::Driver(e)
    }
}
