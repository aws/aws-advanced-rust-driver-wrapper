//! Error type for the AWS sqlx-postgres wrapper.
//!
//! Same pattern as aws-tokio-postgres: wraps driver errors (sqlx::Error),
//! failover outcomes (FailoverError from core), and plugin errors.

use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
use aws_advanced_rust_driver_wrapper_core::plugin_manager::ExecuteError;
use aws_advanced_rust_driver_wrapper_core::PluginError;
use thiserror::Error;

/// Wrapper error returned to the user from all AWS sqlx-postgres operations.
#[derive(Debug, Error)]
pub enum WrapError {
    /// A normal driver error (no failover occurred).
    #[error("driver error: {0}")]
    Driver(#[from] sqlx::Error),

    /// A failover event occurred.
    #[error(transparent)]
    Failover(#[from] FailoverError),

    /// A plugin or infrastructure error.
    #[error("plugin error: {0}")]
    Plugin(PluginError),

    /// The transaction is not active.
    #[error("transaction is not active")]
    TransactionNotActive,
}

impl WrapError {
    /// Returns true if the connection is still valid after this error.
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

impl From<ExecuteError> for WrapError {
    fn from(e: ExecuteError) -> Self {
        match e {
            ExecuteError::PluginError(pe) => match pe.downcast::<FailoverError>() {
                Ok(fe) => WrapError::Failover(*fe),
                Err(other) => WrapError::Plugin(other),
            },
            _ => WrapError::Plugin(e.to_string().into()),
        }
    }
}
