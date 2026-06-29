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

//! Error type for the AWS sqlx-postgres wrapper.
//!
//! Same pattern as aws-tokio-postgres: wraps driver errors (sqlx::Error),
//! failover outcomes (FailoverError from core), and plugin errors.

use aws_advanced_rust_driver_wrapper_core::PluginError;
use aws_advanced_rust_driver_wrapper_core::failover_error::FailoverError;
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

impl From<PluginError> for WrapError {
    fn from(pe: PluginError) -> Self {
        match pe {
            PluginError::Failover(fe) => WrapError::Failover(fe),
            other => WrapError::Plugin(other),
        }
    }
}
