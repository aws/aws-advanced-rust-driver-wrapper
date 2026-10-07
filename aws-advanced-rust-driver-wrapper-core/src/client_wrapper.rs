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

//! ClientWrapper trait — driver-specific wrapper implemented by each driver.
//!
//! Access to the underlying driver connection is via `inner_mut()`, `with_inner()`,
//! or `with_inner_async()` for both normal and transaction paths.

use std::fmt;

use crate::PluginError;

/// Transaction lifecycle state tracked by driver wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransactionState {
    /// No active transaction.
    #[default]
    None,
    /// Active transaction on the current connection.
    Active,
    /// Failover/disconnect happened while transaction was active; outcome unknown.
    Unknown,
}

/// Driver-specific connection wrapper. Implemented by each driver (sqlx, tokio-postgres).
/// The inner connection is created when the wrapper is instantiated; access is
/// via `inner_mut()`, `with_inner()`, or `with_inner_async()`.
pub trait ClientWrapper: Send + fmt::Debug {
    /// The underlying connection/client type (e.g. `PgConnection`, `tokio_postgres::Client`).
    type Inner: Send + fmt::Debug;

    /// Mutable reference to the inner connection. Use for driver-specific access.
    fn inner_mut(&mut self) -> &mut Self::Inner;

    /// Full transaction lifecycle state.
    fn transaction_state(&self) -> TransactionState {
        TransactionState::None
    }

    /// Update transaction lifecycle state for this wrapper.
    fn set_transaction_state(&mut self, _state: TransactionState) {}

    /// Roll back any active transaction on the inner connection and reset the
    /// wrapper's transaction state to `None`.
    fn rollback(&mut self) -> Result<(), PluginError>;

    /// Whether the underlying connection to the server has already closed.
    ///
    /// Used by failover to proactively detect a dead connection before issuing
    /// a query. Defaults to `false` for drivers that cannot report this
    /// synchronously; those rely on the query itself failing instead.
    fn is_closed(&self) -> bool {
        false
    }

    /// Run a sync closure with the inner connection.
    fn with_inner<F, R>(&mut self, f: F) -> R
    where
        F: FnOnce(&mut Self::Inner) -> R,
    {
        f(self.inner_mut())
    }

    /// Run an async closure with the inner connection. Returns the future for the caller to await.
    fn with_inner_async<'s, F, Fut, R>(&'s mut self, f: F) -> Fut
    where
        F: FnOnce(&'s mut Self::Inner) -> Fut,
        Fut: std::future::Future<Output = R> + 's,
    {
        f(self.inner_mut())
    }
}
