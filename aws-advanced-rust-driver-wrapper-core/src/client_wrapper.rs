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
//! Access to the underlying driver connection is via `inner_mut()`.
//! Query execution goes through the driver-agnostic `query_executor()`, which
//! returns a boxed [`QueryExecutor`] — the concrete connection is never exposed.

use std::any::Any;
use std::fmt;

use crate::driver_dialect::query_executor::QueryExecutor;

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
/// via `inner_mut()`.
pub trait ClientWrapper: Send + fmt::Debug {
    /// The underlying connection/client type (e.g. `PgConnection`, `tokio_postgres::Client`).
    ///
    /// Gated on `Self: Sized` so it is excluded from the vtable, keeping
    /// `dyn ClientWrapper` object-safe. Driver-specific access still works on
    /// concrete wrapper types.
    type Inner: Send + fmt::Debug
    where
        Self: Sized;

    /// Mutable reference to the inner connection. Use for driver-specific access.
    ///
    /// Gated on `Self: Sized` so it is excluded from the vtable, keeping
    /// `dyn ClientWrapper` object-safe.
    fn inner_mut(&mut self) -> &mut Self::Inner
    where
        Self: Sized;

    /// Build a driver-agnostic [`QueryExecutor`] over the inner connection.
    ///
    /// This is the object-safe query path: the returned executor borrows the
    /// wrapper and translates results to common types, so callers never touch
    /// the concrete driver connection. Kept in the vtable (no `Self: Sized`
    /// gate) so it is callable on `dyn ClientWrapper`.
    fn query_executor(&mut self) -> Box<dyn QueryExecutor + '_>;

    /// Downcast support for the customer-facing native execute path.
    ///
    /// The core stores connections as `Box<dyn ClientWrapper>` so it stays
    /// driver-agnostic. The customer execute pipeline, however, must recover the
    /// concrete wrapper to call native driver methods that return native result
    /// types (e.g. `tokio_postgres::Client::query -> Vec<Row>`). These result
    /// types cannot be modeled by the agnostic [`QueryExecutor`], so a narrow,
    /// deliberate downcast is required here.
    ///
    /// This is the single sanctioned use of `Any` in the wrapper: it is confined
    /// to the execute boundary in the driver crates. All agnostic operations
    /// (queries, transaction state) go through the trait's own methods and never
    /// touch this. Implementors return `self`.
    fn as_any_mut(&mut self) -> &mut dyn Any;

    /// Owned downcast counterpart to [`as_any_mut`], for paths that take the
    /// wrapper by value (e.g. `with_client_wrapper_async`). Implementors return
    /// `self`.
    fn into_any(self: Box<Self>) -> Box<dyn Any>;

    /// Full transaction lifecycle state.
    fn transaction_state(&self) -> TransactionState {
        TransactionState::None
    }

    /// Update transaction lifecycle state for this wrapper.
    fn set_transaction_state(&mut self, _state: TransactionState) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Compile-time assertion that `ClientWrapper` is object-safe (dyn-compatible).
    /// If a non-`Sized`-gated generic method or associated-type reference is added
    /// to the vtable surface, this will fail to compile.
    #[test]
    fn client_wrapper_is_object_safe() {
        fn _assert(_w: &dyn ClientWrapper) {}
    }
}
