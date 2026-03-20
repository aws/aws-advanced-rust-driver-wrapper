//! ClientWrapper trait — driver-specific wrapper implemented by each driver.
//!
//! Access to the underlying driver is via `inner_mut()` for both normal and transaction paths.

use std::fmt;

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
/// The inner connection is created when the wrapper is instantiated; access is only
/// via `inner_mut()` or `unwrap()`.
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

    /// Whether there is an active transaction associated with this wrapper.
    ///
    /// `TransactionState::Unknown` is treated as not active, but transaction guards should
    /// surface a dedicated "state unknown" error for operations on the old transaction.
    fn in_transaction(&self) -> bool {
        self.transaction_state() == TransactionState::Active
    }

    /// Backward-compatible helper to set active/non-active state.
    fn set_in_transaction(&mut self, in_tx: bool) {
        self.set_transaction_state(if in_tx {
            TransactionState::Active
        } else {
            TransactionState::None
        });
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
        Fut: std::future::Future<Output=R> + 's,
    {
        f(self.inner_mut())
    }

}
