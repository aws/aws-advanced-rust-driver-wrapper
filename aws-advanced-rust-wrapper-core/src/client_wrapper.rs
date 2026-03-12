//! ClientWrapper trait — driver-specific wrapper implemented by each driver.
//!
//! There is no inner object stored in core. Access to the underlying connection
//! is only via `inner_mut()` or `unwrap()`. The plugin chain uses `with_inner`
//! to run lambdas over the inner connection.

use std::fmt;

/// Driver-specific connection wrapper. Implemented by each driver (sqlx, tokio-postgres).
/// The inner connection is created when the wrapper is instantiated; access is only
/// via `inner_mut()` or `unwrap()`.
pub trait ClientWrapper: Send + fmt::Debug {
    /// The underlying connection/client type (e.g. `PgConnection`, `tokio_postgres::Client`).
    type Inner: Send + fmt::Debug;

    /// Mutable reference to the inner connection. Use for driver-specific access.
    fn inner_mut(&mut self) -> &mut Self::Inner;

    /// Run a closure with the inner connection. The plugin chain uses this.
    fn with_inner<F, R>(&mut self, f: F) -> R
    where
        F: FnOnce(&mut Self::Inner) -> R,
    {
        f(self.inner_mut())
    }
}
