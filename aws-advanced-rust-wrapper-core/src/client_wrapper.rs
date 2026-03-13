//! ClientWrapper trait — driver-specific wrapper implemented by each driver.
//!
//! There is no inner object stored in core. Access to the underlying connection
//! is only via `inner_mut()` or `unwrap()`. The plugin chain uses `with_inner_async`
//! to run async lambdas over the inner connection.

use std::fmt;

/// Driver-specific connection wrapper. Implemented by each driver (sqlx, tokio-postgres).
/// The inner connection is created when the wrapper is instantiated; access is only
/// via `inner_mut()` or `unwrap()`.
pub trait ClientWrapper: Send + fmt::Debug {
    /// The underlying connection/client type (e.g. `PgConnection`, `tokio_postgres::Client`).
    type Inner: Send + fmt::Debug;

    /// Mutable reference to the inner connection. Use for driver-specific access.
    fn inner_mut(&mut self) -> &mut Self::Inner;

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
