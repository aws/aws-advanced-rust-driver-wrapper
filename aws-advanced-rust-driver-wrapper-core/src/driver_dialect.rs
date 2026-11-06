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

//! Driver dialect — driver-specific connection creation and query execution.
//!
//! Each Rust database driver (tokio-postgres, sqlx, etc.) implements DriverDialect
//! to create ClientWrapper instances. Both `create_client_wrapper` and `QueryExecutor`
//! return `DriverError` directly — each driver impl converts native errors internally.
//! The core converts `DriverError → PluginError::Driver` at the plugin chain boundary.

pub mod query_executor;

pub use self::query_executor::{QueryExecutor, SqlValue};

use crate::client_wrapper::ClientWrapper;
use crate::db_method::DBMethod;
use crate::errors::plugin_error::{DriverError, PluginError};
use crate::pooled_conn::PooledConn;
use crate::properties::Properties;
use std::future::Future;
use std::pin::Pin;

/// Future returned by `create_client_wrapper`. Boxed to allow async trait method.
pub type CreateWrapperFuture<'a, W> =
    Pin<Box<dyn Future<Output = Result<W, DriverError>> + Send + 'a>>;

/// Future returned by `create_pooled`. Boxed to allow an async trait method
/// while keeping the same style as `create_client_wrapper`.
pub type CreatePooledFuture<'a, P> =
    Pin<Box<dyn Future<Output = Result<P, PluginError>> + Send + 'a>>;

/// Future returned by `recycle_pooled`. Boxed to match the crate's async-in-trait style.
pub type RecyclePooledFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), PluginError>> + Send + 'a>>;

/// Convenience alias for the inner connection type of a dialect's wrapper.
pub type WrapperInner<D> = <<D as DriverDialect>::Wrapper as ClientWrapper>::Inner;

/// The database family that a driver targets.
/// Used by dialect resolution to narrow the initial guess.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseFamily {
    Postgres,
    Mysql,
}

/// Connection factory and QueryExecutor provider.
/// Creates ClientWrapper instances from properties and provides QueryExecutor
/// instances for executing queries against those connections.
/// `create_client_wrapper` returns `Result<_, DriverError>` — the core auto-converts
/// via `From<DriverError> for PluginError` at the plugin chain boundary.
pub trait DriverDialect: Send + Sync + Clone {
    /// The ClientWrapper type for this driver.
    type Wrapper: ClientWrapper + Send;

    /// The QueryExecutor type for this driver, parameterized by lifetime.
    type Executor<'a>: QueryExecutor + 'a
    where
        Self: 'a + Sized;

    /// Probes application parameters for their cross-wrapper wire encoding
    /// without exposing typed values. The driver crate owns the concrete type;
    /// a driver with no encryption support uses `NoParamEncoder`, which reports
    /// no parameters. The lifetime borrows the driver's parameter list.
    #[cfg(feature = "kms")]
    type ParamEncoder<'p>: crate::encryption::ParamEncoder
    where
        Self: 'p + Sized;

    /// The database family this driver targets (Postgres, MySQL, etc.).
    /// Used during Phase 1 dialect resolution to choose the right dialect family.
    fn database_family(&self) -> DatabaseFamily;

    /// Create the ClientWrapper from connection properties.
    /// Each driver converts native errors to `DriverError` internally.
    fn create_client_wrapper(&self, props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper>;

    /// Create a QueryExecutor wrapping the given ClientWrapper's inner connection.
    /// The returned executor borrows the wrapper for its lifetime.
    fn query_executor<'a>(&self, wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a>
    where
        Self: Sized;

    /// Method names that execute SQL statements (e.g., "execute", "query", "fetch_many").
    /// Used by `sql_method_analyzer` to detect transaction-opening calls.
    fn execute_sql_methods(&self) -> Vec<DBMethod>;

    /// Method names that open a transaction (e.g., "begin").
    /// Used by `sql_method_analyzer` to detect transaction-opening calls by method name alone.
    fn open_transaction_methods(&self) -> Vec<DBMethod>;

    /// Method names that close a transaction (e.g., "commit", "rollback").
    /// Used by `sql_method_analyzer` to detect transaction-closing calls.
    fn close_transaction_methods(&self) -> Vec<DBMethod>;

    /// Method names that close a SQL object (e.g., "close", "abort").
    /// Used by `sql_method_analyzer` to detect resource cleanup calls.
    fn closing_sql_object_methods(&self) -> Vec<DBMethod>;

    /// Method names that require a round trip to the server. Plugins that must
    /// observe every network call subscribe to this set plus their own connect
    /// methods, rather than restating the driver's vocabulary themselves.
    ///
    /// This list is only complete while every wrapped call fully materializes
    /// its results inside the execute pipeline. A method that hands a live
    /// stream back to the caller would continue doing network I/O after the
    /// pipeline returns, and could not be covered by a subscription alone.
    fn network_bound_methods(&self) -> &'static [&'static str];
}

/// Pool-neutral seam for dialects that can be pooled by a datasource-generic pool.
///
/// This is a supertrait of `DriverDialect` so existing dialect impls that do not
/// participate in pooling stay unchanged; only dialects that support pooling
/// implement it. It names no pool library, so core gains no pool dependency, and
/// it does not alter the frozen `ConnectionProvider<D>` seam, the two provider
/// slots, or the non-generic core services container.
pub trait PooledDialect: DriverDialect {
    /// The self-contained poolable unit for this dialect.
    ///
    /// A pool `Manager` stores this type between checkouts (`type Type = D::Pooled`),
    /// keeping the pool datasource-generic without naming a concrete driver type.
    type Pooled: Send;

    /// Open a raw physical connection as a self-contained poolable unit.
    ///
    /// Reads the given properties and opens the connection directly, without
    /// re-entering the plugin chain or any connection provider.
    fn create_pooled<'a>(&'a self, props: &'a Properties) -> CreatePooledFuture<'a, Self::Pooled>;

    /// Prepare a pooled unit for reuse on its next checkout.
    ///
    /// Performs a liveness check, rolls back any active transaction, and resets
    /// state the wrapper tracks (such as autocommit) to its as-opened value.
    /// Session settings changed with raw SQL are owned by the application and
    /// persist across checkouts.
    // TODO: once the session state service applies tracked state to the server
    // (read-only, transaction isolation, schema/catalog), restore each tracked
    // value that differs from its pristine value here. Use targeted statements
    // per attribute rather than a blanket `RESET ALL` / `DISCARD ALL`, so
    // application-owned settings still persist.
    fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_>;

    /// Project a pooled unit to a mutable reference to its inner connection.
    ///
    /// A datasource-generic pool holds `Self::Pooled` units but must reach the
    /// underlying connection `WrapperInner<Self>` to build a neutral guard. This
    /// seam keeps the datasource-specific field access in the driver crate; it
    /// names no pool library and does not touch the frozen provider seam.
    fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self>;

    /// Build the pooled connection wrapper from a checked-out neutral guard.
    ///
    /// The guard is pool-library-neutral (`Box<dyn PooledConn<..>>`); return to the
    /// pool happens by RAII when the guard drops.
    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper;
}
