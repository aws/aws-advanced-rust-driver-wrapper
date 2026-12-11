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

#![forbid(unsafe_code)]

//! AWS Advanced Rust Driver Wrapper for sqlx-mysql.
//!
//! Provides [`AwsMySqlConnection`], a wrapper for `sqlx::MySqlConnection` that
//! routes every operation through the plugin chain (topology, failover, auth,
//! etc.).
//!
//! # What is implemented
//!
//! [`AwsMySqlConnection`] implements [`sqlx::Executor`], so `sqlx::query(..)`
//! and the `fetch_*` / `execute_*` families work as they do on a
//! `MySqlConnection`. Connection lifecycle operations are inherent methods
//! rather than a trait impl: [`begin`](AwsMySqlConnection::begin),
//! [`begin_with`](AwsMySqlConnection::begin_with),
//! [`ping`](AwsMySqlConnection::ping), [`close`](AwsMySqlConnection::close),
//! [`clear_cached_statements`](AwsMySqlConnection::clear_cached_statements),
//! [`cached_statements_size`](AwsMySqlConnection::cached_statements_size),
//! [`shrink_buffers`](AwsMySqlConnection::shrink_buffers) and
//! [`is_in_transaction`](AwsMySqlConnection::is_in_transaction).
//!
//! [`close`](AwsMySqlConnection::close) terminates a directly-opened connection
//! so the server releases its backend at once. A connection supplied by a pool
//! is returned to its pool instead; either way the connection is consumed.
//!
//! # `Connection` and `Acquire` are not implemented
//!
//! [`sqlx::Acquire`] requires `type Connection: Deref<Target = MySqlConnection>`,
//! so any implementation would have to hand out the underlying connection —
//! exactly the direct access the plugin chain exists to mediate.
//! [`sqlx::Connection`] is out of reach for a related reason: its `begin` must
//! return a `sqlx::Transaction` built from a `&mut MySqlConnection` borrow that
//! does not exist here, because the connection is moved out of shared state for
//! the duration of every call.
//!
//! This is permanent. What it costs:
//!
//! - `sqlx::migrate!().run(&mut conn)` does not compile. Run migrations over a
//!   plain `sqlx::MySqlConnection` opened outside the wrapper.
//! - `#[sqlx::test]` is unavailable.
//! - `sqlx::Pool` cannot hold these connections; it manages `MySqlConnection`
//!   directly. Enable the `deadpool-internal-pooling` feature for pooling.
//! - Library code with an `A: Acquire<'_>` bound cannot accept this type. A
//!   bound on [`sqlx::Executor`] can, and accepts a connection or a transaction
//!   interchangeably.
//!
//! # Transactions
//!
//! [`begin`](AwsMySqlConnection::begin) returns an [`AwsMySqlTransaction`],
//! which also implements [`sqlx::Executor`]. Pass it as `&mut tx` — not
//! `&mut *tx`, which is what sqlx's `Transaction` requires:
//!
//! ```no_run
//! # use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection, SqlxMySqlDriverDialect};
//! # async fn example(app: &App<SqlxMySqlDriverDialect>, url: &str) -> Result<(), sqlx::Error> {
//! # let mut conn = AwsMySqlConnection::connect(app, url).await?;
//! let mut tx = conn.begin().await?;
//! sqlx::query("insert into t values (1)").execute(&mut tx).await?;
//! tx.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! Dropping the guard without committing rolls back. For a read-only or
//! consistent-snapshot transaction, pass a `START TRANSACTION` statement to
//! [`begin_with`](AwsMySqlConnection::begin_with); MySQL's `BEGIN` accepts no
//! transaction modes, so an isolation level must be set beforehand with
//! `SET TRANSACTION ISOLATION LEVEL ...`.
//!
//! There is no `transaction(callback)` convenience. Write the commit-or-rollback
//! inline; this is what sqlx's version does anyway:
//!
//! ```no_run
//! # use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection, AwsMySqlTransaction, SqlxMySqlDriverDialect};
//! # async fn do_work(_tx: &mut AwsMySqlTransaction<'_>) -> Result<i32, sqlx::Error> { Ok(0) }
//! # async fn example(app: &App<SqlxMySqlDriverDialect>, url: &str) -> Result<i32, sqlx::Error> {
//! # let mut conn = AwsMySqlConnection::connect(app, url).await?;
//! let mut tx = conn.begin().await?;
//! match do_work(&mut tx).await {
//!     Ok(value) => {
//!         tx.commit().await?;
//!         Ok(value)
//!     }
//!     Err(err) => {
//!         tx.rollback().await?;
//!         Err(err)
//!     }
//! }
//! # }
//! ```
//!
//! A helper that runs queries without finishing the transaction should take
//! `impl sqlx::Executor<'_, Database = sqlx::MySql>` rather than naming
//! [`AwsMySqlTransaction`]: that bound accepts a connection or a transaction and
//! is the idiomatic sqlx signature. Name the type when you need to own, store or
//! return a transaction, or when the helper itself commits or rolls back.
//!
//! # Result sets are buffered, so `.fetch()` does not stream
//!
//! A protected call borrows the connection, does its work, and gives the
//! connection back before returning, so nothing may still hold it afterwards.
//! Every query therefore reads all of its rows before returning. `.fetch()` and
//! `.execute_many()` still compile and still yield rows one at a time, but those
//! rows are already in memory: peak memory scales with the whole result set, and
//! the first row arrives only once the last has been read.
//!
//! For a large scan, page with `LIMIT`/`OFFSET` or a keyset predicate so each
//! call returns a bounded chunk. `fetch_all` is unaffected, since it collects
//! either way.
//!
//! # Not available
//!
//! - Client-side column encryption: this crate declares no parameter encoder.
//! - `prepare_with` ignores its parameter-type argument. That is sqlx-mysql's
//!   own behaviour: only some backends use caller-supplied types to influence
//!   inference, and MySQL is not one of them.

pub mod client_wrapper;
pub mod connection;
pub mod connection_props;
pub mod dialect;
#[cfg(feature = "deadpool-internal-pooling")]
pub mod pooled;
#[cfg(feature = "deadpool-internal-pooling")]
pub mod pooled_profile;
pub mod query_executor;

pub use aws_advanced_rust_wrapper_core::connection_lifetime_error::ConnectionLifetimeError;
pub use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
pub use aws_advanced_rust_wrapper_core::{
    App, ClientWrapper, ConnectionStringParser, FullServiceContainer, HostAvailability,
    HostAvailabilityStrategy, HostRole, HostSpec, HostSpecBuilder, PluginChain, Properties,
    build_plugin_chain, create_standard_service_container, database_dialect::DatabaseDialect,
    driver_dialect::DriverDialect, run_execute,
};
#[cfg(feature = "iam")]
pub use aws_advanced_rust_wrapper_core::{
    AwsCredentialsProviderHandler, Credentials, DefaultAwsCredentialsHandler, FnCredentialsHandler,
    SharedCredentialsProvider,
};
#[cfg(feature = "deadpool-internal-pooling")]
pub use aws_advanced_rust_wrapper_deadpool_internal_pooling::PoolSizing;
pub use client_wrapper::SqlxMySqlConnectionWrapper;
pub use connection::{
    AwsMySqlConnection, AwsMySqlTransaction, as_connection_lifetime_error, as_failover_error,
};
pub use connection_props::SqlxMySqlConnectionStringParser;
pub use dialect::SqlxMySqlDriverDialect;
#[cfg(feature = "deadpool-internal-pooling")]
pub use pooled_profile::pooled_profile;
pub use query_executor::SqlxMySqlQueryExecutor;
