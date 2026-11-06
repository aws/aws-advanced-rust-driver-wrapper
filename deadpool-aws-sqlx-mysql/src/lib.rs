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

//! An external, user-controlled connection pool for the `aws-sqlx-mysql`
//! wrapper connection [`AwsMySqlConnection`], built on `deadpool`'s generic
//! `managed` module.
//!
//! The pool manages [`AwsMySqlConnection`] values rather than raw sqlx
//! `MySqlConnection`s, so every connection the pool opens runs the full wrapper
//! plugin chain (IAM authentication, failover, topology discovery, and so on).
//! Callers get deadpool's checkout/return ergonomics with full wrapper
//! behavior, and can still run sqlx's `Executor`-based query API on each
//! checked-out connection.
//!
//! The pooled connection is not generic over TLS: TLS is handled by sqlx
//! through the connection URL, so the manager, pool alias, and builder are all
//! plain, non-generic types.
//!
//! # Recycling
//!
//! deadpool recycles a connection when it is next checked out with `get()`,
//! not when it is dropped. Recycle runs `SELECT 1` as a health check (a
//! failure discards the connection and opens a new one) and, if the wrapper
//! tracks an open transaction, `ROLLBACK`. A transaction opened with raw
//! `BEGIN` therefore stays open while the connection sits idle in the pool.
//!
//! Session state changed with raw SQL (`SET autocommit = 0`, `SET sql_mode`,
//! user variables, and so on) is owned by the application and persists across
//! checkouts, as with sqlx and deadpool. To reset it, attach a `post_recycle`
//! hook by building the pool from the manager directly:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # fn run(url: String, app: Arc<aws_sqlx_mysql::App<aws_sqlx_mysql::SqlxMySqlDriverDialect>>) {
//! use deadpool::managed::Hook;
//! use deadpool_aws_sqlx_mysql::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};
//!
//! let manager = AwsSqlxMySqlManager::new(url, app, None);
//! let pool = AwsSqlxMySqlPool::builder(manager)
//!     .runtime(deadpool::Runtime::Tokio1)
//!     .post_recycle(Hook::async_fn(|conn, _metrics| {
//!         Box::pin(async move {
//!             let _ = sqlx::query("SET @my_var = NULL").execute(&mut *conn).await;
//!             Ok(())
//!         })
//!     }))
//!     .build();
//! # }
//! ```
//!
//! Unlike sqlx's own pool, connections have no maximum lifetime or idle
//! timeout, and checkout has no wait timeout by default. The builder bounds
//! recycle at 5 seconds; set the others with
//! [`AwsSqlxMySqlPoolConfig::timeouts`], and retire old connections with
//! `Pool::retain` or a `pre_recycle` hook that inspects `Metrics`.
//!
//! [`AwsMySqlConnection`]: aws_sqlx_mysql::AwsMySqlConnection

mod config;
mod manager;

pub use config::AwsSqlxMySqlPoolConfig;
pub use manager::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};

#[cfg(test)]
mod wiring_tests {
    //! Compile-only wiring checks: the crate's public re-export surface and the
    //! `Manager` associated-type bindings. These open no connection and need no
    //! database; a successful build is the assertion.

    // Re-export surface: this `use` of the crate-root path fails to compile if
    // any of these items is not re-exported from the crate root.
    #[allow(unused_imports)]
    use crate::{AwsSqlxMySqlManager, AwsSqlxMySqlPool, AwsSqlxMySqlPoolConfig};

    use aws_sqlx_mysql::AwsMySqlConnection;
    use deadpool::managed::{Manager, Pool};

    /// A reflexive marker trait: `T: SameAs<U>` holds only when `T` and `U` are
    /// the same type, so a type-equality assertion becomes a trait bound.
    trait SameAs<T> {}
    impl<T> SameAs<T> for T {}

    fn assert_type_eq<T, U>()
    where
        T: SameAs<U>,
    {
    }

    /// Compile-time proof that the pool alias equals the spelled-out deadpool
    /// pool type and that the manager binds `Type = AwsMySqlConnection` and
    /// `Error = sqlx::Error`.
    #[test]
    fn public_types_bind_as_expected() {
        assert_type_eq::<AwsSqlxMySqlPool, Pool<AwsSqlxMySqlManager>>();
        assert_type_eq::<<AwsSqlxMySqlManager as Manager>::Type, AwsMySqlConnection>();
        assert_type_eq::<<AwsSqlxMySqlManager as Manager>::Error, sqlx::Error>();

        // `AwsSqlxMySqlPoolConfig::new` is reachable through the public surface.
        let _ctor: fn(
            &'static str,
            std::sync::Arc<aws_sqlx_mysql::App<aws_sqlx_mysql::SqlxMySqlDriverDialect>>,
        ) -> AwsSqlxMySqlPoolConfig = AwsSqlxMySqlPoolConfig::new;
    }
}
