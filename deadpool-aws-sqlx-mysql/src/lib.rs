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
//! not when it is dropped. Recycle always runs `ROLLBACK`, which ends any
//! transaction the previous borrower left open, including one the wrapper does
//! not track (for example after `SET SESSION autocommit = 0`). It doubles as
//! the health check: any error discards the connection and `get()` opens a new
//! one. A transaction left open stays open while the connection sits idle in
//! the pool, until the next checkout.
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
//! Recycle runs through the wrapper plugin chain, so with the failover plugin
//! enabled a network error on an idle connection starts a failover inside
//! recycle. The recycle timeout bounds that work, and the connection is
//! discarded either way. Keep a recycle timeout set: without one, `get()` can
//! wait for the full failover timeout (300 seconds by default).
//!
//! [`AwsMySqlConnection`]: aws_sqlx_mysql::AwsMySqlConnection

mod config;
mod manager;

/// The `deadpool` version this crate is built against, so callers can name
/// `Timeouts`, `Runtime`, `PoolError`, and hooks without a matching direct
/// dependency.
pub use deadpool;

pub use config::AwsSqlxMySqlPoolConfig;
pub use manager::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};
