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

//! An external, user-controlled connection pool for the `aws-sqlx-postgres`
//! wrapper connection [`AwsPgConnection`], built on `deadpool`'s generic
//! `managed` module.
//!
//! The pool manages [`AwsPgConnection`] values rather than raw sqlx
//! `PgConnection`s, so every connection the pool opens runs the full wrapper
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
//! not when it is dropped. Recycle runs `ROLLBACK` when
//! `AwsPgConnection::in_transaction` reports a transaction may be open, and
//! `SELECT 1` otherwise. Either statement doubles as the health check: any
//! error discards the connection and `get()` opens a new one.
//!
//! A transaction left open stays open while the connection sits idle in the
//! pool, until the next checkout. A transaction the wrapper does not track
//! survives recycle. Tracking inspects only the first statement of each call,
//! so a raw `BEGIN` sent as a later statement of a multi-statement string
//! (`"SET x = 1; BEGIN"`) is not seen. Open transactions with `begin()` or a
//! separate `BEGIN` call to keep them tracked.
//!
//! Session settings changed with raw SQL (`SET application_name`,
//! `SET search_path`, and so on) are owned by the application and persist
//! across checkouts, as with sqlx and deadpool. To reset them, attach a
//! `post_recycle` hook by building the pool from the manager directly:
//!
//! ```no_run
//! # use std::sync::Arc;
//! # fn run(url: String, app: Arc<aws_sqlx_postgres::App<aws_sqlx_postgres::SqlxPgDriverDialect>>) {
//! use deadpool::managed::Hook;
//! use deadpool_aws_sqlx_postgres::{AwsSqlxPgManager, AwsSqlxPgPool};
//!
//! let manager = AwsSqlxPgManager::new(url, app, None);
//! let pool = AwsSqlxPgPool::builder(manager)
//!     .runtime(deadpool::Runtime::Tokio1)
//!     .post_recycle(Hook::async_fn(|conn, _metrics| {
//!         Box::pin(async move {
//!             let _ = sqlx::query("RESET ALL").execute(&mut *conn).await;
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
//! [`AwsSqlxPgPoolConfig::timeouts`], and retire old connections with
//! `Pool::retain` or a `pre_recycle` hook that inspects `Metrics`.
//!
//! Recycle runs through the wrapper plugin chain, so with the failover plugin
//! enabled a network error on an idle connection starts a failover inside
//! recycle. The recycle timeout bounds that work, and the connection is
//! discarded either way. Keep a recycle timeout set: without one, `get()` can
//! wait for the full failover timeout (300 seconds by default).
//!
//! [`AwsPgConnection`]: aws_sqlx_postgres::AwsPgConnection

mod config;
mod manager;

/// The `deadpool` version this crate is built against, so callers can name
/// `Timeouts`, `Runtime`, `PoolError`, and hooks without a matching direct
/// dependency.
pub use deadpool;

pub use config::AwsSqlxPgPoolConfig;
pub use manager::{AwsSqlxPgManager, AwsSqlxPgPool};
