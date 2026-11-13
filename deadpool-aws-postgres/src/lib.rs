// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! An external, user-controlled connection pool for the `aws-tokio-postgres`
//! wrapper client [`AwsClient`], built on `deadpool`'s generic `managed`
//! module.
//!
//! The pool manages [`AwsClient`] values rather than raw `tokio_postgres`
//! clients, so every connection the pool opens runs the full wrapper plugin
//! chain (IAM authentication, failover, topology discovery, and so on).
//! Callers get deadpool's checkout/return ergonomics with full wrapper
//! behavior.
//!
//! # Recycling
//!
//! deadpool recycles a connection when it is next checked out with `get()`,
//! not when it is dropped. Recycle runs `ROLLBACK`, which ends any transaction
//! the previous borrower left open (including one from a dropped
//! `AwsTransaction`, a raw `BEGIN`, or a transaction aborted by a failed
//! statement) and doubles as the health check. Any error discards the
//! connection and `get()` opens a new one. A transaction left open stays open
//! while the connection sits idle in the pool, until the next checkout.
//!
//! Session settings changed with raw SQL (`SET application_name`,
//! `SET search_path`, and so on) are owned by the application and persist
//! across checkouts, as with deadpool-postgres's default recycling. To reset
//! them, attach a `post_recycle` hook by building the pool from
//! [`AwsPostgresManager`] with `AwsPostgresPool::builder`.
//!
//! Connections have no maximum lifetime or idle timeout, and checkout has no
//! wait timeout by default. The builder bounds recycle at 5 seconds; set the
//! others with [`AwsPostgresPoolConfig::timeouts`], and retire old connections
//! with `Pool::retain` or a `pre_recycle` hook that inspects `Metrics`.
//!
//! Recycle runs through the wrapper plugin chain, so with the failover plugin
//! enabled a network error on an idle connection starts a failover inside
//! recycle. The recycle timeout bounds that work, and the connection is
//! discarded either way. Keep a recycle timeout set: without one, `get()` can
//! wait for the full failover timeout (300 seconds by default).
//!
//! [`AwsClient`]: aws_tokio_postgres::AwsClient
//!
//! # Example
//!
//! ```no_run
//! # async fn run<Tls>(conn_str: &str, tls: Tls, app: std::sync::Arc<
//! #     aws_tokio_postgres::App<aws_tokio_postgres::TokioDriverDialect<Tls>>>)
//! #     -> Result<(), Box<dyn std::error::Error>>
//! # where
//! #     Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket>
//! #         + Clone + Send + Sync + 'static,
//! #     Tls::Stream: Send + 'static,
//! #     Tls::TlsConnect: Send,
//! #     <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
//! # {
//! use deadpool_aws_postgres::AwsPostgresPoolConfig;
//!
//! let pool = AwsPostgresPoolConfig::new(conn_str, tls, app)
//!     .max_size(16)
//!     .build()?;
//!
//! let mut client = pool.get().await?;
//! // Call AwsClient methods directly on the checked-out object.
//! # let _ = &mut client;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod config;
mod manager;

/// The `deadpool` version this crate is built against, so callers can name
/// `Timeouts`, `Runtime`, `PoolError`, and hooks without a matching direct
/// dependency.
pub use deadpool;

pub use config::AwsPostgresPoolConfig;
pub use manager::{AwsPostgresManager, AwsPostgresPool};
