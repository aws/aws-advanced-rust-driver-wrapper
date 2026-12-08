// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// Licensed under the Apache License, Version 2.0 (the "License").

//! A `deadpool` pool of [`AwsClient`] values. Every pooled connection runs
//! the full wrapper plugin chain.
//!
//! [`AwsClient`]: aws_advanced_rust_wrapper_tokio_postgres::AwsClient
//!
//! # Example
//!
//! ```no_run
//! # async fn run<Tls>(conn_str: &str, tls: Tls, app: std::sync::Arc<
//! #     aws_advanced_rust_wrapper_tokio_postgres::App<aws_advanced_rust_wrapper_tokio_postgres::TokioDriverDialect<Tls>>>)
//! #     -> Result<(), Box<dyn std::error::Error>>
//! # where
//! #     Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket>
//! #         + Clone + Send + Sync + 'static,
//! #     Tls::Stream: Send + 'static,
//! #     Tls::TlsConnect: Send,
//! #     <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
//! # {
//! use aws_advanced_rust_wrapper_deadpool_tokio_postgres::AwsPostgresPoolConfig;
//!
//! let pool = AwsPostgresPoolConfig::new(conn_str, tls, app)
//!     .max_size(16)
//!     .build()?;
//!
//! let mut client = pool.get().await?;
//! # let _ = &mut client;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod config;
mod manager;

/// Re-exported so callers can name `Timeouts`, `Runtime`, `PoolError`, and
/// hooks without a matching direct dependency.
pub use deadpool;

pub use config::AwsPostgresPoolConfig;
pub use manager::{AwsPostgresManager, AwsPostgresPool};
