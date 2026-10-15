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

pub use config::AwsPostgresPoolConfig;
pub use manager::{AwsPostgresManager, AwsPostgresPool};
