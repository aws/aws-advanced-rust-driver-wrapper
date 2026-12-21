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

//! AWS Advanced Rust Driver Wrapper for tokio-postgres.
//!
//! Use [`connect`] to get an [`AwsClient`], a wrapper for
//! `tokio_postgres::Client` that routes every operation through the plugin
//! chain (topology, failover, auth, etc.). The connection is driven inside the
//! wrapper by a background task. Methods return `Result<T, Error>`.
//! Drop the client to close the connection.
//!
//! Driver calls without a wrapper method, such as `query_raw` or `copy_in`, go
//! through [`execute_with`](AwsClient::execute_with); read its limits first.
//!
//! # Transactions
//!
//! [`transaction`](AwsClient::transaction) and
//! [`build_transaction`](AwsClient::build_transaction) return an
//! [`AwsTransaction`] guard:
//!
//! ```no_run
//! # use aws_advanced_rust_wrapper_tokio_postgres::{AwsClient, AwsGenericClient, IsolationLevel, NoTls, Error};
//! # async fn example(client: &mut AwsClient<NoTls>) -> Result<(), Error> {
//! let mut tx = client
//!     .build_transaction()
//!     .isolation_level(IsolationLevel::RepeatableRead)
//!     .start()
//!     .await?;
//! tx.execute("UPDATE t SET n = n + 1", &[]).await?;
//! tx.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! A failover inside a transaction fails the call with
//! [`FailoverError::TransactionStateUnknown`]; start a new transaction to retry.
//!
//! See the [documentation site](https://aws.github.io/aws-advanced-wrapper-docs/rust/overview)
//! for failover behavior, savepoints, query cancellation and unsupported
//! features.

mod bound_params;
mod client;
mod client_wrapper;
mod connection_props;
#[cfg(feature = "kms")]
mod decrypt_read;
mod dialect;
#[cfg(feature = "kms")]
mod encode_probe;
mod generic_client;
#[cfg(feature = "deadpool-internal-pooling")]
mod pooled;
#[cfg(feature = "deadpool-internal-pooling")]
mod pooled_profile;
pub mod query_executor;
mod row;
mod statement;
#[cfg(test)]
mod test_support;
mod transaction;
mod transaction_builder;

pub use aws_advanced_rust_wrapper_core::App;
pub use aws_advanced_rust_wrapper_core::Error;
pub use aws_advanced_rust_wrapper_core::connection_lifetime_error::ConnectionLifetimeError;
pub use aws_advanced_rust_wrapper_core::failover_error::FailoverError;
#[cfg(feature = "iam")]
pub use aws_advanced_rust_wrapper_core::{
    AwsCredentialsProviderHandler, Credentials, DefaultAwsCredentialsHandler, FnCredentialsHandler,
    SharedCredentialsProvider,
};
#[cfg(feature = "deadpool-internal-pooling")]
pub use aws_advanced_rust_wrapper_deadpool_internal_pooling::PoolSizing;
pub use client::{AwsClient, ExecuteWithFuture};
pub use client_wrapper::TokioPgClientWrapper;
pub use connection_props::TokioPgConnectionStringParser;
pub use dialect::TokioDriverDialect;
#[cfg(feature = "kms")]
pub use encode_probe::{encode_param, wire_type};
pub use generic_client::AwsGenericClient;
#[cfg(feature = "deadpool-internal-pooling")]
pub use pooled::TokioPooledConn;
#[cfg(feature = "deadpool-internal-pooling")]
pub use pooled_profile::pooled_profile;
pub use query_executor::TokioPgQueryExecutor;
pub use row::{AwsRowIndex, Row, RowError};
pub use statement::{AwsStatement, ToAwsStatement, ToAwsStatementType};
pub use transaction::AwsTransaction;
pub use transaction_builder::AwsTransactionBuilder;

pub use tokio_postgres::{IsolationLevel, NoTls};

/// Connect using a libpq-style connection string and TLS connector, applying
/// the default configuration.
///
/// To apply a registered configuration profile, use [`connect_with_profile`], or
/// set the `wrapper_profile_name` property in `conn_str`.
///
/// ```ignore
/// let app = aws_advanced_rust_wrapper_tokio_postgres::App::new();
/// let mut client = aws_advanced_rust_wrapper_tokio_postgres::connect(&app, "host=localhost user=postgres", NoTls).await?;
/// let rows = client.query("SELECT 1", &[]).await?;
/// ```
pub async fn connect<Tls>(
    app: &App<TokioDriverDialect<Tls>>,
    conn_str: &str,
    tls: Tls,
) -> Result<AwsClient<Tls>, Error>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    AwsClient::connect(conn_str, tls, app).await
}

/// Connect using a libpq-style connection string and TLS connector, applying
/// the registered configuration profile `profile_name`.
///
/// An unregistered profile name is a configuration error.
pub async fn connect_with_profile<Tls>(
    app: &App<TokioDriverDialect<Tls>>,
    conn_str: &str,
    tls: Tls,
    profile_name: &str,
) -> Result<AwsClient<Tls>, Error>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    AwsClient::connect_with_profile(conn_str, tls, app, profile_name).await
}
