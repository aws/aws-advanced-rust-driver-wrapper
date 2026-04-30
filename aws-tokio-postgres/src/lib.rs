#![forbid(unsafe_code)]

//! AWS RDS IAM authentication wrapper for tokio-postgres.
//!
//! Use `aws_tokio_postgres::connect(conn_str, NoTls)` to get an `AwsClient`.
//! The Connection is driven inside the wrapper (Option A: wrapper-owned connection).
//!
//! Query methods on `AwsClient` return `Result<T, WrapError>` (wrapper + driver errors).

mod client;
mod client_wrapper;
mod connection_props;
mod dialect;
mod error;
mod generic_client;
mod transaction;

pub use client::AwsClient;
pub use generic_client::AwsGenericClient;
pub use transaction::AwsTransaction;
pub use client_wrapper::TokioPgClientWrapper;
pub use connection_props::TokioPgConnectionStringParser;
pub use dialect::{TokioDriverDialect, TopologyQueryError};
pub use error::WrapError;

pub use tokio_postgres::NoTls;

/// Connect using a libpq-style connection string and TLS connector.
/// Calls the open pipeline only; the dialect creates the wrapper, which opens the connection in its constructor.
///
/// ```ignore
/// let client = aws_tokio_postgres::connect("host=localhost user=postgres", NoTls).await?;
/// let rows = client.query("SELECT 1", &[]).await?;
/// ```
pub async fn connect<Tls>(
    conn_str: &str,
    tls: Tls,
) -> Result<AwsClient<Tls>, WrapError>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    AwsClient::connect(conn_str, tls).await
}
