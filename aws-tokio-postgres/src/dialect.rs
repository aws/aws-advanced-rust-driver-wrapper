//! tokio-postgres DriverDialect: creates TokioPgClientWrapper from connection props via open pipeline.
//! Holds TLS so that create_client_wrapper can open the connection inside the wrapper.

use aws_advanced_rust_wrapper_core::{
    client_wrapper::ClientWrapper,
    connection_props::ConnectionProps,
    dialect::{
        AuroraPgDatabaseDialect, DatabaseDialect, DriverDialect, TopologyRowFuture,
    },
    host_info::{HostRole, HostSpec},
    CreateWrapperFuture,
};
use crate::client_wrapper::TokioPgClientWrapper;
use crate::connection_props::TokioPgConnectionProps;
use std::fmt;
use tokio_postgres::Socket;

/// Error from running or parsing the topology query (driver or parse failure).
#[derive(Debug)]
pub enum TopologyQueryError {
    Driver(tokio_postgres::Error),
    Parse(String),
}

impl fmt::Display for TopologyQueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TopologyQueryError::Driver(e) => write!(f, "topology query failed: {}", e),
            TopologyQueryError::Parse(e) => write!(f, "topology parse failed: {}", e),
        }
    }
}

impl std::error::Error for TopologyQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TopologyQueryError::Driver(e) => Some(e),
            TopologyQueryError::Parse(_) => None,
        }
    }
}

impl From<tokio_postgres::Error> for TopologyQueryError {
    fn from(e: tokio_postgres::Error) -> Self {
        TopologyQueryError::Driver(e)
    }
}

/// tokio-postgres Aurora PostgreSQL driver dialect. Holds TLS; create_client_wrapper
/// opens the connection inside TokioPgClientWrapper::connect.
pub struct TokioDriverDialect<T> {
    tls: T,
    inner: AuroraPgDatabaseDialect,
}

impl<T> TokioDriverDialect<T> {
    pub fn new(tls: T) -> Self {
        Self {
            tls,
            inner: AuroraPgDatabaseDialect::default(),
        }
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for TokioDriverDialect<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioDriverDialect")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T> DatabaseDialect for TokioDriverDialect<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync,
    T::Stream: Send + 'static,
{
    fn topology_query(&self) -> &'static str {
        self.inner.topology_query()
    }

    fn node_id_query(&self) -> &'static str {
        self.inner.node_id_query()
    }

    fn is_reader_query(&self) -> &'static str {
        self.inner.is_reader_query()
    }
}

impl<T> DriverDialect for TokioDriverDialect<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    type Wrapper = TokioPgClientWrapper;
    type Props = TokioPgConnectionProps;
    type Error = TopologyQueryError;

    fn create_client_wrapper(
        &self,
        props: Self::Props,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        let conn_str = props.to_connection_string_for_host(
            props.host().unwrap_or("localhost"),
            props.port().unwrap_or(5432),
        );
        let tls = self.tls.clone();
        Box::pin(async move {
            TokioPgClientWrapper::connect(&conn_str, tls).await.map_err(Into::into)
        })
    }

    fn query_topology_row<'a>(
        &'a self,
        wrapper: &'a mut Self::Wrapper,
        dialect: &'a impl DatabaseDialect,
        instance_host_pattern: &'a str,
        default_port: u16,
    ) -> TopologyRowFuture<'a, Self::Error> {
        let default_port = default_port;
        Box::pin(async move {
            let row = wrapper
                .inner_mut()
                .query_one(dialect.topology_query(), &[])
                .await?;
            parse_topology_row(row, instance_host_pattern, default_port)
                .map_err(|e| TopologyQueryError::Parse(e.to_string()))
        })
    }
}

fn parse_topology_row(
    row: tokio_postgres::Row,
    instance_host_pattern: &str,
    default_port: u16,
) -> Result<HostSpec, Box<dyn std::error::Error + Send + Sync>> {
    let server_id: String = row.get(0);
    let is_writer: bool = row.get(1);
    let _cpu: f64 = row.get(2);
    let replica_lag_ms: i64 = row.get::<usize, i64>(3);
    let host = instance_host_pattern.replace('?', &server_id);
    let role = if is_writer {
        HostRole::Writer
    } else {
        HostRole::Reader
    };
    Ok(HostSpec::new(server_id, host, default_port, role, replica_lag_ms))
}
