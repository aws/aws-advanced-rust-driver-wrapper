//! Database and driver dialects (Proposal B split).
//!
//! - **Database dialect**: query strings only (hardcoded for Aurora PG in POC)
//! - **Driver dialect**: extends DatabaseDialect, parses topology results, and creates ClientWrapper from connection props

use crate::client_wrapper::ClientWrapper;
use crate::connection_props::ConnectionProps;
use crate::host_info::HostSpec;
use std::future::Future;
use std::pin::Pin;

/// Database dialect: provides SQL strings for topology and related operations.
/// Does NOT execute queries or parse results.
pub trait DatabaseDialect: Send + Sync {
    /// Aurora PG topology query. Returns SERVER_ID, is_writer, CPU, replica_lag, last_update.
    fn topology_query(&self) -> &'static str;

    /// Query to get current instance identifier.
    fn node_id_query(&self) -> &'static str;

    /// Query to check if current connection is a reader.
    fn is_reader_query(&self) -> &'static str;
}

/// Future returned by `create_client_wrapper`. Boxed to allow async trait method.
pub type CreateWrapperFuture<'a, W, E> =
    Pin<Box<dyn Future<Output = Result<W, E>> + Send + 'a>>;

/// Future returned by `query_topology_row`. Boxed to allow async trait method.
pub type TopologyRowFuture<'a, E> =
    Pin<Box<dyn Future<Output = Result<HostSpec, E>> + Send + 'a>>;

/// Driver dialect: DatabaseDialect + topology query + create ClientWrapper from connection props.
/// Each driver (sqlx, tokio-postgres) implements this. The open pipeline calls
/// `create_client_wrapper(props)`; the wrapper constructor opens the connection.
/// Topology is obtained via `query_topology_row` (run query + parse → HostSpec).
pub trait DriverDialect: DatabaseDialect + Send + Sync {
    /// The ClientWrapper type for this driver. Connection is opened inside its constructor.
    type Wrapper: ClientWrapper + Send;

    /// Connection props type for this driver (e.g. PgConnectionProps, TokioPgConnectionProps).
    type Props: ConnectionProps;

    /// Error type (wrapper creation, topology query, etc.).
    type Error: std::error::Error + Send + Sync + 'static;

    /// Create the ClientWrapper from connection props. The wrapper constructor opens the connection.
    fn create_client_wrapper(
        &self,
        props: Self::Props,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error>;

    /// Run the topology query using the wrapper's connection and the given database dialect,
    /// parse the first row, and return it as HostSpec.
    fn query_topology_row<'a>(
        &'a self,
        wrapper: &'a mut Self::Wrapper,
        dialect: &'a impl DatabaseDialect,
        instance_host_pattern: &'a str,
        default_port: u16,
    ) -> TopologyRowFuture<'a, Self::Error>;
}

/// Hardcoded Aurora PostgreSQL database dialect (POC).
#[derive(Debug, Default)]
pub struct AuroraPgDatabaseDialect;

impl DatabaseDialect for AuroraPgDatabaseDialect {
    fn topology_query(&self) -> &'static str {
        "SELECT SERVER_ID, CASE WHEN SESSION_ID = 'MASTER_SESSION_ID' THEN TRUE ELSE FALSE END, \
         CPU, COALESCE(REPLICA_LAG_IN_MSEC, 0), LAST_UPDATE_TIMESTAMP \
         FROM aurora_replica_status() \
         WHERE EXTRACT(EPOCH FROM(NOW() - LAST_UPDATE_TIMESTAMP)) <= 300 OR SESSION_ID = 'MASTER_SESSION_ID' \
         OR LAST_UPDATE_TIMESTAMP IS NULL"
    }

    fn node_id_query(&self) -> &'static str {
        "SELECT aurora_db_instance_identifier()"
    }

    fn is_reader_query(&self) -> &'static str {
        "SELECT pg_is_in_recovery()"
    }
}
