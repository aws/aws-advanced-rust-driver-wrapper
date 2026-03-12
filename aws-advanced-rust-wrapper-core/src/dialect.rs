//! Database and driver dialects (Proposal B split).
//!
//! - **Database dialect**: query strings only (hardcoded for Aurora PG in POC)
//! - **Driver dialect**: creates ClientWrapper from connection props and runs topology query (takes DatabaseDialect from plugin manager)

use crate::client_wrapper::ClientWrapper;
use crate::connection_props::ConnectionProps;
use crate::host_info::HostSpec;
use std::future::Future;
use std::pin::Pin;

/// Database dialect: provides SQL strings for topology and related operations.
/// Does NOT execute queries or parse results.
pub trait DatabaseDialect: Send + Sync {
    /// Aurora PG topology query. Returns SERVER_ID only (POC).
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
/// Returns `Ok(None)` when the query returns 0 rows (e.g. keep initial connection).
pub type TopologyRowFuture<'a, E> =
    Pin<Box<dyn Future<Output = Result<Option<HostSpec>, E>> + Send + 'a>>;

/// Driver dialect: create ClientWrapper from connection props and run topology query.
/// Each driver (sqlx, tokio-postgres) implements this. Does NOT implement DatabaseDialect;
/// the plugin manager holds a DatabaseDialect (e.g. AuroraPgDatabaseDialect) separately.
pub trait DriverDialect: Send + Sync {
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
    /// parse the first row if any, and return it as HostSpec. Returns Ok(None) when there are 0 rows.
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
        "SELECT SERVER_ID \
         FROM pg_catalog.aurora_replica_status() \
         WHERE EXTRACT(EPOCH FROM (pg_catalog.NOW() - LAST_UPDATE_TIMESTAMP)) <= 300 \
            OR SESSION_ID = 'MASTER_SESSION_ID' \
            OR LAST_UPDATE_TIMESTAMP IS NULL"
    }

    fn node_id_query(&self) -> &'static str {
        "SELECT aurora_db_instance_identifier()"
    }

    fn is_reader_query(&self) -> &'static str {
        "SELECT pg_is_in_recovery()"
    }
}
