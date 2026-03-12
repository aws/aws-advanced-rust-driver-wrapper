//! sqlx DriverDialect: creates SqlxPgConnectionWrapper from connection props via open pipeline.

use aws_advanced_rust_wrapper_core::{
    client_wrapper::ClientWrapper,
    connection_props::ConnectionProps,
    dialect::{AuroraPgDatabaseDialect, DatabaseDialect, DriverDialect, TopologyRowFuture},
    host_info::{HostRole, HostSpec},
    CreateWrapperFuture,
};
use crate::client_wrapper::SqlxPgConnectionWrapper;
use crate::connection_props::PgConnectionProps;
use sqlx::Row;

/// sqlx Aurora PostgreSQL driver dialect. Implements DriverDialect; create_client_wrapper
/// opens the connection inside SqlxPgConnectionWrapper::connect.
#[derive(Debug, Default)]
pub struct SqlxDriverDialect(AuroraPgDatabaseDialect);

impl DatabaseDialect for SqlxDriverDialect {
    fn topology_query(&self) -> &'static str {
        self.0.topology_query()
    }

    fn node_id_query(&self) -> &'static str {
        self.0.node_id_query()
    }

    fn is_reader_query(&self) -> &'static str {
        self.0.is_reader_query()
    }
}

impl DriverDialect for SqlxDriverDialect {
    type Wrapper = SqlxPgConnectionWrapper;
    type Props = PgConnectionProps;
    type Error = sqlx::Error;

    fn create_client_wrapper(
        &self,
        props: Self::Props,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        let url = props.to_url_for_host(
            props.host().unwrap_or("localhost"),
            props.port().unwrap_or(5432),
        );
        Box::pin(async move { SqlxPgConnectionWrapper::connect(&url).await })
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
            let row = sqlx::query(dialect.topology_query())
                .fetch_one(wrapper.inner_mut())
                .await?;
            parse_topology_row(row, instance_host_pattern, default_port)
                .map_err(|e| sqlx::Error::Decode(e))
        })
    }
}

fn parse_topology_row(
    row: sqlx::postgres::PgRow,
    instance_host_pattern: &str,
    default_port: u16,
) -> Result<HostSpec, Box<dyn std::error::Error + Send + Sync>> {
    let server_id: String = row.try_get(0)?;
    let is_writer: bool = row.try_get(1)?;
    let _cpu: f64 = row.try_get::<f64, _>(2).unwrap_or(0.0);
    let replica_lag_ms: i64 = row.try_get(3).unwrap_or(0);
    let host = instance_host_pattern.replace('?', &server_id);
    let role = if is_writer {
        HostRole::Writer
    } else {
        HostRole::Reader
    };
    let weight = replica_lag_ms;
    Ok(HostSpec::new(server_id, host, default_port, role, weight))
}
