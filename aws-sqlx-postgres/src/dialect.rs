//! sqlx DriverDialect: creates SqlxPgConnectionWrapper from connection props via open pipeline.

use aws_advanced_rust_wrapper_core::{
    client_wrapper::ClientWrapper,
    connection_props::ConnectionProps,
    dialect::{DatabaseDialect, DriverDialect, TopologyRowFuture},
    host_info::{HostRole, HostSpec},
    CreateWrapperFuture,
};
use crate::client_wrapper::SqlxPgConnectionWrapper;
use crate::connection_props::PgConnectionProps;
use sqlx::Row;

/// sqlx Aurora PostgreSQL driver dialect. Implements DriverDialect; create_client_wrapper
/// opens the connection inside SqlxPgConnectionWrapper::connect.
/// Database dialect is provided by the plugin manager.
#[derive(Debug, Default)]
pub struct SqlxDriverDialect;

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
            let rows = sqlx::query(dialect.topology_query())
                .fetch_all(wrapper.inner_mut())
                .await?;
            Ok(rows
                .into_iter()
                .next()
                .and_then(|row| parse_topology_row(row, instance_host_pattern, default_port).ok()))
        })
    }
}

fn parse_topology_row(
    row: sqlx::postgres::PgRow,
    instance_host_pattern: &str,
    default_port: u16,
) -> Result<HostSpec, Box<dyn std::error::Error + Send + Sync>> {
    let server_id: String = row.try_get(0)?;
    let host = instance_host_pattern.replace('?', &server_id);
    // Only SERVER_ID in query for now; default to Reader, weight 0.
    Ok(HostSpec::new(
        server_id,
        host,
        default_port,
        HostRole::Reader,
        0,
    ))
}
