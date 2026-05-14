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

//! sqlx DriverDialect: creates SqlxPgConnectionWrapper from connection props via open pipeline.

use aws_advanced_rust_wrapper_core::{
    client_wrapper::ClientWrapper,
    database_dialect::Dialect,
    driver_dialect::{DriverDialect, TopologyRowFuture},
    host_info::{HostRole, HostSpec},
    properties::Properties,
    property_definition,
    CreateWrapperFuture,
};
use crate::client_wrapper::SqlxPgConnectionWrapper;
use crate::connection_props::SqlxPgConnectionStringParser;
use aws_advanced_rust_wrapper_core::connection_props::ConnectionStringParser;
use sqlx::Row;

/// sqlx Aurora PostgreSQL driver dialect. Implements DriverDialect; create_client_wrapper
/// opens the connection inside SqlxPgConnectionWrapper::connect.
/// Database dialect is provided by the plugin manager.
#[derive(Debug, Default)]
pub struct SqlxDriverDialect;

impl DriverDialect for SqlxDriverDialect {
    type Wrapper = SqlxPgConnectionWrapper;
    type Error = sqlx::Error;

    fn create_client_wrapper(
        &self,
        props: &Properties,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        let parser = SqlxPgConnectionStringParser;
        let host = property_definition::HOST.get_string(props).unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let url = parser.build_url(props, host, port);
        Box::pin(async move { SqlxPgConnectionWrapper::connect(&url).await })
    }

    fn query_topology_row<'a>(
        &'a self,
        wrapper: &'a mut Self::Wrapper,
        dialect: &'a (impl Dialect + ?Sized),
        instance_host_pattern: &'a str,
        default_port: u16,
    ) -> TopologyRowFuture<'a, Self::Error> {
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
    Ok(HostSpec::new(
        server_id,
        host,
        default_port,
        HostRole::Reader,
        0,
    ))
}
