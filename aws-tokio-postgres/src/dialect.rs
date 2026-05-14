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

//! tokio-postgres DriverDialect: creates TokioPgClientWrapper from connection props via open pipeline.
//! Holds TLS so that create_client_wrapper can open the connection inside the wrapper.

use aws_advanced_rust_wrapper_core::{
    client_wrapper::ClientWrapper,
    database_dialect::Dialect,
    driver_dialect::{DriverDialect, TopologyRowFuture},
    host_info::{HostRole, HostSpec},
    properties::Properties,
    property_definition,
    CreateWrapperFuture,
};
use aws_advanced_rust_wrapper_core::connection_props::ConnectionStringParser;
use crate::client_wrapper::TokioPgClientWrapper;
use crate::connection_props::TokioPgConnectionStringParser;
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
/// Database dialect (e.g. topology query string) is provided by the plugin manager.
pub struct TokioDriverDialect<T> {
    tls: T,
}

impl<T> TokioDriverDialect<T> {
    pub fn new(tls: T) -> Self {
        Self { tls }
    }
}

impl<T> std::fmt::Debug for TokioDriverDialect<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokioDriverDialect").finish()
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
    type Error = TopologyQueryError;

    fn create_client_wrapper(
        &self,
        props: &Properties,
    ) -> CreateWrapperFuture<'_, Self::Wrapper, Self::Error> {
        let host = property_definition::HOST.get_string(props).unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let conn_str = TokioPgConnectionStringParser.build_url(props, host, port);
        let tls = self.tls.clone();
        Box::pin(async move {
            TokioPgClientWrapper::connect(&conn_str, tls).await.map_err(Into::into)
        })
    }

    fn query_topology_row<'a>(
        &'a self,
        wrapper: &'a mut Self::Wrapper,
        dialect: &'a (impl Dialect + ?Sized),
        instance_host_pattern: &'a str,
        default_port: u16,
    ) -> TopologyRowFuture<'a, Self::Error> {
        Box::pin(async move {
            let rows = wrapper
                .inner_mut()
                .query(dialect.topology_query(), &[])
                .await?;
            Ok(rows
                .into_iter()
                .next()
                .and_then(|row| parse_topology_row(row, instance_host_pattern, default_port).ok()))
        })
    }
}

fn parse_topology_row(
    row: tokio_postgres::Row,
    instance_host_pattern: &str,
    default_port: u16,
) -> Result<HostSpec, Box<dyn std::error::Error + Send + Sync>> {
    let server_id: String = row.get(0);
    let host = instance_host_pattern.replace('?', &server_id);
    Ok(HostSpec::new(
        server_id,
        host,
        default_port,
        HostRole::Reader,
        0,
    ))
}
