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

//! tokio-postgres DriverDialect: creates TokioPgClientWrapper from connection props via the open pipeline.
//! Holds TLS configuration used when opening connections.
//!
//! Converts `tokio_postgres::Error` to `DriverError` internally via `pg_driver_error`
//! in both `create_client_wrapper` and the query executor.

use crate::client_wrapper::TokioPgClientWrapper;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::query_executor::{TokioPgQueryExecutor, pg_driver_error};
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, CreateWrapperFuture, driver_dialect::DatabaseFamily,
    driver_dialect::DriverDialect, properties::Properties, property_definition,
};
use tokio_postgres::Socket;

/// tokio-postgres Aurora PostgreSQL driver dialect. Holds TLS configuration;
/// `create_client_wrapper` opens the connection via TokioPgClientWrapper::connect.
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
    type Executor<'a> = TokioPgQueryExecutor<'a>;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }

    fn create_client_wrapper(&self, props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let conn_str = TokioPgConnectionStringParser.build_url(props, host, port);
        let tls = self.tls.clone();
        Box::pin(async move {
            TokioPgClientWrapper::connect(&conn_str, tls)
                .await
                .map_err(pg_driver_error)
        })
    }

    fn query_executor<'a>(&self, wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        TokioPgQueryExecutor::new(wrapper.inner_mut())
    }
}
