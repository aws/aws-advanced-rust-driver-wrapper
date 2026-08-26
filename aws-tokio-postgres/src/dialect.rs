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
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, CreateWrapperFuture, driver_dialect::DatabaseFamily,
    driver_dialect::DriverDialect, properties::Properties, property_definition,
};
use tokio_postgres::Socket;

/// tokio-postgres Aurora PostgreSQL driver dialect. Holds TLS configuration;
/// `create_client_wrapper` opens the connection via TokioPgClientWrapper::connect.
/// Database dialect (e.g. topology query string) is provided by the plugin manager.
#[derive(Clone)]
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

    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        vec![
            DBMethod::new("execute", false, false, false, false),
            DBMethod::new("query", false, false, false, false),
            DBMethod::new("query_one", false, false, false, false),
            DBMethod::new("query_opt", false, false, false, false),
            DBMethod::new("batch_execute", false, false, false, false),
            DBMethod::new("simple_query", false, false, false, false),
        ]
    }

    fn open_transaction_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new("begin", false, false, false, false)]
    }

    fn close_transaction_methods(&self) -> Vec<DBMethod> {
        vec![
            DBMethod::new("commit", false, false, false, false),
            DBMethod::new("rollback", false, false, false, false),
        ]
    }

    fn closing_sql_object_methods(&self) -> Vec<DBMethod> {
        vec![DBMethod::new("close", false, false, false, false)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::*;
    use tokio_postgres::NoTls;

    #[fixture]
    fn dialect() -> TokioDriverDialect<NoTls> {
        TokioDriverDialect::new(NoTls)
    }

    // =========================================================================
    // database_family
    // =========================================================================

    #[rstest]
    fn database_family_is_postgres(dialect: TokioDriverDialect<NoTls>) {
        assert_eq!(dialect.database_family(), DatabaseFamily::Postgres);
    }

    // =========================================================================
    // execute_sql_methods
    // =========================================================================

    #[rstest]
    fn execute_sql_methods_contains_expected_names(dialect: TokioDriverDialect<NoTls>) {
        let methods = dialect.execute_sql_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert!(names.contains(&"execute"));
        assert!(names.contains(&"query"));
        assert!(names.contains(&"query_one"));
        assert!(names.contains(&"query_opt"));
        assert!(names.contains(&"batch_execute"));
        assert!(names.contains(&"simple_query"));
    }

    #[rstest]
    fn execute_sql_methods_count(dialect: TokioDriverDialect<NoTls>) {
        assert_eq!(dialect.execute_sql_methods().len(), 6);
    }

    // =========================================================================
    // open_transaction_methods
    // =========================================================================

    #[rstest]
    fn open_transaction_methods_contains_begin(dialect: TokioDriverDialect<NoTls>) {
        let methods = dialect.open_transaction_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert_eq!(names, vec!["begin"]);
    }

    // =========================================================================
    // close_transaction_methods
    // =========================================================================

    #[rstest]
    fn close_transaction_methods_contains_commit_and_rollback(dialect: TokioDriverDialect<NoTls>) {
        let methods = dialect.close_transaction_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert!(names.contains(&"commit"));
        assert!(names.contains(&"rollback"));
    }

    #[rstest]
    fn close_transaction_methods_count(dialect: TokioDriverDialect<NoTls>) {
        assert_eq!(dialect.close_transaction_methods().len(), 2);
    }

    // =========================================================================
    // closing_sql_object_methods
    // =========================================================================

    #[rstest]
    fn closing_sql_object_methods_contains_close(dialect: TokioDriverDialect<NoTls>) {
        let methods = dialect.closing_sql_object_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert_eq!(names, vec!["close"]);
    }

    // =========================================================================
    // Debug impl
    // =========================================================================

    #[rstest]
    fn debug_format_shows_struct_name(dialect: TokioDriverDialect<NoTls>) {
        let debug = format!("{:?}", dialect);
        assert!(debug.contains("TokioDriverDialect"));
    }
}
