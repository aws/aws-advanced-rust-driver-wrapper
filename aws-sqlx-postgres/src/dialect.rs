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

use crate::client_wrapper::SqlxPgConnectionWrapper;
use crate::connection_props::SqlxPgConnectionStringParser;
use crate::query_executor::{SqlxPgQueryExecutor, sqlx_driver_error};
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::db_method::DBMethod;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, CreateWrapperFuture, driver_dialect::DatabaseFamily,
    driver_dialect::DriverDialect, properties::Properties, property_definition,
};

/// sqlx Aurora PostgreSQL driver dialect. Implements DriverDialect; create_client_wrapper
/// opens the connection inside SqlxPgConnectionWrapper::connect.
/// Database dialect is provided by the plugin manager.
#[derive(Debug, Default, Clone)]
pub struct SqlxPgDriverDialect;

impl DriverDialect for SqlxPgDriverDialect {
    type Wrapper = SqlxPgConnectionWrapper;
    type Executor<'a> = SqlxPgQueryExecutor<'a>;

    fn database_family(&self) -> DatabaseFamily {
        DatabaseFamily::Postgres
    }

    fn create_client_wrapper(&self, props: &Properties) -> CreateWrapperFuture<'_, Self::Wrapper> {
        let parser = SqlxPgConnectionStringParser;
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let url = parser.build_url(props, host, port);
        Box::pin(async move {
            SqlxPgConnectionWrapper::connect(&url)
                .await
                .map_err(sqlx_driver_error)
        })
    }

    fn query_executor<'a>(&self, wrapper: &'a mut Self::Wrapper) -> Self::Executor<'a> {
        SqlxPgQueryExecutor::new(wrapper.inner_mut())
    }

    fn execute_sql_methods(&self) -> Vec<DBMethod> {
        vec![
            DBMethod::new("fetch_many", false, false, false, false),
            DBMethod::new("fetch_optional", false, false, false, false),
            DBMethod::new("execute", false, false, false, false),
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

    #[fixture]
    fn dialect() -> SqlxPgDriverDialect {
        SqlxPgDriverDialect
    }

    // =========================================================================
    // database_family
    // =========================================================================

    #[rstest]
    fn database_family_is_postgres(dialect: SqlxPgDriverDialect) {
        assert_eq!(dialect.database_family(), DatabaseFamily::Postgres);
    }

    // =========================================================================
    // execute_sql_methods
    // =========================================================================

    #[rstest]
    fn execute_sql_methods_contains_expected_names(dialect: SqlxPgDriverDialect) {
        let methods = dialect.execute_sql_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert!(names.contains(&"fetch_many"));
        assert!(names.contains(&"fetch_optional"));
        assert!(names.contains(&"execute"));
    }

    // =========================================================================
    // open_transaction_methods
    // =========================================================================

    #[rstest]
    fn open_transaction_methods_contains_begin(dialect: SqlxPgDriverDialect) {
        let methods = dialect.open_transaction_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert_eq!(names, vec!["begin"]);
    }

    // =========================================================================
    // close_transaction_methods
    // =========================================================================

    #[rstest]
    fn close_transaction_methods_contains_commit_and_rollback(dialect: SqlxPgDriverDialect) {
        let methods = dialect.close_transaction_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert!(names.contains(&"commit"));
        assert!(names.contains(&"rollback"));
    }

    // =========================================================================
    // closing_sql_object_methods
    // =========================================================================

    #[rstest]
    fn closing_sql_object_methods_contains_close(dialect: SqlxPgDriverDialect) {
        let methods = dialect.closing_sql_object_methods();
        let names: Vec<&str> = methods.iter().map(|m| m.name()).collect();
        assert_eq!(names, vec!["close"]);
    }
}
