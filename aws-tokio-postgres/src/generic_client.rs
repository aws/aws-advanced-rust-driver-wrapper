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

//! AwsGenericClient trait — mirrors `tokio_postgres::GenericClient` through the plugin pipeline.
//!
//! Both `AwsClient` and `AwsTransaction` implement this trait, ensuring compile-time
//! API consistency. If `tokio_postgres::GenericClient` adds a method, adding it here
//! forces both types to implement it.

use async_trait::async_trait;
use tokio_postgres::SimpleQueryMessage;
use tokio_postgres::types::{ToSql, Type};

use crate::row::Row;
use crate::statement::{AwsStatement, ToAwsStatement};
use aws_advanced_rust_driver_wrapper_core::Error;

/// Trait abstracting over `AwsClient` and `AwsTransaction`.
///
/// Mirrors `tokio_postgres::GenericClient` but routes all operations through
/// the plugin pipeline and returns `Error`.
///
/// ## SQL visibility
/// The execute-family methods are generic over [`ToAwsStatement`] rather than
/// tokio's sealed `ToStatement`. That lets the wrapper read a statement's SQL
/// (`ctx.sql`) whenever the text is available:
/// - a raw `&str` / `String` — the SQL is the argument;
/// - an [`AwsStatement`] from `prepare`/`prepare_typed` — it retains the SQL that
///   was prepared, plus the parameter mapping established for it.
///
/// A bare native `tokio_postgres::Statement` is still accepted, but it exposes no
/// SQL (`sql()` is `None`), because the driver keeps no recoverable text for it.
///
/// ## Connection changes
/// The plugin pipeline may replace the underlying connection between calls
/// (read/write splitting, failover). An [`AwsStatement`] prepared on an earlier
/// connection is prepared again on the current one before it runs. A bare native
/// `Statement` cannot be, so executing it after a connection change fails.
#[async_trait]
pub trait AwsGenericClient: Send {
    /// Like [`tokio_postgres::Client::execute`].
    async fn execute<T>(&mut self, query: &T, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error>
    where
        T: ?Sized + ToAwsStatement;

    /// Like [`tokio_postgres::Client::query`], returning each row as a [`Row`].
    async fn query<T>(
        &mut self,
        query: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Error>
    where
        T: ?Sized + ToAwsStatement;

    /// Like [`tokio_postgres::Client::query_one`], returning the row as a [`Row`].
    async fn query_one<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, Error>
    where
        T: ?Sized + ToAwsStatement;

    /// Like [`tokio_postgres::Client::query_opt`], returning the row, if any, as a [`Row`].
    async fn query_opt<T>(
        &mut self,
        statement: &T,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>
    where
        T: ?Sized + ToAwsStatement;

    /// Like [`tokio_postgres::Client::prepare`]. Returns an [`AwsStatement`] that
    /// retains the SQL sent to the server, so later execution can expose it to the
    /// pipeline. A plugin may rewrite the SQL before it is prepared.
    async fn prepare(&mut self, query: &str) -> Result<AwsStatement, Error>;

    /// Like [`tokio_postgres::Client::prepare_typed`]. Returns an [`AwsStatement`]
    /// that retains the SQL sent to the server.
    async fn prepare_typed(
        &mut self,
        query: &str,
        parameter_types: &[Type],
    ) -> Result<AwsStatement, Error>;

    /// Like [`tokio_postgres::Client::batch_execute`].
    async fn batch_execute(&mut self, query: &str) -> Result<(), Error>;

    /// Like [`tokio_postgres::Client::simple_query`].
    async fn simple_query(&mut self, query: &str) -> Result<Vec<SimpleQueryMessage>, Error>;
}

#[cfg(test)]
mod consistency_check {
    use super::*;
    use tokio_postgres::GenericClient;

    // GenericClient has 14 methods as of tokio-postgres 0.7.16.
    // When bumping the dep, check:
    //   https://docs.rs/tokio-postgres/latest/tokio_postgres/trait.GenericClient.html
    // and add any new methods to BOTH functions below AND to the AwsGenericClient trait.

    /// Exhaustive call of every GenericClient method with explicit return types.
    /// If upstream changes or removes a signature, this fails to compile.
    #[allow(unused, unreachable_code, clippy::diverging_sub_expression)]
    async fn _assert_generic_client_surface(c: &mut (impl GenericClient + Sized)) {
        let _: Result<u64, _> = c.execute("", &[]).await;
        let _: Result<u64, _> = c.execute_raw("", &[] as &[i32]).await;
        let _: Result<Vec<tokio_postgres::Row>, _> = c.query("", &[]).await;
        let _: Result<tokio_postgres::Row, _> = c.query_one("", &[]).await;
        let _: Result<Option<tokio_postgres::Row>, _> = c.query_opt("", &[]).await;
        let _: Result<tokio_postgres::RowStream, _> = c.query_raw("", &[] as &[i32]).await;
        let _: Result<Vec<tokio_postgres::Row>, _> = c.query_typed("", &[]).await;
        let _: Result<tokio_postgres::RowStream, _> = c
            .query_typed_raw("", Vec::<(i32, tokio_postgres::types::Type)>::new())
            .await;
        let _: Result<tokio_postgres::Statement, _> = c.prepare("").await;
        let _: Result<tokio_postgres::Statement, _> = c.prepare_typed("", &[]).await;
        let _: Result<tokio_postgres::Transaction<'_>, _> = c.transaction().await;
        let _: Result<(), _> = c.batch_execute("").await;
        let _: Result<Vec<tokio_postgres::SimpleQueryMessage>, _> = c.simple_query("").await;
        let _: &tokio_postgres::Client = c.client();
    }

    /// Mirror: same calls through AwsGenericClient (excluding methods intentionally
    /// omitted from the wrapper trait, such as `transaction`, `client`, and raw variants).
    /// If AwsGenericClient is missing a method it should have, this fails to compile.
    #[allow(unused, unreachable_code, clippy::diverging_sub_expression)]
    async fn _assert_aws_generic_client_surface(c: &mut impl AwsGenericClient) {
        let _: Result<u64, Error> = c.execute("", &[]).await;
        let _: Result<Vec<crate::Row>, Error> = c.query("", &[]).await;
        let _: Result<crate::Row, Error> = c.query_one("", &[]).await;
        let _: Result<Option<crate::Row>, Error> = c.query_opt("", &[]).await;
        let _: Result<crate::AwsStatement, Error> = c.prepare("").await;
        let _: Result<crate::AwsStatement, Error> = c.prepare_typed("", &[]).await;
        let _: Result<(), Error> = c.batch_execute("").await;
        let _: Result<Vec<tokio_postgres::SimpleQueryMessage>, Error> = c.simple_query("").await;
    }

    // Methods on GenericClient intentionally NOT mirrored in AwsGenericClient:
    //
    // - execute_raw:      Raw iterator-based variant; add if users need it.
    // - query_raw:        Returns RowStream (borrowing); can't route through execute pipeline cleanly.
    // - query_typed:      Typed variant; add if users need it.
    // - query_typed_raw:  Raw typed variant; add if users need it.
    // - transaction:      Lifecycle method, not a query operation. Lives on AwsClient as inherent.
    // - client:           Returns &Client reference. Not meaningful through the plugin pipeline.
}
