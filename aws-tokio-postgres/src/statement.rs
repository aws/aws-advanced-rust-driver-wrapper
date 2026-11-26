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

//! Wrapper-owned prepared statement and the [`ToAwsStatement`] input trait.
//!
//! A native `tokio_postgres::Statement` is opaque: it exposes neither its origin
//! SQL nor a stable public identifier. [`AwsStatement`] pairs the native handle
//! with the SQL text it was prepared from, so the SQL is visible to the plugin
//! pipeline when the statement is later executed (via `ctx.sql`). It also keeps
//! the parameter mapping the analysis produced at prepare time, so executing it
//! does not parse the SQL again.
//!
//! [`ToAwsStatement`] is the wrapper's parallel to tokio's sealed `ToStatement`.
//! Because `ToStatement` cannot be implemented outside tokio-postgres, the
//! execute-family methods take `ToAwsStatement` instead: it both yields the SQL
//! (when available) and produces a [`ToAwsStatementType`] the wrapper runs
//! through tokio's own API.
//!
//! A native handle is bound to the connection it was prepared on. The plugin
//! pipeline can replace that connection between prepare and execute (read/write
//! splitting, failover), and running the old handle on the new connection fails.
//! [`AwsStatement`] therefore remembers which connection each handle belongs to
//! (by [`TokioPgClientWrapper::connection_id`]) and, when it is executed on a
//! different connection, prepares itself again there from `sql` with the original
//! parameter types. The new handle is cached, so this happens at most once per
//! connection. A bare native `Statement` carries neither its SQL nor its
//! connection, so it cannot be recovered this way.

use crate::client_wrapper::TokioPgClientWrapper;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, ConnectionStringParser, DriverDialect, PipelineContext, SqlContext,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio_postgres::Statement;

/// A prepared statement plus the SQL that was prepared and the parameter mapping
/// established for it.
///
/// Executing it through the wrapper always uses a handle prepared on the
/// connection it runs on: if the pipeline has moved to a different connection
/// since the statement was prepared, it is prepared again there first. Clones
/// share those re-prepared handles.
#[derive(Debug, Clone)]
pub struct AwsStatement {
    /// The handle from the original prepare, kept for [`statement`](Self::statement).
    statement: Statement,
    sql: String,
    param_mapping: Option<HashMap<u32, String>>,
    /// The handle for the connection the statement last ran on.
    handles: Arc<HandleCache<Statement>>,
}

impl AwsStatement {
    /// Pair a native prepared statement with the connection it was prepared on, the
    /// SQL actually sent to the server, and the parameter mapping recorded while
    /// preparing it.
    pub(crate) fn new(
        statement: Statement,
        connection_id: u64,
        sql: impl Into<String>,
        param_mapping: Option<HashMap<u32, String>>,
    ) -> Self {
        Self {
            handles: Arc::new(HandleCache::new(connection_id, statement.clone())),
            statement,
            sql: sql.into(),
            param_mapping,
        }
    }

    /// The native handle to run this statement with on `wrapper`'s connection.
    ///
    /// Returns the cached handle when it belongs to that connection. Otherwise
    /// prepares the statement there from [`sql`](Self::sql) with the original
    /// parameter types, caches the new handle, and returns it.
    pub(crate) async fn handle_for(
        &self,
        wrapper: &mut TokioPgClientWrapper,
    ) -> Result<Statement, tokio_postgres::Error> {
        let connection_id = wrapper.connection_id();
        if let Some(handle) = self.handles.get(connection_id) {
            return Ok(handle);
        }
        log::debug!(
            "[AwsStatement] connection changed since prepare; preparing again on connection {connection_id}"
        );
        let handle = wrapper
            .inner_mut()
            .prepare_typed(&self.sql, self.statement.params())
            .await?;
        self.handles.store(connection_id, handle.clone());
        Ok(handle)
    }

    /// The SQL this statement was prepared from, as the server received it: any
    /// wrapper annotations are already stripped.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The parameter mapping established when this statement was prepared, if the
    /// SQL was analyzed.
    pub fn param_mapping(&self) -> Option<&HashMap<u32, String>> {
        self.param_mapping.as_ref()
    }

    /// The native handle from the original prepare.
    ///
    /// This handle is bound to the connection the statement was first prepared on.
    /// After the wrapper changes connection (read/write splitting, failover), it is
    /// no longer valid on the current one. Execute the `AwsStatement` itself, which
    /// prepares again when needed, rather than this handle.
    pub fn statement(&self) -> &Statement {
        &self.statement
    }
}

/// One cached value tagged with the connection it belongs to.
///
/// Generic so the cache logic can be tested without a native `Statement`, which
/// cannot be built without a server. The lock is held only to read or replace the
/// slot, never across an `.await`.
#[derive(Debug)]
struct HandleCache<H> {
    slot: Mutex<(u64, H)>,
}

impl<H: Clone> HandleCache<H> {
    fn new(connection_id: u64, handle: H) -> Self {
        Self {
            slot: Mutex::new((connection_id, handle)),
        }
    }

    /// The cached handle, if it belongs to `connection_id`.
    fn get(&self, connection_id: u64) -> Option<H> {
        let slot = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        (slot.0 == connection_id).then(|| slot.1.clone())
    }

    /// Replace the cached handle with one for `connection_id`.
    fn store(&self, connection_id: u64, handle: H) {
        *self.slot.lock().unwrap_or_else(|e| e.into_inner()) = (connection_id, handle);
    }
}

/// The native handle to execute `statement` with on `wrapper`.
///
/// For an [`AwsStatement`], a handle valid on `wrapper`'s connection (prepared
/// again if the connection changed). For anything else, `native` unchanged.
pub(crate) async fn prepared_handle<T>(
    statement: &T,
    native: &Statement,
    wrapper: &mut TokioPgClientWrapper,
) -> Result<Statement, tokio_postgres::Error>
where
    T: ?Sized + ToAwsStatement,
{
    match statement.as_aws_statement() {
        Some(prepared) => prepared.handle_for(wrapper).await,
        None => Ok(native.clone()),
    }
}

/// Put the parameter mapping a prepared statement already carries onto `ctx`, so
/// the pipeline reuses it instead of analyzing SQL whose mapping is fixed. Other
/// analysis fields are left as they are.
pub(crate) fn seed_prepared_analysis<T, D, P>(ctx: &PipelineContext<'_, D, P>, statement: &T)
where
    T: ?Sized + ToAwsStatement,
    D: DriverDialect,
    P: ConnectionStringParser,
{
    if let Some(mapping) = statement.param_mapping() {
        ctx.update_sql_context(|analysis| analysis.param_mapping = Some(mapping.clone()));
    }
}

/// The SQL to send for an unprepared statement: the rewritten text when a plugin
/// produced one, otherwise `query` unchanged.
pub(crate) fn effective_execute_sql<'a>(analysis: &'a SqlContext, query: &'a str) -> &'a str {
    analysis.clean_sql.as_deref().unwrap_or(query)
}

/// The SQL to prepare: the rewritten text when a plugin produced one, otherwise
/// `query` unchanged.
pub(crate) fn effective_prepare_sql<D, P>(ctx: &PipelineContext<'_, D, P>, query: &str) -> String
where
    D: DriverDialect,
    P: ConnectionStringParser,
{
    let analysis = ctx.sql_context();
    effective_execute_sql(&analysis, query).to_owned()
}

/// The SQL and mapping a handle would be paired with from `ctx`: the SQL the
/// server received and the mapping the analysis established for it.
///
/// A test helper modelling the pairing that [`prepared_statement`] performs; the
/// terminal now supplies the SQL directly, so production code does not call this.
#[cfg(test)]
pub(crate) fn prepared_parts<D, P>(
    ctx: &PipelineContext<'_, D, P>,
    query: &str,
) -> (String, Option<HashMap<u32, String>>)
where
    D: DriverDialect,
    P: ConnectionStringParser,
{
    let analysis = ctx.sql_context();
    let sql = effective_execute_sql(&analysis, query).to_owned();
    (sql, analysis.param_mapping)
}

/// Pair a freshly prepared handle with the exact SQL the terminal sent to the
/// server and the mapping `ctx` established for it.
///
/// The SQL is supplied by the caller rather than recomputed from `ctx`, so the
/// handle's `sql()` always matches what was prepared even if the analysis in
/// `ctx` changes afterwards.
pub(crate) fn prepared_statement<D, P>(
    ctx: &PipelineContext<'_, D, P>,
    statement: Statement,
    connection_id: u64,
    effective_sql: String,
) -> AwsStatement
where
    D: DriverDialect,
    P: ConnectionStringParser,
{
    let param_mapping = ctx.sql_context().param_mapping;
    AwsStatement::new(statement, connection_id, effective_sql, param_mapping)
}

/// The tokio-executable form of a [`ToAwsStatement`]: a prepared handle or raw SQL.
///
/// Mirrors tokio's private `ToStatementType`. The wrapper matches on this to call
/// the corresponding `tokio_postgres::Client` method, which accepts both a
/// `&Statement` and a `&str` via its sealed `ToStatement`.
pub enum ToAwsStatementType<'a> {
    /// A previously-prepared native statement.
    Statement(&'a Statement),
    /// A raw SQL query string.
    Query(&'a str),
}

/// The wrapper's parallel to tokio's sealed `ToStatement`.
///
/// Anything executable through the wrapper's execute-family methods. In addition
/// to producing a runnable [`ToAwsStatementType`], it can reveal its SQL text so
/// the plugin pipeline sees it (`ctx.sql`).
pub trait ToAwsStatement: Sync + Send {
    /// The SQL text, when the wrapper can see it. `None` for a bare native
    /// `Statement`, whose SQL the driver does not retain.
    fn sql(&self) -> Option<&str>;

    /// The parameter mapping already established for this statement. Only a
    /// statement prepared through the wrapper carries one; anything else is
    /// analyzed when it runs.
    fn param_mapping(&self) -> Option<&HashMap<u32, String>> {
        None
    }

    /// This value as an [`AwsStatement`], if it is one. The wrapper uses it to
    /// prepare the statement again when the connection has changed since it was
    /// prepared. Anything else runs as [`to_aws_statement`](Self::to_aws_statement)
    /// describes.
    fn as_aws_statement(&self) -> Option<&AwsStatement> {
        None
    }

    /// The tokio-executable form used to actually run the statement.
    fn to_aws_statement(&self) -> ToAwsStatementType<'_>;
}

impl ToAwsStatement for str {
    fn sql(&self) -> Option<&str> {
        Some(self)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Query(self)
    }
}

impl ToAwsStatement for String {
    fn sql(&self) -> Option<&str> {
        Some(self)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Query(self)
    }
}

/// A bare native handle runs as is. It is bound to the connection it was prepared
/// on and carries neither its SQL nor that connection, so the wrapper cannot
/// prepare it again: after the wrapper changes connection (read/write splitting,
/// failover), executing it fails. Prefer executing the [`AwsStatement`] returned by
/// the wrapper's `prepare`, which recovers from a connection change.
impl ToAwsStatement for Statement {
    fn sql(&self) -> Option<&str> {
        None
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Statement(self)
    }
}

impl ToAwsStatement for AwsStatement {
    fn sql(&self) -> Option<&str> {
        Some(&self.sql)
    }
    fn param_mapping(&self) -> Option<&HashMap<u32, String>> {
        self.param_mapping.as_ref()
    }
    fn as_aws_statement(&self) -> Option<&AwsStatement> {
        Some(self)
    }
    fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
        ToAwsStatementType::Statement(&self.statement)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::ContextFixture;
    use aws_advanced_rust_driver_wrapper_core::parser::statement_type::StatementType;
    use rstest::rstest;

    /// Stands in for a prepared statement: the native `Statement` a real
    /// `AwsStatement` holds cannot be constructed without a server.
    struct PreparedStub {
        sql: String,
        param_mapping: Option<HashMap<u32, String>>,
    }

    impl ToAwsStatement for PreparedStub {
        fn sql(&self) -> Option<&str> {
            Some(&self.sql)
        }
        fn param_mapping(&self) -> Option<&HashMap<u32, String>> {
            self.param_mapping.as_ref()
        }
        fn to_aws_statement(&self) -> ToAwsStatementType<'_> {
            ToAwsStatementType::Query(&self.sql)
        }
    }

    #[test]
    fn str_exposes_its_sql() {
        let s: &str = "SELECT 1";
        assert_eq!(ToAwsStatement::sql(s), Some("SELECT 1"));
        assert!(matches!(
            s.to_aws_statement(),
            ToAwsStatementType::Query("SELECT 1")
        ));
    }

    #[test]
    fn string_exposes_its_sql() {
        let s: String = "SELECT 2".to_owned();
        assert_eq!(ToAwsStatement::sql(&s), Some("SELECT 2"));
        assert!(matches!(
            s.to_aws_statement(),
            ToAwsStatementType::Query("SELECT 2")
        ));
    }

    #[rstest]
    fn unprepared_statements_carry_no_mapping() {
        let owned = "SELECT 1".to_owned();
        assert!(ToAwsStatement::param_mapping("SELECT 1").is_none());
        assert!(ToAwsStatement::param_mapping(&owned).is_none());
    }

    #[rstest]
    #[case::empty(HashMap::new())]
    #[case::one(HashMap::from([(2, "users.ssn".to_string())]))]
    #[case::several(HashMap::from([(1, "users.id".to_string()), (3, "users.email".to_string())]))]
    fn stored_mapping_is_seeded_onto_the_context(#[case] mapping: HashMap<u32, String>) {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        let statement = PreparedStub {
            sql: "UPDATE users SET ssn = $2 WHERE id = $1".to_string(),
            param_mapping: Some(mapping.clone()),
        };

        seed_prepared_analysis(&ctx, &statement);

        assert_eq!(ctx.sql_context().param_mapping, Some(mapping));
    }

    #[rstest]
    fn seeding_leaves_other_analysis_fields_alone() {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        ctx.update_sql_context(|analysis| {
            analysis.statement_types = Some(vec![StatementType::Write]);
            analysis.clean_sql = Some("UPDATE users SET ssn = $1".to_string());
        });
        let statement = PreparedStub {
            sql: "UPDATE users SET ssn = $1".to_string(),
            param_mapping: Some(HashMap::from([(1, "users.ssn".to_string())])),
        };

        seed_prepared_analysis(&ctx, &statement);

        let analysis = ctx.sql_context();
        assert_eq!(
            analysis.statement_types.as_deref(),
            Some(&[StatementType::Write][..])
        );
        assert_eq!(
            analysis.clean_sql.as_deref(),
            Some("UPDATE users SET ssn = $1")
        );
    }

    const ANNOTATED: &str = "INSERT INTO users (ssn) VALUES (/*@encrypt:users.ssn*/$1)";
    const STRIPPED: &str = "INSERT INTO users (ssn) VALUES ($1)";

    #[rstest]
    #[case::no_rewrite(None, ANNOTATED)]
    #[case::rewritten(Some(STRIPPED), STRIPPED)]
    fn prepare_uses_the_rewritten_sql_when_one_was_produced(
        #[case] clean_sql: Option<&str>,
        #[case] expected: &str,
    ) {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        ctx.update_sql_context(|analysis| analysis.clean_sql = clean_sql.map(str::to_owned));

        assert_eq!(effective_prepare_sql(&ctx, ANNOTATED), expected);
    }

    /// `AwsStatement::sql` reports whatever `prepared_parts` paired the handle
    /// with, so a statement prepared from rewritten SQL reports the stripped
    /// text rather than what the application wrote. A real `AwsStatement` cannot
    /// be built offline (its native handle needs a server), so the pairing is
    /// asserted through the values `prepare` hands to the constructor.
    #[rstest]
    #[case::rewritten(Some(STRIPPED), STRIPPED)]
    #[case::no_rewrite(None, ANNOTATED)]
    fn a_prepared_statement_reports_the_sql_the_server_received(
        #[case] clean_sql: Option<&str>,
        #[case] expected: &str,
    ) {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();
        let mapping = HashMap::from([(1, "users.ssn".to_string())]);
        ctx.update_sql_context(|analysis| {
            analysis.clean_sql = clean_sql.map(str::to_owned);
            analysis.param_mapping = Some(mapping.clone());
        });

        let (sql, param_mapping) = prepared_parts(&ctx, ANNOTATED);

        assert_eq!(sql, expected);
        assert_eq!(param_mapping, Some(mapping));
    }

    #[rstest]
    fn a_statement_prepared_without_analysis_carries_no_mapping() {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();

        let (sql, param_mapping) = prepared_parts(&ctx, ANNOTATED);

        assert_eq!(sql, ANNOTATED);
        assert!(param_mapping.is_none());
    }

    #[rstest]
    fn a_statement_without_a_mapping_leaves_the_context_unanalyzed() {
        let fixture = ContextFixture::new();
        let ctx = fixture.ctx();

        seed_prepared_analysis(&ctx, "SELECT 1");
        seed_prepared_analysis(
            &ctx,
            &PreparedStub {
                sql: "SELECT 1".to_string(),
                param_mapping: None,
            },
        );

        assert!(ctx.sql_context().param_mapping.is_none());
    }

    #[test]
    fn handle_cache_returns_the_handle_for_its_own_connection() {
        let cache = HandleCache::new(7, "s1");
        assert_eq!(cache.get(7), Some("s1"));
    }

    #[test]
    fn handle_cache_has_nothing_for_another_connection() {
        // The trigger for preparing again: the statement now runs elsewhere.
        let cache = HandleCache::new(7, "s1");
        assert_eq!(cache.get(8), None);
    }

    #[test]
    fn handle_cache_store_replaces_the_handle_and_its_connection() {
        let cache = HandleCache::new(7, "s1");
        cache.store(8, "s2");
        assert_eq!(cache.get(8), Some("s2"));
        assert_eq!(cache.get(7), None, "the old connection's handle is gone");
    }

    #[test]
    fn unprepared_statements_are_not_aws_statements() {
        let owned = "SELECT 1".to_owned();
        assert!(ToAwsStatement::as_aws_statement("SELECT 1").is_none());
        assert!(ToAwsStatement::as_aws_statement(&owned).is_none());
    }
}
