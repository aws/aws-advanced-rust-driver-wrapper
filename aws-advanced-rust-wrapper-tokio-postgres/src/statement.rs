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
//! A native handle belongs to the connection it was prepared on. [`AwsStatement`]
//! records the id of the connection each of its handles was prepared on (the
//! `TokioPgClientWrapper` connection id) and a call runs the handle that matches the
//! connection it runs on. The read/write splitting plugin moves calls between
//! connections, so before a call runs it asks the statement (through
//! [`StatementRebinder`]) whether it is prepared on that connection, and if not the
//! statement prepares itself again there from `sql`, with the original parameter
//! types. A bare native `Statement` carries no SQL and no connection, so it cannot be
//! prepared again. After failover the caller is expected to prepare its statements
//! again.

use crate::client_wrapper::TokioPgClientWrapper;
use crate::query_executor::pg_wrapper_error;
use aws_advanced_rust_wrapper_core::{
    ClientWrapper, ConnectionStringParser, DriverDialect, Error, PipelineContext, SqlContext,
    StatementRebinder,
};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio_postgres::Statement;

/// A prepared statement plus the SQL that was prepared and the parameter mapping
/// established for it.
///
/// A native handle belongs to the connection it was prepared on, so the statement
/// keeps the handle from its original prepare and, once read/write splitting has
/// prepared it again on another connection, that handle too, each tagged with the
/// connection it belongs to. Executing it through the wrapper runs the handle that
/// matches the connection the call runs on. Clones share those handles.
#[derive(Debug, Clone)]
pub struct AwsStatement {
    /// The handle from the original prepare, kept for [`statement`](Self::statement).
    statement: Statement,
    sql: String,
    param_mapping: Option<HashMap<u32, String>>,
    /// The handles, each tagged with the connection it was prepared on. The lock is
    /// held only to read or replace them, never across an `.await`.
    handles: Arc<Mutex<HandleSlots<Statement>>>,
}

impl AwsStatement {
    /// Pair a native prepared statement with the connection it was prepared on, the SQL
    /// actually sent to the server, and the parameter mapping recorded while preparing
    /// it.
    pub(crate) fn new(
        statement: Statement,
        connection_id: u64,
        sql: impl Into<String>,
        param_mapping: Option<HashMap<u32, String>>,
    ) -> Self {
        Self {
            handles: Arc::new(Mutex::new(HandleSlots::new(
                connection_id,
                statement.clone(),
            ))),
            statement,
            sql: sql.into(),
            param_mapping,
        }
    }

    /// The handle a call on connection `connection_id` runs: the one prepared on that
    /// connection. When there is none (the statement was not prepared again there),
    /// the most recent handle, which the server rejects on this connection.
    pub(crate) fn handle_for(&self, connection_id: u64) -> Statement {
        let slots = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        slots.get(connection_id).unwrap_or_else(|| slots.latest())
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
    /// It belongs to the connection the statement was first prepared on. After read/write
    /// splitting moves a call to another connection, execute the `AwsStatement` itself,
    /// which runs the handle prepared on the connection the call runs on, rather than
    /// this handle.
    pub fn statement(&self) -> &Statement {
        &self.statement
    }
}

/// Read/write splitting asks whether the statement is prepared on the connection a
/// call runs on, and prepares it there when it is not.
impl StatementRebinder<TokioPgClientWrapper> for AwsStatement {
    fn is_bound_to(&self, wrapper: &TokioPgClientWrapper) -> bool {
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_bound_to(wrapper.connection_id())
    }

    /// Prepare the statement again on `wrapper`, with the original parameter types, and
    /// keep that handle for this connection. It replaces the handle from the previous
    /// time the statement was prepared again, so at most two handles are kept: the
    /// original and the latest.
    fn rebind<'a>(
        &'a self,
        wrapper: &'a mut TokioPgClientWrapper,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let connection_id = wrapper.connection_id();
            let handle = wrapper
                .inner_mut()
                .prepare_typed(&self.sql, self.statement.params())
                .await
                .map_err(pg_wrapper_error)?;
            self.handles
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .store(connection_id, handle);
            Ok(())
        })
    }
}

/// A statement's handles, each tagged with the id of the connection it was prepared on.
///
/// The original handle is always kept. Preparing the statement again on another
/// connection keeps that handle too, replacing the one from the previous time, so a call
/// that flips back to the original connection (a parked writer, say) runs the original
/// handle without preparing again. Generic over the handle so the selection logic can be
/// tested without a native `Statement`, which cannot be built without a server.
#[derive(Debug)]
struct HandleSlots<H> {
    /// The handle from the original prepare, and the connection it belongs to.
    original: (u64, H),
    /// The handle from the latest prepare again, and the connection it belongs to.
    rebound: Option<(u64, H)>,
}

impl<H: Clone> HandleSlots<H> {
    fn new(connection_id: u64, handle: H) -> Self {
        Self {
            original: (connection_id, handle),
            rebound: None,
        }
    }

    /// The handle prepared on `connection_id`, if there is one.
    fn get(&self, connection_id: u64) -> Option<H> {
        if self.original.0 == connection_id {
            return Some(self.original.1.clone());
        }
        self.rebound
            .as_ref()
            .filter(|(id, _)| *id == connection_id)
            .map(|(_, handle)| handle.clone())
    }

    /// Whether a handle prepared on `connection_id` exists.
    fn is_bound_to(&self, connection_id: u64) -> bool {
        self.get(connection_id).is_some()
    }

    /// Keep `handle` as the one prepared on `connection_id`, replacing the handle from
    /// the previous prepare again. The original handle is never replaced.
    fn store(&mut self, connection_id: u64, handle: H) {
        if self.original.0 != connection_id {
            self.rebound = Some((connection_id, handle));
        }
    }

    /// The most recently prepared handle: the latest prepared again, else the original.
    fn latest(&self) -> H {
        match &self.rebound {
            Some((_, handle)) => handle.clone(),
            None => self.original.1.clone(),
        }
    }
}

/// The rebinder to attach to a call's [`PipelineContext`]: the statement itself when it
/// is an [`AwsStatement`], so read/write splitting can prepare it again after a switch.
pub(crate) fn statement_rebinder<T>(
    statement: &T,
) -> Option<&dyn StatementRebinder<TokioPgClientWrapper>>
where
    T: ?Sized + ToAwsStatement,
{
    statement
        .as_aws_statement()
        .map(|prepared| prepared as &dyn StatementRebinder<TokioPgClientWrapper>)
}

/// What a call runs for the statement it was given, resolved for the connection the
/// call runs on: raw SQL to send, or the handle prepared on that connection.
pub(crate) enum ResolvedStatement<'a> {
    /// A raw SQL query string.
    Query(&'a str),
    /// A prepared handle that belongs to the connection the call runs on. Owned: a
    /// native `Statement` is an `Arc` inside, so this is a cheap clone.
    Prepared(Statement),
}

/// Resolve `statement` for a call on connection `connection_id`.
///
/// This is the only way the execute paths obtain what to run, so none of them can run
/// the wrong handle: an [`AwsStatement`] yields the handle prepared on that connection,
/// and anything else yields what [`ToAwsStatement::to_aws_statement`] describes.
pub(crate) fn resolve_statement<T>(statement: &T, connection_id: u64) -> ResolvedStatement<'_>
where
    T: ?Sized + ToAwsStatement,
{
    match statement.as_aws_statement() {
        Some(prepared) => ResolvedStatement::Prepared(prepared.handle_for(connection_id)),
        None => match statement.to_aws_statement() {
            ToAwsStatementType::Query(sql) => ResolvedStatement::Query(sql),
            ToAwsStatementType::Statement(native) => ResolvedStatement::Prepared(native.clone()),
        },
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

    /// This value as an [`AwsStatement`], if it is one. Only such a statement can be
    /// prepared again for the connection a call runs on.
    fn as_aws_statement(&self) -> Option<&AwsStatement> {
        None
    }

    /// The tokio-executable form of the statement as it was given.
    ///
    /// For an [`AwsStatement`] this is the handle from its original prepare, which
    /// belongs to the connection it was first prepared on. The wrapper does not run
    /// that directly: it resolves the handle for the connection each call runs on.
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
    use aws_advanced_rust_wrapper_core::parser::statement_type::StatementType;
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

    // The handle slots, with `&str` handles standing in for native statements.

    #[test]
    fn the_original_handle_is_the_one_for_its_own_connection() {
        let slots = HandleSlots::new(7, "original");
        assert_eq!(slots.get(7), Some("original"));
        assert!(slots.is_bound_to(7));
    }

    #[test]
    fn there_is_no_handle_for_another_connection_until_one_is_prepared() {
        // The trigger for preparing again: the connection moved since the prepare.
        let slots = HandleSlots::new(7, "original");
        assert_eq!(slots.get(8), None);
        assert!(!slots.is_bound_to(8));
    }

    #[test]
    fn a_handle_prepared_again_is_the_one_for_its_connection() {
        let mut slots = HandleSlots::new(7, "original");
        slots.store(8, "again");
        assert_eq!(slots.get(8), Some("again"));
        assert!(slots.is_bound_to(8));
    }

    #[test]
    fn the_original_handle_is_kept_when_prepared_again() {
        // Flipping back to the original connection (a parked writer) needs no new
        // prepare.
        let mut slots = HandleSlots::new(7, "original");
        slots.store(8, "again");
        assert_eq!(slots.get(7), Some("original"));
    }

    #[test]
    fn preparing_again_replaces_the_previous_one() {
        // Only the original and the latest are kept.
        let mut slots = HandleSlots::new(7, "original");
        slots.store(8, "second");
        slots.store(9, "third");
        assert_eq!(slots.get(9), Some("third"));
        assert_eq!(slots.get(8), None);
        assert_eq!(slots.get(7), Some("original"));
    }

    #[test]
    fn the_original_handle_is_never_replaced() {
        let mut slots = HandleSlots::new(7, "original");
        slots.store(7, "other");
        assert_eq!(slots.get(7), Some("original"));
        assert_eq!(slots.latest(), "original");
    }

    #[test]
    fn the_latest_handle_is_the_one_prepared_again_last() {
        let mut slots = HandleSlots::new(7, "original");
        assert_eq!(slots.latest(), "original");
        slots.store(8, "again");
        assert_eq!(slots.latest(), "again");
    }

    #[test]
    fn unprepared_sql_resolves_to_a_query_on_any_connection() {
        let owned = "SELECT 1".to_owned();
        assert!(matches!(
            resolve_statement("SELECT 1", 3),
            ResolvedStatement::Query("SELECT 1")
        ));
        assert!(matches!(
            resolve_statement(&owned, 9),
            ResolvedStatement::Query("SELECT 1")
        ));
    }
}
