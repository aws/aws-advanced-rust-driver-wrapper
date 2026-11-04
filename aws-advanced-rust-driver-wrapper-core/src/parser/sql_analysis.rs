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

//! SQL statement classification via the `sqlparser` AST.
//!
//! Answers "what *kind* of statement is this?" — distinct from
//! [`crate::sql_method_analyzer`], which answers "did transaction *state* change?".
//! This module is a **utility** consumed by plugins (e.g. read-write splitting,
//! KMS); it is not a `ConnectionPlugin` and is never invoked by the pipeline directly.
//!
//! Classification is AST-based for accuracy (e.g. `SELECT ... FOR UPDATE` is a
//! write, `WITH x AS (UPDATE ...) SELECT ...` is a write) rather than string
//! prefix matching.
//!
//! ## Contract
//! [`classify_statements`] returns one [`StatementType`] per parsed statement:
//! - Successful parse of N statements → `Vec` of length N.
//! - A parsed-but-unsupported statement → [`StatementType::Unknown`] at its position.
//! - Empty / comment-only input → `vec![Unknown]`.
//! - Any parser error → `vec![Unknown]`, **except** a lone PostgreSQL `ABORT` (see
//!   below). A later invalid statement fails the whole batch → `vec![Unknown]`
//!   (no partial results).
//!
//! `Unknown` is only ever a classifier *result*; **consumers** decide routing
//! (conservatively: `Write`/`Unknown`/multi-statement → writer). The classifier
//! never converts `Unknown` to `Write`.
//!
//! ## Known sqlparser 0.62 gaps
//! - `ABORT` (PG synonym for `ROLLBACK`) does not parse. A **narrow, token-aware,
//!   Postgres-only** fallback classifies a *lone* `ABORT` (optionally with
//!   comments/whitespace and a trailing `;`) as [`StatementType::TransactionControl`].
//!   Anything else — `ABORT; DELETE ...`, `START nonsense`, MySQL `ABORT` — stays
//!   `Unknown`.
//! - `FOR NO KEY UPDATE` / `FOR KEY SHARE` (PG) and `LOCK IN SHARE MODE` (MySQL) do
//!   not parse → `Unknown`; consumers route them to the writer, which is
//!   routing-equivalent to the intended `Write` (safe, documented).
//! - Only mainstream `CREATE`/`ALTER`/`DROP` families are matched as `Write`; any
//!   exotic/vendor DDL not listed falls to `Unknown` (routing-safe: consumers send
//!   it to the writer).

use crate::driver_dialect::DatabaseFamily;
use crate::parser::routing_hint::RoutingHint;
use crate::parser::statement_type::StatementType;
use sqlparser::ast::{Query, SetExpr, Statement};
use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

/// Classify each statement in `sql` under the given database family.
///
/// Returns one [`StatementType`] per statement. See the module docs for the
/// exact return/failure contract.
pub fn classify_statements(sql: &str, family: DatabaseFamily) -> Vec<StatementType> {
    analyze_parsed(sql, family, parse_statements(sql, family).as_deref()).0
}

/// Parse `sql` into statements under the given database family.
///
/// Returns `None` when the text does not parse. The parser's error is dropped
/// rather than returned, because its message can quote a literal from the
/// statement and must never reach a log.
pub fn parse_statements(sql: &str, family: DatabaseFamily) -> Option<Vec<Statement>> {
    let parsed = match family {
        DatabaseFamily::Postgres => Parser::parse_sql(&PostgreSqlDialect {}, sql),
        DatabaseFamily::Mysql => Parser::parse_sql(&MySqlDialect {}, sql),
    };
    parsed.ok()
}

/// Classify already-parsed statements and detect a row-locking clause.
///
/// `parsed` is the result of [`parse_statements`] for the same `sql`, so a
/// caller that also walks the statements for other purposes parses only once.
/// `sql` is consulted only when `parsed` is `None`, to rescue a lone PostgreSQL
/// `ABORT`. Returns the same `(statement_types, for_update)` as [`analyze_sql`].
pub fn analyze_parsed(
    sql: &str,
    family: DatabaseFamily,
    parsed: Option<&[Statement]>,
) -> (Vec<StatementType>, bool) {
    match parsed {
        // Empty or comment-only input tokenizes to zero statements.
        Some([]) => (vec![StatementType::Unknown], false),
        Some(stmts) => {
            let statement_types = stmts.iter().map(classify_statement).collect();
            let for_update = matches!(stmts, [Statement::Query(q)] if query_has_lock(q));
            (statement_types, for_update)
        }
        // Parse failure: only a lone Postgres ABORT is rescued; everything else is Unknown.
        None => (vec![abort_fallback(sql, family)], false),
    }
}

/// On parse failure, recognise a *lone* PostgreSQL `ABORT` — which sqlparser 0.62
/// cannot parse — as transaction control.
///
/// Token-aware and comment-aware: accepts `ABORT` optionally surrounded by
/// comments/whitespace with an optional trailing `;`, in the Postgres dialect only.
/// Everything else (`ABORT; DELETE ...`, `START nonsense`, MySQL `ABORT`, ...) → `Unknown`.
fn abort_fallback(sql: &str, family: DatabaseFamily) -> StatementType {
    if family != DatabaseFamily::Postgres {
        return StatementType::Unknown;
    }
    let mut tokenizer = Tokenizer::new(&PostgreSqlDialect {}, sql);
    let Ok(tokens) = tokenizer.tokenize() else {
        return StatementType::Unknown;
    };
    // Drop whitespace and comments (both are `Token::Whitespace` in sqlparser).
    let significant: Vec<Token> = tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();

    let is_lone_abort = matches!(
        significant.as_slice(),
        [Token::Word(w)] | [Token::Word(w), Token::SemiColon]
            if w.value.eq_ignore_ascii_case("ABORT")
    );
    if is_lone_abort {
        StatementType::TransactionControl
    } else {
        StatementType::Unknown
    }
}

/// Every identifier word in PostgreSQL `sql`, folded the way the write analyzer
/// keys names: unquoted identifiers lowercased, quoted ones kept as written.
///
/// Keywords are included, since a table may share its name with a non-reserved
/// keyword. Each part of a qualified name (`schema.table`) is its own word.
/// Returns `None` when the text does not tokenize. The tokenizer's error is
/// dropped because it can quote the statement.
pub fn identifier_words(sql: &str) -> Option<Vec<String>> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()?;
    Some(
        tokens
            .into_iter()
            .filter_map(|token| match token {
                Token::Word(w) => Some(match w.quote_style {
                    Some(_) => w.value,
                    None => w.value.to_ascii_lowercase(),
                }),
                _ => None,
            })
            .collect(),
    )
}

fn classify_statement(stmt: &Statement) -> StatementType {
    use StatementType::{SessionControl, TransactionControl, Write};

    match stmt {
        Statement::Query(query) => classify_query(query),

        // DML + data-movement.
        Statement::Insert(_)
        | Statement::Update(_)
        | Statement::Delete(_)
        | Statement::Merge(_)
        | Statement::Truncate(_)
        | Statement::Copy { .. }
        | Statement::Call(_) => Write,

        // DDL — CREATE.
        Statement::CreateTable(_)
        | Statement::CreateView(_)
        | Statement::CreateIndex(_)
        | Statement::CreateSchema { .. }
        | Statement::CreateDatabase { .. }
        | Statement::CreateSequence { .. }
        | Statement::CreateFunction(_)
        | Statement::CreateProcedure { .. }
        | Statement::CreateTrigger(_)
        | Statement::CreateRole(_)
        | Statement::CreateExtension(_)
        | Statement::CreateDomain(_)
        | Statement::CreateVirtualTable { .. }
        | Statement::CreateMacro { .. }
        | Statement::CreatePolicy(_)
        | Statement::CreateCollation(_)
        | Statement::CreateConnector(_)
        | Statement::CreateSecret { .. }
        | Statement::CreateServer(_) => Write,

        // DDL — ALTER.
        Statement::AlterTable(_)
        | Statement::AlterView { .. }
        | Statement::AlterIndex { .. }
        | Statement::AlterSchema(_)
        | Statement::AlterType(_)
        | Statement::AlterRole { .. }
        | Statement::AlterPolicy(_)
        | Statement::AlterConnector { .. } => Write,

        // DDL — DROP.
        Statement::Drop { .. }
        | Statement::DropFunction(_)
        | Statement::DropProcedure { .. }
        | Statement::DropTrigger(_)
        | Statement::DropDomain(_)
        | Statement::DropExtension(_)
        | Statement::DropPolicy(_)
        | Statement::DropConnector { .. }
        | Statement::DropSecret { .. } => Write,

        // Transaction control (BEGIN/START/COMMIT/ROLLBACK/END; ABORT via fallback).
        Statement::StartTransaction { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. } => TransactionControl,

        // Session/connection configuration.
        Statement::Set(_)
        | Statement::Use(_)
        | Statement::ShowVariable { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowStatus { .. }
        | Statement::ShowColumns { .. }
        | Statement::ShowTables { .. }
        | Statement::ShowDatabases { .. }
        | Statement::ShowSchemas { .. }
        | Statement::ShowFunctions { .. }
        | Statement::ShowViews { .. }
        | Statement::ShowCreate { .. }
        | Statement::ShowCollation { .. } => SessionControl,

        // Unsupported / unmatched statements. Conservative: consumers route Unknown
        // to the writer, so an unmatched statement still lands somewhere safe.
        _ => StatementType::Unknown,
    }
}

/// A `Query` (SELECT-ish) is a write if it takes locks, targets `INTO`, its body
/// mutates, or any of its CTE bodies mutate (recursively).
fn classify_query(query: &Query) -> StatementType {
    if query_is_write(query) {
        StatementType::Write
    } else {
        StatementType::Read
    }
}

fn query_is_write(query: &Query) -> bool {
    // `SELECT ... FOR UPDATE / FOR SHARE` takes locks → treat as a write.
    if !query.locks.is_empty() {
        return true;
    }
    // `WITH x AS (INSERT/UPDATE/DELETE/MERGE ...) ...` — inspect CTE bodies recursively.
    if let Some(with) = &query.with
        && with.cte_tables.iter().any(|cte| query_is_write(&cte.query))
    {
        return true;
    }
    set_expr_is_write(&query.body)
}

fn set_expr_is_write(body: &SetExpr) -> bool {
    match body {
        SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => true,
        // `SELECT ... INTO new_table` (and `INTO OUTFILE`, etc.) has side effects.
        SetExpr::Select(select) => select.into.is_some(),
        SetExpr::Query(inner) => query_is_write(inner),
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_is_write(left) || set_expr_is_write(right)
        }
        SetExpr::Values(_) | SetExpr::Table(_) => false,
    }
}

/// Classify each statement and detect a row-locking clause in a single parse.
///
/// Equivalent to calling [`classify_statements`] and [`has_lock_clause`] but
/// parses the SQL only once. Returns `(statement_types, for_update)`, where
/// `for_update` is `true` when a single parsed query carries a lock clause (see
/// [`has_lock_clause`] for the parser limitation on `FOR NO KEY UPDATE` etc.).
pub fn analyze_sql(sql: &str, family: DatabaseFamily) -> (Vec<StatementType>, bool) {
    analyze_parsed(sql, family, parse_statements(sql, family).as_deref())
}

/// Whether `sql` contains a row-locking clause (`FOR UPDATE` / `FOR SHARE`).
pub fn has_lock_clause(sql: &str, family: DatabaseFamily) -> bool {
    matches!(
        parse_statements(sql, family).as_deref(),
        Some([Statement::Query(query)]) if query_has_lock(query)
    )
}

fn query_has_lock(query: &Query) -> bool {
    if !query.locks.is_empty() {
        return true;
    }
    match &*query.body {
        SetExpr::Query(inner) => query_has_lock(inner),
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_has_lock(left) || set_expr_has_lock(right)
        }
        _ => false,
    }
}

fn set_expr_has_lock(body: &SetExpr) -> bool {
    match body {
        SetExpr::Query(inner) => query_has_lock(inner),
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_has_lock(left) || set_expr_has_lock(right)
        }
        _ => false,
    }
}

/// Parse a routing hint from a SQL comment.
///
/// `reader`, `writer`, or `keep` (case-insensitive, optional surrounding
/// whitespace). Returns `None` when no such hint is present.
///
/// Note: hints are read from SQL text. Applications building SQL from untrusted
/// input should parameterize it to avoid hint injection.
pub fn parse_routing_hint(sql: &str) -> Option<RoutingHint> {
    let mut rest = sql;
    while let Some(start) = rest.find("/*") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("*/") else { break };
        let body = after[..end].trim();
        if let Some(keyword) = body.strip_prefix('@') {
            match keyword.trim().to_ascii_lowercase().as_str() {
                "reader" => return Some(RoutingHint::Reader),
                "writer" => return Some(RoutingHint::Writer),
                "keep" => return Some(RoutingHint::Keep),
                _ => {}
            }
        }
        rest = &after[end + 2..];
    }
    None
}

#[cfg(test)]
mod tests {
    use super::StatementType::*;
    use super::*;
    use rstest::rstest;

    use DatabaseFamily::{Mysql, Postgres};

    #[rstest]
    // --- Reads ---
    #[case::select(Postgres, "SELECT 1", vec![Read])]
    #[case::select_lowercase(Postgres, "select 1", vec![Read])]
    #[case::select_leading_comment(Postgres, "  /* hi */  SELECT 1  ", vec![Read])]
    #[case::values(Postgres, "VALUES (1), (2)", vec![Read])]
    #[case::cte_readonly(Postgres, "WITH x AS (SELECT 1) SELECT * FROM x", vec![Read])]
    // --- Locking selects → Write (both dialects) ---
    #[case::for_update_pg(Postgres, "SELECT * FROM t FOR UPDATE", vec![Write])]
    #[case::for_share_pg(Postgres, "SELECT * FROM t FOR SHARE", vec![Write])]
    #[case::for_update_my(Mysql, "SELECT * FROM t FOR UPDATE", vec![Write])]
    // Lock inside a set-operation branch → Write
    #[case::lock_in_setop(Postgres, "SELECT 1 UNION (SELECT * FROM t FOR UPDATE)", vec![Write])]
    // --- SELECT ... INTO → Write (creates a table; must not go to a reader) ---
    #[case::select_into(Postgres, "SELECT * INTO new_table FROM old_table", vec![Write])]
    // --- DML → Write ---
    #[case::insert(Postgres, "INSERT INTO t VALUES (1)", vec![Write])]
    #[case::insert_returning(Postgres, "INSERT INTO t VALUES (1) RETURNING id", vec![Write])]
    #[case::insert_on_conflict(Postgres, "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING", vec![Write])]
    #[case::update(Postgres, "UPDATE t SET a = 1", vec![Write])]
    #[case::delete(Postgres, "DELETE FROM t WHERE a = 1", vec![Write])]
    #[case::merge(Postgres, "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.b = s.b", vec![Write])]
    // --- DDL → Write (mainstream families) ---
    #[case::create_table(Postgres, "CREATE TABLE t (a INT)", vec![Write])]
    #[case::create_schema(Postgres, "CREATE SCHEMA s", vec![Write])]
    #[case::create_sequence(Postgres, "CREATE SEQUENCE seq", vec![Write])]
    #[case::create_function(Postgres, "CREATE FUNCTION f() RETURNS int AS 'SELECT 1' LANGUAGE sql", vec![Write])]
    #[case::alter_table(Postgres, "ALTER TABLE t ADD COLUMN b INT", vec![Write])]
    #[case::drop_table(Postgres, "DROP TABLE t", vec![Write])]
    #[case::drop_function(Postgres, "DROP FUNCTION f", vec![Write])]
    #[case::truncate(Postgres, "TRUNCATE TABLE t", vec![Write])]
    #[case::call(Postgres, "CALL do_thing()", vec![Write])]
    // --- COPY → Write (incl. side-effecting PROGRAM) ---
    #[case::copy_from(Postgres, "COPY t FROM STDIN", vec![Write])]
    #[case::copy_to(Postgres, "COPY t TO STDOUT", vec![Write])]
    #[case::copy_program(Postgres, "COPY t FROM PROGRAM 'cat file'", vec![Write])]
    // --- Mutating CTEs (incl. nested, and in set-operation branch) → Write ---
    #[case::cte_mutation(Postgres, "WITH del AS (DELETE FROM t RETURNING id) SELECT * FROM del", vec![Write])]
    #[case::cte_nested_mutation(Postgres, "WITH a AS (WITH b AS (DELETE FROM t RETURNING id) SELECT * FROM b) SELECT * FROM a", vec![Write])]
    #[case::cte_mutation_setop(Postgres, "WITH d AS (DELETE FROM t RETURNING id) SELECT * FROM d UNION SELECT 1", vec![Write])]
    // --- Transaction control ---
    #[case::begin(Postgres, "BEGIN", vec![TransactionControl])]
    #[case::start_txn(Postgres, "START TRANSACTION", vec![TransactionControl])]
    #[case::commit(Postgres, "COMMIT", vec![TransactionControl])]
    #[case::rollback(Postgres, "ROLLBACK", vec![TransactionControl])]
    #[case::end(Postgres, "END", vec![TransactionControl])]
    // --- ABORT fallback: only a lone Postgres ABORT is rescued ---
    #[case::abort(Postgres, "ABORT", vec![TransactionControl])]
    #[case::abort_semicolon(Postgres, "ABORT;", vec![TransactionControl])]
    #[case::abort_lowercase(Postgres, "abort", vec![TransactionControl])]
    #[case::abort_commented(Postgres, "/* c */ ABORT /* d */", vec![TransactionControl])]
    // NOT rescued: trailing statement must not be hidden
    #[case::abort_then_delete(Postgres, "ABORT; DELETE FROM users", vec![Unknown])]
    // NOT rescued: MySQL has no ABORT synonym
    #[case::abort_mysql(Mysql, "ABORT", vec![Unknown])]
    // NOT rescued: other malformed transaction-prefix SQL
    #[case::start_nonsense(Postgres, "START nonsense", vec![Unknown])]
    #[case::begin_then_garbage(Postgres, "BEGIN; this is not sql", vec![Unknown])]
    // --- Session control ---
    #[case::set(Postgres, "SET timezone = 'UTC'", vec![SessionControl])]
    #[case::show(Postgres, "SHOW server_version", vec![SessionControl])]
    #[case::use_mysql(Mysql, "USE mydb", vec![SessionControl])]
    // --- MySQL-specific DML ---
    #[case::replace_mysql(Mysql, "REPLACE INTO t VALUES (1)", vec![Write])]
    #[case::on_dup_key(Mysql, "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1", vec![Write])]
    // --- Dialect-switch pair: REPLACE INTO is MySQL-only ---
    #[case::replace_on_mysql(Mysql, "REPLACE INTO t VALUES (1)", vec![Write])]
    #[case::replace_on_pg(Postgres, "REPLACE INTO t VALUES (1)", vec![Unknown])]
    // --- Multi-statement → per-statement Vec ---
    #[case::multi(Postgres, "SELECT 1; DELETE FROM t", vec![Read, Write])]
    // Later-statement parse error fails the whole batch
    #[case::multi_late_error(Postgres, "SELECT 1; !!! not sql", vec![Unknown])]
    // --- Empty / comment-only / garbage → Unknown ---
    #[case::empty(Postgres, "", vec![Unknown])]
    #[case::whitespace_only(Postgres, "   \n\t ", vec![Unknown])]
    #[case::comment_only(Postgres, "/* nothing here */", vec![Unknown])]
    #[case::garbage(Postgres, "!!! not sql", vec![Unknown])]
    // --- Documented unsupported locking variants → Unknown (routing-safe) ---
    #[case::for_no_key_update(Postgres, "SELECT * FROM t FOR NO KEY UPDATE", vec![Unknown])]
    #[case::for_key_share(Postgres, "SELECT * FROM t FOR KEY SHARE", vec![Unknown])]
    #[case::lock_in_share_mode(Mysql, "SELECT * FROM t LOCK IN SHARE MODE", vec![Unknown])]
    fn test_classify(
        #[case] family: DatabaseFamily,
        #[case] sql: &str,
        #[case] expected: Vec<StatementType>,
    ) {
        assert_eq!(classify_statements(sql, family), expected, "sql = {sql:?}");
    }

    #[rstest]
    // Locking selects → detected.
    #[case::for_update_pg(Postgres, "SELECT * FROM t FOR UPDATE", true)]
    #[case::for_share_pg(Postgres, "SELECT * FROM t FOR SHARE", true)]
    #[case::for_update_my(Mysql, "SELECT * FROM t FOR UPDATE", true)]
    #[case::lock_in_setop(Postgres, "SELECT 1 UNION (SELECT * FROM t FOR UPDATE)", true)]
    // Plain reads → not locking.
    #[case::plain_select(Postgres, "SELECT * FROM t", false)]
    #[case::insert(Postgres, "INSERT INTO t VALUES (1)", false)]
    // Unparseable locking variants → not detected (documented parser gap).
    #[case::for_no_key_update(Postgres, "SELECT * FROM t FOR NO KEY UPDATE", false)]
    #[case::lock_in_share_mode(Mysql, "SELECT * FROM t LOCK IN SHARE MODE", false)]
    // Multi-statement / unparseable → false.
    #[case::multi(Postgres, "SELECT 1; SELECT * FROM t FOR UPDATE", false)]
    #[case::garbage(Postgres, "!!! not sql", false)]
    fn test_has_lock_clause(
        #[case] family: DatabaseFamily,
        #[case] sql: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(has_lock_clause(sql, family), expected, "sql = {sql:?}");
    }

    #[rstest]
    #[case::reader("/*@reader*/ SELECT 1", Some(RoutingHint::Reader))]
    #[case::writer("/*@writer*/ SELECT 1", Some(RoutingHint::Writer))]
    #[case::keep("/*@keep*/ SELECT 1", Some(RoutingHint::Keep))]
    #[case::uppercase("/*@READER*/ SELECT 1", Some(RoutingHint::Reader))]
    #[case::inner_whitespace("/*  @writer  */ SELECT 1", Some(RoutingHint::Writer))]
    #[case::trailing_hint("SELECT 1 /*@keep*/", Some(RoutingHint::Keep))]
    #[case::first_hint_wins("/*@reader*/ /*@writer*/ SELECT 1", Some(RoutingHint::Reader))]
    #[case::no_at("/* reader */ SELECT 1", None)]
    #[case::unknown_keyword("/*@primary*/ SELECT 1", None)]
    #[case::no_comment("SELECT 1", None)]
    #[case::plain_block_comment("/* just a note */ SELECT 1", None)]
    fn test_parse_routing_hint(#[case] sql: &str, #[case] expected: Option<RoutingHint>) {
        assert_eq!(parse_routing_hint(sql), expected, "sql = {sql:?}");
    }

    /// Large input must classify without pathology (smoke test).
    #[test]
    fn large_input_smoke() {
        let rows: String = std::iter::repeat_n("(1),", 20_000).collect();
        let sql = format!("INSERT INTO t VALUES {}", &rows[..rows.len() - 1]);
        assert_eq!(classify_statements(&sql, Postgres), vec![Write]);
    }
}
