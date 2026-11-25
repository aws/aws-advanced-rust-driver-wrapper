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

//! Detection of SQL statements that change the session state the wrapper tracks.
//!
//! Rust drivers have no session setter API: an application changes its session by
//! executing SQL such as `SET search_path TO tenant_a`. [`detect_session_changes`] reads
//! that SQL so the session-state service can record the change and carry it to a new
//! connection after a switch.
//!
//! Only changes that last for the rest of the session are reported. Transaction-scoped
//! forms (`SET LOCAL`, `SET TRANSACTION`) and server-wide forms (`GLOBAL`, `@@global.`)
//! are ignored. Auto-commit is detected separately, by `sql_method_analyzer`.

use sqlparser::ast::{
    ContextModifier, DiscardObject, Expr, ObjectName, Reset, Set, Statement, TransactionAccessMode,
    TransactionIsolationLevel, TransactionMode, Use, Value,
};
use sqlparser::dialect::{Dialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::driver_dialect::DatabaseFamily;
use crate::states::session_state::{
    TRANSACTION_READ_COMMITTED, TRANSACTION_READ_UNCOMMITTED, TRANSACTION_REPEATABLE_READ,
    TRANSACTION_SERIALIZABLE,
};

/// A change to the tracked session state made by a statement.
///
/// For each field, `Some(value)` means the statement set it, and `None` means the
/// statement put it back to the server default (`RESET x`, `SET x TO DEFAULT`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionChange {
    /// Default read-only mode for new transactions.
    ReadOnly(Option<bool>),
    /// Current database (MySQL `USE`).
    Catalog(Option<String>),
    /// Schema search path (Postgres `search_path`), as written, quoting preserved.
    Schema(Option<String>),
    /// Default isolation level for new transactions, as a `TRANSACTION_*` constant.
    TransactionIsolation(Option<u32>),
    /// Every server-side setting reset to its default (`RESET ALL`, `DISCARD ALL`).
    ResetServerSettings,
}

/// Leading keywords of the statements that can change tracked session state.
const SESSION_KEYWORDS: [&str; 4] = ["SET", "USE", "RESET", "DISCARD"];

/// The session-state changes made by `sql`, in execution order.
///
/// `sql` may hold several statements separated by `;`. Each one is parsed on its own,
/// so a statement that fails to parse is skipped without hiding the others. Text that
/// cannot change session state is rejected by a cheap keyword check before any parsing,
/// so ordinary queries cost almost nothing.
///
/// A batch that defines a routine (`CREATE ...`) is not tracked at all: statements
/// inside a routine body take effect only when the routine runs, and splitting the body
/// on `;` would report them as if they had run now.
pub fn detect_session_changes(sql: &str, family: DatabaseFamily) -> Vec<SessionChange> {
    if !SESSION_KEYWORDS
        .iter()
        .any(|keyword| contains_ignore_ascii_case(sql, keyword))
    {
        return Vec::new();
    }

    let postgres = PostgreSqlDialect {};
    let mysql = MySqlDialect {};
    let dialect: &dyn Dialect = match family {
        DatabaseFamily::Postgres => &postgres,
        DatabaseFamily::Mysql => &mysql,
    };

    let tokens = match Tokenizer::new(dialect, sql).tokenize() {
        Ok(tokens) => tokens,
        Err(error) => {
            log::debug!("[SessionChange] not tracking SQL that does not tokenize: {error}");
            return Vec::new();
        }
    };

    let statements: Vec<&[Token]> = tokens
        .split(|token| matches!(token, Token::SemiColon))
        .collect();
    if statements
        .iter()
        .any(|statement| leading_words(statement).first().map(String::as_str) == Some("CREATE"))
    {
        return Vec::new();
    }

    let mut changes = Vec::new();
    for statement_tokens in statements {
        let words = leading_words(statement_tokens);
        let Some(first) = words.first() else {
            continue;
        };
        if !SESSION_KEYWORDS.contains(&first.as_str()) {
            continue;
        }
        let parsed = Parser::new(dialect)
            .with_tokens(statement_tokens.to_vec())
            .parse_statements();
        match parsed {
            Ok(parsed) => {
                for statement in &parsed {
                    changes.extend(changes_from_statement(statement, family, &words));
                }
            }
            Err(error) => {
                log::debug!(
                    "[SessionChange] not tracking a statement that does not parse: {error}"
                );
            }
        }
    }
    changes
}

/// Whether `haystack` contains `needle`, ignoring ASCII case. `needle` must be ASCII.
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

/// The first few unquoted words of a statement, uppercased, skipping whitespace and
/// comments. Stops at the first token that is not a word.
fn leading_words(tokens: &[Token]) -> Vec<String> {
    tokens
        .iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .map_while(|token| match token {
            Token::Word(word) if word.quote_style.is_none() => {
                Some(word.value.to_ascii_uppercase())
            }
            _ => None,
        })
        .take(3)
        .collect()
}

fn changes_from_statement(
    statement: &Statement,
    family: DatabaseFamily,
    words: &[String],
) -> Vec<SessionChange> {
    match (statement, family) {
        (Statement::Set(set), _) => changes_from_set(set, family, words),
        (Statement::Use(Use::Object(name) | Use::Database(name)), DatabaseFamily::Mysql) => {
            last_identifier(name)
                .map(|catalog| SessionChange::Catalog(Some(catalog)))
                .into_iter()
                .collect()
        }
        (Statement::Reset(reset), DatabaseFamily::Postgres) => match &reset.reset {
            Reset::ALL => vec![SessionChange::ResetServerSettings],
            Reset::ConfigurationParameter(name) => session_variable(family, None, name)
                .and_then(|variable| tracked_field(family, &variable))
                .map(Field::cleared)
                .into_iter()
                .collect(),
            // Restores the session user; changes none of the tracked settings. Matched
            // explicitly (not with `_`) so a new `Reset` variant is a compile error.
            Reset::SessionAuthorization => Vec::new(),
        },
        (
            Statement::Discard {
                object_type: DiscardObject::ALL,
            },
            DatabaseFamily::Postgres,
        ) => vec![SessionChange::ResetServerSettings],
        _ => Vec::new(),
    }
}

fn changes_from_set(set: &Set, family: DatabaseFamily, words: &[String]) -> Vec<SessionChange> {
    match set {
        Set::SingleAssignment {
            scope,
            hivevar: false,
            variable,
            values,
        } => assignment(family, *scope, variable, values)
            .into_iter()
            .collect(),
        Set::MultipleAssignments { assignments } => assignments
            .iter()
            .filter_map(|a| assignment(family, a.scope, &a.name, std::slice::from_ref(&a.value)))
            .collect(),
        Set::SetTransaction { modes, session, .. } => {
            let applies_to_session = match family {
                // `SET SESSION CHARACTERISTICS AS TRANSACTION ...` sets the session default;
                // plain `SET TRANSACTION ...` affects the current transaction only.
                DatabaseFamily::Postgres => *session,
                // MySQL parses `SET [GLOBAL | SESSION] TRANSACTION ...` to the same AST,
                // so the scope is read from the statement's words. Without a scope it
                // affects the next transaction only.
                DatabaseFamily::Mysql => {
                    matches!(words.get(1).map(String::as_str), Some("SESSION" | "LOCAL"))
                }
            };
            if !applies_to_session {
                return Vec::new();
            }
            modes.iter().filter_map(transaction_mode_change).collect()
        }
        _ => Vec::new(),
    }
}

/// A tracked session field, as named by a session variable.
#[derive(Clone, Copy)]
enum Field {
    Schema,
    TransactionIsolation,
    ReadOnly,
}

impl Field {
    fn cleared(self) -> SessionChange {
        match self {
            Field::Schema => SessionChange::Schema(None),
            Field::TransactionIsolation => SessionChange::TransactionIsolation(None),
            Field::ReadOnly => SessionChange::ReadOnly(None),
        }
    }
}

/// The tracked field a session variable controls, if any.
fn tracked_field(family: DatabaseFamily, variable: &str) -> Option<Field> {
    match (family, variable) {
        (DatabaseFamily::Postgres, "search_path") => Some(Field::Schema),
        (DatabaseFamily::Postgres, "default_transaction_isolation")
        | (DatabaseFamily::Mysql, "transaction_isolation" | "tx_isolation") => {
            Some(Field::TransactionIsolation)
        }
        (DatabaseFamily::Postgres, "default_transaction_read_only")
        | (DatabaseFamily::Mysql, "transaction_read_only" | "tx_read_only") => {
            Some(Field::ReadOnly)
        }
        _ => None,
    }
}

/// The change made by assigning `values` to `variable`, if it is a tracked,
/// session-scoped variable and the value is understood.
fn assignment(
    family: DatabaseFamily,
    scope: Option<ContextModifier>,
    variable: &ObjectName,
    values: &[Expr],
) -> Option<SessionChange> {
    let field = tracked_field(family, &session_variable(family, scope, variable)?)?;
    if is_default(values) {
        return Some(field.cleared());
    }
    match field {
        Field::Schema if !values.is_empty() => {
            let search_path = values
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            Some(SessionChange::Schema(Some(search_path)))
        }
        Field::Schema => None,
        Field::TransactionIsolation => single_text(values)
            .and_then(|text| isolation_from_text(&text))
            .map(|level| SessionChange::TransactionIsolation(Some(level))),
        Field::ReadOnly => single_text(values)
            .and_then(|text| bool_from_text(&text))
            .map(|read_only| SessionChange::ReadOnly(Some(read_only))),
    }
}

/// The lowercase name of a session-scoped variable, or `None` if the assignment does
/// not last for the session or does not name a system variable.
fn session_variable(
    family: DatabaseFamily,
    scope: Option<ContextModifier>,
    variable: &ObjectName,
) -> Option<String> {
    let parts = variable
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect::<Option<Vec<_>>>()?;
    match family {
        DatabaseFamily::Postgres => {
            // In Postgres, `LOCAL` lasts only until the end of the transaction.
            if matches!(
                scope,
                Some(ContextModifier::Local | ContextModifier::Global)
            ) {
                return None;
            }
            match parts.as_slice() {
                [name] => Some(name.to_ascii_lowercase()),
                _ => None,
            }
        }
        DatabaseFamily::Mysql => {
            // In MySQL, `LOCAL` is a synonym for `SESSION`.
            if matches!(scope, Some(ContextModifier::Global)) {
                return None;
            }
            let name = match parts.as_slice() {
                [qualifier, name]
                    if qualifier.eq_ignore_ascii_case("@@session")
                        || qualifier.eq_ignore_ascii_case("@@local") =>
                {
                    *name
                }
                [name] => name.strip_prefix("@@").unwrap_or(name),
                _ => return None,
            };
            // A remaining `@` marks a user-defined variable, not a session setting.
            if name.starts_with('@') {
                return None;
            }
            Some(name.to_ascii_lowercase())
        }
    }
}

fn is_default(values: &[Expr]) -> bool {
    matches!(values, [Expr::Identifier(ident)]
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("DEFAULT"))
}

/// The text of a single assigned value, without quotes.
fn single_text(values: &[Expr]) -> Option<String> {
    match values {
        [Expr::Identifier(ident)] => Some(ident.value.clone()),
        [Expr::Value(value)] => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
            Value::Number(number, _) => Some(number.to_string()),
            Value::Boolean(flag) => Some(flag.to_string()),
            _ => None,
        },
        _ => None,
    }
}

fn bool_from_text(text: &str) -> Option<bool> {
    match text.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

/// An isolation level written as text, in the Postgres spelling (`read committed`) or
/// the MySQL one (`READ-COMMITTED`).
fn isolation_from_text(text: &str) -> Option<u32> {
    let normalized = text
        .to_ascii_lowercase()
        .replace(['-', '_'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    match normalized.as_str() {
        "read uncommitted" => Some(TRANSACTION_READ_UNCOMMITTED),
        "read committed" => Some(TRANSACTION_READ_COMMITTED),
        "repeatable read" => Some(TRANSACTION_REPEATABLE_READ),
        "serializable" => Some(TRANSACTION_SERIALIZABLE),
        _ => None,
    }
}

fn transaction_mode_change(mode: &TransactionMode) -> Option<SessionChange> {
    match mode {
        TransactionMode::IsolationLevel(level) => {
            let level = match level {
                TransactionIsolationLevel::ReadUncommitted => TRANSACTION_READ_UNCOMMITTED,
                TransactionIsolationLevel::ReadCommitted => TRANSACTION_READ_COMMITTED,
                TransactionIsolationLevel::RepeatableRead => TRANSACTION_REPEATABLE_READ,
                TransactionIsolationLevel::Serializable => TRANSACTION_SERIALIZABLE,
                TransactionIsolationLevel::Snapshot => return None,
            };
            Some(SessionChange::TransactionIsolation(Some(level)))
        }
        TransactionMode::AccessMode(TransactionAccessMode::ReadOnly) => {
            Some(SessionChange::ReadOnly(Some(true)))
        }
        TransactionMode::AccessMode(TransactionAccessMode::ReadWrite) => {
            Some(SessionChange::ReadOnly(Some(false)))
        }
    }
}

fn last_identifier(name: &ObjectName) -> Option<String> {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use SessionChange::{Catalog, ReadOnly, ResetServerSettings, Schema, TransactionIsolation};
    use rstest::rstest;

    fn schema(value: &str) -> SessionChange {
        Schema(Some(value.to_string()))
    }

    #[rstest]
    #[case::search_path_to("SET search_path TO tenant_a, public", vec![schema("tenant_a, public")])]
    #[case::search_path_quoted(
        "set search_path = \"Tenant A\", public",
        vec![schema("\"Tenant A\", public")]
    )]
    #[case::search_path_session("SET SESSION search_path TO tenant_a", vec![schema("tenant_a")])]
    #[case::search_path_local_is_transaction_scoped("SET LOCAL search_path TO tenant_a", vec![])]
    #[case::search_path_default("SET search_path TO DEFAULT", vec![Schema(None)])]
    #[case::reset_search_path("RESET search_path", vec![Schema(None)])]
    #[case::reset_all("RESET ALL", vec![ResetServerSettings])]
    #[case::reset_session_authorization("RESET SESSION AUTHORIZATION", vec![])]
    #[case::discard_all("DISCARD ALL", vec![ResetServerSettings])]
    #[case::discard_plans("DISCARD PLANS", vec![])]
    #[case::characteristics_isolation(
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        vec![TransactionIsolation(Some(TRANSACTION_SERIALIZABLE))]
    )]
    #[case::characteristics_read_only(
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
        vec![ReadOnly(Some(true))]
    )]
    #[case::characteristics_read_write(
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
        vec![ReadOnly(Some(false))]
    )]
    #[case::set_transaction_is_transaction_scoped(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        vec![]
    )]
    #[case::default_isolation_variable(
        "SET default_transaction_isolation = 'read committed'",
        vec![TransactionIsolation(Some(TRANSACTION_READ_COMMITTED))]
    )]
    #[case::default_read_only_variable(
        "SET default_transaction_read_only = on",
        vec![ReadOnly(Some(true))]
    )]
    #[case::reset_isolation_variable(
        "RESET default_transaction_isolation",
        vec![TransactionIsolation(None)]
    )]
    #[case::several_statements(
        "SET search_path TO a; SET default_transaction_read_only = off",
        vec![schema("a"), ReadOnly(Some(false))]
    )]
    #[case::after_a_query("SELECT 1; SET search_path TO a", vec![schema("a")])]
    #[case::leading_comment("/* note */ SET search_path TO a", vec![schema("a")])]
    #[case::keyword_inside_a_string("SELECT 'SET search_path TO a'", vec![])]
    #[case::update_set_clause("UPDATE t SET x = 1", vec![])]
    #[case::untracked_variable("SET timezone = 'UTC'", vec![])]
    #[case::bad_statement_is_skipped(
        "SET search_path TO a; SET nonsense nonsense; SET default_transaction_read_only = on",
        vec![schema("a"), ReadOnly(Some(true))]
    )]
    #[case::routine_definition_is_not_tracked(
        "CREATE TABLE t (a int); SET search_path TO a",
        vec![]
    )]
    #[case::use_is_not_postgres("USE mydb", vec![])]
    #[case::plain_query("SELECT 1", vec![])]
    fn detects_postgres_session_changes(#[case] sql: &str, #[case] expected: Vec<SessionChange>) {
        assert_eq!(
            detect_session_changes(sql, DatabaseFamily::Postgres),
            expected
        );
    }

    #[rstest]
    #[case::use_database("USE mydb", vec![Catalog(Some("mydb".to_string()))])]
    #[case::use_quoted_database("USE `My Db`", vec![Catalog(Some("My Db".to_string()))])]
    #[case::session_transaction_isolation(
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        vec![TransactionIsolation(Some(TRANSACTION_READ_COMMITTED))]
    )]
    #[case::next_transaction_only("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", vec![])]
    #[case::global_transaction(
        "SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED",
        vec![]
    )]
    #[case::session_transaction_read_only(
        "SET SESSION TRANSACTION READ ONLY",
        vec![ReadOnly(Some(true))]
    )]
    #[case::session_qualified_variable(
        "SET @@session.transaction_isolation = 'READ-COMMITTED'",
        vec![TransactionIsolation(Some(TRANSACTION_READ_COMMITTED))]
    )]
    #[case::unqualified_variable(
        "SET transaction_isolation = 'SERIALIZABLE'",
        vec![TransactionIsolation(Some(TRANSACTION_SERIALIZABLE))]
    )]
    #[case::session_read_only_variable(
        "SET SESSION transaction_read_only = 1",
        vec![ReadOnly(Some(true))]
    )]
    #[case::local_is_session_in_mysql(
        "SET LOCAL transaction_read_only = 0",
        vec![ReadOnly(Some(false))]
    )]
    #[case::global_qualified_variable("SET @@global.transaction_read_only = 1", vec![])]
    #[case::global_scoped_variable("SET GLOBAL transaction_read_only = 1", vec![])]
    #[case::variable_to_default(
        "SET SESSION transaction_isolation = DEFAULT",
        vec![TransactionIsolation(None)]
    )]
    #[case::user_variable("SET @my_var = 1", vec![])]
    #[case::autocommit_is_detected_elsewhere("SET autocommit = 0", vec![])]
    #[case::several_assignments(
        "SET transaction_read_only = 0, transaction_isolation = 'REPEATABLE-READ'",
        vec![
            ReadOnly(Some(false)),
            TransactionIsolation(Some(TRANSACTION_REPEATABLE_READ))
        ]
    )]
    #[case::search_path_is_not_mysql("SET search_path = a", vec![])]
    #[case::plain_query("SELECT 1", vec![])]
    fn detects_mysql_session_changes(#[case] sql: &str, #[case] expected: Vec<SessionChange>) {
        assert_eq!(detect_session_changes(sql, DatabaseFamily::Mysql), expected);
    }
}
