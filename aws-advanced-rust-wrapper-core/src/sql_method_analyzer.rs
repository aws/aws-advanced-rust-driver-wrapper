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

//! SQL statement analysis for transaction boundary detection.
//!
//! Defense-in-depth mechanism for detecting raw SQL transaction commands
//! (BEGIN, COMMIT, SET AUTOCOMMIT, etc.) flowing through the execute pipeline.
//! Complements the wrapper's primary API-level transaction tracking.

use crate::db_method::DBMethod;

const NON_DML_PREFIXES: &[&str] = &[
    "BEGIN",
    "START TRANSACTION",
    "COMMIT",
    "ROLLBACK",
    "END",
    "ABORT",
    "SET ",
    "USE ",
    "SHOW ",
];

/// Removes SQL comments so the leading keyword of a statement matches reliably.
fn strip_comments(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut result = String::with_capacity(len);
    let mut i = 0;

    while i < len {
        let c = bytes[i];
        if c == b'\'' || c == b'"' || c == b'`' {
            let end = skip_quoted(sql, i);
            result.push_str(&sql[i..end]);
            i = end;
        } else if c == b'#' || (c == b'-' && i + 1 < len && bytes[i + 1] == b'-') {
            // Line comment: drop through the end of the line, but keep the line
            // terminator as a whitespace boundary to the next statement.
            i = skip_to_end_of_line(sql, i);
            result.push(' ');
        } else if c == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            match sql[i + 2..].find("*/") {
                Some(off) => {
                    i = i + 2 + off + 2;
                    result.push(' ');
                }
                None => {
                    // Unterminated block comment: leave it in place, as before.
                    result.push_str(&sql[i..]);
                    i = len;
                }
            }
        } else {
            // Advance by a whole UTF-8 char. Comment/quote markers above are all
            // ASCII, so they never fall inside a multibyte sequence.
            let ch = sql[i..].chars().next().unwrap();
            result.push(ch);
            i += ch.len_utf8();
        }
    }

    result
}

/// Returns the byte index just past the quoted section starting at `start`. A
/// doubled quote character escapes itself. An unterminated section extends to
/// the end of the string.
fn skip_quoted(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let quote = bytes[start];
    let len = bytes.len();
    let mut i = start + 1;
    while i < len {
        if bytes[i] == quote {
            if i + 1 < len && bytes[i + 1] == quote {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    len
}

/// Returns the byte index of the line terminator ending the current line, or the
/// end of the string.
fn skip_to_end_of_line(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = start;
    while i < len {
        if bytes[i] == b'\n' || bytes[i] == b'\r' {
            return i;
        }
        i += 1;
    }
    len
}

/// Normalizes SQL for analysis: strips comments, takes the first statement
/// (split on ";"), collapses whitespace, uppercases, trims.
fn normalize_first_statement(sql: &str) -> String {
    let stripped = strip_comments(sql);
    let first_segment = stripped.split(';').next().unwrap_or("");

    let uppercased = first_segment.to_uppercase();

    let mut result = String::with_capacity(uppercased.len());
    let mut prev_ws = false;
    for ch in uppercased.trim().chars() {
        if ch.is_whitespace() {
            if !prev_ws {
                result.push(' ');
            }
            prev_ws = true;
        } else {
            result.push(ch);
            prev_ws = false;
        }
    }

    result
}

/// Returns true if `sql`, with comments stripped, has a non-empty statement
/// after the first `;` that is outside quotes.
fn has_statement_after_first(sql: &str) -> bool {
    let stripped = strip_comments(sql);
    let bytes = stripped.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(&stripped, i),
            b';' => {
                return stripped[i + 1..]
                    .split(';')
                    .any(|statement| !statement.trim().is_empty());
            }
            _ => i += 1,
        }
    }
    false
}

/// Returns true if a call that runs `sql` starts a transaction block with
/// `BEGIN` / `START TRANSACTION` and runs further statements after it.
///
/// When such a call fails, the server has usually executed the `BEGIN` and then
/// failed a later statement, so the session is left in an (aborted) transaction
/// even though the call reports an error. A failed call that is only `BEGIN`
/// opened nothing, so it does not count.
pub fn does_open_transaction_before_later_statements(
    method_name: &str,
    sql: Option<&str>,
    execute_methods: &[DBMethod],
) -> bool {
    if !method_matches(method_name, execute_methods) {
        return false;
    }
    let Some(sql) = sql else { return false };
    let first = normalize_first_statement(sql);
    (first.starts_with("BEGIN") || first.starts_with("START TRANSACTION"))
        && has_statement_after_first(sql)
}

fn method_matches(method_name: &str, methods: &[DBMethod]) -> bool {
    methods.iter().any(|m| m.name() == method_name)
}

fn is_statement_setting_autocommit(
    method_name: &str,
    sql: Option<&str>,
    execute_methods: &[DBMethod],
) -> bool {
    let Some(sql) = sql else { return false };
    if !method_matches(method_name, execute_methods) {
        return false;
    }
    normalize_first_statement(sql).starts_with("SET AUTOCOMMIT")
}

fn get_autocommit_value_from_sql(sql: Option<&str>) -> Option<bool> {
    let normalized = normalize_first_statement(sql?);

    let value_start = if let Some(eq_idx) = normalized.find('=') {
        eq_idx + 1
    } else {
        let to_idx = normalized.find(" TO ")?;
        to_idx + 4
    };

    match normalized[value_start..].trim() {
        "TRUE" | "1" | "ON" => Some(true),
        "FALSE" | "0" | "OFF" => Some(false),
        _ => None,
    }
}

/// The new autocommit value this call establishes, or `None` if it does not
/// change autocommit.
///
/// Callers use this to keep a connection's tracked autocommit current, which
/// [`does_open_transaction`] then needs: with autocommit off, a bare DML
/// statement opens a transaction, and that cannot be inferred from the
/// transaction state alone.
pub fn autocommit_value_set_by(
    method_name: &str,
    sql: Option<&str>,
    execute_methods: &[DBMethod],
) -> Option<bool> {
    if !is_statement_setting_autocommit(method_name, sql, execute_methods) {
        return None;
    }
    get_autocommit_value_from_sql(sql)
}

/// Returns true if the method call opens a transaction via raw SQL.
pub fn does_open_transaction(
    method_name: &str,
    sql: Option<&str>,
    autocommit: bool,
    execute_methods: &[DBMethod],
    open_transaction_methods: &[DBMethod],
) -> bool {
    if method_matches(method_name, open_transaction_methods) {
        return true;
    }

    if !method_matches(method_name, execute_methods) {
        return false;
    }
    let Some(sql) = sql else { return false };
    let normalized = normalize_first_statement(sql);

    if normalized.starts_with("BEGIN") || normalized.starts_with("START TRANSACTION") {
        return true;
    }

    !autocommit
        && !NON_DML_PREFIXES
            .iter()
            .any(|prefix| normalized.starts_with(prefix))
}

/// Returns true if the statement rewinds to a savepoint rather than ending the
/// transaction. `WORK` and `TRANSACTION` are optional before `TO` in both
/// engines.
fn is_rollback_to_savepoint(normalized: &str) -> bool {
    const ROLLBACK_TO_PREFIXES: &[&str] = &[
        "ROLLBACK TO ",
        "ROLLBACK WORK TO ",
        "ROLLBACK TRANSACTION TO ",
    ];
    ROLLBACK_TO_PREFIXES
        .iter()
        .any(|prefix| normalized.starts_with(prefix))
}

/// Returns true if the statement ends the transaction and immediately starts
/// another, leaving one open.
///
/// Positional rather than a substring search, so `'and chain'` inside a literal
/// cannot match; words after `CHAIN` are ignored for MySQL's `[NO] RELEASE`.
fn is_chained_transaction_end(normalized: &str) -> bool {
    let mut words = normalized.split(' ');
    if !matches!(words.next(), Some("COMMIT" | "ROLLBACK" | "END" | "ABORT")) {
        return false;
    }
    let mut word = words.next();
    if matches!(word, Some("WORK" | "TRANSACTION")) {
        word = words.next();
    }
    word == Some("AND") && words.next() == Some("CHAIN")
}

/// Returns true if the method call closes a transaction.
pub fn does_close_transaction(
    method_name: &str,
    sql: Option<&str>,
    autocommit: bool,
    execute_methods: &[DBMethod],
    close_transaction_methods: &[DBMethod],
) -> bool {
    if method_matches(method_name, close_transaction_methods) {
        return true;
    }

    let new_autocommit_from_sql = sql.and_then(|s| {
        if method_matches(method_name, execute_methods)
            && is_statement_setting_autocommit(method_name, Some(s), execute_methods)
        {
            get_autocommit_value_from_sql(Some(s))
        } else {
            None
        }
    });

    if does_switch_autocommit_false_true(
        method_name,
        sql,
        autocommit,
        new_autocommit_from_sql,
        execute_methods,
    ) {
        return true;
    }

    if !method_matches(method_name, execute_methods) {
        return false;
    }
    let Some(sql) = sql else { return false };
    let normalized = normalize_first_statement(sql);

    // A savepoint rewind leaves the transaction open, so it must not be read as
    // a close. A bare `ROLLBACK` and `ROLLBACK PREPARED` still close.
    if is_rollback_to_savepoint(&normalized) {
        return false;
    }

    let ends_transaction = normalized.starts_with("COMMIT")
        || normalized.starts_with("ROLLBACK")
        || normalized.starts_with("END")
        || normalized.starts_with("ABORT")
        || normalized.starts_with("PREPARE TRANSACTION");

    ends_transaction && !is_chained_transaction_end(&normalized)
}

/// Returns true if autocommit switches from false to true.
pub fn does_switch_autocommit_false_true(
    method_name: &str,
    sql: Option<&str>,
    current_autocommit: bool,
    new_autocommit: Option<bool>,
    execute_methods: &[DBMethod],
) -> bool {
    if current_autocommit {
        return false;
    }

    if method_name == "Connection.setAutoCommit" {
        return new_autocommit == Some(true);
    }

    if is_statement_setting_autocommit(method_name, sql, execute_methods) {
        return get_autocommit_value_from_sql(sql) == Some(true);
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn execute_methods() -> Vec<DBMethod> {
        vec![
            DBMethod::new("execute", false, false, false, false),
            DBMethod::new("executeQuery", false, false, false, false),
            DBMethod::new("executeUpdate", false, false, false, false),
        ]
    }

    fn close_transaction_methods() -> Vec<DBMethod> {
        vec![
            DBMethod::new("commit", false, false, false, false),
            DBMethod::new("rollback", false, false, false, false),
            DBMethod::new("close", false, false, false, false),
            DBMethod::new("abort", false, false, false, false),
        ]
    }

    fn open_transaction_methods() -> Vec<DBMethod> {
        vec![DBMethod::new("begin", false, false, false, false)]
    }

    fn closing_object_methods() -> Vec<DBMethod> {
        vec![
            DBMethod::new("close", false, false, false, false),
            DBMethod::new("abort", false, false, false, false),
        ]
    }

    #[rstest]
    #[case::begin_then_insert("execute", Some("BEGIN; INSERT INTO t VALUES (1)"), true)]
    #[case::start_transaction_then_insert(
        "execute",
        Some("START TRANSACTION; INSERT INTO t VALUES (1);"),
        true
    )]
    #[case::comment_before_begin("execute", Some("/* c */ begin; select 1"), true)]
    #[case::begin_alone("execute", Some("BEGIN"), false)]
    #[case::begin_trailing_semicolons("execute", Some("BEGIN; ;  "), false)]
    #[case::begin_then_comment("execute", Some("BEGIN; -- done"), false)]
    #[case::semicolon_inside_quotes("execute", Some("BEGIN 'a;b'"), false)]
    #[case::not_a_begin("execute", Some("SELECT 1; SELECT 2"), false)]
    #[case::not_an_execute_method("begin", Some("BEGIN; SELECT 1"), false)]
    #[case::no_sql("execute", None, false)]
    fn test_does_open_transaction_before_later_statements(
        #[case] method: &str,
        #[case] sql: Option<&str>,
        #[case] expected: bool,
    ) {
        assert_eq!(
            does_open_transaction_before_later_statements(method, sql, &execute_methods()),
            expected
        );
    }

    #[rstest]
    #[case::begin_with_whitespace("execute", Some("  bEgIn ; "), true, true)]
    #[case::start_transaction("execute", Some("START TRANSACTION"), true, true)]
    #[case::start_txn_with_comment(
        "execute",
        Some("START /* COMMENT */ TRANSACTION; SELECT 1;"),
        true,
        true
    )]
    #[case::start_txn_no_spaces("execute", Some("START/* COMMENT */TRANSACTION;"), true, true)]
    #[case::start_txn_extra_spaces(
        "execute",
        Some("START      /* COMMENT */    TRANSACTION;"),
        true,
        true
    )]
    #[case::exec_update_start_txn(
        "executeUpdate",
        Some("START   /*COMMENT*/TRANSACTION;"),
        true,
        true
    )]
    #[case::exec_update_comment_prefix(
        "executeUpdate",
        Some("/*COMMENT*/START   /*COMMENT*/TRANSACTION;"),
        true,
        true
    )]
    #[case::exec_update_space_comment(
        "executeUpdate",
        Some(" /*COMMENT*/ START   /*COMMENT*/TRANSACTION;"),
        true,
        true
    )]
    #[case::exec_update_begin("executeUpdate", Some(" /*COMMENT*/ begin"), true, true)]
    // Line comments on their own line: the DB honors the statement that follows.
    #[case::line_comment_begin("execute", Some("-- COMMENT\nBEGIN"), true, true)]
    #[case::line_comment_start_txn("execute", Some("--COMMENT\nSTART TRANSACTION;"), true, true)]
    #[case::line_comment_crlf_begin("execute", Some("-- COMMENT\r\nbegin"), true, true)]
    #[case::hash_comment_begin("execute", Some("# COMMENT\nbegin"), true, true)]
    #[case::block_then_line_begin("execute", Some("/*COMMENT*/ -- COMMENT\n begin"), true, true)]
    #[case::begin_trailing_line_comment("execute", Some("BEGIN -- COMMENT"), true, true)]
    #[case::line_comment_semicolon_begin("execute", Some("-- COMMENT; MORE\nBEGIN"), true, true)]
    // A keyword on the same line as a line comment stays commented out.
    #[case::same_line_comment_begin("execute", Some("-- COMMENT BEGIN"), true, false)]
    #[case::commented_begin_then_select("execute", Some("-- BEGIN\nSELECT 1"), true, false)]
    // A leading line comment must not hide the SET/SHOW/USE exemption.
    #[case::line_comment_set_autocommit(
        "execute",
        Some("-- COMMENT\nset autocommit = 1"),
        false,
        false
    )]
    #[case::line_comment_show_tables("execute", Some("-- COMMENT\nSHOW TABLES"), false, false)]
    #[case::line_comment_select_autocommit_off(
        "execute",
        Some("-- COMMENT\nSELECT 1"),
        false,
        true
    )]
    // A "--" inside a string literal is not a comment.
    #[case::comment_marker_in_literal(
        "executeUpdate",
        Some("INSERT INTO test_table VALUES ('-- 1')"),
        false,
        true
    )]
    #[case::commit_autocommit_off("executeUpdate", Some("commit"), false, false)]
    // A savepoint rewind does not open: it rejoins a transaction that is already
    // open, so the tracked state must be left untouched.
    #[case::rollback_to_savepoint("execute", Some("ROLLBACK TO SAVEPOINT sp1"), false, false)]
    // With autocommit off a transaction is already open by the time a savepoint
    // statement is legal; reporting otherwise lets a failover lose it silently.
    #[case::savepoint_autocommit_off("execute", Some("SAVEPOINT sp1"), false, true)]
    #[case::release_savepoint_autocommit_off("execute", Some("RELEASE SAVEPOINT sp1"), false, true)]
    #[case::select_autocommit_on("executeQuery", Some(" select 1"), true, false)]
    #[case::select_autocommit_off("executeQuery", Some(" SELECT 1"), false, true)]
    #[case::insert_autocommit_off(
        "executeUpdate",
        Some(" INSERT INTO test_table VALUES (1) ; "),
        false,
        true
    )]
    #[case::set_autocommit_off("executeUpdate", Some(" set autocommit = 1 "), false, false)]
    #[case::non_execute_method("commit", None, false, false)]
    #[case::begin_method("begin", None, true, true)]
    fn test_does_open_transaction(
        #[case] method_name: &str,
        #[case] sql: Option<&str>,
        #[case] autocommit: bool,
        #[case] expected: bool,
    ) {
        let exec = execute_methods();
        let open_txn = open_transaction_methods();
        assert_eq!(
            does_open_transaction(method_name, sql, autocommit, &exec, &open_txn),
            expected
        );
    }

    #[test]
    fn test_open_transaction_empty_sql() {
        let exec = execute_methods();
        let open_txn = open_transaction_methods();
        let _ = does_open_transaction("execute", Some(""), true, &exec, &open_txn);
    }

    #[rstest]
    #[case::rollback_sql("execute", Some("rollback;"), false, true)]
    #[case::commit_sql("execute", Some("commit;"), false, true)]
    #[case::end_sql("executeUpdate", Some("end"), false, true)]
    #[case::abort_sql("executeUpdate", Some("abort;"), false, true)]
    // Two-phase commit control statements.
    #[case::prepare_transaction("execute", Some("PREPARE TRANSACTION 'gid-1'"), false, true)]
    #[case::commit_prepared("execute", Some("COMMIT PREPARED 'gid-1'"), false, true)]
    #[case::rollback_prepared("execute", Some("ROLLBACK PREPARED 'gid-1'"), false, true)]
    #[case::rollback_to_savepoint("execute", Some("ROLLBACK TO SAVEPOINT sp1"), false, false)]
    #[case::rollback_to_bare("execute", Some("rollback to sp1"), false, false)]
    #[case::rollback_work_to_savepoint(
        "execute",
        Some("ROLLBACK WORK TO SAVEPOINT sp1"),
        false,
        false
    )]
    #[case::rollback_transaction_to_savepoint(
        "execute",
        Some("ROLLBACK TRANSACTION TO SAVEPOINT sp1"),
        false,
        false
    )]
    #[case::rollback_to_extra_whitespace(
        "execute",
        Some("ROLLBACK   WORK   TO   SAVEPOINT   sp1"),
        false,
        false
    )]
    // Ending the transaction outright still closes, with or without WORK.
    #[case::rollback_work("execute", Some("ROLLBACK WORK"), false, true)]
    #[case::rollback_transaction("execute", Some("ROLLBACK TRANSACTION"), false, true)]
    #[case::commit_and_chain("execute", Some("COMMIT AND CHAIN"), false, false)]
    #[case::rollback_and_chain("execute", Some("ROLLBACK AND CHAIN"), false, false)]
    #[case::commit_work_and_chain("execute", Some("COMMIT WORK AND CHAIN"), false, false)]
    #[case::end_and_chain("execute", Some("end and chain"), false, false)]
    // MySQL allows `[NO] RELEASE` after the chain clause.
    #[case::commit_and_chain_no_release(
        "execute",
        Some("COMMIT AND CHAIN NO RELEASE"),
        false,
        false
    )]
    // `AND NO CHAIN` is the default: the transaction really does end.
    #[case::commit_and_no_chain("execute", Some("COMMIT AND NO CHAIN"), false, true)]
    #[case::rollback_and_no_chain("execute", Some("ROLLBACK AND NO CHAIN"), false, true)]
    // The same words inside a quoted identifier are data, not a chain clause.
    #[case::commit_prepared_chain_literal(
        "execute",
        Some("COMMIT PREPARED 'batch and chain'"),
        false,
        true
    )]
    #[case::prepare_transaction_chain_literal(
        "execute",
        Some("PREPARE TRANSACTION 'batch and chain'"),
        false,
        true
    )]
    // "PREPARE <name> AS ..." is a prepared statement, not transaction control.
    #[case::prepare_named_plan("execute", Some("PREPARE myplan AS SELECT 1"), false, false)]
    // Line comments on their own line: the DB honors the statement that follows.
    #[case::line_comment_commit("execute", Some("-- COMMENT\ncommit;"), false, true)]
    #[case::line_comment_rollback("execute", Some("--COMMENT\nROLLBACK"), false, true)]
    #[case::line_comment_crlf_end("execute", Some("-- COMMENT\r\nend"), false, true)]
    #[case::hash_comment_abort("execute", Some("# COMMENT\nabort"), false, true)]
    #[case::block_then_line_commit("execute", Some("/*COMMENT*/ -- COMMENT\n commit"), false, true)]
    // A ";" inside a line comment is not a statement separator.
    #[case::line_comment_semicolon_commit("execute", Some("-- COMMENT; MORE\nCOMMIT"), false, true)]
    #[case::line_comment_prepare_txn(
        "execute",
        Some("-- COMMENT\nPREPARE TRANSACTION 'gid-1'"),
        false,
        true
    )]
    // A keyword on the same line as a line comment stays commented out.
    #[case::same_line_comment_commit("execute", Some("-- COMMENT COMMIT"), false, false)]
    #[case::commented_commit_then_select("execute", Some("-- COMMIT\nSELECT 1"), false, false)]
    #[case::select_dml("execute", Some("select 1"), false, false)]
    #[case::close_method("close", None, false, true)]
    #[case::non_matching("isClosed", None, false, false)]
    #[case::commit_method("commit", None, false, true)]
    #[case::rollback_method("rollback", None, false, true)]
    fn test_does_close_transaction(
        #[case] method_name: &str,
        #[case] sql: Option<&str>,
        #[case] autocommit: bool,
        #[case] expected: bool,
    ) {
        let exec = execute_methods();
        let close_txn = close_transaction_methods();
        assert_eq!(
            does_close_transaction(method_name, sql, autocommit, &exec, &close_txn),
            expected
        );
    }

    #[test]
    fn test_close_transaction_empty_sql() {
        let exec = execute_methods();
        let close_txn = close_transaction_methods();
        let _ = does_close_transaction("execute", Some(""), false, &exec, &close_txn);
    }

    #[rstest]
    #[case::non_execute("commit", None, false)]
    #[case::start_transaction("execute", Some(" START  TRANSACTION   READ  ONLY"), false)]
    #[case::set_ac_equals("execute", Some("  set  autocommit = 1 ; "), true)]
    #[case::set_ac_to("executeUpdate", Some("SET AUTOCOMMIT TO OFF ;  "), true)]
    #[case::line_comment_set_ac("execute", Some("-- COMMENT\nset autocommit = 1"), true)]
    #[case::same_line_comment_set_ac("execute", Some("-- COMMENT set autocommit = 1"), false)]
    fn test_is_statement_setting_autocommit(
        #[case] method_name: &str,
        #[case] sql: Option<&str>,
        #[case] expected: bool,
    ) {
        let exec = execute_methods();
        assert_eq!(
            is_statement_setting_autocommit(method_name, sql, &exec),
            expected
        );
    }

    #[rstest]
    #[case::none_sql(None, None)]
    #[case::select_prefix(Some("SELECT 1; SET AUTOCOMMIT = 1"), None)]
    #[case::to_off(Some("  set autocommit to off"), Some(false))]
    #[case::equals_false(Some("SET AUTOCOMMIT = false"), Some(false))]
    #[case::to_zero(Some("SET AUTOCOMMIT to 0"), Some(false))]
    #[case::equals_on(Some("set autoCOMMIT = on"), Some(true))]
    #[case::to_true(Some("set autoCOMMIT TO trUE"), Some(true))]
    #[case::equals_one(Some("  SeT  aUtOcommIT  = 1"), Some(true))]
    #[case::line_comment_around_value(
        Some("-- COMMENT\nSET AUTOCOMMIT = 1 -- COMMENT"),
        Some(true)
    )]
    #[case::hash_comment_after_value(Some("SET AUTOCOMMIT = 0 # COMMENT"), Some(false))]
    fn test_get_autocommit_value_from_sql(
        #[case] sql: Option<&str>,
        #[case] expected: Option<bool>,
    ) {
        assert_eq!(get_autocommit_value_from_sql(sql), expected);
    }

    #[rstest]
    #[case::set_ac_true_when_false("Connection.setAutoCommit", None, false, Some(true), true)]
    #[case::set_ac_false_when_false("Connection.setAutoCommit", None, false, Some(false), false)]
    #[case::set_ac_true_when_true("Connection.setAutoCommit", None, true, Some(true), false)]
    #[case::set_ac_false_when_true("Connection.setAutoCommit", None, true, Some(false), false)]
    #[case::sql_ac_0_when_false("execute", Some("SET autocommit = 0"), false, None, false)]
    #[case::sql_ac_1_when_false("execute", Some("SET autocommit = 1"), false, None, true)]
    #[case::sql_ac_0_when_true("execute", Some("SET autocommit = 0"), true, None, false)]
    #[case::sql_ac_1_when_true("execute", Some("SET autocommit = 1"), true, None, false)]
    #[case::non_matching("execute", Some("SET TIME ZONE 'UTC'"), false, None, false)]
    fn test_does_switch_autocommit_false_true(
        #[case] method_name: &str,
        #[case] sql: Option<&str>,
        #[case] current_autocommit: bool,
        #[case] new_autocommit: Option<bool>,
        #[case] expected: bool,
    ) {
        let exec = execute_methods();
        assert_eq!(
            does_switch_autocommit_false_true(
                method_name,
                sql,
                current_autocommit,
                new_autocommit,
                &exec
            ),
            expected
        );
    }

    #[rstest]
    #[case::close_method("close", true)]
    #[case::abort_method("abort", true)]
    #[case::commit_method("commit", false)]
    #[case::rollback_method("rollback", false)]
    #[case::execute_method("execute", false)]
    fn test_method_matches_closing_objects(#[case] method_name: &str, #[case] expected: bool) {
        let closing = closing_object_methods();
        assert_eq!(method_matches(method_name, &closing), expected);
    }
}
