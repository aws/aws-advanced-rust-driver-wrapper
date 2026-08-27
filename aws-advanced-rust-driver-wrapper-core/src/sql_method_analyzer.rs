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

/// Normalizes SQL for analysis: takes first statement (split on ";"),
/// removes block comments, collapses whitespace, uppercases, trims.
fn normalize_first_statement(sql: &str) -> String {
    let first_segment = sql.split(';').next().unwrap_or("");

    let mut collapsed = String::with_capacity(first_segment.len());
    let mut prev_ws = false;
    for ch in first_segment.chars() {
        if ch.is_whitespace() {
            if !prev_ws {
                collapsed.push(' ');
            }
            prev_ws = true;
        } else {
            collapsed.push(ch);
            prev_ws = false;
        }
    }

    loop {
        let start = collapsed.find("/*");
        let end = start.and_then(|s| collapsed[s + 2..].find("*/").map(|e| s + 2 + e));
        match (start, end) {
            (Some(s), Some(e)) => collapsed.replace_range(s..e + 2, " "),
            _ => break,
        }
    }

    let uppercased = collapsed.to_uppercase();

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

fn method_matches(method_name: &str, methods: &[DBMethod]) -> bool {
    methods.iter().any(|m| m.name() == method_name)
}

/// Returns true if `method_name` closes a SQL object (e.g. a statement, result
/// set, or connection `close`/`abort`), tested by exact membership against the
/// caller-supplied `closing_methods` (typically the driver dialect's
/// `closing_sql_object_methods()`).
///
/// Exact, case-sensitive membership; it does not alter transaction or resource
/// state. It currently has no caller — no close/abort method enters the execute
/// pipeline today.
pub fn is_method_closing_sql_object(method_name: &str, closing_methods: &[DBMethod]) -> bool {
    method_matches(method_name, closing_methods)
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

    normalized.starts_with("COMMIT")
        || normalized.starts_with("ROLLBACK")
        || normalized.starts_with("END")
        || normalized.starts_with("ABORT")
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
    #[case::commit_autocommit_off("executeUpdate", Some("commit"), false, false)]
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

    #[rstest]
    #[case::close("close", true)]
    #[case::abort("abort", true)]
    #[case::commit("commit", false)]
    #[case::execute("execute", false)]
    // Exact, case-sensitive membership — not prefix, substring, or case-insensitive.
    #[case::close_on_completion("closeOnCompletion", false)]
    #[case::is_closed("isClosed", false)]
    #[case::capitalized("Close", false)]
    fn test_is_method_closing_sql_object(#[case] method_name: &str, #[case] expected: bool) {
        let closing = closing_object_methods();
        assert_eq!(
            is_method_closing_sql_object(method_name, &closing),
            expected
        );
    }

    #[test]
    fn test_is_method_closing_sql_object_empty_list() {
        assert!(!is_method_closing_sql_object("close", &[]));
    }
}
