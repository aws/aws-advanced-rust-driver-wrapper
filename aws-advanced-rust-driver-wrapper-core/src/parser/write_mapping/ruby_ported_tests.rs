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

//! A second behavioural suite for the write analyzer, covering write and
//! parser shapes beyond those in [`super::ported_tests`].
//!
//! Several of these shapes have a mapping the analyzer records differently from
//! how a value-substituting caller might first expect:
//!
//! - A `$N` compared against a column in a `WHERE`/`ON`/`HAVING` clause is a
//!   search value, not a stored one, so it is recorded as a
//!   [`ParameterComparedToColumn`] limitation and never mapped. Randomized IVs
//!   mean an equality search against ciphertext can never match, so encrypting
//!   the search value would only hide an empty result.
//! - A multi-statement string is analyzed one statement at a time through
//!   [`analyze_write_each`], giving a result per statement rather than one
//!   combined result that collects every table and establishes nothing.
//! - `PREPARE` is treated as unreadable: the carried statement is not walked,
//!   so a value written in its body is not seen here.

use crate::driver_dialect::DatabaseFamily;
use crate::parser::sql_context::AnalysisLimitation::{
    self, NonParameterValueWritten, ParameterComparedToColumn, UnreadableStatement,
    WriteColumnsNotEstablished,
};
use crate::parser::write_analysis::WriteAnalysis;
use crate::parser::write_mapping::{WriteMappingMode, analyze_write, analyze_write_each};
use rstest::rstest;
use std::collections::HashMap;

fn pg(sql: &str) -> WriteAnalysis {
    analyze_write(sql, DatabaseFamily::Postgres, WriteMappingMode::AstOnly)
}

fn each(sql: &str) -> Vec<WriteAnalysis> {
    analyze_write_each(sql, DatabaseFamily::Postgres, WriteMappingMode::AstOnly)
}

fn mapping(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
    pairs.iter().map(|(n, c)| (*n, c.to_string())).collect()
}

fn not_established(table: &str) -> AnalysisLimitation {
    WriteColumnsNotEstablished {
        table: Some(table.to_string()),
    }
}

fn non_param(column: &str) -> AnalysisLimitation {
    NonParameterValueWritten {
        column: column.to_string(),
    }
}

fn compared(ordinal: u32, column: &str) -> AnalysisLimitation {
    ParameterComparedToColumn {
        ordinal,
        column: column.to_string(),
    }
}

// --- Write-side column enumeration ---------------------------------------

// A placeholder is paired with the column it fills by its own number, not by
// the column's declared position, even when the numbers run backwards.
#[test]
fn insert_follows_explicit_parameter_numbers() {
    let s = pg("INSERT INTO t (a, b) VALUES ($2, $1)");
    assert_eq!(s.param_mapping, mapping(&[(2, "t.a"), (1, "t.b")]));
    assert!(s.limitations.is_empty());
}

// A column filled by DEFAULT is a value no caller can substitute, recorded as a
// non-parameter write while the placeholder beside it still maps.
#[test]
fn default_is_a_value_that_cannot_be_substituted() {
    let s = pg("INSERT INTO t (a, b) VALUES ($1, DEFAULT)");
    assert_eq!(s.param_mapping, mapping(&[(1, "t.a")]));
    assert_eq!(s.limitations, vec![non_param("t.b")]);
}

// A column set to NULL is left out entirely: NULL needs no encryption and reads
// back as NULL, so it is neither mapped nor a limitation.
#[test]
fn null_write_is_passed_over() {
    let s = pg("INSERT INTO t (a, b) VALUES ($1, NULL)");
    assert_eq!(s.param_mapping, mapping(&[(1, "t.a")]));
    assert!(s.limitations.is_empty());
}

// An INSERT with no column list cannot be enumerated, so no placeholder is
// mapped and the table is still named.
#[test]
fn insert_without_a_column_list_is_not_established() {
    let s = pg("INSERT INTO t VALUES ($1, $2)");
    assert!(s.param_mapping.is_empty());
    assert_eq!(s.tables, vec!["t".to_string()]);
    assert!(s.limitations.contains(&not_established("t")));
}

// INSERT ... SELECT fills its columns from the query, not from placeholders, so
// its write columns cannot be established.
#[test]
fn insert_from_a_select_is_not_established() {
    let s = pg("INSERT INTO t (a, b) SELECT x, y FROM u");
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.contains(&not_established("t")));
}

// An expression around a placeholder would be stored transformed, so the column
// is a non-parameter write and the placeholder is not mapped.
#[test]
fn expression_around_a_parameter_is_not_substitutable() {
    let s = pg("UPDATE t SET a = upper($1) WHERE id = $2");
    assert!(s.param_mapping.is_empty());
    assert_eq!(s.limitations[0], non_param("t.a"));
    assert!(s.limitations.contains(&compared(2, "t.id")));
}

// Text that does not parse is unreadable, carrying no table and no mapping.
#[test]
fn unparseable_sql_is_unreadable() {
    let s = pg("INSERT INTO ((( $1");
    assert!(s.param_mapping.is_empty());
    assert!(s.tables.is_empty());
    assert_eq!(s.limitations, vec![UnreadableStatement]);
}

// --- Multi-statement strings ---------------------------------------------
//
// A combined analysis of a multi-statement string reports its two statements
// one at a time, each with its own mapping, rather than one result that
// collects both tables and establishes nothing.
#[test]
fn multi_statement_string_reports_each_statement() {
    let all = each("INSERT INTO t (a) VALUES ($1); INSERT INTO u (b) VALUES ($2)");
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].tables, vec!["t".to_string()]);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "t.a")]));
    assert_eq!(all[1].tables, vec!["u".to_string()]);
    assert_eq!(all[1].param_mapping, mapping(&[(2, "u.b")]));
}

// --- COPY ----------------------------------------------------------------

// COPY ... FROM names its table and lists columns the stream fills, each a
// non-parameter write, however the source is spelled.
#[rstest]
#[case::stdin_with_options("COPY users (name, ssn) FROM STDIN WITH (FORMAT csv, HEADER)")]
#[case::from_file("COPY users (name, ssn) FROM '/tmp/users.csv'")]
#[case::from_program("COPY users (name, ssn) FROM PROGRAM 'cat /tmp/users.csv'")]
#[case::lowercase("copy users (name, ssn) from stdin")]
fn copy_from_lists_its_columns_as_non_parameter_writes(#[case] sql: &str) {
    let s = pg(sql);
    assert_eq!(s.tables, vec!["users".to_string()], "sql = {sql:?}");
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
    assert_eq!(
        s.limitations,
        vec![non_param("users.name"), non_param("users.ssn")],
        "sql = {sql:?}"
    );
}

// A COPY naming no columns fills them in the table's own order, which the
// statement does not carry, so its write columns are not established.
#[test]
fn copy_from_without_columns_is_not_established() {
    let s = pg("COPY users FROM STDIN");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert!(s.limitations.contains(&not_established("users")));
}

// COPY ... TO reads rather than writes, so it names no written table and no
// non-parameter write.
#[test]
fn copy_to_stdout_is_not_a_write() {
    let s = pg("COPY users TO STDOUT");
    assert!(s.tables.is_empty());
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.is_empty());
}

// COPY (query) TO reads whatever the query reads; it writes nothing.
#[test]
fn copy_query_to_stdout_writes_nothing() {
    let s = pg("COPY (SELECT u.name FROM users u JOIN accounts a ON a.uid = u.id) TO STDOUT");
    assert!(s.tables.is_empty());
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.is_empty());
}

// --- Predicate comparisons -----------------------------------------------
//
// A `$N` on either side of a comparison in a read is recorded as a comparison
// against its column, never mapped as a write. The reads themselves write no
// table.
#[rstest]
#[case::equality("SELECT * FROM users WHERE name = $1", &[compared(1, "users.name")])]
#[case::parameter_on_the_left("SELECT * FROM users WHERE $1 = name", &[compared(1, "users.name")])]
#[case::in_list(
    "SELECT * FROM users WHERE name IN ($1, $2)",
    &[compared(1, "users.name"), compared(2, "users.name")]
)]
#[case::between(
    "SELECT * FROM users WHERE age BETWEEN $1 AND $2",
    &[compared(1, "users.age"), compared(2, "users.age")]
)]
#[case::any("SELECT * FROM users WHERE id = ANY($1)", &[compared(1, "users.id")])]
#[case::mixed_operators(
    "SELECT * FROM users WHERE id = ANY($1) AND age BETWEEN $2 AND $3 AND name IN ($4, $5)",
    &[
        compared(1, "users.id"),
        compared(2, "users.age"),
        compared(3, "users.age"),
        compared(4, "users.name"),
        compared(5, "users.name"),
    ]
)]
fn read_predicate_parameters_are_comparisons_not_writes(
    #[case] sql: &str,
    #[case] expected: &[AnalysisLimitation],
) {
    let s = pg(sql);
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
    assert!(s.tables.is_empty(), "sql = {sql:?}");
    assert_eq!(s.limitations, expected, "sql = {sql:?}");
}

// A parameter inside a subquery is attributed to the subquery's table, which is
// what a read of the outer statement observes.
#[test]
fn subquery_predicate_parameter_is_attributed_to_its_own_table() {
    let s = pg("SELECT * FROM t WHERE id IN (SELECT id FROM u WHERE x = $1)");
    assert!(s.param_mapping.is_empty());
    assert_eq!(s.limitations, vec![compared(1, "u.x")]);
}

// A SET assignment is a write while the WHERE predicate beside it is a
// comparison; the two are kept apart.
#[test]
fn update_separates_the_set_write_from_the_where_comparison() {
    let s = pg("UPDATE users SET name = $1, email = $2 WHERE id = $3");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.name"), (2, "users.email")])
    );
    assert_eq!(s.limitations, vec![compared(3, "users.id")]);
}

// --- MERGE ---------------------------------------------------------------

// A MERGE whose INSERT clause lists no columns cannot be enumerated, so its
// write columns are not established while the target is still named.
#[test]
fn merge_insert_without_columns_is_not_established() {
    let s = pg("MERGE INTO accounts USING txns ON accounts.id = txns.acct \
         WHEN NOT MATCHED THEN INSERT VALUES ($1, $2)");
    assert_eq!(s.tables, vec!["accounts".to_string()]);
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.contains(&not_established("accounts")));
}

// A MERGE whose matched clause only deletes stores nothing: the target is named
// with no mapping and no limitation.
#[test]
fn merge_with_only_a_delete_writes_nothing() {
    let s =
        pg("MERGE INTO accounts USING txns ON accounts.id = txns.acct WHEN MATCHED THEN DELETE");
    assert_eq!(s.tables, vec!["accounts".to_string()]);
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.is_empty());
}

// A MERGE writing a column through an expression records a non-parameter write
// for that column rather than mapping its placeholder.
#[test]
fn merge_expression_write_is_not_substitutable() {
    let s = pg("MERGE INTO accounts USING txns ON accounts.id = txns.acct \
         WHEN MATCHED THEN UPDATE SET ssn = upper($1)");
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.contains(&non_param("accounts.ssn")));
}

// --- Data-modifying CTEs --------------------------------------------------

// An INSERT inside a CTE under a top-level SELECT is still a write, its
// placeholder mapped to the CTE body's column.
#[test]
fn insert_cte_under_a_select_is_mapped() {
    let s = pg("WITH w AS (INSERT INTO users (ssn) VALUES ($1) RETURNING id) SELECT * FROM w");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert!(s.limitations.is_empty());
}

// An UPDATE inside a CTE under a SELECT maps its SET placeholder and records its
// WHERE comparison.
#[test]
fn update_cte_under_a_select_is_mapped() {
    let s = pg("WITH w AS (UPDATE users SET ssn = $1 WHERE id = $2 RETURNING id) SELECT * FROM w");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert!(s.limitations.contains(&compared(2, "users.id")));
}

// A CTE whose INSERT draws from a SELECT cannot be enumerated, so it is not
// established while still naming the written table.
#[test]
fn insert_select_cte_is_not_established() {
    let s = pg(
        "WITH w AS (INSERT INTO users (ssn) SELECT secret FROM staging RETURNING id) SELECT * FROM w",
    );
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.contains(&not_established("users")));
}

// A CTE that only reads leaves the statement writing nothing.
#[test]
fn read_only_cte_writes_nothing() {
    let s = pg("WITH w AS (SELECT id FROM users) SELECT * FROM w");
    assert!(s.tables.is_empty());
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.is_empty());
}

// --- PREPARE -------------------------------------------------------------
//
// PREPARE is unreadable here: the carried statement is not walked, so neither a
// mapped placeholder nor a value written in the body is observed. The analyzer
// treats the whole statement as one it cannot read.
#[rstest]
#[case::carries_an_insert("PREPARE ins AS INSERT INTO users (name, ssn) VALUES ($1, $2)")]
#[case::declares_parameter_types(
    "PREPARE ins (text, text) AS INSERT INTO users (name, ssn) VALUES ($1, $2)"
)]
#[case::body_writes_a_literal("PREPARE ins AS INSERT INTO users (ssn) VALUES ('123-45-6789')")]
#[case::carries_a_read("PREPARE q AS SELECT ssn FROM users WHERE id = $1")]
fn prepare_is_unreadable(#[case] sql: &str) {
    let s = pg(sql);
    assert!(s.tables.is_empty(), "sql = {sql:?}");
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
    assert_eq!(s.limitations, vec![UnreadableStatement], "sql = {sql:?}");
}

// --- Multi-row and upsert write shapes exercised end to end ---------------

// Every row of a multi-row INSERT is paired against the column list.
#[test]
fn multi_row_insert_pairs_every_row() {
    let s = pg("INSERT INTO t (a, b) VALUES ($1, $2), ($3, $4)");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "t.a"), (2, "t.b"), (3, "t.a"), (4, "t.b")])
    );
    assert!(s.limitations.is_empty());
}

// An upsert pairs its VALUES placeholders and its DO UPDATE assignment.
#[test]
fn upsert_pairs_values_and_assignments() {
    let s = pg("INSERT INTO t (a, b) VALUES ($1, $2) ON CONFLICT (a) DO UPDATE SET b = $3");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "t.a"), (2, "t.b"), (3, "t.b")])
    );
    assert!(s.limitations.is_empty());
}
