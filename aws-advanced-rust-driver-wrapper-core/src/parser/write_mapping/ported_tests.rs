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

//! A behavioural suite for the write analyzer, written against the public
//! [`analyze_write`]/[`analyze_write_each`] entry points.
//!
//! The cases pin the mapping an application can rely on for the common write
//! shapes: INSERT (single and multi-row, upsert), UPDATE, DELETE, CTE-prefixed
//! writes and data-modifying CTEs, schema-qualified and quoted names, and the
//! statement kinds that must stay silent. Values that are not bare `$N`
//! placeholders are recorded as limitations rather than mapped, so a caller can
//! tell "writes nothing to encrypt" apart from "could not establish the write".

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

// A plain INSERT pairs each placeholder with its column by position.
#[test]
fn plain_insert() {
    let s = pg("INSERT INTO users (id, ssn) VALUES ($1, $2)");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.id"), (2, "users.ssn")])
    );
    assert!(s.limitations.is_empty());
}

// A value that is not a placeholder does not shift the pairing: the placeholder
// still maps to its own column, and the non-parameter column is recorded.
#[rstest]
#[case::function_call(
    "INSERT INTO users (created_at, ssn) VALUES (now(), $1)",
    "users.created_at"
)]
#[case::default_keyword("INSERT INTO users (id, ssn) VALUES (DEFAULT, $1)", "users.id")]
#[case::literal("INSERT INTO users (id, ssn) VALUES (1, $1)", "users.id")]
#[case::sequence("INSERT INTO users (id, ssn) VALUES (nextval('s'), $1)", "users.id")]
fn non_parameter_value_does_not_shift_the_pairing(#[case] sql: &str, #[case] skipped: &str) {
    let s = pg(sql);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn")]),
        "sql = {sql:?}"
    );
    assert_eq!(s.limitations, vec![non_param(skipped)], "sql = {sql:?}");
}

// Every row of a multi-row INSERT is paired against the same column list.
#[test]
fn multi_row_insert_pairs_every_row() {
    let s = pg("INSERT INTO users (ssn) VALUES ($1), ($2), ($3)");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn"), (2, "users.ssn"), (3, "users.ssn")])
    );
    assert!(s.limitations.is_empty());
}

// An upsert's DO UPDATE assignments are additional values that are paired too.
#[test]
fn upsert_assignments_are_paired() {
    let s =
        pg("INSERT INTO users (id, ssn) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET ssn = $3");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.id"), (2, "users.ssn"), (3, "users.ssn")])
    );
    assert!(s.limitations.is_empty());
}

// Quoted identifiers keep their written case, and a RETURNING clause is ignored.
#[test]
fn quoted_identifiers_and_returning_are_handled() {
    let s = pg("INSERT INTO \"users\" (\"ssn\", \"city\") VALUES ($1, $2) RETURNING \"id\"");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn"), (2, "users.city")])
    );
    assert!(s.limitations.is_empty());
}

// A schema-qualified table keys by its last name part.
#[test]
fn schema_qualified_table_uses_the_table_name() {
    let s = pg("INSERT INTO app.users (ssn) VALUES ($1)");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
}

// An UPDATE separates the SET assignment, which is a write, from the WHERE
// predicate, which is a comparison recorded as a limitation.
#[test]
fn update_set_and_predicate_are_separated() {
    let s = pg("UPDATE users SET ssn = $1 WHERE id = $2");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert_eq!(s.limitations, vec![compared(2, "users.id")]);
}

// A non-parameter assignment in the SET clause does not shift the pairing,
// whichever side of the placeholder it is on.
#[rstest]
#[case::expression_first("UPDATE users SET updated_at = now(), ssn = $1 WHERE id = $2")]
#[case::expression_last("UPDATE users SET ssn = $1, updated_at = now() WHERE id = $2")]
fn update_with_a_non_parameter_assignment_still_pairs_correctly(#[case] sql: &str) {
    let s = pg(sql);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn")]),
        "sql = {sql:?}"
    );
    assert!(
        s.limitations.contains(&non_param("users.updated_at")),
        "sql = {sql:?}: {s:?}"
    );
}

// A placeholder compared against a column is recorded as a comparison, not a
// write, so it is never encrypted as a stored value.
#[test]
fn predicate_on_a_potentially_encrypted_column_is_reported() {
    let s = pg("UPDATE users SET city = $1 WHERE ssn = $2");
    assert_eq!(s.param_mapping, mapping(&[(1, "users.city")]));
    assert!(s.limitations.contains(&compared(2, "users.ssn")));
}

// A DELETE writes nothing, but its predicate comparison is still recorded.
#[test]
fn delete_predicate_is_reported() {
    let s = pg("DELETE FROM users WHERE ssn = $1");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert!(s.param_mapping.is_empty());
    assert_eq!(s.limitations, vec![compared(1, "users.ssn")]);
}

// A qualified predicate column resolves to the column, keyed by table.
#[test]
fn qualified_predicate_column_uses_the_column_name() {
    let s = pg("UPDATE users SET city = $1 WHERE users.ssn = $2");
    assert!(s.limitations.contains(&compared(2, "users.ssn")));
}

// Shapes whose written columns cannot be established record a limitation and no
// mapping, while still naming the table.
#[rstest]
#[case::no_column_list("INSERT INTO users VALUES ($1, $2)")]
#[case::insert_select("INSERT INTO users (ssn) SELECT ssn FROM staging")]
fn unsupported_shapes_record_a_limitation(#[case] sql: &str) {
    let s = pg(sql);
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
    assert!(
        s.limitations.contains(&not_established("users")),
        "sql = {sql:?}: {s:?}"
    );
}

// A MERGE is modelled: a matched UPDATE and a not-matched INSERT both pair their
// placeholders, so the shape is mapped rather than refused.
#[test]
fn merge_is_analyzed() {
    let s = pg("MERGE INTO users u USING staging s ON u.id = s.id \
         WHEN MATCHED THEN UPDATE SET ssn = $1 \
         WHEN NOT MATCHED THEN INSERT (id, ssn) VALUES ($2, $3)");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn"), (2, "users.id"), (3, "users.ssn")])
    );
    assert!(s.limitations.is_empty());
}

// A joined UPDATE is still paired, because a SET target is always a column of
// the updated table.
#[rstest]
#[case::alias_join("UPDATE users u SET ssn = $1 FROM orders o WHERE o.id = u.id")]
#[case::name_join("UPDATE users SET ssn = $1 FROM orders WHERE orders.id = users.id")]
fn joined_update_is_still_paired(#[case] sql: &str) {
    let s = pg(sql);
    assert_eq!(s.tables, vec!["users".to_string()], "sql = {sql:?}");
    assert_eq!(
        s.param_mapping.get(&1),
        Some(&"users.ssn".to_string()),
        "sql = {sql:?}"
    );
}

// A joined UPDATE writing two columns pairs both.
#[test]
fn joined_update_pairs_several_columns() {
    let s = pg("UPDATE users u SET ssn = $1, city = $2 FROM orders o WHERE o.id = u.id");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.ssn"), (2, "users.city")])
    );
}

// Only a predicate column qualified with the target table or its alias is
// attributed to this statement; a joined table's same-named column is not.
#[rstest]
#[case::joined_table(
    "UPDATE users u SET city = $1 FROM orders o WHERE o.ssn = $2",
    "orders.ssn"
)]
#[case::target_alias(
    "UPDATE users u SET city = $1 FROM orders o WHERE u.ssn = $2",
    "users.ssn"
)]
#[case::target_name(
    "UPDATE users SET city = $1 FROM orders WHERE users.ssn = $2",
    "users.ssn"
)]
fn joined_update_predicate_is_attributed_by_qualifier(#[case] sql: &str, #[case] column: &str) {
    let s = pg(sql);
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.city")]),
        "sql = {sql:?}"
    );
    assert!(
        s.limitations.contains(&compared(2, column)),
        "sql = {sql:?}: {s:?}"
    );
}

// A CTE prefixing an INSERT is unwrapped and the INSERT analyzed.
#[rstest]
#[case::plain("WITH x AS (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)")]
#[case::recursive("WITH RECURSIVE x AS (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)")]
#[case::two_ctes(
    "WITH x AS (SELECT 1), y AS (SELECT 2) INSERT INTO users (id, ssn) VALUES ($1, $2)"
)]
#[case::column_list("WITH x (a) AS (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)")]
#[case::materialized(
    "WITH x AS MATERIALIZED (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)"
)]
#[case::not_materialized(
    "WITH x AS NOT MATERIALIZED (SELECT 1) INSERT INTO users (id, ssn) VALUES ($1, $2)"
)]
#[case::nested_parens("WITH x AS (SELECT (1 + 2)) INSERT INTO users (id, ssn) VALUES ($1, $2)")]
fn cte_prefixed_insert_is_analyzed(#[case] sql: &str) {
    let s = pg(sql);
    assert_eq!(s.tables, vec!["users".to_string()], "sql = {sql:?}");
    assert_eq!(
        s.param_mapping,
        mapping(&[(1, "users.id"), (2, "users.ssn")]),
        "sql = {sql:?}"
    );
    assert!(s.limitations.is_empty(), "sql = {sql:?}: {s:?}");
}

// A CTE-prefixed UPDATE parses here, so the write is mapped rather than refused.
#[test]
fn cte_prefixed_update_is_analyzed() {
    let s = pg("WITH x AS (SELECT 1) UPDATE users SET ssn = $1 WHERE id = $2");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert_eq!(s.limitations, vec![compared(2, "users.id")]);
}

// A write inside a WITH clause parses here, so the data-modifying CTE body is
// analyzed and its placeholder mapped.
#[test]
fn insert_inside_a_cte_is_analyzed() {
    let s = pg("WITH x AS (INSERT INTO users (ssn) VALUES ($1) RETURNING id) SELECT * FROM x");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert!(s.limitations.is_empty());
}

// An UPDATE inside a WITH clause is analyzed; its SET placeholder is mapped.
#[test]
fn update_inside_a_cte_is_analyzed() {
    let s = pg("WITH x AS (UPDATE users SET ssn = $1 RETURNING id) SELECT * FROM x");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert!(s.limitations.is_empty());
}

// A DELETE inside a WITH clause is analyzed; it writes nothing and binds no
// parameter, so the table is named with no mapping and no limitation.
#[test]
fn delete_inside_a_cte_is_analyzed() {
    let s = pg("WITH x AS (DELETE FROM users RETURNING id) SELECT * FROM x");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.is_empty());
}

// Statement kinds that are not modelled, and could carry a column value, are
// reported as unreadable rather than passed over.
#[rstest]
#[case::call("CALL record_user($1)")]
#[case::execute("EXECUTE insert_user ($1)")]
#[case::prepare("PREPARE insert_user AS INSERT INTO users (ssn) VALUES ($1)")]
#[case::declare_cursor("DECLARE c CURSOR FOR SELECT ssn FROM users")]
fn unmodelled_statement_kind_is_unreadable(#[case] sql: &str) {
    let s = pg(sql);
    assert!(s.tables.is_empty(), "sql = {sql:?}");
    assert_eq!(s.limitations, vec![UnreadableStatement], "sql = {sql:?}");
}

// COPY ... FROM STDIN names its table but streams rows outside the parameter
// collection, so each listed column is a non-parameter write.
#[test]
fn copy_from_stdin_is_a_non_parameter_write() {
    let s = pg("COPY users (ssn) FROM STDIN");
    assert_eq!(s.tables, vec!["users".to_string()]);
    assert_eq!(s.limitations, vec![non_param("users.ssn")]);
}

// Statement kinds that provably bind no column value stay silent.
#[rstest]
#[case::commit("COMMIT")]
#[case::rollback("ROLLBACK")]
#[case::begin("BEGIN")]
#[case::savepoint("SAVEPOINT s1")]
#[case::release_savepoint("RELEASE SAVEPOINT s1")]
#[case::set_search_path("SET search_path = 'public'")]
#[case::set_time_zone("SET TIME ZONE 'UTC'")]
#[case::set_role("SET ROLE admin")]
#[case::discard_all("DISCARD ALL")]
#[case::close_cursor("CLOSE my_cursor")]
#[case::deallocate("DEALLOCATE insert_user")]
#[case::create_table("CREATE TABLE t (a int)")]
#[case::alter_table("ALTER TABLE users ADD COLUMN note text")]
#[case::drop_table("DROP TABLE users")]
#[case::grant("GRANT SELECT ON users TO reader")]
#[case::truncate("TRUNCATE TABLE users")]
fn statement_that_binds_no_column_value_is_silent(#[case] sql: &str) {
    let s = pg(sql);
    assert!(s.tables.is_empty(), "sql = {sql:?}: {s:?}");
    assert!(s.limitations.is_empty(), "sql = {sql:?}: {s:?}");
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
}

// A placeholder wrapped in a function call is not a stored value: the server
// would transform the ciphertext, so it is a non-parameter write.
#[test]
fn function_wrapped_parameter_is_not_a_stored_value() {
    let s = pg("INSERT INTO users (id, ssn) VALUES ($1, upper($2))");
    assert_eq!(s.param_mapping, mapping(&[(1, "users.id")]));
    assert!(s.limitations.contains(&non_param("users.ssn")));
}

// A bare `$N` is PostgreSQL's own placeholder, so it is mapped to its column by
// ordinal rather than refused.
#[test]
fn bare_placeholder_maps_by_ordinal() {
    let s = pg("INSERT INTO users (ssn) VALUES ($1)");
    assert_eq!(s.param_mapping, mapping(&[(1, "users.ssn")]));
    assert!(s.limitations.is_empty());
}

// Statements that are malformed in a way that makes a value the unexpected token
// are reported as unreadable, carrying no statement text.
#[rstest]
#[case::adjacent_literals("INSERT INTO users (ssn) VALUES ('111-22-3333' '444-55-6666')")]
#[case::missing_equals("UPDATE users SET ssn 'my-secret-value' WHERE id = 1")]
#[case::select_bad_predicate("SELECT * FROM users WHERE ssn 'patient-record-42'")]
fn malformed_statement_is_unreadable(#[case] sql: &str) {
    let s = pg(sql);
    assert_eq!(s.limitations, vec![UnreadableStatement], "sql = {sql:?}");
}

// A C-style escaped string parses under PostgreSQL semantics, where `\'` is an
// escaped quote inside the `E'...'` literal. The INSERT is read, and its single
// value is a string literal rather than a placeholder, so the column is a
// non-parameter write with no mapping. No value is mapped for encryption, and
// the result records no statement text.
#[test]
fn escaped_string_literal_is_a_non_parameter_write() {
    let s = pg("INSERT INTO users (ssn) VALUES (E'123-45-6789\\';x')");
    assert!(s.param_mapping.is_empty());
    assert_eq!(s.limitations, vec![non_param("users.ssn")]);
}

// A column-count mismatch cannot be paired, so the write columns are not
// established.
#[test]
fn column_count_mismatch_is_not_established() {
    let s = pg("INSERT INTO users (id, ssn) VALUES ($1)");
    assert!(s.param_mapping.is_empty());
    assert!(s.limitations.contains(&not_established("users")));
}

// Statements that write no column value, including reads and session commands,
// map nothing.
#[rstest]
#[case::select("SELECT ssn FROM users WHERE id = $1")]
#[case::set("SET application_name = 'x'")]
#[case::begin("BEGIN")]
#[case::create_table("CREATE TABLE t (a int)")]
fn statements_that_write_no_column_values_map_nothing(#[case] sql: &str) {
    let s = pg(sql);
    assert!(s.param_mapping.is_empty(), "sql = {sql:?}");
}

// A multi-statement command is analyzed one statement at a time.
#[test]
fn multi_statement_command_is_analyzed_per_statement() {
    let all = analyze_write_each(
        "INSERT INTO users (ssn) VALUES ($1);\nUPDATE users SET city = $2 WHERE id = $3;",
        DatabaseFamily::Postgres,
        WriteMappingMode::AstOnly,
    );
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "users.ssn")]));
    assert_eq!(all[1].param_mapping, mapping(&[(2, "users.city")]));
    assert!(all[1].limitations.contains(&compared(3, "users.id")));
}

// A semicolon inside a string literal does not split the command.
#[test]
fn semicolon_inside_a_literal_does_not_split_the_statement() {
    let all = analyze_write_each(
        "INSERT INTO users (note, ssn) VALUES ('a;b', $1)",
        DatabaseFamily::Postgres,
        WriteMappingMode::AstOnly,
    );
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "users.ssn")]));
}

// A semicolon inside a comment does not split the command.
#[test]
fn semicolon_inside_a_comment_does_not_split_the_statement() {
    let all = analyze_write_each(
        "INSERT INTO users (ssn) /* one; two */ VALUES ($1) -- trailing; comment",
        DatabaseFamily::Postgres,
        WriteMappingMode::AstOnly,
    );
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "users.ssn")]));
}

// A semicolon inside a dollar-quoted string does not split the command.
#[test]
fn dollar_quoted_string_does_not_split_the_statement() {
    let all = analyze_write_each(
        "INSERT INTO users (note, ssn) VALUES ($tag$a;b$tag$, $1)",
        DatabaseFamily::Postgres,
        WriteMappingMode::AstOnly,
    );
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "users.ssn")]));
}

// A doubled quote inside a string literal is part of the literal, not a split.
#[test]
fn escaped_quote_inside_a_literal_is_handled() {
    let all = analyze_write_each(
        "INSERT INTO users (note, ssn) VALUES ('it''s; fine', $1)",
        DatabaseFamily::Postgres,
        WriteMappingMode::AstOnly,
    );
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].param_mapping, mapping(&[(1, "users.ssn")]));
}

// Empty and separator-only commands yield no analyses.
#[rstest]
#[case::empty("")]
#[case::whitespace("   \n\t ")]
#[case::separators_only(";;")]
fn empty_and_whitespace_commands_produce_nothing(#[case] sql: &str) {
    assert!(
        analyze_write_each(sql, DatabaseFamily::Postgres, WriteMappingMode::AstOnly).is_empty(),
        "sql = {sql:?}"
    );
}
