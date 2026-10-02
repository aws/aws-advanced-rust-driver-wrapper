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
//! - A COPY naming no columns, or reading via COPY ... TO, writes nothing a
//!   caller can substitute.
//! - A data-modifying statement carried inside a CTE is still walked, so its
//!   write is mapped like a top-level write.

use crate::driver_dialect::DatabaseFamily;
use crate::parser::sql_context::AnalysisLimitation::{
    self, NonParameterValueWritten, ParameterComparedToColumn, WriteColumnsNotEstablished,
};
use crate::parser::write_analysis::WriteAnalysis;
use crate::parser::write_mapping::{WriteMappingMode, analyze_write};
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

// --- Write-side column enumeration ---------------------------------------

// A placeholder is paired with the column it fills by its own number, not by
// the column's declared position, even when the numbers run backwards.
#[test]
fn insert_follows_explicit_parameter_numbers() {
    let s = pg("INSERT INTO t (a, b) VALUES ($2, $1)");
    assert_eq!(s.param_mapping, mapping(&[(2, "t.a"), (1, "t.b")]));
    assert!(s.limitations.is_empty());
}

// --- COPY ----------------------------------------------------------------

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
