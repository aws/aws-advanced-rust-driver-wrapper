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

//! Per-operation SQL analysis results shared between plugins.
//!
//! An upstream producer (the SQL parser plugin) analyzes the current SQL once and
//! records the results here; downstream plugins (read/write routing, encryption)
//! read them instead of re-parsing. This is the wrapper's strongly-typed analog
//! of a per-call attribute context.
//!
//! One [`SqlContext`] belongs to a single pipeline call, owned by the
//! `PipelineContext`. It is read through a shared `&PipelineContext`, so the
//! field is wrapped in a `Mutex` to allow plugins to fill in individual values.

use crate::parser::routing_hint::RoutingHint;
use crate::parser::statement_type::StatementType;
use std::collections::HashMap;

/// Something the SQL analysis could not establish about a statement.
///
/// Recorded instead of guessing, so a consumer can decide whether the statement
/// is still safe to run (e.g. an encryption plugin refusing a write it cannot
/// map to columns). New variants may be added, so matches need a wildcard arm.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AnalysisLimitation {
    /// The statement could not be parsed, so neither its type nor the columns it
    /// writes are known.
    UnreadableStatement,
    /// The statement writes to a table, but the target columns of its values
    /// could not be determined (e.g. no column list, `INSERT ... SELECT`).
    WriteColumnsNotEstablished {
        /// The written table, when known.
        table: Option<String>,
    },
    /// A value other than a bare `$N` parameter (a literal, expression, or
    /// sub-query) is written to a column.
    NonParameterValueWritten {
        /// The target column as `"table.column"`.
        column: String,
    },
    /// A `$N` parameter is compared against a column (e.g. in a `WHERE` clause)
    /// rather than written to it.
    ParameterComparedToColumn {
        /// 1-based `$N` ordinal.
        ordinal: u32,
        /// The compared column as `"table.column"`.
        column: String,
    },
    /// One `$N` parameter is written to more than one column, so it cannot be
    /// mapped to a single column.
    ParameterWrittenToSeveralColumns {
        /// 1-based `$N` ordinal.
        ordinal: u32,
        /// Every column written, as `"table.column"`, in statement order.
        columns: Vec<String>,
    },
    /// A select-list item may compute its value from a column rather than
    /// return the column itself: an expression (`length(ssn)`, `COALESCE`,
    /// `CASE`, `||`, an aggregate) or any item of a set operation (`UNION`,
    /// `INTERSECT`, `EXCEPT`). `count(..)`, `IS NULL` and `IS NOT NULL` are not
    /// recorded. An unqualified name cannot always be attributed, so every
    /// identifier in the item is recorded against every table in scope; a
    /// consumer matches the candidates it cares about.
    ColumnReadThroughExpression {
        /// The candidate column as `"table.column"`.
        column: String,
    },
}

/// SQL analysis results for the current operation.
///
/// Every field is optional: a producer fills in what it computed, and a value is
/// absent until some plugin sets it. Any plugin may read any field. This type is
/// marked `#[non_exhaustive]` and constructed via [`SqlContext::default`] so
/// adding fields is not a breaking change.
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct SqlContext {
    /// Per-statement classification from `classify_statements`.
    pub statement_types: Option<Vec<StatementType>>,
    /// Whether the statement takes a row lock (`FOR UPDATE` / `FOR SHARE`).
    pub for_update: Option<bool>,
    /// Routing hint parsed from a SQL comment.
    pub routing_hint: Option<RoutingHint>,
    /// Tables the statement writes to, as unquoted names in statement order
    /// without duplicates. `None` until analyzed; `Some(empty)` for statements
    /// that write no table.
    pub tables: Option<Vec<String>>,
    /// 1-based `$N` ordinal to the `"table.column"` it is written to. Only
    /// ordinals whose target column was established appear. `None` until
    /// analyzed.
    pub param_mapping: Option<HashMap<u32, String>>,
    /// The SQL to send to the server, with wrapper annotations removed and every
    /// `$N` placeholder preserved. `None` means send the original SQL unchanged.
    pub clean_sql: Option<String>,
    /// What the analysis could not establish about the statement. `None` until
    /// analyzed; `Some(empty)` when the analysis is complete.
    pub limitations: Option<Vec<AnalysisLimitation>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_all_absent() {
        let ctx = SqlContext::default();
        assert!(ctx.statement_types.is_none());
        assert!(ctx.for_update.is_none());
        assert!(ctx.routing_hint.is_none());
        assert!(ctx.tables.is_none());
        assert!(ctx.param_mapping.is_none());
        assert!(ctx.clean_sql.is_none());
        assert!(ctx.limitations.is_none());
    }

    #[test]
    fn write_analysis_fields_round_trip() {
        let ctx = SqlContext {
            tables: Some(vec!["users".to_string()]),
            param_mapping: Some(HashMap::from([(2, "users.ssn".to_string())])),
            clean_sql: Some("INSERT INTO users (name, ssn) VALUES ($1, $2)".to_string()),
            limitations: Some(vec![AnalysisLimitation::ParameterComparedToColumn {
                ordinal: 3,
                column: "users.id".to_string(),
            }]),
            ..Default::default()
        };
        let copy = ctx.clone();
        assert_eq!(copy.tables.as_deref(), Some(&["users".to_string()][..]));
        assert_eq!(
            copy.param_mapping.as_ref().and_then(|m| m.get(&2)),
            Some(&"users.ssn".to_string())
        );
        assert_eq!(copy.limitations, ctx.limitations);
    }

    #[test]
    fn fields_are_independently_settable() {
        let ctx = SqlContext {
            statement_types: Some(vec![StatementType::Read]),
            for_update: Some(false),
            ..Default::default()
        };
        assert_eq!(
            ctx.statement_types.as_deref(),
            Some(&[StatementType::Read][..])
        );
        assert_eq!(ctx.for_update, Some(false));
        // Unset fields remain absent.
        assert!(ctx.routing_hint.is_none());
    }
}
