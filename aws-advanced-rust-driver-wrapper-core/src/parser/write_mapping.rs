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

//! Combining the AST walk and `/*@encrypt:...*/` annotations into one
//! [`WriteAnalysis`].
//!
//! The mode decides only where `param_mapping` comes from. Whatever the mode:
//! - annotations are removed from the SQL sent to the server, so `clean_sql`
//!   is `Some` exactly when the text holds an annotation;
//! - `tables` and `limitations` come from the AST walk, because they describe
//!   what the statement does rather than how its parameters are mapped. In
//!   particular an annotated ordinal that the walk found written to several
//!   columns keeps its limitation: one bound value still reaches every column.
//!
//! The walk runs on the annotation-free text. Annotations are comments, so the
//! parsed statements are the same as for the original text.

use crate::driver_dialect::DatabaseFamily;
use crate::parser::annotation_parser::{has_annotations, parse_annotations, strip_annotations};
use crate::parser::sql_analysis::parse_statements;
use crate::parser::sql_context::AnalysisLimitation;
use crate::parser::statement_split::split_statements;
use crate::parser::write_analysis::{WriteAnalysis, analyze_write_ast};
use sqlparser::ast::Statement;

/// Which producers fill a statement's `$N` → column mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum WriteMappingMode {
    /// Map from the AST walk; an annotation replaces the walk's mapping for the
    /// ordinal it marks.
    #[default]
    AstWithAnnotationOverride,
    /// Map from the AST walk only; annotations are still removed from the SQL.
    AstOnly,
    /// Map from annotations only; the AST walk still supplies tables and
    /// limitations.
    AnnotationsOnly,
}

/// The SQL to send for `sql`: `Some` with annotations removed when it holds
/// any, `None` when the original text can be sent unchanged.
pub fn clean_sql(sql: &str) -> Option<String> {
    has_annotations(sql).then(|| strip_annotations(sql))
}

/// Analyze the writes of one SQL string, parsing its annotation-free text once.
pub fn analyze_write(sql: &str, family: DatabaseFamily, mode: WriteMappingMode) -> WriteAnalysis {
    let clean = clean_sql(sql);
    let parsed = parse_statements(clean.as_deref().unwrap_or(sql), family);
    analyze_write_parsed(sql, clean, parsed.as_deref(), mode)
}

/// Combine already-parsed statements with the annotations in `sql`.
///
/// `sql` is the original text, `clean` its [`clean_sql`], and `parsed` the
/// [`parse_statements`] result for the text actually sent
/// (`clean.as_deref().unwrap_or(sql)`); `None` marks a parse failure. This lets
/// a caller share one parse between classification and write analysis.
pub fn analyze_write_parsed(
    sql: &str,
    clean: Option<String>,
    parsed: Option<&[Statement]>,
    mode: WriteMappingMode,
) -> WriteAnalysis {
    let mut analysis = match parsed {
        Some(statements) => analyze_write_ast(statements),
        None => WriteAnalysis {
            limitations: vec![AnalysisLimitation::UnreadableStatement],
            ..Default::default()
        },
    };
    let annotated = clean.is_some();
    match mode {
        WriteMappingMode::AstOnly => {}
        WriteMappingMode::AstWithAnnotationOverride if annotated => {
            analysis.param_mapping.extend(parse_annotations(sql));
        }
        WriteMappingMode::AstWithAnnotationOverride => {}
        WriteMappingMode::AnnotationsOnly if annotated => {
            analysis.param_mapping = parse_annotations(sql);
        }
        WriteMappingMode::AnnotationsOnly => analysis.param_mapping.clear(),
    }
    analysis.clean_sql = clean;
    analysis
}

/// Split a multi-statement string on top-level `;` and analyze each statement
/// on its own, in order.
///
/// A statement that does not parse yields an unreadable result without
/// affecting its neighbours. Empty and comment-only segments are skipped, so
/// text with no statements yields an empty list.
pub fn analyze_write_each(
    sql: &str,
    family: DatabaseFamily,
    mode: WriteMappingMode,
) -> Vec<WriteAnalysis> {
    split_statements(sql)
        .into_iter()
        .map(|statement| analyze_write(statement, family, mode))
        .collect()
}

#[cfg(test)]
mod ported_tests;

#[cfg(test)]
mod write_shape_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use AnalysisLimitation::{
        NonParameterValueWritten, ParameterComparedToColumn, ParameterWrittenToSeveralColumns,
        UnreadableStatement,
    };
    use WriteMappingMode::{AnnotationsOnly, AstOnly, AstWithAnnotationOverride};
    use rstest::rstest;
    use std::collections::HashMap;

    fn pg(sql: &str, mode: WriteMappingMode) -> WriteAnalysis {
        analyze_write(sql, DatabaseFamily::Postgres, mode)
    }

    fn mapping(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
        pairs.iter().map(|(n, c)| (*n, c.to_string())).collect()
    }

    const PLAIN: &str = "INSERT INTO users (name, ssn) VALUES ($1, $2)";
    const ANNOTATED: &str = "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:users.ssn*/ $2)";
    const CONFLICT: &str =
        "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:vault.secret*/ $2)";
    const PARTIAL: &str = "INSERT INTO users (name, ssn) VALUES (/*@encrypt:users.name*/ $1, $2)";

    #[test]
    fn default_mode_is_ast_with_annotation_override() {
        assert_eq!(WriteMappingMode::default(), AstWithAnnotationOverride);
    }

    #[rstest]
    #[case::override_plain(AstWithAnnotationOverride, PLAIN, &[(1, "users.name"), (2, "users.ssn")])]
    #[case::override_agreeing(AstWithAnnotationOverride, ANNOTATED, &[(1, "users.name"), (2, "users.ssn")])]
    #[case::override_conflict(AstWithAnnotationOverride, CONFLICT, &[(1, "users.name"), (2, "vault.secret")])]
    #[case::override_partial(AstWithAnnotationOverride, PARTIAL, &[(1, "users.name"), (2, "users.ssn")])]
    #[case::ast_only_plain(AstOnly, PLAIN, &[(1, "users.name"), (2, "users.ssn")])]
    #[case::ast_only_conflict(AstOnly, CONFLICT, &[(1, "users.name"), (2, "users.ssn")])]
    #[case::annotations_only_plain(AnnotationsOnly, PLAIN, &[])]
    #[case::annotations_only_annotated(AnnotationsOnly, ANNOTATED, &[(2, "users.ssn")])]
    #[case::annotations_only_conflict(AnnotationsOnly, CONFLICT, &[(2, "vault.secret")])]
    fn mapping_follows_mode(
        #[case] mode: WriteMappingMode,
        #[case] sql: &str,
        #[case] expected: &[(u32, &str)],
    ) {
        let analysis = pg(sql, mode);
        assert_eq!(analysis.param_mapping, mapping(expected));
        assert_eq!(analysis.tables, vec!["users".to_string()]);
        assert!(analysis.limitations.is_empty());
    }

    #[rstest]
    fn sql_without_annotations_is_sent_unchanged(
        #[values(AstWithAnnotationOverride, AstOnly, AnnotationsOnly)] mode: WriteMappingMode,
    ) {
        assert_eq!(pg(PLAIN, mode).clean_sql, None);
        assert_eq!(clean_sql(PLAIN), None);
    }

    #[rstest]
    fn annotations_are_stripped_in_every_mode(
        #[values(AstWithAnnotationOverride, AstOnly, AnnotationsOnly)] mode: WriteMappingMode,
    ) {
        assert_eq!(pg(CONFLICT, mode).clean_sql.as_deref(), Some(PLAIN));
    }

    #[test]
    fn malformed_annotation_is_stripped_but_maps_nothing() {
        let analysis = pg(
            "INSERT INTO users (ssn) VALUES (/*@encrypt:ssn*/ $1)",
            AnnotationsOnly,
        );
        assert!(analysis.param_mapping.is_empty());
        assert_eq!(
            analysis.clean_sql.as_deref(),
            Some("INSERT INTO users (ssn) VALUES ($1)")
        );
    }

    #[rstest]
    fn tables_and_limitations_come_from_the_ast_in_every_mode(
        #[values(AstWithAnnotationOverride, AstOnly, AnnotationsOnly)] mode: WriteMappingMode,
    ) {
        let analysis = pg(
            "UPDATE users SET ssn = upper($1), note = $2 WHERE id = $3",
            mode,
        );
        assert_eq!(analysis.tables, vec!["users".to_string()]);
        assert_eq!(
            analysis.limitations,
            vec![
                NonParameterValueWritten {
                    column: "users.ssn".to_string()
                },
                ParameterComparedToColumn {
                    ordinal: 3,
                    column: "users.id".to_string()
                },
            ]
        );
    }

    #[test]
    fn annotation_maps_an_ordinal_written_to_several_columns_but_keeps_the_limitation() {
        let analysis = pg(
            "INSERT INTO users (ssn, city) VALUES (/*@encrypt:users.ssn*/ $1, $1)",
            AstWithAnnotationOverride,
        );
        assert_eq!(analysis.param_mapping, mapping(&[(1, "users.ssn")]));
        assert_eq!(
            analysis.limitations,
            vec![ParameterWrittenToSeveralColumns {
                ordinal: 1,
                columns: vec!["users.ssn".to_string(), "users.city".to_string()],
            }]
        );
    }

    #[rstest]
    #[case::override_mode(AstWithAnnotationOverride, &[(1, "users.ssn")])]
    #[case::ast_only(AstOnly, &[])]
    #[case::annotations_only(AnnotationsOnly, &[(1, "users.ssn")])]
    fn unreadable_statement_keeps_annotation_mapping(
        #[case] mode: WriteMappingMode,
        #[case] expected: &[(u32, &str)],
    ) {
        let analysis = pg("CALL record(/*@encrypt:users.ssn*/ $1)", mode);
        assert_eq!(analysis.param_mapping, mapping(expected));
        assert_eq!(analysis.limitations, vec![UnreadableStatement]);
        assert_eq!(analysis.clean_sql.as_deref(), Some("CALL record($1)"));
    }

    #[test]
    fn parsed_entry_point_agrees_with_text_entry_point() {
        let clean = clean_sql(CONFLICT);
        let parsed = parse_statements(
            clean.as_deref().unwrap_or(CONFLICT),
            DatabaseFamily::Postgres,
        );
        assert_eq!(
            analyze_write_parsed(
                CONFLICT,
                clean,
                parsed.as_deref(),
                AstWithAnnotationOverride
            ),
            pg(CONFLICT, AstWithAnnotationOverride)
        );
    }

    #[test]
    fn multi_statement_string_is_analyzed_per_statement() {
        let analyses = analyze_write_each(
            "INSERT INTO users (ssn) VALUES ('1;2'); \
             UPDATE orders SET note = /*@encrypt:orders.note*/ $1; \
             not sql at all; ; -- trailing\n",
            DatabaseFamily::Postgres,
            AstWithAnnotationOverride,
        );
        assert_eq!(analyses.len(), 3);

        assert_eq!(analyses[0].tables, vec!["users".to_string()]);
        assert_eq!(
            analyses[0].limitations,
            vec![NonParameterValueWritten {
                column: "users.ssn".to_string()
            }]
        );
        assert_eq!(analyses[0].clean_sql, None);

        assert_eq!(analyses[1].param_mapping, mapping(&[(1, "orders.note")]));
        assert_eq!(
            analyses[1].clean_sql.as_deref(),
            Some("UPDATE orders SET note = $1")
        );

        assert_eq!(analyses[2].limitations, vec![UnreadableStatement]);
    }

    #[rstest]
    #[case::empty("")]
    #[case::separators_only(" ; ;; ")]
    #[case::comments_only("-- a\n/* b */;")]
    fn text_without_statements_yields_no_analyses(#[case] sql: &str) {
        assert!(
            analyze_write_each(sql, DatabaseFamily::Postgres, AstWithAnnotationOverride).is_empty()
        );
    }
}
