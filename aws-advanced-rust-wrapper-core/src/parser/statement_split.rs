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

//! Splitting a multi-statement SQL string into its statements.

use crate::parser::lexer::{LexemeKind, lex};

/// Splits `sql` on top-level `;` using PostgreSQL lexical rules.
///
/// A `;` inside a string literal, `E'...'` escape string, quoted identifier,
/// comment, or dollar-quoted string does not split. Each returned statement
/// excludes its terminating `;` and surrounding whitespace, and keeps any
/// comments it contains. Segments holding only whitespace and comments are
/// dropped, so a trailing `;` or `;;` yields no empty statement.
pub fn split_statements(sql: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut segment_start = 0;
    let mut has_content = false;
    for lexeme in lex(sql) {
        if lexeme.kind == LexemeKind::Semicolon {
            if has_content {
                statements.push(sql[segment_start..lexeme.start].trim());
            }
            segment_start = lexeme.end;
            has_content = false;
        } else if !lexeme.is_comment() {
            has_content = true;
        }
    }
    if has_content {
        statements.push(sql[segment_start..].trim());
    }
    statements
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::single("SELECT 1", &["SELECT 1"])]
    #[case::two("SELECT 1; SELECT 2", &["SELECT 1", "SELECT 2"])]
    #[case::trailing_semicolon("SELECT 1;", &["SELECT 1"])]
    #[case::empty_segments(";; SELECT 1 ;\n ; SELECT 2;;", &["SELECT 1", "SELECT 2"])]
    #[case::empty("", &[])]
    #[case::whitespace_only("  \n\t ", &[])]
    #[case::comment_only_segment_dropped(
        "SELECT 1; -- done\n; /* x */ ;",
        &["SELECT 1"]
    )]
    #[case::leading_comment_kept(
        "/* hint */ SELECT 1; -- note\nSELECT 2",
        &["/* hint */ SELECT 1", "-- note\nSELECT 2"]
    )]
    #[case::string_literal("SELECT 'a;b'; SELECT 2", &["SELECT 'a;b'", "SELECT 2"])]
    #[case::doubled_quote("SELECT 'it''s;'; SELECT 2", &["SELECT 'it''s;'", "SELECT 2"])]
    #[case::escape_string("SELECT E'\\';'; SELECT 2", &["SELECT E'\\';'", "SELECT 2"])]
    #[case::quoted_identifier(
        "SELECT \"x;y\" FROM t; SELECT 2",
        &["SELECT \"x;y\" FROM t", "SELECT 2"]
    )]
    #[case::line_comment("SELECT 1 -- ;\n; SELECT 2", &["SELECT 1 -- ;", "SELECT 2"])]
    #[case::block_comment("SELECT /* ; */ 1; SELECT 2", &["SELECT /* ; */ 1", "SELECT 2"])]
    #[case::nested_block_comment(
        "SELECT /* /* ; */ ; */ 1; SELECT 2",
        &["SELECT /* /* ; */ ; */ 1", "SELECT 2"]
    )]
    #[case::dollar_quote("SELECT $$ ; $$; SELECT 2", &["SELECT $$ ; $$", "SELECT 2"])]
    #[case::tagged_dollar_quote(
        "SELECT $t$ ; $$ ; $t$; SELECT 2",
        &["SELECT $t$ ; $$ ; $t$", "SELECT 2"]
    )]
    #[case::function_body(
        "CREATE FUNCTION f() RETURNS int AS $body$ BEGIN RETURN 1; END; $body$ LANGUAGE plpgsql; SELECT f()",
        &[
            "CREATE FUNCTION f() RETURNS int AS $body$ BEGIN RETURN 1; END; $body$ LANGUAGE plpgsql",
            "SELECT f()",
        ]
    )]
    #[case::unterminated_literal_runs_to_end("SELECT 'a; SELECT 2", &["SELECT 'a; SELECT 2"])]
    #[case::unterminated_comment_runs_to_end("SELECT 1 /* ; SELECT 2", &["SELECT 1 /* ; SELECT 2"])]
    fn splits_on_top_level_semicolons(#[case] sql: &str, #[case] expected: &[&str]) {
        assert_eq!(split_statements(sql), expected);
    }
}
