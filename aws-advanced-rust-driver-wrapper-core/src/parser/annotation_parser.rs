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

//! Encryption annotations: `/*@encrypt:<table>.<column>*/` comments that mark
//! the `$N` placeholder following them as bound to an encrypted column.
//!
//! An annotation maps its placeholder when only ASCII whitespace separates the
//! closing `*/` from `$N`. Table and column are each one or more ASCII word
//! characters (`[A-Za-z0-9_]`), separated by exactly one dot, and keep the case
//! they were written in. A comment that starts with `/*@encrypt:` but does not
//! match that grammar maps nothing and raises no error; it is still removed by
//! [`strip_annotations`], so no `@encrypt` comment reaches the server.
//!
//! Text inside string literals, quoted identifiers, dollar-quoted strings, and
//! other comments is never read as an annotation or a placeholder.

use crate::parser::lexer::{
    Lexeme, LexemeKind, is_ident_continue, is_word_byte, lex, skip_whitespace,
};
use std::collections::HashMap;

const ANNOTATION_PREFIX: &[u8] = b"@encrypt:";

/// A lexical item found outside literals and ordinary comments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Item<'a> {
    /// A closed `/*@encrypt:...*/` comment spanning `start..end`. `column` is
    /// `Some("table.column")` when the body matches the grammar.
    Annotation {
        start: usize,
        end: usize,
        column: Option<&'a str>,
    },
    /// A `$N` placeholder starting at `start`. `ordinal` is `None` when the
    /// digits are `0` or overflow `u32`.
    Placeholder { start: usize, ordinal: Option<u32> },
}

/// Maps each annotated `$N` ordinal to its `"table.column"`.
///
/// When several annotations mark the same ordinal, the last one wins.
pub fn parse_annotations(sql: &str) -> HashMap<u32, String> {
    let bytes = sql.as_bytes();
    let items: Vec<Item<'_>> = scan(sql);
    let mut mapping = HashMap::new();
    for pair in items.windows(2) {
        match *pair {
            [
                Item::Annotation {
                    end,
                    column: Some(column),
                    ..
                },
                Item::Placeholder {
                    start,
                    ordinal: Some(ordinal),
                },
            ] if skip_whitespace(bytes, end) == start => {
                mapping.insert(ordinal, column.to_owned());
            }
            // An annotation bound to a placeholder whose body is not a well-formed
            // column reference maps nothing, so the value is sent unencrypted and
            // the server-side trigger is left to reject it. Warn so the malformed
            // annotation is visible; the body is only a name, so it is safe to log.
            [
                Item::Annotation {
                    start: ann_start,
                    end,
                    column: None,
                },
                Item::Placeholder {
                    start,
                    ordinal: Some(_),
                },
            ] if skip_whitespace(bytes, end) == start => {
                let body = &sql[ann_start + 2 + ANNOTATION_PREFIX.len()..end - 2];
                log::warn!(
                    "ignoring kms_encryption annotation {body:?}: expected column, \
                     table.column, or schema.table.column; the value will be sent unencrypted"
                );
            }
            _ => {}
        }
    }
    mapping
}

/// Removes every `/*@encrypt:...*/` comment, together with the whitespace that
/// follows it, leaving all other text byte-for-byte.
///
/// A single space is kept in place of a removed comment when dropping it would
/// join the neighbouring tokens (for example `a/*@encrypt:t.c*/$1`).
pub fn strip_annotations(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for item in scan(sql) {
        let Item::Annotation { start, end, .. } = item else {
            continue;
        };
        out.push_str(&sql[copied..start]);
        let resume = skip_whitespace(bytes, end);
        if needs_separator(out.as_bytes().last().copied(), bytes.get(resume).copied()) {
            out.push(' ');
        }
        copied = resume;
    }
    out.push_str(&sql[copied..]);
    out
}

/// Returns `true` when the SQL holds any `/*@encrypt:...*/` comment, that is,
/// whenever [`strip_annotations`] would change it.
pub fn has_annotations(sql: &str) -> bool {
    scan(sql)
        .iter()
        .any(|item| matches!(item, Item::Annotation { .. }))
}

/// Lists annotations and placeholders in source order, skipping literals,
/// quoted identifiers, dollar-quoted strings, and ordinary comments.
fn scan(sql: &str) -> Vec<Item<'_>> {
    let bytes = sql.as_bytes();
    let mut items = Vec::new();
    for lexeme in lex(sql) {
        let Lexeme { kind, start, end } = lexeme;
        match kind {
            LexemeKind::BlockComment
                if bytes[start + 2..end - 2].starts_with(ANNOTATION_PREFIX) =>
            {
                items.push(Item::Annotation {
                    start,
                    end,
                    column: well_formed_column(&sql[start + 2 + ANNOTATION_PREFIX.len()..end - 2]),
                });
            }
            LexemeKind::Placeholder => {
                let ordinal = sql[start + 1..end].parse::<u32>().ok().filter(|&n| n > 0);
                items.push(Item::Placeholder { start, ordinal });
            }
            _ => {}
        }
    }
    items
}

/// Returns the annotation target when `body` is a well-formed column reference:
/// a bare `column`, a `table.column`, or a `schema.table.column`, each part a
/// non-empty run of ASCII word characters.
///
/// A schema qualifier is dropped, since written tables are keyed by their last
/// name part. A bare column or an alias qualifier is returned as written; it is
/// resolved against the statement's write targets later (see
/// `write_mapping::resolve_target`), which is where an unresolvable or ambiguous
/// reference is dropped. This pass only validates the lexical shape.
fn well_formed_column(body: &str) -> Option<&str> {
    let is_word = |part: &str| !part.is_empty() && part.bytes().all(is_word_byte);
    let parts: Vec<&str> = body.split('.').collect();
    match parts[..] {
        [column] if is_word(column) => Some(body),
        [qualifier, column] if is_word(qualifier) && is_word(column) => Some(body),
        [schema, table, column] if is_word(schema) && is_word(table) && is_word(column) => {
            // Drop the schema, keeping the `table.column` suffix.
            Some(&body[schema.len() + 1..])
        }
        _ => None,
    }
}

/// Whether removing a comment between `prev` and `next` would join them into
/// one token (`a` + `$1`, `$1` + `2`, `-` + `-`, `E` + `'x'`), so a space must
/// stay in its place.
fn needs_separator(prev: Option<u8>, next: Option<u8>) -> bool {
    let (Some(p), Some(n)) = (prev, next) else {
        return false;
    };
    let is_word = |b: u8| is_ident_continue(b) || b == b'.';
    let is_operator = |b: u8| b"+-*/<>=~!@#%^&|`?".contains(&b);
    (is_word(p) && (is_word(n) || n == b'\'' || n == b'"'))
        || (is_operator(p) && is_operator(n))
        || (p == n && matches!(p, b'\'' | b'"'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};

    fn map(entries: &[(u32, &str)]) -> HashMap<u32, String> {
        entries.iter().map(|&(n, c)| (n, c.to_owned())).collect()
    }

    #[rstest]
    #[case::annotation_on_second_param(
        "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:users.ssn*/ $2)",
        &[(2, "users.ssn")]
    )]
    #[case::multiple_annotations(
        "INSERT INTO users (ssn, credit_card, email) VALUES (/*@encrypt:users.ssn*/ $1, /*@encrypt:users.credit_card*/ $2, $3)",
        &[(1, "users.ssn"), (2, "users.credit_card")]
    )]
    #[case::update_set_clause(
        "UPDATE users SET name = $1, ssn = /*@encrypt:users.ssn*/ $2 WHERE id = $3",
        &[(2, "users.ssn")]
    )]
    #[case::no_annotations("INSERT INTO users (name, email) VALUES ($1, $2)", &[])]
    #[case::schema_qualified_drops_schema(
        "INSERT INTO public.users (ssn) VALUES (/*@encrypt:public.users.ssn*/ $1)",
        &[(1, "users.ssn")]
    )]
    #[case::four_part_name_is_malformed(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:db.public.users.ssn*/ $1)",
        &[]
    )]
    #[case::bare_column_is_emitted_for_later_resolution(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:ssn*/ $1)",
        &[(1, "ssn")]
    )]
    #[case::underscores_in_names(
        "INSERT INTO users (credit_card_number) VALUES (/*@encrypt:users.credit_card_number*/ $1)",
        &[(1, "users.credit_card_number")]
    )]
    #[case::multiline(
        "INSERT INTO users (name, ssn, email)\nVALUES (\n  $1,\n  /*@encrypt:users.ssn*/ $2,\n  $3\n)",
        &[(2, "users.ssn")]
    )]
    #[case::insert_select(
        "INSERT INTO orders (user_id, payment_info, amount) SELECT id, /*@encrypt:orders.payment_info*/ $1, total FROM temp WHERE id = $2",
        &[(1, "orders.payment_info")]
    )]
    #[case::ordinal_taken_from_placeholder(
        "INSERT INTO users (ssn, name) VALUES (/*@encrypt:users.ssn*/ $2, $1)",
        &[(2, "users.ssn")]
    )]
    #[case::multiple_numbered(
        "INSERT INTO users (ssn, credit_card, email) VALUES (/*@encrypt:users.ssn*/ $1, /*@encrypt:users.credit_card*/ $2, $3)",
        &[(1, "users.ssn"), (2, "users.credit_card")]
    )]
    #[case::multi_digit_ordinal(
        "INSERT INTO users (c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, ssn) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, /*@encrypt:users.ssn*/ $11)",
        &[(11, "users.ssn")]
    )]
    #[case::update_numbered(
        "UPDATE users SET name = $1, ssn = /*@encrypt:users.ssn*/ $2 WHERE id = $3",
        &[(2, "users.ssn")]
    )]
    #[case::not_followed_by_placeholder(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:users.ssn*/ '123')",
        &[]
    )]
    #[case::annotation_after_placeholder("INSERT INTO t (a) VALUES ($1 /*@encrypt:t.a*/)", &[])]
    #[case::space_after_comment_opener("INSERT INTO t (a) VALUES (/* @encrypt:t.a*/ $1)", &[])]
    #[case::bare_column_qualifier_resolved_later("INSERT INTO t (ssn) VALUES (/*@encrypt:ssn*/ $1)", &[(1, "ssn")])]
    #[case::placeholder_text_in_string_literal(
        "INSERT INTO users (note, ssn) VALUES ('a$2b', /*@encrypt:users.ssn*/ $1)",
        &[(1, "users.ssn")]
    )]
    #[case::placeholder_text_in_quoted_identifier(
        "UPDATE users SET \"why$2 because\" = $2, ssn = /*@encrypt:users.ssn*/ $1 WHERE id = $3",
        &[(1, "users.ssn")]
    )]
    #[case::empty("", &[])]
    #[case::no_whitespace_before_placeholder(
        "INSERT INTO t (a) VALUES (/*@encrypt:t.a*/$1)",
        &[(1, "t.a")]
    )]
    #[case::case_preserved(
        "INSERT INTO t (a) VALUES (/*@encrypt:Users.SSN*/ $1)",
        &[(1, "Users.SSN")]
    )]
    #[case::annotation_in_string_literal(
        "INSERT INTO t (a, b) VALUES ('/*@encrypt:t.a*/ $1', $1)",
        &[]
    )]
    #[case::annotation_in_escape_string(
        "INSERT INTO t (a, b) VALUES (E'\\' /*@encrypt:t.a*/ $1', $1)",
        &[]
    )]
    #[case::annotation_in_line_comment(
        "INSERT INTO t (a) -- /*@encrypt:t.a*/ $1\nVALUES ($1)",
        &[]
    )]
    #[case::annotation_in_other_comment(
        "INSERT INTO t (a) VALUES (/* /*@encrypt:t.a*/ */ $1)",
        &[]
    )]
    #[case::annotation_in_dollar_quote(
        "SELECT $$ /*@encrypt:t.a*/ $1 $$, $1",
        &[]
    )]
    #[case::annotation_in_tagged_dollar_quote(
        "SELECT $tag$ /*@encrypt:t.a*/ $1 $tag$, $1",
        &[]
    )]
    #[case::placeholder_in_dollar_quote(
        "SELECT /*@encrypt:t.a*/ $$ $1 $$, $2",
        &[]
    )]
    #[case::ordinary_comment_between("SELECT /*@encrypt:t.a*/ /* x */ $1", &[])]
    #[case::zero_ordinal_ignored("SELECT /*@encrypt:t.a*/ $0", &[])]
    #[case::overflowing_ordinal_ignored("SELECT /*@encrypt:t.a*/ $99999999999", &[])]
    #[case::malformed_body_ignored("SELECT /*@encrypt:t-a.b*/ $1, /*@encrypt:.b*/ $2, /*@encrypt:*/ $3", &[])]
    #[case::unterminated_annotation("SELECT /*@encrypt:t.a $1", &[])]
    #[case::unterminated_literal("SELECT 'abc /*@encrypt:t.a*/ $1", &[])]
    #[case::same_ordinal_last_wins(
        "INSERT INTO t (a, b) VALUES (/*@encrypt:t.a*/ $1, /*@encrypt:t.b*/ $1)",
        &[(1, "t.b")]
    )]
    fn parses_annotations(#[case] sql: &str, #[case] expected: &[(u32, &str)]) {
        assert_eq!(parse_annotations(sql), map(expected));
    }

    #[rstest]
    #[case::single(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:users.ssn*/ $1)",
        "INSERT INTO users (ssn) VALUES ($1)"
    )]
    #[case::multiple(
        "INSERT INTO users (ssn, cc) VALUES (/*@encrypt:users.ssn*/ $1, /*@encrypt:users.cc*/ $2)",
        "INSERT INTO users (ssn, cc) VALUES ($1, $2)"
    )]
    #[case::extra_whitespace(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:users.ssn*/   $1)",
        "INSERT INTO users (ssn) VALUES ($1)"
    )]
    #[case::numbered_placeholder_preserved(
        "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:users.ssn*/ $2)",
        "INSERT INTO users (name, ssn) VALUES ($1, $2)"
    )]
    #[case::misplaced_annotation(
        "INSERT INTO t (a) VALUES ($1 /*@encrypt:t.a*/)",
        "INSERT INTO t (a) VALUES ($1 )"
    )]
    #[case::no_annotations(
        "INSERT INTO users (name) VALUES ($1)",
        "INSERT INTO users (name) VALUES ($1)"
    )]
    #[case::quoted_identifiers(
        "INSERT INTO \"users\" (\"ssn\") VALUES (/*@encrypt:users.ssn*/ $1)",
        "INSERT INTO \"users\" (\"ssn\") VALUES ($1)"
    )]
    #[case::empty("", "")]
    #[case::malformed_annotation_stripped(
        "SELECT /*@encrypt:public.users.ssn*/ $1, /*@encrypt:bad name*/ $2",
        "SELECT $1, $2"
    )]
    #[case::literal_untouched(
        "SELECT '/*@encrypt:t.a*/ $1', $$ /*@encrypt:t.a*/ $$, /*@encrypt:t.a*/ $1",
        "SELECT '/*@encrypt:t.a*/ $1', $$ /*@encrypt:t.a*/ $$, $1"
    )]
    #[case::ordinary_comments_untouched(
        "SELECT /* keep */ -- /*@encrypt:t.a*/\n/*@encrypt:t.a*/ $1",
        "SELECT /* keep */ -- /*@encrypt:t.a*/\n$1"
    )]
    #[case::keeps_identifier_and_placeholder_apart("SELECT a/*@encrypt:t.a*/$1", "SELECT a $1")]
    #[case::keeps_digits_apart("SELECT $1/*@encrypt:t.a*/2", "SELECT $1 2")]
    #[case::does_not_form_line_comment("SELECT 1 -/*@encrypt:t.a*/-1", "SELECT 1 - -1")]
    #[case::does_not_join_literals("SELECT 'a'/*@encrypt:t.a*/'b'", "SELECT 'a' 'b'")]
    #[case::does_not_form_dollar_quote("SELECT $a/*@encrypt:t.a*/$", "SELECT $a $")]
    #[case::no_space_needed("SELECT x=/*@encrypt:t.a*/$1", "SELECT x=$1")]
    #[case::trailing_annotation("SELECT $1 /*@encrypt:t.a*/", "SELECT $1 ")]
    #[case::unterminated_annotation_untouched(
        "SELECT /*@encrypt:t.a $1",
        "SELECT /*@encrypt:t.a $1"
    )]
    fn strips_annotations(#[case] sql: &str, #[case] expected: &str) {
        assert_eq!(strip_annotations(sql), expected);
    }

    #[rstest]
    #[case::annotation_present(
        "INSERT INTO users (name, ssn) VALUES ($1, /*@encrypt:users.ssn*/ $2)",
        true
    )]
    #[case::annotation_on_numbered_placeholder(
        "INSERT INTO users (ssn) VALUES (/*@encrypt:users.ssn*/ $1)",
        true
    )]
    #[case::no_annotation("INSERT INTO users (name) VALUES ($1)", false)]
    #[case::empty("", false)]
    #[case::malformed_annotation("SELECT /*@encrypt:ssn*/ $1", true)]
    #[case::annotation_in_literal("SELECT '/*@encrypt:t.a*/ $1'", false)]
    #[case::annotation_in_dollar_quote("SELECT $q$/*@encrypt:t.a*/ $1$q$", false)]
    fn detects_annotations(#[case] sql: &str, #[case] expected: bool) {
        assert_eq!(has_annotations(sql), expected);
    }

    #[rstest]
    #[case("/*@encrypt:")]
    #[case("/*@encrypt:*/")]
    #[case("$")]
    #[case("$$")]
    #[case("$a")]
    #[case("'")]
    #[case("\"")]
    #[case("E'\\")]
    #[case("--")]
    #[case("/*")]
    #[case("/*@encrypt:t.a*/")]
    #[case("é/*@encrypt:t.a*/ü$1")]
    fn never_panics_on_truncated_input(#[case] sql: &str) {
        let _ = parse_annotations(sql);
        let _ = strip_annotations(sql);
        let _ = has_annotations(sql);
    }

    /// Placeholder ordinals and `@encrypt` comments as seen by an independent
    /// PostgreSQL tokenizer.
    fn tokenize(sql: &str) -> (Vec<String>, bool) {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize()
            .expect("generated SQL tokenizes");
        let mut placeholders = Vec::new();
        let mut has_annotation_comment = false;
        for token in tokens {
            match token {
                Token::Placeholder(p) => placeholders.push(p),
                Token::Whitespace(Whitespace::MultiLineComment(body)) => {
                    has_annotation_comment |= body.starts_with("@encrypt:");
                }
                _ => {}
            }
        }
        (placeholders, has_annotation_comment)
    }

    /// Text placed before each placeholder, including decoys that hide
    /// placeholders and annotations inside literals and comments.
    fn filler() -> impl Strategy<Value = &'static str> {
        prop::sample::select(vec![
            "",
            "col =",
            "upper(x) ||",
            "'lit $7 /*@encrypt:t.c*/ ''q'''",
            "\"id$1 /*@encrypt:t.c*/\" =",
            "-- $3 /*@encrypt:t.c*/\n",
            "/* $4 /*@encrypt:t.c*/ */",
            "$$ $5 /*@encrypt:t.c*/ $$ ||",
            "$tag$ /*@encrypt:a.b*/ $6 $tag$ ||",
        ])
    }

    fn ident() -> impl Strategy<Value = String> {
        "[A-Za-z_][A-Za-z0-9_]{0,8}"
    }

    fn whitespace() -> impl Strategy<Value = &'static str> {
        prop::sample::select(vec!["", " ", "  ", "\n", "\t "])
    }

    fn annotation() -> impl Strategy<Value = String> {
        (ident(), ident()).prop_map(|(t, c)| format!("/*@encrypt:{t}.{c}*/"))
    }

    /// Builds `SELECT <segment>, <segment>, ...` where each segment is filler
    /// followed by an optionally annotated `$N`. Returns the SQL and the
    /// placeholders in order.
    fn statement(annotated: bool) -> impl Strategy<Value = (String, Vec<String>)> {
        let annotation = if annotated {
            prop::option::of(annotation()).boxed()
        } else {
            Just(None).boxed()
        };
        prop::collection::vec((filler(), annotation, whitespace(), 1u32..=40), 0..8).prop_map(
            |segments| {
                let mut placeholders = Vec::new();
                let parts: Vec<String> = segments
                    .into_iter()
                    .map(|(filler, annotation, ws, n)| {
                        placeholders.push(format!("${n}"));
                        format!("{filler} {}{ws}${n}", annotation.unwrap_or_default())
                    })
                    .collect();
                (format!("SELECT {}", parts.join(", ")), placeholders)
            },
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        /// Stripping removes every annotation, keeps the placeholder sequence,
        /// and is idempotent.
        #[test]
        fn stripping_removes_annotations_and_keeps_placeholders((sql, placeholders) in statement(true)) {
            let (before, _) = tokenize(&sql);
            prop_assert_eq!(&before, &placeholders);

            let stripped = strip_annotations(&sql);
            let (after, has_annotation_comment) = tokenize(&stripped);
            prop_assert!(!has_annotation_comment, "annotation left in {stripped:?}");
            prop_assert!(!has_annotations(&stripped));
            prop_assert_eq!(&after, &placeholders);
            prop_assert_eq!(strip_annotations(&stripped), stripped);
        }

        /// SQL without annotations comes back byte-for-byte.
        #[test]
        fn stripping_leaves_annotation_free_sql_unchanged((sql, _) in statement(false)) {
            prop_assert!(!has_annotations(&sql));
            prop_assert_eq!(strip_annotations(&sql), sql);
        }
    }
}
