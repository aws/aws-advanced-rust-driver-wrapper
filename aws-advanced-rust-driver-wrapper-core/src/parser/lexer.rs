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

//! A small PostgreSQL lexer that finds where literals, quoted identifiers,
//! comments, `$N` placeholders, and statement separators begin and end.
//!
//! It never fails: unterminated quotes and dollar-quoted strings run to the end
//! of the text, and an unterminated block comment ends the scan. Whitespace is
//! skipped and produces no lexeme.

/// What a [`Lexeme`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LexemeKind {
    /// A closed, possibly nested, `/* ... */` comment.
    BlockComment,
    /// A `/*` with no matching `*/`; it runs to the end of the text.
    UnterminatedComment,
    /// A `-- ...` comment, including its terminating newline.
    LineComment,
    /// A string literal, `E'...'` escape string, quoted identifier, or
    /// dollar-quoted string.
    Quoted,
    /// A `$N` placeholder.
    Placeholder,
    /// A `;` outside any literal or comment.
    Semicolon,
    /// A keyword or unquoted identifier.
    Word,
    /// Any other single byte (operators and punctuation).
    Symbol,
}

/// A lexeme spanning `start..end` bytes of the scanned text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Lexeme {
    pub(super) kind: LexemeKind,
    pub(super) start: usize,
    pub(super) end: usize,
}

impl Lexeme {
    /// Whether the lexeme is a comment rather than statement text.
    pub(super) fn is_comment(&self) -> bool {
        matches!(
            self.kind,
            LexemeKind::BlockComment | LexemeKind::UnterminatedComment | LexemeKind::LineComment
        )
    }
}

/// Iterator over the lexemes of a SQL string, in source order.
pub(super) struct Lexer<'a> {
    bytes: &'a [u8],
    pos: usize,
}

pub(super) fn lex(sql: &str) -> Lexer<'_> {
    Lexer {
        bytes: sql.as_bytes(),
        pos: 0,
    }
}

impl Iterator for Lexer<'_> {
    type Item = Lexeme;

    fn next(&mut self) -> Option<Lexeme> {
        let bytes = self.bytes;
        let start = skip_whitespace(bytes, self.pos);
        let &first = bytes.get(start)?;
        let next = bytes.get(start + 1).copied();
        let (kind, end) = match first {
            b'\'' | b'"' => (LexemeKind::Quoted, skip_quoted(bytes, start, first, false)),
            b'-' if next == Some(b'-') => {
                (LexemeKind::LineComment, skip_line_comment(bytes, start))
            }
            b'/' if next == Some(b'*') => match block_comment_end(bytes, start) {
                Some(end) => (LexemeKind::BlockComment, end),
                None => (LexemeKind::UnterminatedComment, bytes.len()),
            },
            b';' => (LexemeKind::Semicolon, start + 1),
            b'$' => {
                if next.is_some_and(|b| b.is_ascii_digit()) {
                    let end = skip_while(bytes, start + 1, |b| b.is_ascii_digit());
                    (LexemeKind::Placeholder, end)
                } else if let Some(end) = dollar_quote_end(bytes, start) {
                    (LexemeKind::Quoted, end)
                } else {
                    (LexemeKind::Symbol, start + 1)
                }
            }
            b if is_ident_start(b) => {
                let word_end = skip_while(bytes, start, is_ident_continue);
                // `E'...'` is an escape string, where a backslash escapes the next byte.
                if word_end == start + 1
                    && matches!(b, b'e' | b'E')
                    && bytes.get(word_end) == Some(&b'\'')
                {
                    (
                        LexemeKind::Quoted,
                        skip_quoted(bytes, word_end, b'\'', true),
                    )
                } else {
                    (LexemeKind::Word, word_end)
                }
            }
            _ => (LexemeKind::Symbol, start + 1),
        };
        self.pos = end;
        Some(Lexeme { kind, start, end })
    }
}

pub(super) fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// Identifier bytes; PostgreSQL allows `$` after the first byte, so `a$1` is a
/// single identifier rather than `a` followed by a placeholder.
pub(super) fn is_ident_continue(b: u8) -> bool {
    is_word_byte(b) || b == b'$' || b >= 0x80
}

fn is_tag_continue(b: u8) -> bool {
    is_word_byte(b) || b >= 0x80
}

fn skip_while(bytes: &[u8], mut i: usize, pred: impl Fn(u8) -> bool) -> usize {
    while i < bytes.len() && pred(bytes[i]) {
        i += 1;
    }
    i
}

pub(super) fn skip_whitespace(bytes: &[u8], i: usize) -> usize {
    skip_while(bytes, i, |b| {
        matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c')
    })
}

/// Skips a quoted run starting at the opening quote; a doubled quote is an
/// escaped quote. Returns the index after the closing quote, or the end of the
/// text when unterminated.
fn skip_quoted(bytes: &[u8], open: usize, quote: u8, backslash_escapes: bool) -> usize {
    let mut i = open + 1;
    while i < bytes.len() {
        let b = bytes[i];
        if backslash_escapes && b == b'\\' {
            i += 2;
        } else if b == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
            } else {
                return i + 1;
            }
        } else {
            i += 1;
        }
    }
    bytes.len()
}

fn skip_line_comment(bytes: &[u8], start: usize) -> usize {
    bytes[start..]
        .iter()
        .position(|&b| b == b'\n')
        .map_or(bytes.len(), |p| start + p + 1)
}

/// Returns the index after the `*/` closing the (possibly nested) block comment
/// opened at `start`, or `None` when unterminated.
fn block_comment_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i + 1 < bytes.len() {
        match (bytes[i], bytes[i + 1]) {
            (b'/', b'*') => {
                depth += 1;
                i += 2;
            }
            (b'*', b'/') => {
                depth -= 1;
                i += 2;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => i += 1,
        }
    }
    None
}

/// When a `$tag$` or `$$` opener starts at `start`, returns the index after its
/// matching closer, or the end of the text when unterminated. Returns `None`
/// when `start` does not open a dollar quote.
fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
    let tag_start = start + 1;
    let tag_end = match bytes.get(tag_start) {
        Some(b'$') => tag_start,
        Some(&b) if is_ident_start(b) => skip_while(bytes, tag_start, is_tag_continue),
        _ => return None,
    };
    if bytes.get(tag_end) != Some(&b'$') {
        return None;
    }
    let delimiter = &bytes[start..=tag_end];
    let body_start = tag_end + 1;
    Some(
        bytes[body_start..]
            .windows(delimiter.len())
            .position(|w| w == delimiter)
            .map_or(bytes.len(), |p| body_start + p + delimiter.len()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use LexemeKind::*;
    use rstest::rstest;

    fn kinds(sql: &str) -> Vec<(LexemeKind, &str)> {
        lex(sql).map(|l| (l.kind, &sql[l.start..l.end])).collect()
    }

    #[rstest]
    #[case::words_and_symbols("a = 1", &[(Word, "a"), (Symbol, "="), (Symbol, "1")])]
    #[case::literal_with_doubled_quote("'a''b';", &[(Quoted, "'a''b'"), (Semicolon, ";")])]
    #[case::escape_string("E'\\';' x", &[(Quoted, "E'\\';'"), (Word, "x")])]
    #[case::quoted_identifier("\"x;y\"", &[(Quoted, "\"x;y\"")])]
    #[case::line_comment("-- ;\nx", &[(LineComment, "-- ;\n"), (Word, "x")])]
    #[case::nested_block_comment("/* /* ; */ */x", &[(BlockComment, "/* /* ; */ */"), (Word, "x")])]
    #[case::unterminated_comment("x /* ;", &[(Word, "x"), (UnterminatedComment, "/* ;")])]
    #[case::dollar_quote("$$ ; $$", &[(Quoted, "$$ ; $$")])]
    #[case::tagged_dollar_quote("$t$ ; $t$", &[(Quoted, "$t$ ; $t$")])]
    #[case::placeholder("$12,", &[(Placeholder, "$12"), (Symbol, ",")])]
    #[case::dollar_in_identifier("a$1", &[(Word, "a$1")])]
    #[case::lone_dollar("$ x", &[(Symbol, "$"), (Word, "x")])]
    fn lexes(#[case] sql: &str, #[case] expected: &[(LexemeKind, &str)]) {
        assert_eq!(kinds(sql), expected);
    }
}
