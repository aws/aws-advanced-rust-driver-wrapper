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

//! A validated schema identifier used wherever a schema name is interpolated
//! into DDL.
//!
//! The schema name is the one piece of encryption configuration that reaches a
//! SQL statement by string interpolation, so it is wrapped in a newtype that
//! only accepts a plain unquoted PostgreSQL identifier. Anything carrying a
//! space, dot, quote, semicolon, hyphen, a leading digit, or more than 63 bytes
//! is rejected at construction, which is the injection guard.

use std::fmt;

use crate::PluginError;

/// The maximum length, in bytes, of a PostgreSQL identifier.
const MAX_IDENTIFIER_LEN: usize = 63;

/// The default metadata schema name.
const DEFAULT_SCHEMA: &str = "encrypt";

/// A validated, unquoted PostgreSQL schema identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaName(String);

impl SchemaName {
    /// Validates `s` as a plain unquoted PostgreSQL identifier and wraps it.
    ///
    /// The identifier must be non-empty, start with a letter or underscore,
    /// contain only `[A-Za-z0-9_]`, and be at most 63 bytes. Any other input is
    /// rejected with a configuration error that names the offending value, which
    /// is a schema name and never a secret.
    pub fn new(s: &str) -> Result<Self, PluginError> {
        if s.is_empty() {
            return Err(PluginError::configuration(
                "schema name must not be empty".to_string(),
            ));
        }
        if s.len() > MAX_IDENTIFIER_LEN {
            return Err(PluginError::configuration(format!(
                "schema name {s:?} exceeds the {MAX_IDENTIFIER_LEN}-byte identifier limit"
            )));
        }

        let mut chars = s.chars();
        let first = chars.next().expect("non-empty checked above");
        if !(first.is_ascii_alphabetic() || first == '_') {
            return Err(PluginError::configuration(format!(
                "schema name {s:?} must start with a letter or underscore"
            )));
        }
        if !s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(PluginError::configuration(format!(
                "schema name {s:?} may contain only letters, digits, and underscores"
            )));
        }

        Ok(SchemaName(s.to_string()))
    }

    /// The raw, validated identifier.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The identifier wrapped in double quotes with any internal `"` doubled, for
    /// safe interpolation into DDL. A validated identifier never contains a quote,
    /// so the doubling is defence in depth rather than a path hit in practice.
    pub fn quoted(&self) -> String {
        format!("\"{}\"", self.0.replace('"', "\"\""))
    }
}

impl fmt::Display for SchemaName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Default for SchemaName {
    fn default() -> Self {
        SchemaName(DEFAULT_SCHEMA.to_string())
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case("encrypt")]
    #[case("my_schema")]
    #[case("_x")]
    #[case("A")]
    #[case("schema123")]
    #[case("_")]
    fn accepts_valid_identifiers(#[case] input: &str) {
        let name = SchemaName::new(input).expect("valid identifier");
        assert_eq!(name.as_str(), input);
    }

    #[test]
    fn accepts_a_63_byte_identifier() {
        let name: String = std::iter::repeat_n('a', 63).collect();
        assert_eq!(SchemaName::new(&name).unwrap().as_str(), name);
    }

    #[rstest]
    #[case::empty("")]
    #[case::leading_digit("1abc")]
    #[case::has_space("has space")]
    #[case::dotted("a.b")]
    #[case::semicolon("a;b")]
    #[case::quoted("\"quoted\"")]
    #[case::hyphen("drop--table")]
    #[case::unicode("schéma")]
    #[case::leading_space(" leading")]
    #[case::trailing_paren("evil()")]
    fn rejects_invalid_identifiers(#[case] input: &str) {
        let err = SchemaName::new(input).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn rejects_a_64_byte_identifier() {
        let name: String = std::iter::repeat_n('a', 64).collect();
        let err = SchemaName::new(&name).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn default_is_encrypt() {
        assert_eq!(SchemaName::default().as_str(), "encrypt");
    }

    #[test]
    fn display_renders_the_raw_identifier() {
        let name = SchemaName::new("my_schema").unwrap();
        assert_eq!(name.to_string(), "my_schema");
    }

    #[test]
    fn quoted_wraps_in_double_quotes() {
        let name = SchemaName::new("encrypt").unwrap();
        assert_eq!(name.quoted(), "\"encrypt\"");
    }

    #[test]
    fn quoted_doubles_internal_quotes() {
        // A validated SchemaName never holds a quote, so exercise the escaping on
        // the raw helper by constructing the value directly.
        let raw = SchemaName("a\"b".to_string());
        assert_eq!(raw.quoted(), "\"a\"\"b\"");
    }
}
