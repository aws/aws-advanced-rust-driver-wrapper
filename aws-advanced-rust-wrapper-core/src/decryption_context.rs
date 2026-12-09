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

//! Driver-agnostic description of which result columns are encrypted.
//!
//! A read-path plugin builds this from result metadata and hands it to the
//! dialect, which uses it to decide, per column ordinal, whether a value must
//! be decrypted before the caller sees it. It carries only column identity for
//! now; key material and algorithm details are added alongside decryption.

use std::collections::HashMap;

/// An encrypted column present in a result, addressed by its result ordinal.
///
/// Holds only the `"table.column"` identifier at this stage. It is
/// `#[non_exhaustive]` so key and algorithm fields can be added later without
/// breaking downstream matches; construct it with [`EncryptedColumn::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EncryptedColumn {
    /// The `"table.column"` name this ordinal maps to.
    pub identifier: String,
}

impl EncryptedColumn {
    /// Create a descriptor for the given `"table.column"` identifier.
    pub fn new(identifier: impl Into<String>) -> Self {
        Self {
            identifier: identifier.into(),
        }
    }
}

/// Encrypted columns in a result, keyed by 1-based result column ordinal.
///
/// An empty context means no column is encrypted, so the dialect leaves the
/// result untouched. `Debug` prints only column identifiers, never any value
/// or key bytes.
#[derive(Debug, Clone, Default)]
pub struct DecryptionContext {
    /// 1-based result column ordinal to its encrypted-column descriptor.
    by_ordinal: HashMap<u32, EncryptedColumn>,
}

impl DecryptionContext {
    /// An empty context that marks no column as encrypted.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether no column is encrypted.
    pub fn is_empty(&self) -> bool {
        self.by_ordinal.is_empty()
    }

    /// Whether the column at `ordinal` (1-based) is encrypted.
    pub fn is_encrypted(&self, ordinal: u32) -> bool {
        self.by_ordinal.contains_key(&ordinal)
    }

    /// The descriptor for the column at `ordinal` (1-based), if encrypted.
    pub fn column(&self, ordinal: u32) -> Option<&EncryptedColumn> {
        self.by_ordinal.get(&ordinal)
    }

    /// Record `column` as encrypted at the given 1-based `ordinal`, replacing
    /// any existing entry for that ordinal.
    pub fn insert(&mut self, ordinal: u32, column: EncryptedColumn) {
        self.by_ordinal.insert(ordinal, column);
    }
}

impl FromIterator<(u32, EncryptedColumn)> for DecryptionContext {
    fn from_iter<I: IntoIterator<Item = (u32, EncryptedColumn)>>(iter: I) -> Self {
        Self {
            by_ordinal: iter.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[test]
    fn new_is_empty_and_encrypts_nothing() {
        let ctx = DecryptionContext::new();
        assert!(ctx.is_empty());
        assert!(!ctx.is_encrypted(1));
        assert_eq!(ctx.column(1), None);
    }

    #[test]
    fn default_matches_new() {
        assert!(DecryptionContext::default().is_empty());
    }

    #[test]
    fn insert_marks_the_ordinal_encrypted() {
        let mut ctx = DecryptionContext::new();
        ctx.insert(2, EncryptedColumn::new("users.ssn"));

        assert!(!ctx.is_empty());
        assert!(ctx.is_encrypted(2));
        assert_eq!(ctx.column(2), Some(&EncryptedColumn::new("users.ssn")));
    }

    #[test]
    fn insert_replaces_an_existing_ordinal() {
        let mut ctx = DecryptionContext::new();
        ctx.insert(1, EncryptedColumn::new("users.ssn"));
        ctx.insert(1, EncryptedColumn::new("users.dob"));

        assert_eq!(ctx.column(1), Some(&EncryptedColumn::new("users.dob")));
    }

    #[test]
    fn built_context_reports_only_its_ordinals() {
        let ctx = DecryptionContext::from_iter([
            (1, EncryptedColumn::new("users.ssn")),
            (3, EncryptedColumn::new("users.dob")),
        ]);

        assert!(!ctx.is_empty());
        assert_eq!(
            ctx.column(1).map(|c| c.identifier.as_str()),
            Some("users.ssn")
        );
        assert_eq!(
            ctx.column(3).map(|c| c.identifier.as_str()),
            Some("users.dob")
        );
    }

    #[rstest]
    #[case(1, true)]
    #[case(3, true)]
    #[case(0, false)]
    #[case(2, false)]
    #[case(4, false)]
    fn is_encrypted_only_for_present_ordinals(#[case] ordinal: u32, #[case] expected: bool) {
        let ctx = DecryptionContext::from_iter([
            (1, EncryptedColumn::new("users.ssn")),
            (3, EncryptedColumn::new("users.dob")),
        ]);
        assert_eq!(ctx.is_encrypted(ordinal), expected);
        assert_eq!(ctx.column(ordinal).is_some(), expected);
    }

    #[test]
    fn debug_prints_identifiers_only() {
        let ctx = DecryptionContext::from_iter([(1, EncryptedColumn::new("users.ssn"))]);
        let out = format!("{ctx:?}");
        assert!(out.contains("users.ssn"));
    }
}
