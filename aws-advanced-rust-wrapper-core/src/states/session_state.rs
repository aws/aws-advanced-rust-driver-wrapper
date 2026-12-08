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

//! The session settings the wrapper tracks: [`SessionValues`] for one set of values,
//! and [`SessionState`] for the application's session (current and pristine values).

use crate::parser::session_change::SessionChange;

/// A transaction isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// The session settings the wrapper tracks, one value per setting.
///
/// Used both for what a single connection has (each wrapper keeps one) and, through
/// [`SessionState`], for the application's session. Each field is `None` until a value
/// is known (set through a setter or recorded from a detected session-changing
/// statement). `None` means "the server default", so the wrapper getters fall back to a
/// default value without querying the database.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionValues {
    pub auto_commit: Option<bool>,
    pub read_only: Option<bool>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub transaction_isolation: Option<IsolationLevel>,
}

impl SessionValues {
    /// Record detected session changes locally. This only updates the tracked values; it
    /// does not run anything on the connection (the statement that caused the change does
    /// that). [`SessionChange::ResetServerSettings`] clears the server-side settings
    /// (read-only, schema and isolation) back to their defaults.
    pub fn record(&mut self, changes: &[SessionChange]) {
        for change in changes {
            match change {
                SessionChange::ReadOnly(value) => self.read_only = *value,
                SessionChange::Catalog(value) => self.catalog = value.clone(),
                SessionChange::Schema(value) => self.schema = value.clone(),
                SessionChange::TransactionIsolation(value) => self.transaction_isolation = *value,
                SessionChange::ResetServerSettings => {
                    self.read_only = None;
                    self.schema = None;
                    self.transaction_isolation = None;
                }
            }
        }
    }
}

/// The application's session: the values it has now, and the values each setting had
/// before the application first changed it (the pristine values), which are restored
/// when a connection is closed or returned to its pool.
#[derive(Debug, Clone, Default)]
pub struct SessionState {
    /// The values the application's session has now.
    pub current: SessionValues,
    /// The connection's value for each setting before the application changed it.
    pub pristine: SessionValues,
}

/// Whether a setting has to be put back to its pristine value: only when the pristine
/// value is known and the current value is not already the same. An unknown current
/// value cannot be compared, so it is restored to be safe.
pub fn can_restore_pristine<T: PartialEq>(current: &Option<T>, pristine: &Option<T>) -> bool {
    match (current, pristine) {
        (_, None) => false,
        (Some(current), Some(pristine)) => current != pristine,
        (None, Some(_)) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_sets_and_clears_values() {
        let mut values = SessionValues::default();
        values.record(&[
            SessionChange::ReadOnly(Some(true)),
            SessionChange::Catalog(Some("db".into())),
            SessionChange::Schema(Some("app".into())),
            SessionChange::TransactionIsolation(Some(IsolationLevel::Serializable)),
        ]);
        assert_eq!(
            values,
            SessionValues {
                auto_commit: None,
                read_only: Some(true),
                catalog: Some("db".into()),
                schema: Some("app".into()),
                transaction_isolation: Some(IsolationLevel::Serializable),
            }
        );

        values.record(&[SessionChange::Schema(None), SessionChange::Catalog(None)]);
        assert_eq!(values.schema, None);
        assert_eq!(values.catalog, None);
        assert_eq!(values.read_only, Some(true));
    }

    #[test]
    fn reset_server_settings_keeps_catalog_and_auto_commit() {
        let mut values = SessionValues {
            auto_commit: Some(false),
            read_only: Some(true),
            catalog: Some("db".into()),
            schema: Some("app".into()),
            transaction_isolation: Some(IsolationLevel::ReadCommitted),
        };
        values.record(&[SessionChange::ResetServerSettings]);
        assert_eq!(
            values,
            SessionValues {
                auto_commit: Some(false),
                catalog: Some("db".into()),
                ..SessionValues::default()
            }
        );
    }

    #[test]
    fn a_pristine_value_is_restored_only_when_known_and_different() {
        assert!(!can_restore_pristine::<bool>(&Some(true), &None));
        assert!(!can_restore_pristine::<bool>(&None, &None));
        assert!(!can_restore_pristine(&Some(true), &Some(true)));
        assert!(can_restore_pristine(&Some(true), &Some(false)));
        assert!(can_restore_pristine(&None, &Some(false)));
    }
}
