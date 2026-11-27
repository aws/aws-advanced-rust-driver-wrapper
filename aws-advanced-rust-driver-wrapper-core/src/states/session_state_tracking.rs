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

//! Recording the session-state changes a statement makes, and undoing them if the
//! statement fails.
//!
//! The execute pipeline records a statement's changes *before* it runs, so plugins see
//! the session as the statement will leave it: a plugin that switches connections
//! carries the new values to the new connection. If the statement then fails, its
//! changes did not take effect and are undone, unless the session moved to another
//! connection in the meantime, in which case the recorded values have already been
//! applied there and are kept.

use crate::client_wrapper::SessionValues;
use crate::parser::session_change::SessionChange;
use crate::states::session_state_service::SessionStateService;

/// The tracked values from before and after a statement's changes, so the changes can
/// be put back.
#[derive(Debug)]
pub(crate) struct SessionChangeUndo {
    switch_counter: u64,
    before: SessionValues,
    after: SessionValues,
}

impl SessionChangeUndo {
    /// The service's switch counter when the changes were recorded. A different
    /// value later means the session moved to another connection in the meantime.
    pub(crate) fn switch_counter(&self) -> u64 {
        self.switch_counter
    }
}

/// Record `auto_commit` (if the statement sets it) and `changes` in the service, and
/// return what is needed to undo them.
///
/// The changes are applied with [`SessionValues::record`], the same rules a wrapper
/// uses for its own connection's values.
pub(crate) fn record_session_changes(
    service: &mut dyn SessionStateService,
    auto_commit: Option<bool>,
    changes: &[SessionChange],
) -> SessionChangeUndo {
    let before = service.session_values();
    let mut after = before.clone();
    if let Some(value) = auto_commit {
        after.auto_commit = Some(value);
    }
    after.record(changes);
    service.set_session_values(after.clone());

    SessionChangeUndo {
        switch_counter: service.switch_counter(),
        before,
        after,
    }
}

/// Put back the tracked values `undo` replaced, unless the session moved to another
/// connection after they were recorded.
///
/// Only the fields the statement changed are put back; any other field keeps its
/// current value. A field the statement set to the value it already had counts as
/// unchanged.
pub(crate) fn undo_session_changes(service: &mut dyn SessionStateService, undo: SessionChangeUndo) {
    if service.switch_counter() != undo.switch_counter {
        log::debug!(
            "[SessionStateTracking] keeping recorded session changes: the connection changed while the statement ran"
        );
        return;
    }

    let SessionChangeUndo { before, after, .. } = undo;
    let mut values = service.session_values();
    if after.auto_commit != before.auto_commit {
        values.auto_commit = before.auto_commit;
    }
    if after.read_only != before.read_only {
        values.read_only = before.read_only;
    }
    if after.catalog != before.catalog {
        values.catalog = before.catalog;
    }
    if after.schema != before.schema {
        values.schema = before.schema;
    }
    if after.transaction_isolation != before.transaction_isolation {
        values.transaction_isolation = before.transaction_isolation;
    }
    service.set_session_values(values);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Properties;
    use crate::states::session_state::IsolationLevel;
    use crate::states::session_state_service_impl::SessionStateServiceImpl;

    fn service() -> SessionStateServiceImpl {
        SessionStateServiceImpl::new(Properties::new())
    }

    /// Change the tracked values directly, as if earlier statements had set them.
    fn track(service: &mut SessionStateServiceImpl, change: impl FnOnce(&mut SessionValues)) {
        let mut values = service.session_values();
        change(&mut values);
        service.set_session_values(values);
    }

    #[test]
    fn records_every_kind_of_change() {
        let mut service = service();
        record_session_changes(
            &mut service,
            Some(false),
            &[
                SessionChange::ReadOnly(Some(true)),
                SessionChange::Catalog(Some("sales".to_string())),
                SessionChange::Schema(Some("tenant_a".to_string())),
                SessionChange::TransactionIsolation(Some(IsolationLevel::Serializable)),
            ],
        );

        assert_eq!(
            service.session_values(),
            SessionValues {
                auto_commit: Some(false),
                read_only: Some(true),
                catalog: Some("sales".to_string()),
                schema: Some("tenant_a".to_string()),
                transaction_isolation: Some(IsolationLevel::Serializable),
            }
        );
    }

    /// Undo restores both previously tracked and previously untracked values, and
    /// leaves fields the statement did not touch alone.
    #[test]
    fn undo_restores_the_values_from_before_the_statement() {
        let mut service = service();
        track(&mut service, |v| {
            v.schema = Some("public".to_string());
            v.catalog = Some("sales".to_string());
        });

        let undo = record_session_changes(
            &mut service,
            Some(false),
            &[
                SessionChange::Schema(Some("tenant_a".to_string())),
                SessionChange::ReadOnly(Some(true)),
            ],
        );
        undo_session_changes(&mut service, undo);

        let values = service.session_values();
        assert_eq!(values.schema.as_deref(), Some("public"));
        assert_eq!(values.auto_commit, None);
        assert_eq!(values.read_only, None);
        assert_eq!(values.catalog.as_deref(), Some("sales"));
    }

    /// Two changes to the same field undo to the value from before the first one.
    #[test]
    fn undo_of_a_repeated_change_returns_to_the_first_value() {
        let mut service = service();
        track(&mut service, |v| v.schema = Some("public".to_string()));

        let undo = record_session_changes(
            &mut service,
            None,
            &[
                SessionChange::Schema(Some("a".to_string())),
                SessionChange::Schema(Some("b".to_string())),
            ],
        );
        assert_eq!(service.session_values().schema.as_deref(), Some("b"));

        undo_session_changes(&mut service, undo);
        assert_eq!(service.session_values().schema.as_deref(), Some("public"));
    }

    #[test]
    fn a_reset_clears_server_settings_and_undoes_cleanly() {
        let mut service = service();
        track(&mut service, |v| {
            v.auto_commit = Some(false);
            v.catalog = Some("sales".to_string());
            v.schema = Some("tenant_a".to_string());
            v.read_only = Some(true);
            v.transaction_isolation = Some(IsolationLevel::ReadCommitted);
        });

        let undo =
            record_session_changes(&mut service, None, &[SessionChange::ResetServerSettings]);
        let values = service.session_values();
        assert_eq!(values.schema, None);
        assert_eq!(values.read_only, None);
        assert_eq!(values.transaction_isolation, None);
        // Auto-commit is tracked on the client and catalog is not a server setting.
        assert_eq!(values.auto_commit, Some(false));
        assert_eq!(values.catalog.as_deref(), Some("sales"));

        undo_session_changes(&mut service, undo);
        let values = service.session_values();
        assert_eq!(values.schema.as_deref(), Some("tenant_a"));
        assert_eq!(values.read_only, Some(true));
        assert_eq!(
            values.transaction_isolation,
            Some(IsolationLevel::ReadCommitted)
        );
    }

    /// Undo puts back only what the statement changed: a field changed by something
    /// else between record and undo keeps its newer value.
    #[test]
    fn undo_leaves_fields_the_statement_did_not_change() {
        let mut service = service();
        let undo = record_session_changes(
            &mut service,
            None,
            &[SessionChange::Schema(Some("tenant_a".to_string()))],
        );
        track(&mut service, |v| v.catalog = Some("sales".to_string()));

        undo_session_changes(&mut service, undo);

        let values = service.session_values();
        assert_eq!(values.schema, None);
        assert_eq!(values.catalog.as_deref(), Some("sales"));
    }

    /// After a switch (`begin`) or a fresh session (`reset`), the recorded values belong
    /// to the new connection and must not be rolled back.
    #[test]
    fn undo_is_skipped_once_the_connection_changed() {
        let mut service = service();
        track(&mut service, |v| v.schema = Some("public".to_string()));
        let undo = record_session_changes(
            &mut service,
            None,
            &[SessionChange::Schema(Some("tenant_a".to_string()))],
        );

        service.begin().expect("begin succeeds");
        service.complete();
        undo_session_changes(&mut service, undo);

        assert_eq!(service.session_values().schema.as_deref(), Some("tenant_a"));
    }
}
