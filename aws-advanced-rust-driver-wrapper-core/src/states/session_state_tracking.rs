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

use crate::parser::session_change::SessionChange;
use crate::states::session_state_service::SessionStateService;

/// The tracked values a statement's changes replaced, so they can be put back.
///
/// Each field is `None` if the statement did not touch it, and otherwise holds the
/// tracked value from before the statement (itself `None` if it was untracked).
#[derive(Debug, Default)]
pub(crate) struct SessionChangeUndo {
    epoch: u64,
    auto_commit: Option<Option<bool>>,
    read_only: Option<Option<bool>>,
    catalog: Option<Option<String>>,
    schema: Option<Option<String>>,
    transaction_isolation: Option<Option<u32>>,
}

impl SessionChangeUndo {
    /// The service's transfer epoch when the changes were recorded. A different epoch
    /// later means the session moved to another connection in the meantime.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

/// Record `auto_commit` (if the statement sets it) and `changes` in the service, and
/// return what is needed to undo them.
///
/// When a statement changes the same field more than once, the undo keeps the value
/// from before the first change.
pub(crate) fn record_session_changes(
    service: &mut dyn SessionStateService,
    auto_commit: Option<bool>,
    changes: &[SessionChange],
) -> SessionChangeUndo {
    let mut undo = SessionChangeUndo {
        epoch: service.transfer_epoch(),
        ..SessionChangeUndo::default()
    };

    if let Some(value) = auto_commit {
        undo.auto_commit
            .get_or_insert_with(|| service.get_auto_commit());
        service.set_auto_commit(value);
    }

    for change in changes {
        match change {
            SessionChange::ReadOnly(value) => {
                undo.read_only
                    .get_or_insert_with(|| service.get_read_only());
                match value {
                    Some(read_only) => service.set_read_only(*read_only),
                    None => service.clear_read_only(),
                }
            }
            SessionChange::Catalog(value) => {
                undo.catalog.get_or_insert_with(|| service.get_catalog());
                match value {
                    Some(catalog) => service.set_catalog(catalog),
                    None => service.clear_catalog(),
                }
            }
            SessionChange::Schema(value) => {
                undo.schema.get_or_insert_with(|| service.get_schema());
                match value {
                    Some(schema) => service.set_schema(schema),
                    None => service.clear_schema(),
                }
            }
            SessionChange::TransactionIsolation(value) => {
                undo.transaction_isolation
                    .get_or_insert_with(|| service.get_transaction_isolation());
                match value {
                    Some(level) => service.set_transaction_isolation(*level),
                    None => service.clear_transaction_isolation(),
                }
            }
            SessionChange::ResetServerSettings => {
                undo.read_only
                    .get_or_insert_with(|| service.get_read_only());
                undo.schema.get_or_insert_with(|| service.get_schema());
                undo.transaction_isolation
                    .get_or_insert_with(|| service.get_transaction_isolation());
                service.clear_server_settings();
            }
        }
    }
    undo
}

/// Put back the tracked values `undo` replaced, unless the session moved to another
/// connection after they were recorded.
pub(crate) fn undo_session_changes(service: &mut dyn SessionStateService, undo: SessionChangeUndo) {
    if service.transfer_epoch() != undo.epoch {
        log::debug!(
            "[SessionStateTracking] keeping recorded session changes: the connection changed while the statement ran"
        );
        return;
    }

    if let Some(previous) = undo.auto_commit {
        match previous {
            Some(value) => service.set_auto_commit(value),
            None => service.clear_auto_commit(),
        }
    }
    if let Some(previous) = undo.read_only {
        match previous {
            Some(value) => service.set_read_only(value),
            None => service.clear_read_only(),
        }
    }
    if let Some(previous) = undo.catalog {
        match previous {
            Some(value) => service.set_catalog(&value),
            None => service.clear_catalog(),
        }
    }
    if let Some(previous) = undo.schema {
        match previous {
            Some(value) => service.set_schema(&value),
            None => service.clear_schema(),
        }
    }
    if let Some(previous) = undo.transaction_isolation {
        match previous {
            Some(value) => service.set_transaction_isolation(value),
            None => service.clear_transaction_isolation(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Properties;
    use crate::states::session_state::{TRANSACTION_READ_COMMITTED, TRANSACTION_SERIALIZABLE};
    use crate::states::session_state_service_impl::SessionStateServiceImpl;

    fn service() -> SessionStateServiceImpl {
        SessionStateServiceImpl::new(Properties::new())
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
                SessionChange::TransactionIsolation(Some(TRANSACTION_SERIALIZABLE)),
            ],
        );

        assert_eq!(service.get_auto_commit(), Some(false));
        assert_eq!(service.get_read_only(), Some(true));
        assert_eq!(service.get_catalog().as_deref(), Some("sales"));
        assert_eq!(service.get_schema().as_deref(), Some("tenant_a"));
        assert_eq!(
            service.get_transaction_isolation(),
            Some(TRANSACTION_SERIALIZABLE)
        );
    }

    /// Undo restores both previously tracked and previously untracked values, and
    /// leaves fields the statement did not touch alone.
    #[test]
    fn undo_restores_the_values_from_before_the_statement() {
        let mut service = service();
        service.set_schema("public");
        service.set_catalog("sales");

        let undo = record_session_changes(
            &mut service,
            Some(false),
            &[
                SessionChange::Schema(Some("tenant_a".to_string())),
                SessionChange::ReadOnly(Some(true)),
            ],
        );
        undo_session_changes(&mut service, undo);

        assert_eq!(service.get_schema().as_deref(), Some("public"));
        assert_eq!(service.get_auto_commit(), None);
        assert_eq!(service.get_read_only(), None);
        assert_eq!(service.get_catalog().as_deref(), Some("sales"));
    }

    /// Two changes to the same field undo to the value from before the first one.
    #[test]
    fn undo_of_a_repeated_change_returns_to_the_first_value() {
        let mut service = service();
        service.set_schema("public");

        let undo = record_session_changes(
            &mut service,
            None,
            &[
                SessionChange::Schema(Some("a".to_string())),
                SessionChange::Schema(Some("b".to_string())),
            ],
        );
        assert_eq!(service.get_schema().as_deref(), Some("b"));

        undo_session_changes(&mut service, undo);
        assert_eq!(service.get_schema().as_deref(), Some("public"));
    }

    #[test]
    fn a_reset_clears_server_settings_and_undoes_cleanly() {
        let mut service = service();
        service.set_schema("tenant_a");
        service.set_read_only(true);
        service.set_transaction_isolation(TRANSACTION_READ_COMMITTED);

        let undo =
            record_session_changes(&mut service, None, &[SessionChange::ResetServerSettings]);
        assert_eq!(service.get_schema(), None);
        assert_eq!(service.get_read_only(), None);
        assert_eq!(service.get_transaction_isolation(), None);

        undo_session_changes(&mut service, undo);
        assert_eq!(service.get_schema().as_deref(), Some("tenant_a"));
        assert_eq!(service.get_read_only(), Some(true));
        assert_eq!(
            service.get_transaction_isolation(),
            Some(TRANSACTION_READ_COMMITTED)
        );
    }

    /// After a switch (`begin`) or a fresh session (`reset`), the recorded values belong
    /// to the new connection and must not be rolled back.
    #[test]
    fn undo_is_skipped_once_the_connection_changed() {
        let mut service = service();
        service.set_schema("public");
        let undo = record_session_changes(
            &mut service,
            None,
            &[SessionChange::Schema(Some("tenant_a".to_string()))],
        );

        service.begin().expect("begin succeeds");
        service.complete();
        undo_session_changes(&mut service, undo);

        assert_eq!(service.get_schema().as_deref(), Some("tenant_a"));
    }
}
