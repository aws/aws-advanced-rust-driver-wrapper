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

use crate::{
    PluginError, Properties, SessionStateMutable,
    client_wrapper::SessionValues,
    property_definition,
    states::{
        session_state::{SessionState, can_restore_pristine},
        session_state_service::{SessionStateFn, SessionStateService},
    },
};

pub struct SessionStateServiceImpl {
    session_state: SessionState,
    copy_session_state: Option<SessionState>,
    props: Properties,
    /// See [`SessionStateService::switch_counter`].
    switch_counter: u64,
}

/// Keep the first setter failure in `first_error` and log any later one, so every field
/// can be attempted and the caller still learns that applying the session state failed.
fn keep_first_error(
    first_error: &mut Option<PluginError>,
    field: &str,
    result: Result<(), PluginError>,
) {
    if let Err(error) = result {
        if first_error.is_none() {
            *first_error = Some(error);
        } else {
            log::warn!("[SessionStateService] failed to apply {field}: {error}");
        }
    }
}

/// Log a failure to restore a pristine value. Restoring is best effort: the connection is
/// about to be closed or returned to its pool, so a failure must not stop the remaining
/// fields from being restored.
fn log_restore_failure(field: &str, result: Result<(), PluginError>) {
    if let Err(error) = result {
        log::warn!("[SessionStateService] failed to restore the pristine {field}: {error}");
    }
}

/// Whether `values` tracks a setting that must not be applied inside a transaction:
/// read-only, catalog, schema or transaction isolation. Autocommit is not one of them;
/// it is applied last instead.
fn has_transaction_sensitive_state(values: &SessionValues) -> bool {
    values.read_only.is_some()
        || values.catalog.is_some()
        || values.schema.is_some()
        || values.transaction_isolation.is_some()
}

/// Record the connection's value as a setting's pristine value, if one is not recorded
/// yet. `value_fn` reads the value the connection tracks locally; `None` means it is
/// unknown (the server default), and leaves the pristine value unset so it is never
/// restored. The connection is not queried.
fn setup_pristine_value<T>(
    reset_state_enabled_setting: bool,
    pristine: &mut Option<T>,
    value_fn: impl Fn() -> Option<T>,
) {
    if !reset_state_enabled_setting {
        return;
    }

    if pristine.is_some() {
        return;
    }
    *pristine = value_fn();
}

impl SessionStateServiceImpl {
    pub fn new(props: Properties) -> Self {
        Self {
            session_state: SessionState::default(),
            copy_session_state: None,
            props,
            switch_counter: 0,
        }
    }

    pub(crate) fn transfer_state_enabled_setting(&self) -> bool {
        property_definition::TRANSFER_SESSION_STATE_ON_SWITCH.get_bool(&self.props)
    }

    pub(crate) fn reset_state_enabled_setting(&self) -> bool {
        property_definition::RESET_SESSION_STATE_ON_CLOSE.get_bool(&self.props)
    }

    pub(crate) fn setup_pristine_auto_commit(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
    ) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.pristine.auto_commit,
            || new_connection.session_values().auto_commit,
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_read_only(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
    ) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.pristine.read_only,
            || new_connection.session_values().read_only,
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_catalog(&mut self, new_connection: &mut dyn SessionStateMutable) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.pristine.catalog,
            || new_connection.session_values().catalog.clone(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_schema(&mut self, new_connection: &mut dyn SessionStateMutable) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.pristine.schema,
            || new_connection.session_values().schema.clone(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_transaction_isolation(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
    ) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.pristine.transaction_isolation,
            || new_connection.session_values().transaction_isolation,
        );
        self.log_current_state();
    }

    fn log_current_state(&self) {
        log::debug!("Current session state:\n{:?}", self.session_state);
    }
}

#[async_trait::async_trait]
impl SessionStateService for SessionStateServiceImpl {
    fn session_values(&self) -> SessionValues {
        self.session_state.current.clone()
    }

    fn set_session_values(&mut self, values: SessionValues) {
        // Only the current values change; pristine values are captured separately, when
        // the state is applied to a connection.
        self.session_state.current = values;
    }

    fn switch_counter(&self) -> u64 {
        self.switch_counter
    }

    // Begin session transfer process
    fn begin(&mut self) -> Result<(), PluginError> {
        // Bumped before any early return: a switch happened even when transfer is
        // disabled, and callers rely on the counter to detect it.
        self.switch_counter = self.switch_counter.wrapping_add(1);
        self.log_current_state();

        if !self.transfer_state_enabled_setting() && !self.reset_state_enabled_setting() {
            return Ok(());
        }

        if self.copy_session_state.is_some() {
            return Err(PluginError::from(
                "Previous session state transfer is not completed.",
            ));
        }

        self.copy_session_state = Some(self.session_state.clone());
        Ok(())
    }

    // Complete session transfer process. This method should be called despite whether
    // session transfer is successful or not.
    fn complete(&mut self) {
        self.copy_session_state = None;
    }

    // clear all tracked state
    fn reset(&mut self) {
        self.switch_counter = self.switch_counter.wrapping_add(1);
        self.session_state = SessionState::default();
    }

    // Apply current session state (of the current connection) to a new connection.
    async fn apply_current_session_state(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
        transfer_session_state_on_switch: Option<SessionStateFn>,
    ) -> Result<(), PluginError> {
        if !self.transfer_state_enabled_setting() {
            return Ok(());
        }

        if let Some(session_state_fn) = transfer_session_state_on_switch {
            let is_handled = session_state_fn(&self.session_state, new_connection).await;
            if is_handled {
                // Custom function has handled session transfer
                return Ok(());
            }
        }

        // Every tracked field is attempted even if an earlier one fails, so the new
        // connection gets every setting it accepts. The first failure is returned once all
        // fields have been tried; later failures are logged. Each pristine value is
        // re-read from the new connection before the setting is applied to it.
        //
        // The settings that a transaction affects (read-only, catalog, schema,
        // isolation) are applied outside any transaction, and autocommit is applied
        // last. If the connection has autocommit off, a transaction may be open on it,
        // so it is rolled back first. Autocommit does not need to be turned on while
        // the other fields are applied: the pristine values are read locally, so
        // nothing runs on the connection between the rollback and the settings that
        // could open a new transaction.
        let mut first_error = None;
        let current = self.session_state.current.clone();

        // The pristine autocommit is captured before anything changes it.
        if current.auto_commit.is_some() {
            self.session_state.pristine.auto_commit = None;
            self.setup_pristine_auto_commit(new_connection);
        }

        if has_transaction_sensitive_state(&current)
            && new_connection.session_values().auto_commit == Some(false)
        {
            keep_first_error(
                &mut first_error,
                "open transaction rollback",
                new_connection.discard_open_transaction().await,
            );
        }

        if let Some(read_only) = current.read_only {
            self.session_state.pristine.read_only = None;
            self.setup_pristine_read_only(new_connection);
            keep_first_error(
                &mut first_error,
                "read_only",
                new_connection.set_read_only(read_only).await,
            );
        }

        if let Some(catalog) = current.catalog {
            self.session_state.pristine.catalog = None;
            self.setup_pristine_catalog(new_connection);
            if !catalog.is_empty() {
                keep_first_error(
                    &mut first_error,
                    "catalog",
                    new_connection.set_catalog(&catalog).await,
                );
            }
        }

        if let Some(schema) = current.schema {
            self.session_state.pristine.schema = None;
            self.setup_pristine_schema(new_connection);
            keep_first_error(
                &mut first_error,
                "schema",
                new_connection.set_schema(&schema).await,
            );
        }

        if let Some(level) = current.transaction_isolation {
            self.session_state.pristine.transaction_isolation = None;
            self.setup_pristine_transaction_isolation(new_connection);
            keep_first_error(
                &mut first_error,
                "transaction_isolation",
                new_connection.set_transaction_isolation(level).await,
            );
        }

        if let Some(auto_commit) = current.auto_commit {
            keep_first_error(
                &mut first_error,
                "auto_commit",
                new_connection.set_auto_commit(auto_commit).await,
            );
        }

        first_error.map_or(Ok(()), Err)
    }

    // Apply pristine values to the provided connection (practically resetting the connection to its original state).
    // Best effort, every restorable field is attempted, and a failure is logged
    // rather than returned, because the connection is about to be closed or pooled.
    async fn apply_pristine_session_state(
        &self,
        connection: &mut dyn SessionStateMutable,
        reset_session_state_on_close: Option<SessionStateFn>,
    ) -> Result<(), PluginError> {
        if !self.reset_state_enabled_setting() {
            return Ok(());
        }

        if let Some(session_state_fn) = reset_session_state_on_close {
            let is_handled = session_state_fn(&self.session_state, connection).await;
            if is_handled {
                // Custom function has handled session transfer
                return Ok(());
            }
        }

        if let Some(SessionState { current, pristine }) = &self.copy_session_state {
            // The other fields are restored outside any transaction, and autocommit is
            // restored last. A transaction may be open on a connection
            // with autocommit off; it is rolled back first, so its uncommitted work is
            // discarded rather than committed by turning autocommit back on.
            let restore_auto_commit =
                can_restore_pristine(&current.auto_commit, &pristine.auto_commit)
                    .then_some(pristine.auto_commit)
                    .flatten();
            let restore_transaction_sensitive_state =
                can_restore_pristine(&current.read_only, &pristine.read_only)
                    || can_restore_pristine(&current.catalog, &pristine.catalog)
                    || can_restore_pristine(&current.schema, &pristine.schema)
                    || can_restore_pristine(
                        &current.transaction_isolation,
                        &pristine.transaction_isolation,
                    );

            let mut rollback_failed = false;
            if (restore_transaction_sensitive_state || restore_auto_commit == Some(true))
                && connection.session_values().auto_commit == Some(false)
                && let Err(error) = connection.discard_open_transaction().await
            {
                log::warn!(
                    "[SessionStateService] failed to roll back the open transaction before \
                     restoring the pristine session state: {error}"
                );
                rollback_failed = true;
            }

            if can_restore_pristine(&current.read_only, &pristine.read_only)
                && let Some(read_only) = pristine.read_only
            {
                log_restore_failure("read_only", connection.set_read_only(read_only).await);
            }

            if can_restore_pristine(&current.catalog, &pristine.catalog)
                && let Some(catalog) = &pristine.catalog
                && !catalog.is_empty()
            {
                log_restore_failure("catalog", connection.set_catalog(catalog).await);
            }

            if can_restore_pristine(&current.schema, &pristine.schema)
                && let Some(schema) = &pristine.schema
            {
                log_restore_failure("schema", connection.set_schema(schema).await);
            }

            if can_restore_pristine(
                &current.transaction_isolation,
                &pristine.transaction_isolation,
            ) && let Some(level) = pristine.transaction_isolation
            {
                log_restore_failure(
                    "transaction_isolation",
                    connection.set_transaction_isolation(level).await,
                );
            }

            if let Some(auto_commit) = restore_auto_commit {
                if auto_commit && rollback_failed {
                    // Turning autocommit on would commit the transaction that could not
                    // be rolled back.
                    log::warn!(
                        "[SessionStateService] not restoring the pristine auto_commit: \
                         it would commit the open transaction"
                    );
                } else {
                    log_restore_failure(
                        "auto_commit",
                        connection.set_auto_commit(auto_commit).await,
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use crate::client_wrapper::{SessionStateFuture, SessionValues, session_state_ready};
    use crate::states::session_state::IsolationLevel;

    /// A connection that records the session settings applied to it (and any rollback of
    /// an open transaction), and can be told to reject a schema change or the rollback.
    #[derive(Default)]
    struct RecordingConn {
        calls: Arc<Mutex<Vec<String>>>,
        fail_schema: bool,
        fail_rollback: bool,
        session_values: SessionValues,
    }

    impl RecordingConn {
        /// A connection whose autocommit is known to be off, so a transaction may be
        /// open on it.
        fn with_auto_commit_off() -> Self {
            let mut conn = Self::default();
            conn.session_values.auto_commit = Some(false);
            conn
        }
    }

    impl SessionStateMutable for RecordingConn {
        fn session_values(&self) -> &SessionValues {
            &self.session_values
        }

        fn session_values_mut(&mut self) -> &mut SessionValues {
            &mut self.session_values
        }

        fn set_auto_commit(&mut self, value: bool) -> SessionStateFuture<'_> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("auto_commit={value}"));
            session_state_ready()
        }

        fn discard_open_transaction(&mut self) -> SessionStateFuture<'_> {
            self.calls.lock().unwrap().push("rollback".to_string());
            if self.fail_rollback {
                return Box::pin(std::future::ready(Err(PluginError::from(
                    "rollback rejected",
                ))));
            }
            session_state_ready()
        }

        fn set_schema<'a>(&'a mut self, schema: &'a str) -> SessionStateFuture<'a> {
            self.calls.lock().unwrap().push(format!("schema={schema}"));
            if self.fail_schema {
                return Box::pin(std::future::ready(Err(PluginError::from(
                    "schema rejected",
                ))));
            }
            session_state_ready()
        }

        fn set_transaction_isolation(&mut self, level: IsolationLevel) -> SessionStateFuture<'_> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("transaction_isolation={level:?}"));
            session_state_ready()
        }
    }

    /// A setter failure does not stop the remaining fields from being applied, and it
    /// is still reported, so the caller knows the transfer is incomplete.
    #[tokio::test]
    async fn a_failing_setter_is_reported_after_the_other_fields_are_applied() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(false);
        service.session_state.current.schema = Some("tenant_a".to_string());
        service.session_state.current.transaction_isolation = Some(IsolationLevel::Serializable);

        let mut conn = RecordingConn {
            fail_schema: true,
            ..RecordingConn::default()
        };
        let calls = Arc::clone(&conn.calls);
        let result = service.apply_current_session_state(&mut conn, None).await;

        let error = result.expect_err("a rejected schema change must be reported");
        assert!(
            error.to_string().contains("schema rejected"),
            "unexpected error: {error}"
        );
        // Every field was attempted, including the ones after the failing schema.
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                "schema=tenant_a".to_string(),
                "transaction_isolation=Serializable".to_string(),
                "auto_commit=false".to_string(),
            ]
        );
    }

    /// Restoring pristine values is best effort: a failing field is logged, the rest
    /// are still restored, and the restore itself does not fail.
    #[tokio::test]
    async fn a_failing_pristine_restore_does_not_stop_the_other_fields() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        let mut copy = SessionState::default();
        copy.current.schema = Some("tenant_a".to_string());
        copy.pristine.schema = Some("public".to_string());
        copy.current.transaction_isolation = Some(IsolationLevel::Serializable);
        copy.pristine.transaction_isolation = Some(IsolationLevel::ReadCommitted);
        service.copy_session_state = Some(copy);

        let mut conn = RecordingConn {
            fail_schema: true,
            ..RecordingConn::default()
        };
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("a failed restore is logged, not returned");

        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                "schema=public".to_string(),
                "transaction_isolation=ReadCommitted".to_string(),
            ]
        );
    }

    /// Tracked values reach the new connection through the async path, via
    /// `&mut dyn SessionStateMutable`.
    #[tokio::test]
    async fn apply_current_session_state_transfers_tracked_values() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(false);
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn::default();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");

        // Autocommit is applied last, after the transaction-sensitive settings.
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                "schema=tenant_a".to_string(),
                "auto_commit=false".to_string()
            ]
        );
    }

    /// A hook that returns a future and reports "handled" short-circuits the default
    /// transfer.
    #[tokio::test]
    async fn async_hook_that_handles_the_transfer_skips_the_default() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(false);

        let hook: SessionStateFn = Box::new(|_state, _conn| Box::pin(async { true }));

        let mut conn = RecordingConn::default();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, Some(hook))
            .await
            .expect("apply succeeds");

        assert!(
            calls.lock().unwrap().is_empty(),
            "a handled transfer must not fall through to the defaults"
        );
    }

    /// A fresh connection does not know its server defaults, so its pristine values are
    /// unknown and restoring them does nothing (in particular, it sends no fallback such
    /// as an empty schema).
    #[tokio::test]
    async fn unknown_pristine_values_are_not_restored() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(false);
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn::default();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");
        calls.lock().unwrap().clear();

        service.begin().expect("begin succeeds");
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("restore succeeds");
        service.complete();

        assert!(
            calls.lock().unwrap().is_empty(),
            "unexpected restore calls: {:?}",
            calls.lock().unwrap()
        );
    }

    /// A value the connection tracks locally is its pristine value, read without a
    /// query, and is restored before the connection is let go.
    #[tokio::test]
    async fn known_pristine_values_are_captured_locally_and_restored() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn::default();
        conn.session_values.schema = Some("public".to_string());
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");
        assert_eq!(
            service.session_state.pristine.schema.as_deref(),
            Some("public")
        );
        calls.lock().unwrap().clear();

        service.begin().expect("begin succeeds");
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("restore succeeds");
        service.complete();

        assert_eq!(*calls.lock().unwrap(), vec!["schema=public".to_string()]);
    }

    // ─── Open transaction handling (rollback before applying settings) ───────────

    /// A service whose begin-time copy holds `current` and `pristine`, as
    /// `apply_pristine_session_state` reads them.
    fn service_with_copy(
        current: SessionValues,
        pristine: SessionValues,
    ) -> SessionStateServiceImpl {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.copy_session_state = Some(SessionState { current, pristine });
        service
    }

    fn calls_of(calls: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        calls.lock().unwrap().clone()
    }

    /// On a connection with autocommit off, an open transaction is rolled back before
    /// the transaction-sensitive settings are applied, and autocommit is applied last.
    #[tokio::test]
    async fn transfer_rolls_back_an_open_transaction_before_the_settings() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(true);
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn::with_auto_commit_off();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");

        assert_eq!(
            calls_of(&calls),
            vec!["rollback", "schema=tenant_a", "auto_commit=true"]
        );
    }

    /// The rollback is only needed when the connection may have a transaction open:
    /// with autocommit on or unknown (a fresh connection), there is none.
    #[tokio::test]
    async fn transfer_does_not_roll_back_unless_autocommit_is_off() {
        for auto_commit in [None, Some(true)] {
            let mut service = SessionStateServiceImpl::new(Properties::new());
            service.session_state.current.schema = Some("tenant_a".to_string());

            let mut conn = RecordingConn::default();
            conn.session_values.auto_commit = auto_commit;
            let calls = Arc::clone(&conn.calls);
            service
                .apply_current_session_state(&mut conn, None)
                .await
                .expect("apply succeeds");

            assert_eq!(
                calls_of(&calls),
                vec!["schema=tenant_a"],
                "connection auto_commit = {auto_commit:?}"
            );
        }
    }

    /// Autocommit alone is not transaction-sensitive, so applying only it needs no
    /// rollback.
    #[tokio::test]
    async fn transfer_of_autocommit_alone_does_not_roll_back() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(true);

        let mut conn = RecordingConn::with_auto_commit_off();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");

        assert_eq!(calls_of(&calls), vec!["auto_commit=true"]);
    }

    /// The pristine autocommit is captured from the connection before autocommit is
    /// changed on it.
    #[tokio::test]
    async fn transfer_captures_the_pristine_autocommit_before_changing_it() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(true);
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn::with_auto_commit_off();
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");

        assert_eq!(service.session_state.pristine.auto_commit, Some(false));
    }

    /// A failed rollback is reported like a failed setter, and the settings are still
    /// applied.
    #[tokio::test]
    async fn transfer_reports_a_failed_rollback_and_still_applies_the_settings() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.current.auto_commit = Some(false);
        service.session_state.current.schema = Some("tenant_a".to_string());

        let mut conn = RecordingConn {
            fail_rollback: true,
            ..RecordingConn::with_auto_commit_off()
        };
        let calls = Arc::clone(&conn.calls);
        let error = service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect_err("a failed rollback must be reported");

        assert!(
            error.to_string().contains("rollback rejected"),
            "unexpected error: {error}"
        );
        assert_eq!(
            calls_of(&calls),
            vec!["rollback", "schema=tenant_a", "auto_commit=false"]
        );
    }

    /// On restore, an open transaction is rolled back before the other fields, and
    /// autocommit is restored last, so turning it on does not commit uncommitted work.
    #[tokio::test]
    async fn restore_rolls_back_an_open_transaction_and_restores_autocommit_last() {
        let service = service_with_copy(
            SessionValues {
                auto_commit: Some(false),
                schema: Some("tenant_a".to_string()),
                ..SessionValues::default()
            },
            SessionValues {
                auto_commit: Some(true),
                schema: Some("public".to_string()),
                ..SessionValues::default()
            },
        );

        let mut conn = RecordingConn::with_auto_commit_off();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("restore succeeds");

        assert_eq!(
            calls_of(&calls),
            vec!["rollback", "schema=public", "auto_commit=true"]
        );
    }

    /// Restoring autocommit on by itself still rolls back first: on MySQL, turning
    /// autocommit on commits the open transaction.
    #[tokio::test]
    async fn restore_of_autocommit_on_rolls_back_first() {
        let service = service_with_copy(
            SessionValues {
                auto_commit: Some(false),
                ..SessionValues::default()
            },
            SessionValues {
                auto_commit: Some(true),
                ..SessionValues::default()
            },
        );

        let mut conn = RecordingConn::with_auto_commit_off();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("restore succeeds");

        assert_eq!(calls_of(&calls), vec!["rollback", "auto_commit=true"]);
    }

    /// Restoring autocommit off by itself commits nothing, so it needs no rollback.
    #[tokio::test]
    async fn restore_of_autocommit_off_alone_does_not_roll_back() {
        let service = service_with_copy(
            SessionValues {
                auto_commit: Some(true),
                ..SessionValues::default()
            },
            SessionValues {
                auto_commit: Some(false),
                ..SessionValues::default()
            },
        );

        let mut conn = RecordingConn::with_auto_commit_off();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("restore succeeds");

        assert_eq!(calls_of(&calls), vec!["auto_commit=false"]);
    }

    /// With autocommit on or unknown on the connection, the restore needs no rollback.
    #[tokio::test]
    async fn restore_does_not_roll_back_unless_autocommit_is_off() {
        for auto_commit in [None, Some(true)] {
            let service = service_with_copy(
                SessionValues {
                    schema: Some("tenant_a".to_string()),
                    ..SessionValues::default()
                },
                SessionValues {
                    schema: Some("public".to_string()),
                    ..SessionValues::default()
                },
            );

            let mut conn = RecordingConn::default();
            conn.session_values.auto_commit = auto_commit;
            let calls = Arc::clone(&conn.calls);
            service
                .apply_pristine_session_state(&mut conn, None)
                .await
                .expect("restore succeeds");

            assert_eq!(
                calls_of(&calls),
                vec!["schema=public"],
                "connection auto_commit = {auto_commit:?}"
            );
        }
    }

    /// If the rollback fails, autocommit is not turned back on, because that would
    /// commit the transaction that could not be rolled back. The other fields are still
    /// restored, and the failure is logged, not returned.
    #[tokio::test]
    async fn restore_after_a_failed_rollback_does_not_turn_autocommit_on() {
        let service = service_with_copy(
            SessionValues {
                auto_commit: Some(false),
                schema: Some("tenant_a".to_string()),
                ..SessionValues::default()
            },
            SessionValues {
                auto_commit: Some(true),
                schema: Some("public".to_string()),
                ..SessionValues::default()
            },
        );

        let mut conn = RecordingConn {
            fail_rollback: true,
            ..RecordingConn::with_auto_commit_off()
        };
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("a failed rollback is logged, not returned");

        assert_eq!(calls_of(&calls), vec!["rollback", "schema=public"]);
    }

    /// A failed rollback only blocks turning autocommit on. Restoring it to off commits
    /// nothing, so it still happens.
    #[tokio::test]
    async fn restore_after_a_failed_rollback_still_restores_autocommit_off() {
        let service = service_with_copy(
            SessionValues {
                auto_commit: Some(true),
                schema: Some("tenant_a".to_string()),
                ..SessionValues::default()
            },
            SessionValues {
                auto_commit: Some(false),
                schema: Some("public".to_string()),
                ..SessionValues::default()
            },
        );

        let mut conn = RecordingConn {
            fail_rollback: true,
            ..RecordingConn::with_auto_commit_off()
        };
        let calls = Arc::clone(&conn.calls);
        service
            .apply_pristine_session_state(&mut conn, None)
            .await
            .expect("a failed rollback is logged, not returned");

        assert_eq!(
            calls_of(&calls),
            vec!["rollback", "schema=public", "auto_commit=false"]
        );
    }

    /// The tracked values start untracked, take the values they are set to, and return
    /// to untracked when set to `None`.
    #[test]
    fn tracked_values_can_be_set_read_and_cleared() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        assert_eq!(service.session_values(), SessionValues::default());

        let tracked = SessionValues {
            auto_commit: Some(false),
            read_only: Some(true),
            catalog: Some("sales".to_string()),
            schema: Some("\"Tenant A\", public".to_string()),
            transaction_isolation: Some(IsolationLevel::Serializable),
        };
        service.set_session_values(tracked.clone());
        assert_eq!(service.session_values(), tracked);

        service.set_session_values(SessionValues::default());
        assert_eq!(service.session_values(), SessionValues::default());
    }

    /// Replacing the tracked values leaves the pristine values alone, so a connection
    /// can still be restored after the application changes or resets a setting.
    #[test]
    fn setting_values_keeps_the_pristine_values() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.pristine.schema = Some("public".to_string());
        service.session_state.pristine.read_only = Some(false);

        service.set_session_values(SessionValues {
            schema: Some("tenant_a".to_string()),
            read_only: Some(true),
            ..SessionValues::default()
        });
        service.set_session_values(SessionValues::default());

        assert_eq!(
            service.session_state.pristine.schema.as_deref(),
            Some("public")
        );
        assert_eq!(service.session_state.pristine.read_only, Some(false));
    }

    /// The switch counter moves on every switch (`begin`) and every fresh session
    /// (`reset`), even when transfer and reset are both disabled, and on nothing else.
    #[test]
    fn switch_counter_moves_on_begin_and_reset_only() {
        let mut props = Properties::new();
        props.set(
            property_definition::TRANSFER_SESSION_STATE_ON_SWITCH.name,
            "false",
        );
        props.set(
            property_definition::RESET_SESSION_STATE_ON_CLOSE.name,
            "false",
        );
        let mut service = SessionStateServiceImpl::new(props);

        let start = service.switch_counter();
        service.set_session_values(SessionValues {
            schema: Some("tenant_a".to_string()),
            ..SessionValues::default()
        });
        service.set_session_values(SessionValues::default());
        service.complete();
        assert_eq!(
            service.switch_counter(),
            start,
            "recording does not move it"
        );

        service.begin().expect("begin succeeds");
        service.complete();
        assert_eq!(service.switch_counter(), start.wrapping_add(1));

        service.reset();
        assert_eq!(service.switch_counter(), start.wrapping_add(2));
    }
}
