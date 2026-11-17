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
    PluginError, Properties, SessionStateMutable, property_definition,
    states::{
        session_state::{SessionState, SessionStateField},
        session_state_service::{SessionStateFn, SessionStateService},
    },
};

pub struct SessionStateServiceImpl {
    session_state: SessionState,
    copy_session_state: Option<SessionState>,
    props: Properties,
    /// See [`SessionStateService::transfer_epoch`].
    epoch: u64,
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

fn setup_pristine_value<T>(
    reset_state_enabled_setting: bool,
    field: &mut SessionStateField<T>,
    value_fn: impl Fn() -> T,
) {
    if !reset_state_enabled_setting {
        return;
    }

    if field.pristine_value.is_some() {
        return;
    }
    field.pristine_value = Some(value_fn());
}

impl SessionStateServiceImpl {
    pub fn new(props: Properties) -> Self {
        Self {
            session_state: SessionState::default(),
            copy_session_state: None,
            props,
            epoch: 0,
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
            &mut self.session_state.auto_commit,
            || new_connection.get_auto_commit(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_read_only(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
    ) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.read_only,
            || new_connection.get_read_only(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_catalog(&mut self, new_connection: &mut dyn SessionStateMutable) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.catalog,
            || new_connection.get_catalog(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_schema(&mut self, new_connection: &mut dyn SessionStateMutable) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.schema,
            || new_connection.get_schema(),
        );
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_transaction_isolation(
        &mut self,
        new_connection: &mut dyn SessionStateMutable,
    ) {
        setup_pristine_value(
            self.reset_state_enabled_setting(),
            &mut self.session_state.transaction_isolation,
            || new_connection.get_transaction_isolation(),
        );
        self.log_current_state();
    }

    fn log_current_state(&self) {
        log::debug!("Current session state:\n{:?}", self.session_state);
    }
}

#[async_trait::async_trait]
impl SessionStateService for SessionStateServiceImpl {
    fn get_auto_commit(&self) -> Option<bool> {
        self.session_state.auto_commit.value
    }

    fn set_auto_commit(&mut self, value: bool) {
        self.session_state.auto_commit.value = Some(value);
    }

    fn clear_auto_commit(&mut self) {
        self.session_state.auto_commit.reset_value();
    }

    fn get_read_only(&self) -> Option<bool> {
        self.session_state.read_only.value
    }

    fn set_read_only(&mut self, value: bool) {
        self.session_state.read_only.value = Some(value);
    }

    fn clear_read_only(&mut self) {
        self.session_state.read_only.reset_value();
    }

    fn get_catalog(&self) -> Option<String> {
        self.session_state.catalog.value.clone()
    }

    fn set_catalog(&mut self, value: &str) {
        self.session_state.catalog.value = Some(value.to_string());
    }

    fn clear_catalog(&mut self) {
        self.session_state.catalog.reset_value();
    }

    fn get_schema(&self) -> Option<String> {
        self.session_state.schema.value.clone()
    }

    fn set_schema(&mut self, value: &str) {
        self.session_state.schema.value = Some(value.to_string());
    }

    fn clear_schema(&mut self) {
        self.session_state.schema.reset_value();
    }

    fn get_transaction_isolation(&self) -> Option<u32> {
        self.session_state.transaction_isolation.value
    }

    fn set_transaction_isolation(&mut self, value: u32) {
        self.session_state.transaction_isolation.value = Some(value);
    }

    fn clear_transaction_isolation(&mut self) {
        self.session_state.transaction_isolation.reset_value();
    }

    fn clear_server_settings(&mut self) {
        self.clear_read_only();
        self.clear_schema();
        self.clear_transaction_isolation();
    }

    fn transfer_epoch(&self) -> u64 {
        self.epoch
    }

    // Begin session transfer process
    fn begin(&mut self) -> Result<(), PluginError> {
        // Bumped before any early return: a switch happened even when transfer is
        // disabled, and callers rely on the epoch to detect it.
        self.epoch = self.epoch.wrapping_add(1);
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
        self.epoch = self.epoch.wrapping_add(1);
        self.session_state.auto_commit.reset();
        self.session_state.read_only.reset();
        self.session_state.catalog.reset();
        self.session_state.schema.reset();
        self.session_state.transaction_isolation.reset();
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
        // fields have been tried; later failures are logged.
        let mut first_error = None;

        if let Some(auto_commit) = self.session_state.auto_commit.value {
            self.session_state.auto_commit.reset_pristine_value();
            self.setup_pristine_auto_commit(new_connection);
            keep_first_error(
                &mut first_error,
                "auto_commit",
                new_connection.set_auto_commit(auto_commit).await,
            );
        }

        if let Some(read_only) = self.session_state.read_only.value {
            self.session_state.read_only.reset_pristine_value();
            self.setup_pristine_read_only(new_connection);
            keep_first_error(
                &mut first_error,
                "read_only",
                new_connection.set_read_only(read_only).await,
            );
        }

        if let Some(catalog) = self.session_state.catalog.value.clone() {
            self.session_state.catalog.reset_pristine_value();
            self.setup_pristine_catalog(new_connection);
            if !catalog.is_empty() {
                keep_first_error(
                    &mut first_error,
                    "catalog",
                    new_connection.set_catalog(&catalog).await,
                );
            }
        }

        if let Some(schema) = self.session_state.schema.value.clone() {
            self.session_state.schema.reset_pristine_value();
            self.setup_pristine_schema(new_connection);
            keep_first_error(
                &mut first_error,
                "schema",
                new_connection.set_schema(&schema).await,
            );
        }

        if let Some(level) = self.session_state.transaction_isolation.value {
            self.session_state
                .transaction_isolation
                .reset_pristine_value();
            self.setup_pristine_transaction_isolation(new_connection);
            keep_first_error(
                &mut first_error,
                "transaction_isolation",
                new_connection.set_transaction_isolation(level).await,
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

        if let Some(copy_session_state) = &self.copy_session_state {
            if copy_session_state.auto_commit.can_restore_pristine()
                && let Some(auto_commit) = copy_session_state.auto_commit.pristine_value
            {
                log_restore_failure("auto_commit", connection.set_auto_commit(auto_commit).await);
            }

            if copy_session_state.read_only.can_restore_pristine()
                && let Some(read_only) = copy_session_state.read_only.pristine_value
            {
                log_restore_failure("read_only", connection.set_read_only(read_only).await);
            }

            if copy_session_state.catalog.can_restore_pristine()
                && let Some(catalog) = &copy_session_state.catalog.pristine_value
                && !catalog.is_empty()
            {
                log_restore_failure("catalog", connection.set_catalog(catalog).await);
            }

            if copy_session_state.schema.can_restore_pristine()
                && let Some(schema) = &copy_session_state.schema.pristine_value
            {
                log_restore_failure("schema", connection.set_schema(schema).await);
            }

            if copy_session_state
                .transaction_isolation
                .can_restore_pristine()
                && let Some(level) = copy_session_state.transaction_isolation.pristine_value
            {
                log_restore_failure(
                    "transaction_isolation",
                    connection.set_transaction_isolation(level).await,
                );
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
    use crate::states::session_state::{TRANSACTION_REPEATABLE_READ, TRANSACTION_SERIALIZABLE};

    /// A connection that records the session settings applied to it, and can be told to
    /// reject a schema change.
    #[derive(Default)]
    struct RecordingConn {
        calls: Arc<Mutex<Vec<String>>>,
        fail_schema: bool,
        session_values: SessionValues,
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

        fn set_schema<'a>(&'a mut self, schema: &'a str) -> SessionStateFuture<'a> {
            self.calls.lock().unwrap().push(format!("schema={schema}"));
            if self.fail_schema {
                return Box::pin(std::future::ready(Err(PluginError::from(
                    "schema rejected",
                ))));
            }
            session_state_ready()
        }

        fn set_transaction_isolation(&mut self, level: u32) -> SessionStateFuture<'_> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("transaction_isolation={level}"));
            session_state_ready()
        }
    }

    /// A setter failure does not stop the remaining fields from being applied, and it
    /// is still reported, so the caller knows the transfer is incomplete.
    #[tokio::test]
    async fn a_failing_setter_is_reported_after_the_other_fields_are_applied() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.auto_commit.value = Some(false);
        service.session_state.schema.value = Some("tenant_a".to_string());
        service.session_state.transaction_isolation.value = Some(8);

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
        // Every field was attempted, including the one after the failing schema.
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                "auto_commit=false".to_string(),
                "schema=tenant_a".to_string(),
                "transaction_isolation=8".to_string(),
            ]
        );
    }

    /// Restoring pristine values is best effort: a failing field is logged, the rest
    /// are still restored, and the restore itself does not fail.
    #[tokio::test]
    async fn a_failing_pristine_restore_does_not_stop_the_other_fields() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        let mut copy = SessionState::default();
        copy.schema.value = Some("tenant_a".to_string());
        copy.schema.pristine_value = Some("public".to_string());
        copy.transaction_isolation.value = Some(8);
        copy.transaction_isolation.pristine_value = Some(2);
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
                "transaction_isolation=2".to_string(),
            ]
        );
    }

    /// Tracked values reach the new connection through the async path, via
    /// `&mut dyn SessionStateMutable`.
    #[tokio::test]
    async fn apply_current_session_state_transfers_tracked_values() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.auto_commit.value = Some(false);
        service.session_state.schema.value = Some("tenant_a".to_string());

        let mut conn = RecordingConn::default();
        let calls = Arc::clone(&conn.calls);
        service
            .apply_current_session_state(&mut conn, None)
            .await
            .expect("apply succeeds");

        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                "auto_commit=false".to_string(),
                "schema=tenant_a".to_string()
            ]
        );
    }

    /// A hook that returns a future and reports "handled" short-circuits the default
    /// transfer.
    #[tokio::test]
    async fn async_hook_that_handles_the_transfer_skips_the_default() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.session_state.auto_commit.value = Some(false);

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

    /// Each tracked field starts untracked, takes the value it is set to, and returns to
    /// untracked when cleared.
    #[test]
    fn tracked_values_can_be_set_read_and_cleared() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        assert_eq!(service.get_auto_commit(), None);
        assert_eq!(service.get_read_only(), None);
        assert_eq!(service.get_catalog(), None);
        assert_eq!(service.get_schema(), None);
        assert_eq!(service.get_transaction_isolation(), None);

        service.set_auto_commit(false);
        service.set_read_only(true);
        service.set_catalog("sales");
        service.set_schema("\"Tenant A\", public");
        service.set_transaction_isolation(TRANSACTION_SERIALIZABLE);

        assert_eq!(service.get_auto_commit(), Some(false));
        assert_eq!(service.get_read_only(), Some(true));
        assert_eq!(service.get_catalog().as_deref(), Some("sales"));
        assert_eq!(
            service.get_schema().as_deref(),
            Some("\"Tenant A\", public")
        );
        assert_eq!(
            service.get_transaction_isolation(),
            Some(TRANSACTION_SERIALIZABLE)
        );

        service.clear_auto_commit();
        service.clear_read_only();
        service.clear_catalog();
        service.clear_schema();
        service.clear_transaction_isolation();

        assert_eq!(service.get_auto_commit(), None);
        assert_eq!(service.get_read_only(), None);
        assert_eq!(service.get_catalog(), None);
        assert_eq!(service.get_schema(), None);
        assert_eq!(service.get_transaction_isolation(), None);
    }

    /// Resetting the whole server session forgets the server-side settings but keeps
    /// auto-commit, which is tracked on the client, and catalog.
    #[test]
    fn clear_server_settings_leaves_auto_commit_and_catalog() {
        let mut service = SessionStateServiceImpl::new(Properties::new());
        service.set_auto_commit(false);
        service.set_read_only(true);
        service.set_catalog("sales");
        service.set_schema("tenant_a");
        service.set_transaction_isolation(TRANSACTION_REPEATABLE_READ);

        service.clear_server_settings();

        assert_eq!(service.get_auto_commit(), Some(false));
        assert_eq!(service.get_catalog().as_deref(), Some("sales"));
        assert_eq!(service.get_read_only(), None);
        assert_eq!(service.get_schema(), None);
        assert_eq!(service.get_transaction_isolation(), None);
    }

    /// The epoch moves on every switch (`begin`) and every fresh session (`reset`), even
    /// when transfer and reset are both disabled, and on nothing else.
    #[test]
    fn transfer_epoch_moves_on_begin_and_reset_only() {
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

        let start = service.transfer_epoch();
        service.set_schema("tenant_a");
        service.clear_server_settings();
        service.complete();
        assert_eq!(
            service.transfer_epoch(),
            start,
            "recording does not move it"
        );

        service.begin().expect("begin succeeds");
        service.complete();
        assert_eq!(service.transfer_epoch(), start.wrapping_add(1));

        service.reset();
        assert_eq!(service.transfer_epoch(), start.wrapping_add(2));
    }
}
