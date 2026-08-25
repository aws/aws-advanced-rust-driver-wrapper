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

use crate::{ClientWrapper, PluginError, Properties, property_definition};

pub type BoxedClientWrapper =
    Box<dyn ClientWrapper<Inner = Box<dyn Send + std::fmt::Debug>> + Send>;
pub type SessionStateFn = Box<dyn Send + Sync + Fn(&SessionState, &mut BoxedClientWrapper) -> bool>;

#[derive(Debug, Clone, Default)]
pub struct SessionStateField<T> {
    value: Option<T>,
    pristine_value: Option<T>,
}

impl<T: Eq> SessionStateField<T> {
    pub fn value(&self) -> &Option<T> {
        &self.value
    }

    pub fn reset_value(&mut self) {
        self.value = None
    }

    pub fn reset_pristine_value(&mut self) {
        self.pristine_value = None
    }

    pub fn reset(&mut self) {
        self.reset_value();
        self.reset_pristine_value();
    }

    pub fn is_pristine(&self) -> bool {
        match (&self.value, &self.pristine_value) {
            // the value has never been set up so the session state has pristine value
            (None, _) => true,
            // the pristine value isn't setup, so it's inconclusive.
            // take the safest path
            (_, None) => false,
            (Some(value), Some(pristine_value)) => value == pristine_value,
        }
    }

    pub fn can_restore_pristine(&self) -> bool {
        match (&self.value, &self.pristine_value) {
            (_, None) => false,
            // it's necessary to restore pristine value only if current session value is not the same as pristine value.
            (Some(value), Some(pristine_value)) => value != pristine_value,
            // it's inconclusive if the current value is the same as pristine value, so we need to take the safest path.
            _ => true,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SessionState {
    pub auto_commit: SessionStateField<bool>,
    pub read_only: SessionStateField<bool>,
    pub catalog: SessionStateField<String>,
    pub schema: SessionStateField<String>,
    pub transaction_isolation: SessionStateField<u32>,
}

pub trait SessionStateService {
    // Begin session transfer process
    fn begin(&mut self) -> Result<(), PluginError>;

    // Complete session transfer process. This method should be called despite whether
    // session transfer is successful or not.
    fn complete(&mut self);

    // clear all tracked state
    fn reset(&mut self);

    // Apply current session state (of the current connection) to a new connection.
    fn apply_current_session_state(
        &mut self,
        connection: &mut BoxedClientWrapper,
        transfer_session_state_on_switch: Option<SessionStateFn>,
    );

    // Apply pristine values to the provided connection (practically resetting the connection to its original state).
    fn apply_pristine_session_state(
        &self,
        connection: &mut BoxedClientWrapper,
        reset_session_state_on_close: Option<SessionStateFn>,
    );
}

pub struct SessionStateServiceImpl {
    session_state: SessionState,
    copy_session_state: Option<SessionState>,
    props: Properties,
}

impl SessionStateServiceImpl {
    pub fn new(props: Properties) -> Self {
        Self {
            session_state: SessionState::default(),
            copy_session_state: None,
            props,
        }
    }

    pub(crate) fn transfer_state_enabled_setting(&self) -> bool {
        property_definition::TRANSFER_SESSION_STATE_ON_SWITCH.get_bool(&self.props)
    }

    pub(crate) fn reset_state_enabled_setting(&self) -> bool {
        property_definition::RESET_SESSION_STATE_ON_CLOSE.get_bool(&self.props)
    }

    pub(crate) fn setup_pristine_auto_commit(&mut self, new_connection: &mut BoxedClientWrapper) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if self.session_state.auto_commit.pristine_value.is_some() {
            return;
        }
        self.session_state.auto_commit.pristine_value = Some(new_connection.get_auto_commit());
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_read_only(&mut self, new_connection: &mut BoxedClientWrapper) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if self.session_state.read_only.pristine_value.is_some() {
            return;
        }
        self.session_state.auto_commit.pristine_value = Some(new_connection.get_read_only());
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_catalog(&mut self, new_connection: &mut BoxedClientWrapper) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if self.session_state.catalog.pristine_value.is_some() {
            return;
        }
        self.session_state.catalog.pristine_value = Some(new_connection.get_catalog());
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_schema(&mut self, new_connection: &mut BoxedClientWrapper) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if self.session_state.schema.pristine_value.is_some() {
            return;
        }
        self.session_state.schema.pristine_value = Some(new_connection.get_schema());
        self.log_current_state();
    }

    pub(crate) fn setup_pristine_transaction_isolation(
        &mut self,
        new_connection: &mut BoxedClientWrapper,
    ) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if self
            .session_state
            .transaction_isolation
            .pristine_value
            .is_some()
        {
            return;
        }
        self.session_state.transaction_isolation.pristine_value =
            Some(new_connection.get_transaction_isolation());
        self.log_current_state();
    }

    fn log_current_state(&self) {
        log::debug!("Current session state:\n{:?}", self.session_state);
    }
}

impl SessionStateService for SessionStateServiceImpl {
    // Begin session transfer process
    fn begin(&mut self) -> Result<(), PluginError> {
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
        self.session_state.auto_commit.reset();
        self.session_state.read_only.reset();
        self.session_state.catalog.reset();
        self.session_state.schema.reset();
        self.session_state.transaction_isolation.reset();
    }

    // Apply current session state (of the current connection) to a new connection.
    fn apply_current_session_state(
        &mut self,
        new_connection: &mut BoxedClientWrapper,
        transfer_session_state_on_switch: Option<SessionStateFn>,
    ) {
        if !self.transfer_state_enabled_setting() {
            return;
        }

        if let Some(session_state_fn) = transfer_session_state_on_switch {
            let is_handled = session_state_fn(&self.session_state, new_connection);
            if is_handled {
                // Custom function has handled session transfer
                return;
            }
        }

        if self.session_state.auto_commit.value().is_some() {
            self.session_state.auto_commit.reset_pristine_value();
            self.setup_pristine_auto_commit(new_connection);
            // unwrap is safe because we just checked if the value is_some()
            new_connection.set_auto_commit(self.session_state.auto_commit.value().unwrap());
        }

        if self.session_state.read_only.value().is_some() {
            self.session_state.read_only.reset_pristine_value();
            self.setup_pristine_read_only(new_connection);
            // unwrap is safe because we just checked if the value is_some()
            new_connection.set_read_only(self.session_state.read_only.value().unwrap());
        }

        if self.session_state.catalog.value().is_some() {
            self.session_state.catalog.reset_pristine_value();
            self.setup_pristine_catalog(new_connection);
            // unwrap is safe because we just checked if the value is_some()
            let current_catalog: String = self.session_state.catalog.value.clone().unwrap();
            if !current_catalog.is_empty() {
                new_connection.set_catalog(&current_catalog);
            }
        }

        if self.session_state.schema.value().is_some() {
            self.session_state.schema.reset_pristine_value();
            self.setup_pristine_schema(new_connection);
            // unwrap is safe because we just checked if the value is_some()
            new_connection.set_schema(&self.session_state.schema.value().clone().unwrap());
        }

        if self.session_state.transaction_isolation.value().is_some() {
            self.session_state
                .transaction_isolation
                .reset_pristine_value();
            self.setup_pristine_transaction_isolation(new_connection);
            // unwrap is safe because we just checked if the value is_some()
            new_connection.set_transaction_isolation(
                self.session_state.transaction_isolation.value().unwrap(),
            );
        }
    }

    // Apply pristine values to the provided connection (practically resetting the connection to its original state).
    fn apply_pristine_session_state(
        &self,
        connection: &mut BoxedClientWrapper,
        reset_session_state_on_close: Option<SessionStateFn>,
    ) {
        if !self.reset_state_enabled_setting() {
            return;
        }

        if let Some(session_state_fn) = reset_session_state_on_close {
            let is_handled = session_state_fn(&self.session_state, connection);
            if is_handled {
                // Custom function has handled session transfer
                return;
            }
        }

        match &self.copy_session_state {
            Some(copy_session_state) => {
                if copy_session_state.auto_commit.can_restore_pristine() {
                    // unwrap is safe because we just checked can_restore_pristine
                    connection
                        .set_auto_commit(copy_session_state.auto_commit.pristine_value.unwrap());
                }

                if copy_session_state.read_only.can_restore_pristine() {
                    // unwrap is safe because we just checked can_restore_pristine
                    connection.set_read_only(copy_session_state.read_only.pristine_value.unwrap());
                }

                if copy_session_state.catalog.can_restore_pristine() {
                    // unwrap is safe because we just checked can_restore_pristine
                    let catalog = copy_session_state.catalog.pristine_value.clone().unwrap();
                    connection.set_catalog(&catalog);
                }

                if copy_session_state.schema.can_restore_pristine() {
                    // unwrap is safe because we just checked can_restore_pristine
                    let schema = copy_session_state.schema.pristine_value.clone().unwrap();
                    connection.set_schema(&schema);
                }

                if copy_session_state
                    .transaction_isolation
                    .can_restore_pristine()
                {
                    // unwrap is safe because we just checked can_restore_pristine
                    connection.set_transaction_isolation(
                        copy_session_state
                            .transaction_isolation
                            .pristine_value
                            .unwrap(),
                    );
                }
            }
            None => return,
        }
    }
}
