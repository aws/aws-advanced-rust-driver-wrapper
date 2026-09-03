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

use crate::{ClientWrapper, PluginError, states::session_state::SessionState};

pub type BoxedClientWrapper =
    Box<dyn ClientWrapper<Inner = Box<dyn Send + std::fmt::Debug>> + Send>;
pub type SessionStateFn = Box<dyn Send + Sync + Fn(&SessionState, &mut BoxedClientWrapper) -> bool>;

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
