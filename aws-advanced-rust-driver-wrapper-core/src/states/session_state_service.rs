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

use crate::{PluginError, SessionStateMutable, states::session_state::SessionState};
use async_trait::async_trait;
use std::future::Future;
use std::pin::Pin;

/// A connection the session-state machinery can read and write session settings on,
/// without knowing the driver-specific inner connection type.
///
/// This is `&mut dyn SessionStateMutable` rather than a `ClientWrapper` trait object:
/// `ClientWrapper` has an associated `Inner` type that would have to be named (and
/// pinned) on any trait object, which no concrete wrapper satisfies. Because
/// `SessionStateMutable` has no associated type, every concrete `D::Wrapper` coerces to
/// `&mut dyn SessionStateMutable` directly — see [`SessionStateMutable`].
pub type SessionStateConnection<'a> = &'a mut dyn SessionStateMutable;

/// Future returned by a [`SessionStateFn`]. Resolves to `true` when the handler applied
/// the session state itself, which skips the default handling.
pub type SessionStateFnFuture<'a> = Pin<Box<dyn Future<Output = bool> + Send + 'a>>;

/// Custom session-state handler. Returns a future because applying session state to a
/// real connection is I/O. Resolves to `true` when it handled the transfer itself, which
/// skips the default handling.
pub type SessionStateFn = Box<
    dyn Send
        + Sync
        + for<'a> Fn(&'a SessionState, SessionStateConnection<'a>) -> SessionStateFnFuture<'a>,
>;

#[async_trait]
pub trait SessionStateService {
    // ── Tracked session values ──────────────────────────────────────────────
    //
    // These record the value the application's session now has, as observed from the
    // SQL it executes. They do not touch any connection: the statement itself changes
    // the server. `None` from a getter means the value is untracked (never set, or
    // cleared back to the server default). Each `clear_*` forgets a tracked value, for
    // statements that put a setting back to its default (`RESET x`, `SET x TO DEFAULT`).

    fn get_auto_commit(&self) -> Option<bool>;
    fn set_auto_commit(&mut self, value: bool);
    fn clear_auto_commit(&mut self);

    fn get_read_only(&self) -> Option<bool>;
    fn set_read_only(&mut self, value: bool);
    fn clear_read_only(&mut self);

    fn get_catalog(&self) -> Option<String>;
    fn set_catalog(&mut self, value: &str);
    fn clear_catalog(&mut self);

    fn get_schema(&self) -> Option<String>;
    fn set_schema(&mut self, value: &str);
    fn clear_schema(&mut self);

    fn get_transaction_isolation(&self) -> Option<u32>;
    fn set_transaction_isolation(&mut self, value: u32);
    fn clear_transaction_isolation(&mut self);

    // Forget every server-side setting (read only, schema, transaction isolation), for
    // statements that reset the whole session (`RESET ALL`, `DISCARD ALL`). Auto-commit
    // is tracked on the client side and catalog is not a Postgres setting, so both are
    // left alone.
    fn clear_server_settings(&mut self);

    // A counter that changes whenever the session moves to a different connection,
    // that is, on every `begin()` and `reset()`. A caller that recorded a change and
    // must later undo it compares this before and after: if it changed, the change has
    // already been carried to (or cleared on) another connection and must not be undone.
    fn transfer_epoch(&self) -> u64;

    // Begin session transfer process
    fn begin(&mut self) -> Result<(), PluginError>;
    // Complete session transfer process. This method should be called despite whether
    // session transfer is successful or not.
    fn complete(&mut self);
    // clear all tracked state
    fn reset(&mut self);
    // Apply current session state (of the current connection) to a new connection.
    async fn apply_current_session_state(
        &mut self,
        connection: SessionStateConnection<'_>,
        transfer_session_state_on_switch: Option<SessionStateFn>,
    ) -> Result<(), PluginError>;
    // Apply pristine values to the provided connection (practically resetting the connection to its original state).
    async fn apply_pristine_session_state(
        &self,
        connection: SessionStateConnection<'_>,
        reset_session_state_on_close: Option<SessionStateFn>,
    ) -> Result<(), PluginError>;
}
