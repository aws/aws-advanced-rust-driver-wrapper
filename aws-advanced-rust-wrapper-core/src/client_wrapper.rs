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

//! ClientWrapper trait — driver-specific wrapper implemented by each driver.
//!
//! Access to the underlying driver connection is via `inner_mut()`, `with_inner()`,
//! or `with_inner_async()` for both normal and transaction paths.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::time::Instant;

/// Future returned by ClientWrapper::rollback. Boxed to match the crate's
/// async-in-trait style and to keep the trait usable behind generic bounds.
pub type RollbackFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// Future returned by the [`SessionStateMutable`] setters. Boxed, like [`RollbackFuture`],
/// so the trait stays object-safe (`&mut dyn SessionStateMutable`) and the `Send` bound is
/// explicit in the type. A setter may need to run SQL on the connection, which is why it
/// returns a future and why it can fail.
pub type SessionStateFuture<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// An already-completed, successful [`SessionStateFuture`], for setters with nothing to do
/// (the trait defaults) or that only update a local flag.
pub fn session_state_ready<'a>() -> SessionStateFuture<'a> {
    Box::pin(std::future::ready(Ok(())))
}

use crate::Error;
// Defined with the other session-state types; re-exported here because the wrapper
// trait below is built around it.
use crate::states::session_state::IsolationLevel;
pub use crate::states::session_state::SessionValues;

/// Transaction lifecycle state tracked by driver wrappers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransactionState {
    /// No active transaction.
    #[default]
    None,
    /// Active transaction on the current connection.
    Active,
    /// Failover/disconnect happened while transaction was active; outcome unknown.
    Unknown,
}

/// Session-state accessors for a driver connection.
///
/// Split out from [`ClientWrapper`] as a standalone, **object-safe** trait (it has no
/// associated type) so that session-state machinery can operate on
/// `&mut dyn SessionStateMutable` without naming the driver-specific `Inner` type. This
/// is what lets [`SessionStateService`](crate::states::session_state_service::SessionStateService)
/// accept any concrete `D::Wrapper` directly: a `ClientWrapper` is a `SessionStateMutable`
/// (supertrait bound below), so `&mut wrapper` coerces to `&mut dyn SessionStateMutable`
/// with no erasure of the inner connection and no re-boxing.
///
/// Each wrapper stores its session values locally in a [`SessionValues`]
/// (`session_values()` / `session_values_mut()`), so the getters read them without
/// querying the database. Recording a detected change is synchronous and local
/// ([`SessionValues::record`]); applying a value is the async setter's job (run the SQL,
/// then update the local value).
///
/// The getters and `set_auto_commit` have defaults over the local values. The other
/// setters need driver-specific SQL, so they default to no-ops and each driver wrapper
/// implements the ones its database supports (the SQL comes from
/// [`session_state_sql`](crate::states::session_state_sql)). A setter updates the local
/// value only after its statement succeeds.
pub trait SessionStateMutable: Send {
    /// The session values tracked locally for this connection.
    fn session_values(&self) -> &SessionValues;

    /// Mutable access to the locally tracked session values. Updating them does not touch
    /// the connection.
    fn session_values_mut(&mut self) -> &mut SessionValues;

    /// The default only updates the local value, which is right for drivers where
    /// autocommit is a client-side flag (Postgres has no server-side autocommit). A
    /// driver whose server keeps autocommit as a session setting (MySQL) overrides this
    /// to run the statement first.
    fn set_auto_commit(&mut self, auto_commit: bool) -> SessionStateFuture<'_> {
        self.session_values_mut().auto_commit = Some(auto_commit);
        session_state_ready()
    }

    fn get_auto_commit(&self) -> bool {
        self.session_values().auto_commit.unwrap_or(true)
    }

    /// Roll back any transaction left open on the connection, so the session settings
    /// applied after it do not run inside that transaction.
    ///
    /// The session-state service calls this only when the connection has autocommit off
    /// (`auto_commit == Some(false)`), before it applies or restores the other settings.
    /// The default does nothing, which is right for drivers where autocommit is a
    /// client-side flag (Postgres): with autocommit on the server, nothing opens a
    /// transaction implicitly. A driver whose server keeps autocommit as a session
    /// setting (MySQL) overrides this, because there any statement opens a transaction
    /// that the wrapper does not track.
    fn discard_open_transaction(&mut self) -> SessionStateFuture<'_> {
        session_state_ready()
    }

    fn set_read_only(&mut self, _read_only: bool) -> SessionStateFuture<'_> {
        session_state_ready()
    }

    fn get_read_only(&self) -> bool {
        self.session_values().read_only.unwrap_or(false)
    }

    fn set_catalog<'a>(&'a mut self, _catalog: &'a str) -> SessionStateFuture<'a> {
        session_state_ready()
    }

    fn get_catalog(&self) -> String {
        self.session_values().catalog.clone().unwrap_or_default()
    }

    fn set_schema<'a>(&'a mut self, _schema: &'a str) -> SessionStateFuture<'a> {
        session_state_ready()
    }

    fn get_schema(&self) -> String {
        self.session_values().schema.clone().unwrap_or_default()
    }

    fn set_transaction_isolation(&mut self, _level: IsolationLevel) -> SessionStateFuture<'_> {
        session_state_ready()
    }

    /// `None` when the level is unknown: the server default differs by database, so
    /// there is no safe value to fall back to.
    fn get_transaction_isolation(&self) -> Option<IsolationLevel> {
        self.session_values().transaction_isolation
    }
}

/// Shared flag that marks a connection as abandoned in the middle of a call.
///
/// A call cut off by `socket_timeout` leaves its connection with an unfinished
/// request and possibly unread replies, so the connection must be closed, not
/// reused. The pipeline sets the flag before dropping the wrapper, and whatever
/// owns the socket (a pool guard, a background I/O task) checks it on drop to
/// close the connection instead of keeping it alive.
#[derive(Debug, Clone, Default)]
pub struct AbandonSignal(Arc<AtomicBool>);

impl AbandonSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark the connection as abandoned.
    pub fn abandon(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn is_abandoned(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Driver-specific connection wrapper. Implemented by each driver (sqlx, tokio-postgres).
/// The inner connection is created when the wrapper is instantiated; access is
/// via `inner_mut()`, `with_inner()`, or `with_inner_async()`.
///
/// Session-state accessors live on the [`SessionStateMutable`] supertrait so they can be
/// reached through an `Inner`-free trait object.
pub trait ClientWrapper: SessionStateMutable + fmt::Debug {
    /// The underlying connection/client type (e.g. `PgConnection`, `tokio_postgres::Client`).
    type Inner: Send + fmt::Debug;

    /// Mutable reference to the inner connection. Use for driver-specific access.
    fn inner_mut(&mut self) -> &mut Self::Inner;

    /// Full transaction lifecycle state.
    fn transaction_state(&self) -> TransactionState {
        TransactionState::None
    }

    /// Update transaction lifecycle state for this wrapper.
    fn set_transaction_state(&mut self, _state: TransactionState) {}

    /// Roll back the active transaction on the inner connection and reset the
    /// wrapper's transaction state to None. A no-op when not in an active
    /// transaction. Runs the driver's real rollback, so it is async and takes
    /// &mut self.
    fn rollback(&mut self) -> RollbackFuture<'_>;

    /// Roll back a transaction that a dropped guard left open on the server.
    ///
    /// A guard's `Drop` cannot await, so a driver whose guard ends its
    /// transaction with SQL records that a rollback is owed, and this runs it
    /// ahead of the next statement. The default reports nothing owed, so a
    /// driver that ends the transaction inside `Drop` needs no implementation.
    fn settle_abandoned_transaction(&mut self) -> RollbackFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    /// Signal used to close this connection when a call on it is abandoned.
    ///
    /// `None` means dropping the wrapper already closes the socket, so no extra
    /// step is needed.
    fn abandon_signal(&self) -> Option<AbandonSignal> {
        None
    }

    /// When this physical connection was opened.
    ///
    /// `None` means the wrapper does not track it, and a reader that needs an
    /// age treats the connection as having none.
    fn created_at(&self) -> Option<Instant> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::session_change::SessionChange;

    #[derive(Default)]
    struct ValuesOnly {
        values: SessionValues,
    }

    impl SessionStateMutable for ValuesOnly {
        fn session_values(&self) -> &SessionValues {
            &self.values
        }
        fn session_values_mut(&mut self) -> &mut SessionValues {
            &mut self.values
        }
    }

    #[test]
    fn getters_fall_back_to_defaults() {
        let wrapper = ValuesOnly::default();
        assert!(wrapper.get_auto_commit());
        assert!(!wrapper.get_read_only());
        assert_eq!(wrapper.get_catalog(), "");
        assert_eq!(wrapper.get_schema(), "");
        assert_eq!(wrapper.get_transaction_isolation(), None);
    }

    #[test]
    fn getters_read_local_values() {
        let mut wrapper = ValuesOnly::default();
        wrapper.session_values_mut().record(&[
            SessionChange::ReadOnly(Some(true)),
            SessionChange::Catalog(Some("db".into())),
            SessionChange::Schema(Some("app".into())),
            SessionChange::TransactionIsolation(Some(IsolationLevel::RepeatableRead)),
        ]);
        assert!(wrapper.get_read_only());
        assert_eq!(wrapper.get_catalog(), "db");
        assert_eq!(wrapper.get_schema(), "app");
        assert_eq!(
            wrapper.get_transaction_isolation(),
            Some(IsolationLevel::RepeatableRead)
        );
    }

    #[tokio::test]
    async fn default_set_auto_commit_updates_local_value() {
        let mut wrapper = ValuesOnly::default();
        wrapper.set_auto_commit(false).await.unwrap();
        assert_eq!(wrapper.session_values().auto_commit, Some(false));
        assert!(!wrapper.get_auto_commit());
    }
}
