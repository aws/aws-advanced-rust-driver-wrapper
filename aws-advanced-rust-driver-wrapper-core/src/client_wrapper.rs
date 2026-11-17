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

/// Future returned by ClientWrapper::rollback. Boxed to match the crate's
/// async-in-trait style and to keep the trait usable behind generic bounds.
pub type RollbackFuture<'a> = Pin<Box<dyn Future<Output = Result<(), PluginError>> + Send + 'a>>;

/// Future returned by the [`SessionStateMutable`] setters. Boxed, like [`RollbackFuture`],
/// so the trait stays object-safe (`&mut dyn SessionStateMutable`) and the `Send` bound is
/// explicit in the type. A setter may need to run SQL on the connection, which is why it
/// returns a future and why it can fail.
pub type SessionStateFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), PluginError>> + Send + 'a>>;

/// An already-completed, successful [`SessionStateFuture`], for setters with nothing to do
/// (the trait defaults) or that only update a local flag.
pub fn session_state_ready<'a>() -> SessionStateFuture<'a> {
    Box::pin(std::future::ready(Ok(())))
}

use crate::PluginError;
use crate::parser::session_change::SessionChange;

/// Session values a wrapper tracks locally for its own connection.
///
/// Each field is `None` until a value is known (set through a setter or recorded from a
/// detected session-changing statement). `None` means "the server default", so the
/// getters on [`SessionStateMutable`] fall back to the default value without querying
/// the database.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionValues {
    pub auto_commit: Option<bool>,
    pub read_only: Option<bool>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub transaction_isolation: Option<u32>,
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
/// setters default to no-ops because applying them needs driver-specific SQL.
//
// TODO: implement the remaining setters against the real driver connection per wrapper.
// Session-state transfer cannot apply read-only, catalog, schema or isolation until they do.
pub trait SessionStateMutable: Send {
    /// The session values tracked locally for this connection.
    fn session_values(&self) -> &SessionValues;

    /// Mutable access to the locally tracked session values. Updating them does not touch
    /// the connection.
    fn session_values_mut(&mut self) -> &mut SessionValues;

    /// Autocommit is a client-side flag with no server-side effect, so the default only
    /// updates the local value.
    fn set_auto_commit(&mut self, auto_commit: bool) -> SessionStateFuture<'_> {
        self.session_values_mut().auto_commit = Some(auto_commit);
        session_state_ready()
    }

    fn get_auto_commit(&self) -> bool {
        self.session_values().auto_commit.unwrap_or(true)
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

    // TODO: determine if transaction_isolation should still be a u32 or an enum instead
    fn set_transaction_isolation(&mut self, _transaction_isolation: u32) -> SessionStateFuture<'_> {
        session_state_ready()
    }

    fn get_transaction_isolation(&self) -> u32 {
        self.session_values().transaction_isolation.unwrap_or(0)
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn record_sets_and_clears_values() {
        let mut values = SessionValues::default();
        values.record(&[
            SessionChange::ReadOnly(Some(true)),
            SessionChange::Catalog(Some("db".into())),
            SessionChange::Schema(Some("app".into())),
            SessionChange::TransactionIsolation(Some(8)),
        ]);
        assert_eq!(
            values,
            SessionValues {
                auto_commit: None,
                read_only: Some(true),
                catalog: Some("db".into()),
                schema: Some("app".into()),
                transaction_isolation: Some(8),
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
            transaction_isolation: Some(2),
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
    fn getters_fall_back_to_defaults() {
        let wrapper = ValuesOnly::default();
        assert!(wrapper.get_auto_commit());
        assert!(!wrapper.get_read_only());
        assert_eq!(wrapper.get_catalog(), "");
        assert_eq!(wrapper.get_schema(), "");
        assert_eq!(wrapper.get_transaction_isolation(), 0);
    }

    #[test]
    fn getters_read_local_values() {
        let mut wrapper = ValuesOnly::default();
        wrapper.session_values_mut().record(&[
            SessionChange::ReadOnly(Some(true)),
            SessionChange::Catalog(Some("db".into())),
            SessionChange::Schema(Some("app".into())),
            SessionChange::TransactionIsolation(Some(4)),
        ]);
        assert!(wrapper.get_read_only());
        assert_eq!(wrapper.get_catalog(), "db");
        assert_eq!(wrapper.get_schema(), "app");
        assert_eq!(wrapper.get_transaction_isolation(), 4);
    }

    #[tokio::test]
    async fn default_set_auto_commit_updates_local_value() {
        let mut wrapper = ValuesOnly::default();
        wrapper.set_auto_commit(false).await.unwrap();
        assert_eq!(wrapper.session_values().auto_commit, Some(false));
        assert!(!wrapper.get_auto_commit());
    }
}
