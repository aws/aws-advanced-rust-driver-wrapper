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

//! sqlx PostgreSQL ClientWrapper implementation.
//!
//! One wrapper type serves both roles: a `Direct` connection opened during
//! construction via `connect(url)` (owns the PgConnection), and a `Pooled`
//! connection that holds a pool-neutral guard reaching the underlying
//! PgConnection. Dropping a `Pooled` wrapper returns the connection to its
//! pool by RAII through the guard.

use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::client_wrapper::{
    RollbackFuture, SessionStateFuture, SessionValues,
};
use aws_advanced_rust_driver_wrapper_core::states::session_state::IsolationLevel;
use aws_advanced_rust_driver_wrapper_core::states::session_state_sql::postgres;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, PluginError, PooledConn, SessionStateMutable, TransactionState,
};
use futures_core::future::BoxFuture;
use sqlx::postgres::{PgConnection, PgTransactionManager};
use sqlx::{Connection, Executor, TransactionManager};

/// sqlx PostgreSQL connection wrapper serving both the direct and pooled paths.
pub enum SqlxPgConnectionWrapper {
    /// A directly-opened connection: owns the PgConnection opened during
    /// construction.
    Direct {
        /// `None` only after `close_connection` took it; that caller disposes of
        /// the wrapper in the same pipeline call, so nothing observes the hole.
        conn: Option<PgConnection>,
        tx_state: TransactionState,
        session_values: SessionValues,
    },
    /// A pooled connection held behind a pool-neutral guard. The guard yields
    /// `&mut PgConnection` and returns the connection on drop.
    ///
    /// `tx_state` is per-checkout transaction bookkeeping the pipeline reads to
    /// gate in-transaction statements. Recycle rolls back any leftover
    /// transaction before the connection is handed out again; this field tracks
    /// the state only for the lifetime of the current checkout.
    Pooled {
        guard: Box<dyn PooledConn<PgConnection>>,
        tx_state: TransactionState,
        session_values: SessionValues,
    },
}

impl SqlxPgConnectionWrapper {
    /// Open a connection to the given URL and construct the wrapper.
    /// Builds the `Direct` variant; the connection is opened here.
    pub fn connect(url: &str) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = PgConnection::connect(&url).await?;
            Ok(Self::Direct {
                conn: Some(conn),
                tx_state: TransactionState::None,
                session_values: SessionValues::default(),
            })
        })
    }

    /// Close the connection gracefully so the server frees its backend at once
    /// rather than waiting to notice a dropped socket.
    ///
    /// The `bool` is whether the connection was taken out of the wrapper; a
    /// `true` obliges the caller to dispose of it. A pooled checkout is left for
    /// the pool to reclaim on drop, so nothing is taken and nothing is reported.
    pub(crate) async fn close_connection(&mut self) -> (bool, Result<(), PluginError>) {
        match self {
            Self::Direct { conn, tx_state, .. } => {
                // The connection is going away, so no transaction survives it.
                *tx_state = TransactionState::None;
                let result = match conn.take() {
                    Some(conn) => conn.close().await.map_err(sqlx_plugin_error),
                    None => Ok(()),
                };
                (true, result)
            }
            Self::Pooled { .. } => (false, Ok(())),
        }
    }

    /// Build the `Pooled` variant from a checked-out pool-neutral guard.
    pub fn from_pool_guard(guard: Box<dyn PooledConn<PgConnection>>) -> Self {
        Self::Pooled {
            guard,
            tx_state: TransactionState::None,
            session_values: SessionValues::default(),
        }
    }

    /// Run a session-setting statement on the connection.
    async fn run_session_sql(&mut self, sql: &str) -> Result<(), PluginError> {
        self.inner_mut()
            .execute(sql)
            .await
            .map(|_| ())
            .map_err(sqlx_plugin_error)
    }
}

// Each setter runs its statement on the connection and records the value locally only
// once the statement succeeds. Catalog is not a Postgres setting, so `set_catalog` keeps
// the no-op default.
impl SessionStateMutable for SqlxPgConnectionWrapper {
    fn session_values(&self) -> &SessionValues {
        match self {
            Self::Direct { session_values, .. } | Self::Pooled { session_values, .. } => {
                session_values
            }
        }
    }

    fn session_values_mut(&mut self) -> &mut SessionValues {
        match self {
            Self::Direct { session_values, .. } | Self::Pooled { session_values, .. } => {
                session_values
            }
        }
    }

    fn set_read_only(&mut self, read_only: bool) -> SessionStateFuture<'_> {
        Box::pin(async move {
            self.run_session_sql(postgres::set_read_only_sql(read_only))
                .await?;
            self.session_values_mut().read_only = Some(read_only);
            Ok(())
        })
    }

    fn set_schema<'a>(&'a mut self, schema: &'a str) -> SessionStateFuture<'a> {
        Box::pin(async move {
            let sql = postgres::set_schema_sql(schema)?;
            self.run_session_sql(&sql).await?;
            self.session_values_mut().schema = Some(schema.to_string());
            Ok(())
        })
    }

    fn set_transaction_isolation(&mut self, level: IsolationLevel) -> SessionStateFuture<'_> {
        Box::pin(async move {
            let sql = postgres::set_transaction_isolation_sql(level);
            self.run_session_sql(&sql).await?;
            self.session_values_mut().transaction_isolation = Some(level);
            Ok(())
        })
    }
}

impl ClientWrapper for SqlxPgConnectionWrapper {
    type Inner = PgConnection;

    fn inner_mut(&mut self) -> &mut Self::Inner {
        match self {
            Self::Direct { conn, .. } => conn
                .as_mut()
                .expect("connection used after close; close disposes the wrapper"),
            Self::Pooled { guard, .. } => guard.inner_mut(),
        }
    }

    fn transaction_state(&self) -> TransactionState {
        match self {
            Self::Direct { tx_state, .. } | Self::Pooled { tx_state, .. } => *tx_state,
        }
    }

    fn set_transaction_state(&mut self, state: TransactionState) {
        match self {
            Self::Direct { tx_state, .. } | Self::Pooled { tx_state, .. } => *tx_state = state,
        }
    }

    fn rollback(&mut self) -> RollbackFuture<'_> {
        Box::pin(async move {
            if self.transaction_state() != TransactionState::Active {
                return Ok(());
            }
            PgTransactionManager::rollback(self.inner_mut())
                .await
                .map_err(sqlx_plugin_error)?;
            self.set_transaction_state(TransactionState::None);
            Ok(())
        })
    }
}

impl std::fmt::Debug for SqlxPgConnectionWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct {
                conn,
                tx_state,
                session_values,
            } => f
                .debug_struct("SqlxPgConnectionWrapper::Direct")
                .field("conn", conn)
                .field("tx_state", tx_state)
                .field("session_values", session_values)
                .finish(),
            // The boxed guard is not Debug; show the variant and the tracked
            // state only.
            Self::Pooled {
                tx_state,
                session_values,
                ..
            } => f
                .debug_struct("SqlxPgConnectionWrapper::Pooled")
                .field("tx_state", tx_state)
                .field("session_values", session_values)
                .finish_non_exhaustive(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A fake pool guard used only to build the `Pooled` variant offline.
    //
    // Offline tests never touch `inner_mut()` (that would require a live
    // `PgConnection`, which cannot be constructed without a real connection).
    // The paths under test — `transaction_state`, `set_transaction_state`, and
    // `Debug` — never call it.
    struct FakeGuard;

    impl PooledConn<PgConnection> for FakeGuard {
        fn inner_mut(&mut self) -> &mut PgConnection {
            unimplemented!("offline tests never dereference the pooled guard")
        }
    }

    fn pooled_wrapper() -> SqlxPgConnectionWrapper {
        SqlxPgConnectionWrapper::from_pool_guard(Box::new(FakeGuard))
    }

    #[test]
    fn pooled_transaction_state_starts_none() {
        let wrapper = pooled_wrapper();
        assert_eq!(wrapper.transaction_state(), TransactionState::None);
    }

    #[test]
    fn pooled_set_transaction_state_round_trips() {
        // A pooled connection tracks its own transaction state for the lifetime of
        // the checkout, so the pipeline can gate in-transaction statements. Recycle
        // rollback cleans up before the next checkout; it does not replace this
        // per-checkout state.
        let mut wrapper = pooled_wrapper();
        wrapper.set_transaction_state(TransactionState::Active);
        assert_eq!(wrapper.transaction_state(), TransactionState::Active);

        wrapper.set_transaction_state(TransactionState::None);
        assert_eq!(wrapper.transaction_state(), TransactionState::None);
    }

    #[test]
    fn pooled_debug_names_the_variant_and_tx_state() {
        let wrapper = pooled_wrapper();
        let repr = format!("{wrapper:?}");
        assert!(repr.contains("SqlxPgConnectionWrapper::Pooled"));
        assert!(repr.contains("tx_state"));
    }

    /// `FakeGuard` panics if dereferenced, so this also proves the checkout is
    /// never touched; the pool reclaims it on drop.
    #[tokio::test]
    async fn close_leaves_a_pooled_checkout_to_the_pool() {
        let mut wrapper = pooled_wrapper();
        let (taken, result) = wrapper.close_connection().await;
        assert!(
            !taken,
            "a pooled checkout must not be taken out of the wrapper"
        );
        result.expect("closing a pooled connection must not be an error");
    }

    /// Still reports `taken` with nothing to take: the obligation to dispose of
    /// the wrapper does not depend on whether a connection was there.
    #[tokio::test]
    async fn closing_an_emptied_direct_connection_succeeds() {
        let mut wrapper = SqlxPgConnectionWrapper::Direct {
            conn: None,
            tx_state: TransactionState::Active,
            session_values: SessionValues {
                auto_commit: Some(false),
                ..SessionValues::default()
            },
        };

        let (taken, result) = wrapper.close_connection().await;

        assert!(taken, "a direct connection obliges the caller to dispose");
        result.expect("closing an already-closed connection is not an error");
        assert_eq!(
            wrapper.transaction_state(),
            TransactionState::None,
            "no transaction outlives the connection that carried it"
        );
    }
}
