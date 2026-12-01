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

//! sqlx MySql ClientWrapper implementation.
//!
//! One wrapper type serves both roles: a `Direct` connection opened during
//! construction via `connect` (owns the MySqlConnection), and a `Pooled`
//! connection that holds a pool-neutral guard reaching the underlying
//! MySqlConnection. Dropping a `Pooled` wrapper returns the connection to its
//! pool by RAII through the guard.

use crate::query_executor::sqlx_plugin_error;
use aws_advanced_rust_driver_wrapper_core::client_wrapper::{
    RollbackFuture, SessionStateFuture, SessionValues,
};
use aws_advanced_rust_driver_wrapper_core::states::session_state::IsolationLevel;
use aws_advanced_rust_driver_wrapper_core::states::session_state_sql::mysql;
use aws_advanced_rust_driver_wrapper_core::{
    ClientWrapper, PluginError, PooledConn, SessionStateMutable, TransactionState,
};
use futures_core::future::BoxFuture;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlTransactionManager};
use sqlx::{ConnectOptions, Connection, Executor, TransactionManager};

/// sqlx MySQL connection wrapper serving both the direct and pooled paths.
pub enum SqlxMySqlConnectionWrapper {
    /// A directly-opened connection: owns the MySqlConnection opened during
    /// construction.
    Direct {
        /// `None` only after `close_connection` took it; that caller disposes of
        /// the wrapper in the same pipeline call, so nothing observes the hole.
        conn: Option<MySqlConnection>,
        tx_state: TransactionState,
        session_values: SessionValues,
    },
    /// A pooled connection held behind a pool-neutral guard. The guard yields
    /// `&mut MySqlConnection` and returns the connection on drop.
    ///
    /// `tx_state` is per-checkout transaction bookkeeping the pipeline reads to
    /// gate in-transaction statements. Recycle rolls back any leftover
    /// transaction before the connection is handed out again; this field tracks
    /// the state only for the lifetime of the current checkout.
    Pooled {
        guard: Box<dyn PooledConn<MySqlConnection>>,
        tx_state: TransactionState,
        session_values: SessionValues,
    },
}

impl SqlxMySqlConnectionWrapper {
    /// Open a connection to the given URL and construct the `Direct` variant.
    /// The connection is opened here (during construction).
    ///
    /// When `enable_cleartext` is true, the `mysql_clear_password` authentication
    /// plugin is enabled on the connection options. This is required for AWS IAM
    /// authentication, which sends the IAM token as a cleartext password.
    pub fn connect(url: &str, enable_cleartext: bool) -> BoxFuture<'_, Result<Self, sqlx::Error>> {
        let url = url.to_string();
        Box::pin(async move {
            let conn = if enable_cleartext {
                let options = url
                    .parse::<MySqlConnectOptions>()?
                    .enable_cleartext_plugin(true);
                options.connect().await?
            } else {
                MySqlConnection::connect(&url).await?
            };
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
    pub fn from_pool_guard(guard: Box<dyn PooledConn<MySqlConnection>>) -> Self {
        Self::Pooled {
            guard,
            tx_state: TransactionState::None,
            session_values: SessionValues::default(),
        }
    }

    /// Run a session-setting statement on the connection. Without arguments, sqlx sends
    /// it as a text query, which `USE` requires (it cannot be prepared).
    async fn run_session_sql(&mut self, sql: &str) -> Result<(), PluginError> {
        self.inner_mut()
            .execute(sql)
            .await
            .map(|_| ())
            .map_err(sqlx_plugin_error)
    }
}

// Each setter runs its statement on the connection and records the value locally only
// once the statement succeeds. MySQL has no schema separate from the database (catalog),
// so `set_schema` keeps the no-op default. `discard_open_transaction` is overridden
// because MySQL keeps autocommit on the server.
impl SessionStateMutable for SqlxMySqlConnectionWrapper {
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

    // MySQL keeps autocommit on the server, so the local flag alone would leave a new
    // connection auto-committing while the wrapper tracks an open transaction.
    fn set_auto_commit(&mut self, auto_commit: bool) -> SessionStateFuture<'_> {
        Box::pin(async move {
            self.run_session_sql(mysql::set_auto_commit_sql(auto_commit))
                .await?;
            self.session_values_mut().auto_commit = Some(auto_commit);
            Ok(())
        })
    }

    // With autocommit off, MySQL opens a transaction implicitly on the next statement,
    // which the wrapper does not track. A transaction the wrapper does track (begun
    // through sqlx) is rolled back through the transaction manager first, so sqlx's
    // own bookkeeping stays in step. A plain `ROLLBACK` then discards any other open
    // transaction (implicit, or begun with raw SQL); with none open it does nothing.
    fn discard_open_transaction(&mut self) -> SessionStateFuture<'_> {
        Box::pin(async move {
            self.rollback().await?;
            self.run_session_sql("ROLLBACK").await
        })
    }

    fn set_read_only(&mut self, read_only: bool) -> SessionStateFuture<'_> {
        Box::pin(async move {
            self.run_session_sql(mysql::set_read_only_sql(read_only))
                .await?;
            self.session_values_mut().read_only = Some(read_only);
            Ok(())
        })
    }

    fn set_catalog<'a>(&'a mut self, catalog: &'a str) -> SessionStateFuture<'a> {
        Box::pin(async move {
            let sql = mysql::set_catalog_sql(catalog)?;
            self.run_session_sql(&sql).await?;
            self.session_values_mut().catalog = Some(catalog.to_string());
            Ok(())
        })
    }

    fn set_transaction_isolation(&mut self, level: IsolationLevel) -> SessionStateFuture<'_> {
        Box::pin(async move {
            let sql = mysql::set_transaction_isolation_sql(level);
            self.run_session_sql(&sql).await?;
            self.session_values_mut().transaction_isolation = Some(level);
            Ok(())
        })
    }
}

impl ClientWrapper for SqlxMySqlConnectionWrapper {
    type Inner = MySqlConnection;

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
            MySqlTransactionManager::rollback(self.inner_mut())
                .await
                .map_err(sqlx_plugin_error)?;
            self.set_transaction_state(TransactionState::None);
            Ok(())
        })
    }
}

impl std::fmt::Debug for SqlxMySqlConnectionWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct {
                conn,
                tx_state,
                session_values,
            } => f
                .debug_struct("SqlxMySqlConnectionWrapper::Direct")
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
                .debug_struct("SqlxMySqlConnectionWrapper::Pooled")
                .field("tx_state", tx_state)
                .field("session_values", session_values)
                .finish_non_exhaustive(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    // A fake pool guard used only to build the `Pooled` variant offline.
    //
    // Offline tests never touch `inner_mut()` (that would require a live
    // `MySqlConnection`, which cannot be constructed without a real
    // connection). The paths under test — `transaction_state`,
    // `set_transaction_state`, and `Debug` — never call it.
    struct FakeGuard;

    impl PooledConn<MySqlConnection> for FakeGuard {
        fn inner_mut(&mut self) -> &mut MySqlConnection {
            unimplemented!("offline tests never dereference the pooled guard")
        }
    }

    fn pooled_wrapper() -> SqlxMySqlConnectionWrapper {
        SqlxMySqlConnectionWrapper::from_pool_guard(Box::new(FakeGuard))
    }

    #[test]
    fn pooled_transaction_state_is_none() {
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
        assert!(repr.contains("SqlxMySqlConnectionWrapper::Pooled"));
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
        let mut wrapper = SqlxMySqlConnectionWrapper::Direct {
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

    // A generic in-memory guard whose inner type stands in for the connection.
    // The real `Pooled` variant is hard-typed to `MySqlConnection`, which cannot
    // be built offline, so Property 1 is exercised at the `PooledConn<T>` guard
    // level (the projection under test) with an in-memory `T`.
    struct InMemoryGuard<T> {
        value: T,
    }

    impl<T: Send> PooledConn<T> for InMemoryGuard<T> {
        fn inner_mut(&mut self) -> &mut T {
            &mut self.value
        }
    }

    // Feature: sqlx-connection-pooling, Property 1: Pooled projection is a stable, aliasing view
    //
    // Validates: Requirements 2.4, 3.2
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn pooled_projection_is_a_stable_aliasing_view(written in any::<u32>()) {
            let mut guard: Box<dyn PooledConn<u32>> = Box::new(InMemoryGuard { value: 0 });

            // Write a value through the projection.
            *guard.inner_mut() = written;

            // A subsequent projection reads back the same value: the pooled path
            // aliases exactly one inner value, never a copy.
            let read_back = *guard.inner_mut();
            prop_assert_eq!(read_back, written);
        }
    }
}
