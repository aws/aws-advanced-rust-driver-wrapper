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

//! tokio-postgres ClientWrapper implementation.
//!
//! One wrapper type serves both roles: a `Direct` connection opened during
//! construction via `connect(conn_str, tls)` (owns the Client and the spawned
//! Connection task), and a `Pooled` connection that holds a pool-neutral guard
//! reaching the underlying Client. Dropping a `Pooled` wrapper returns the
//! connection to its pool by RAII through the guard.

use crate::query_executor::pg_wrapper_error;
use aws_advanced_rust_wrapper_core::client_wrapper::{
    RollbackFuture, SessionStateFuture, SessionValues,
};
use aws_advanced_rust_wrapper_core::states::session_state::IsolationLevel;
use aws_advanced_rust_wrapper_core::states::session_state_sql::postgres;
use aws_advanced_rust_wrapper_core::{
    AbandonSignal, ClientWrapper, Error, PooledConn, SessionStateMutable, TransactionState,
};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::Socket;

/// Background task that owns a direct connection's socket.
///
/// Dropping a `JoinHandle` detaches the task without stopping it. Normally that
/// is what we want: once the Client is dropped, the task sends Terminate and
/// exits on its own. A connection abandoned mid-call may still be waiting on a
/// reply that a dead socket will never deliver, so in that case the task is
/// aborted on drop, which closes the socket.
pub struct ConnectionTask {
    handle: JoinHandle<()>,
    abandon: AbandonSignal,
}

impl ConnectionTask {
    pub(crate) fn new(handle: JoinHandle<()>) -> Self {
        Self {
            handle,
            abandon: AbandonSignal::new(),
        }
    }
}

impl Drop for ConnectionTask {
    fn drop(&mut self) {
        if self.abandon.is_abandoned() {
            self.handle.abort();
        }
    }
}

/// tokio-postgres client wrapper serving both the direct and pooled paths.
pub enum TokioPgClientWrapper {
    /// A directly-opened connection: owns the Client and drives the Connection
    /// in a background task so the Client stays usable.
    Direct {
        client: tokio_postgres::Client,
        connection_task: ConnectionTask,
        tx_state: TransactionState,
        session_values: SessionValues,
        created_at: Instant,
        /// Identifies this connection; see `TokioPgClientWrapper::connection_id`.
        connection_id: u64,
    },
    /// A pooled connection held behind a pool-neutral guard. The guard yields
    /// `&mut tokio_postgres::Client` and returns the connection on drop.
    Pooled {
        guard: Box<dyn PooledConn<tokio_postgres::Client>>,
        tx_state: TransactionState,
        session_values: SessionValues,
        created_at: Instant,
        /// Identifies this checkout; see `TokioPgClientWrapper::connection_id`.
        connection_id: u64,
    },
}

/// Source of `TokioPgClientWrapper::connection_id` values. Process-wide, so no two
/// wrappers ever share an id.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

impl TokioPgClientWrapper {
    /// Open a connection to the given connection string with the provided TLS.
    /// Builds the `Direct` variant; the connection is opened here and the
    /// Connection future is spawned so the Client remains usable.
    pub async fn connect<T>(conn_str: &str, tls: T) -> Result<Self, tokio_postgres::Error>
    where
        T: tokio_postgres::tls::MakeTlsConnect<Socket>,
        T::Stream: Send + 'static,
    {
        let (client, connection) = tokio_postgres::connect(conn_str, tls).await?;
        let connection_handle = tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self::Direct {
            client,
            connection_task: ConnectionTask::new(connection_handle),
            tx_state: TransactionState::None,
            session_values: SessionValues::default(),
            created_at: Instant::now(),
            connection_id: next_connection_id(),
        })
    }

    /// Build the `Pooled` variant from a checked-out pool-neutral guard.
    ///
    /// The age starts at checkout rather than at the pool's own open, because
    /// the pool decides how long it keeps a physical connection and a reader
    /// here cannot see that.
    pub fn from_pool_guard(guard: Box<dyn PooledConn<tokio_postgres::Client>>) -> Self {
        Self::Pooled {
            guard,
            tx_state: TransactionState::None,
            session_values: SessionValues::default(),
            created_at: Instant::now(),
            connection_id: next_connection_id(),
        }
    }

    /// An id unique to this wrapper within the process.
    ///
    /// A prepared statement is bound to the connection it was prepared on, and the
    /// read/write splitting plugin moves calls between connections (and parks them,
    /// keeping the wrapper itself), so an [`AwsStatement`] records the id of the
    /// connection each of its handles belongs to and runs the handle that matches the
    /// connection it runs on. A pooled wrapper gets a new id for each checkout, even
    /// when the pool hands back the same physical connection; that only costs one
    /// extra prepare.
    ///
    /// [`AwsStatement`]: crate::AwsStatement
    pub(crate) fn connection_id(&self) -> u64 {
        match self {
            Self::Direct { connection_id, .. } | Self::Pooled { connection_id, .. } => {
                *connection_id
            }
        }
    }

    /// Run a session-setting statement on the connection.
    async fn run_session_sql(&mut self, sql: &str) -> Result<(), Error> {
        self.inner_mut()
            .batch_execute(sql)
            .await
            .map_err(pg_wrapper_error)
    }
}

// Each setter runs its statement on the connection and records the value locally only
// once the statement succeeds. Catalog is not a Postgres setting, so `set_catalog` keeps
// the no-op default.
impl SessionStateMutable for TokioPgClientWrapper {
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

impl ClientWrapper for TokioPgClientWrapper {
    type Inner = tokio_postgres::Client;

    fn inner_mut(&mut self) -> &mut Self::Inner {
        match self {
            Self::Direct { client, .. } => client,
            Self::Pooled { guard, .. } => guard.inner_mut(),
        }
    }

    fn transaction_state(&self) -> TransactionState {
        match self {
            Self::Direct { tx_state, .. } | Self::Pooled { tx_state, .. } => *tx_state,
        }
    }

    fn created_at(&self) -> Option<Instant> {
        match self {
            Self::Direct { created_at, .. } | Self::Pooled { created_at, .. } => Some(*created_at),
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
            self.inner_mut()
                .batch_execute("ROLLBACK")
                .await
                .map_err(pg_wrapper_error)?;
            self.set_transaction_state(TransactionState::None);
            Ok(())
        })
    }

    fn abandon_signal(&self) -> Option<AbandonSignal> {
        match self {
            Self::Direct {
                connection_task, ..
            } => Some(connection_task.abandon.clone()),
            Self::Pooled { guard, .. } => guard.abandon_signal(),
        }
    }
}

impl std::fmt::Debug for TokioPgClientWrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct {
                client, tx_state, ..
            } => f
                .debug_struct("TokioPgClientWrapper::Direct")
                .field("client", client)
                .field("tx_state", tx_state)
                .finish(),
            // The boxed guard is not Debug; show the variant and tx state only.
            Self::Pooled { tx_state, .. } => f
                .debug_struct("TokioPgClientWrapper::Pooled")
                .field("tx_state", tx_state)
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
    // `tokio_postgres::Client`, which cannot be constructed without a real
    // connection). The paths under test — `transaction_state`,
    // `set_transaction_state`, and `Debug` — never call it.
    struct FakeGuard;

    impl PooledConn<tokio_postgres::Client> for FakeGuard {
        fn inner_mut(&mut self) -> &mut tokio_postgres::Client {
            unimplemented!("offline tests never dereference the pooled guard")
        }
    }

    fn pooled_wrapper() -> TokioPgClientWrapper {
        TokioPgClientWrapper::from_pool_guard(Box::new(FakeGuard))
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
    fn every_wrapper_gets_a_distinct_connection_id() {
        let a = pooled_wrapper();
        let b = pooled_wrapper();
        assert_ne!(a.connection_id(), b.connection_id());
    }
    #[test]
    fn connection_id_is_stable_for_a_wrapper() {
        let mut wrapper = pooled_wrapper();
        let id = wrapper.connection_id();
        wrapper.set_transaction_state(TransactionState::Active);
        assert_eq!(wrapper.connection_id(), id);
    }
    #[test]
    fn pooled_debug_names_the_variant_and_tx_state() {
        let wrapper = pooled_wrapper();
        let repr = format!("{wrapper:?}");
        assert!(repr.contains("TokioPgClientWrapper::Pooled"));
        assert!(repr.contains("tx_state"));
    }

    /// A task that stays pending until dropped, plus a receiver that resolves
    /// once the task's future is dropped (by abort) or finishes.
    fn pending_task() -> (ConnectionTask, tokio::sync::oneshot::Receiver<()>) {
        let (alive_tx, alive_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _alive = alive_tx;
            std::future::pending::<()>().await;
        });
        (ConnectionTask::new(handle), alive_rx)
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_connection_task_abandoned_is_aborted_on_drop() {
        let (task, alive) = pending_task();
        task.abandon.abandon();
        drop(task);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(1), alive).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "the task should be aborted, dropping its sender"
        );
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_connection_task_not_abandoned_keeps_running_after_drop() {
        let (task, alive) = pending_task();
        drop(task);
        let waited = tokio::time::timeout(std::time::Duration::from_millis(50), alive).await;
        assert!(waited.is_err(), "a normal drop must not abort the task");
    }

    #[rstest::rstest]
    fn test_pooled_abandon_signal_comes_from_guard() {
        // FakeGuard does not support discard, so the wrapper reports none.
        assert!(pooled_wrapper().abandon_signal().is_none());
    }

    // The `Direct` variant and the pooled `inner_mut()`/`create_pooled`/
    // `recycle_pooled` paths require a live `tokio_postgres::Client`, which is
    // not constructible offline. They are covered by live-DB tests below,
    // gated behind `#[ignore]`.
    #[tokio::test]
    #[ignore = "requires a live database connection"]
    async fn direct_inner_mut_reaches_client() {
        // Populate a real connection string via env before un-ignoring.
        let conn_str = std::env::var("PG_CONN_STR").expect("PG_CONN_STR not set");
        let mut wrapper = TokioPgClientWrapper::connect(&conn_str, tokio_postgres::NoTls)
            .await
            .expect("connect failed");

        // Direct round-trips transaction state.
        assert_eq!(wrapper.transaction_state(), TransactionState::None);
        wrapper.set_transaction_state(TransactionState::Active);
        assert_eq!(wrapper.transaction_state(), TransactionState::Active);

        // inner_mut reaches the live client.
        let rows = wrapper
            .inner_mut()
            .simple_query("SELECT 1")
            .await
            .expect("query failed");
        assert!(!rows.is_empty());
    }
}
