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

//! Pooled-connection seam for tokio-postgres.
//!
//! `TokioPooledConn` is the self-contained poolable unit a pool manager stores
//! between checkouts: it owns the Client plus the spawned Connection task's
//! `JoinHandle`, so dropping the unit tears the background task down with it.
//! `PooledDialect` for `TokioDriverDialect` opens raw connections (`create_pooled`),
//! prepares them for reuse (`recycle_pooled`), and builds the pooled wrapper
//! variant (`wrap_pooled`). This crate depends on no pool library.

use crate::client_wrapper::TokioPgClientWrapper;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::query_executor::pg_plugin_error;
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::{
    CreatePooledFuture, PluginError, PooledConn, PooledDialect, Properties, RecyclePooledFuture,
    WrapperInner, property_definition,
};
use tokio::task::JoinHandle;
use tokio_postgres::Socket;

/// Self-contained poolable unit: owns the Client and the spawned Connection task.
pub struct TokioPooledConn {
    pub(crate) client: tokio_postgres::Client,
    // Held for its ownership/drop side-effect: keeps the connection-driver task
    // alive while the unit is pooled and tears it down when the unit is dropped.
    // A pool crate reaches it by field access; it is not read within this crate.
    #[allow(dead_code)]
    pub(crate) conn_handle: JoinHandle<()>,
}

impl<T> PooledDialect for TokioDriverDialect<T>
where
    T: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    T::Stream: Send + 'static,
    T::TlsConnect: Send,
    <T::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    type Pooled = TokioPooledConn;

    fn create_pooled<'a>(&'a self, props: &'a Properties) -> CreatePooledFuture<'a, Self::Pooled> {
        // Build the connection string exactly like create_client_wrapper, then
        // open a raw connection directly (no plugin chain, no provider).
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let conn_str = TokioPgConnectionStringParser.build_url(props, host, port);
        let tls = self.tls.clone();
        Box::pin(async move {
            let (client, connection) = tokio_postgres::connect(&conn_str, tls)
                .await
                .map_err(pg_plugin_error)?;
            let conn_handle = tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(TokioPooledConn {
                client,
                conn_handle,
            })
        })
    }

    fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
        Box::pin(async move {
            // Cheap liveness check first: a closed connection is discarded.
            if conn.client.is_closed() {
                return Err(PluginError::configuration("pooled connection is closed"));
            }

            // Roll back any active transaction. Harmless when none is active
            // (Postgres emits a warning, not an error), so any error here that
            // is not a connection failure is logged and reset continues.
            if let Err(err) = conn.client.batch_execute("ROLLBACK").await {
                if conn.client.is_closed() {
                    return Err(pg_plugin_error(err));
                }
                log::warn!("ROLLBACK during pooled connection recycle failed: {err}");
            }

            // Reset the net session-state baseline to the as-opened defaults:
            // autoCommit, transactionIsolation, readOnly, and search_path.
            // RESET ALL restores every SET-able session variable (including
            // search_path, default_transaction_read_only, and
            // default_transaction_isolation) to the server/session defaults.
            // Per-attribute pristine capture can refine this later.
            if let Err(err) = conn.client.batch_execute("RESET ALL").await {
                if conn.client.is_closed() {
                    return Err(pg_plugin_error(err));
                }
                log::warn!("RESET ALL during pooled connection recycle failed: {err}");
            }

            Ok(())
        })
    }

    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
        TokioPgClientWrapper::from_pool_guard(guard)
    }

    fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
        &mut unit.client
    }
}
