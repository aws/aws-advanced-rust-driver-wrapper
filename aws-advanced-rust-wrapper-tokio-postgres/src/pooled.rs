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
//! `JoinHandle`, and aborts that task on drop so the socket closes with the unit.
//! `PooledDialect` for `TokioDriverDialect` opens raw connections (`create_pooled`),
//! prepares them for reuse (`recycle_pooled`), and builds the pooled wrapper
//! variant (`wrap_pooled`). This crate depends on no pool library.

use crate::client_wrapper::TokioPgClientWrapper;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use crate::query_executor::{log_connection_end, pg_wrapper_error};
use aws_advanced_rust_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_wrapper_core::{
    CreatePooledFuture, Error, PooledConn, PooledDialect, Properties, RecyclePooledFuture,
    WrapperInner, property_definition,
};
use tokio::task::JoinHandle;
use tokio_postgres::Socket;

/// Self-contained poolable unit: owns the Client and the spawned Connection task.
pub struct TokioPooledConn {
    pub(crate) client: tokio_postgres::Client,
    // The connection-driver task. Dropping a JoinHandle only detaches the task,
    // so `Drop` aborts it to close the socket.
    pub(crate) conn_handle: JoinHandle<()>,
}

impl Drop for TokioPooledConn {
    fn drop(&mut self) {
        self.conn_handle.abort();
    }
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
                .map_err(pg_wrapper_error)?;
            let conn_handle = tokio::spawn(async move {
                log_connection_end(connection.await);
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
                return Err(Error::configuration("pooled connection is closed"));
            }

            // Roll back any active transaction. With none active Postgres emits
            // a warning, not an error, so a failure means the transaction state
            // is unknown and the connection is discarded.
            conn.client.batch_execute("ROLLBACK").await.map_err(|err| {
                log::warn!("ROLLBACK during pooled connection recycle failed: {err}");
                pg_wrapper_error(err)
            })
        })
    }

    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
        TokioPgClientWrapper::from_pool_guard(guard)
    }

    fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
        &mut unit.client
    }
}
