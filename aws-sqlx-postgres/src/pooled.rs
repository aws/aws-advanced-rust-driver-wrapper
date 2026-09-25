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

//! Pooled-connection seam for sqlx-postgres.
//!
//! sqlx has no Client/Connection split, so the poolable unit is the raw
//! `PgConnection` itself: it drives itself and needs no background task. This
//! makes the unit, the inner connection, and the guard's projected type all the
//! same `PgConnection`. `PooledDialect` for `SqlxPgDriverDialect` opens raw
//! connections (`create_pooled`), prepares them for reuse (`recycle_pooled`),
//! projects the unit to its inner connection (`pooled_inner_mut`), and builds
//! the pooled wrapper variant (`wrap_pooled`).

use crate::client_wrapper::SqlxPgConnectionWrapper;
use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxPgDriverDialect;
use crate::query_executor::sqlx_driver_error;
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::{
    CreatePooledFuture, PluginError, PooledConn, PooledDialect, Properties, RecyclePooledFuture,
    WrapperInner, property_definition,
};
use sqlx::postgres::PgConnection;
use sqlx::{Connection, Executor};

impl PooledDialect for SqlxPgDriverDialect {
    // The unit IS the inner connection: sqlx connections self-drive, so there is
    // nothing extra to own.
    type Pooled = PgConnection;

    fn create_pooled<'a>(&'a self, props: &'a Properties) -> CreatePooledFuture<'a, Self::Pooled> {
        // Build the connection string exactly like create_client_wrapper, then
        // open a raw connection directly (no plugin chain, no provider).
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(5432) as u16;
        let url = SqlxPgConnectionStringParser.build_url(props, host, port);
        Box::pin(async move {
            PgConnection::connect(&url)
                .await
                .map_err(|e| PluginError::from(sqlx_driver_error(e)))
        })
    }

    fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
        Box::pin(async move {
            // Liveness check first: a closed connection is discarded.
            if conn.ping().await.is_err() {
                return Err(PluginError::configuration("pooled connection is closed"));
            }

            // Roll back any active transaction. Harmless when none is active, so
            // an error here is logged and reset continues. The liveness check
            // below discards the connection if it died.
            if let Err(err) = conn.execute("ROLLBACK").await {
                log::warn!("ROLLBACK during pooled connection recycle failed: {err}");
            }

            // Reset session state to the as-opened baseline. RESET ALL restores
            // every SET-able session variable to the server/session defaults.
            if let Err(err) = conn.execute("RESET ALL").await {
                log::warn!("RESET ALL during pooled connection recycle failed: {err}");
            }

            // Re-check liveness after the resets; discard if it died.
            if conn.ping().await.is_err() {
                return Err(PluginError::configuration(
                    "pooled connection died during reset",
                ));
            }

            Ok(())
        })
    }

    fn pooled_inner_mut(unit: &mut Self::Pooled) -> &mut WrapperInner<Self> {
        // The unit IS the inner PgConnection.
        unit
    }

    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
        SqlxPgConnectionWrapper::from_pool_guard(guard)
    }
}
