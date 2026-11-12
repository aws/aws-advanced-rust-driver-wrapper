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

//! Pooled-connection seam for sqlx-mysql.
//!
//! sqlx has no Client/Connection split, so the poolable unit is the raw
//! `MySqlConnection` itself: it drives itself and needs no background task. This
//! makes the unit, the inner connection, and the guard's projected type all the
//! same `MySqlConnection`. `PooledDialect` for `SqlxMySqlDriverDialect` opens raw
//! connections (`create_pooled`), prepares them for reuse (`recycle_pooled`),
//! projects the unit to its inner connection (`pooled_inner_mut`), and builds
//! the pooled wrapper variant (`wrap_pooled`).

use crate::client_wrapper::SqlxMySqlConnectionWrapper;
use crate::connection_props::SqlxMySqlConnectionStringParser;
use crate::dialect::SqlxMySqlDriverDialect;
use crate::query_executor::sqlx_driver_error;
use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::{
    CreatePooledFuture, PluginError, PooledConn, PooledDialect, Properties, RecyclePooledFuture,
    WrapperInner, property_definition,
};
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx::{ConnectOptions, Connection, Executor};

impl PooledDialect for SqlxMySqlDriverDialect {
    // The unit IS the inner connection: sqlx connections self-drive, so there is
    // nothing extra to own.
    type Pooled = MySqlConnection;

    fn create_pooled<'a>(&'a self, props: &'a Properties) -> CreatePooledFuture<'a, Self::Pooled> {
        // Build the connection string exactly like create_client_wrapper, then
        // open a raw connection directly (no plugin chain, no provider).
        let host = property_definition::HOST
            .get_string(props)
            .unwrap_or("localhost");
        let port = property_definition::PORT.get_i64(props).unwrap_or(3306) as u16;
        let url = SqlxMySqlConnectionStringParser.build_url(props, host, port);
        let enable_cleartext = property_definition::ALLOWS_CLEARTEXT_PASSWORD.get_bool(props);
        Box::pin(async move {
            // IAM authentication sends the token as a cleartext password, which
            // requires the `mysql_clear_password` plugin.
            let conn = if enable_cleartext {
                let options = url
                    .parse::<MySqlConnectOptions>()
                    .map_err(sqlx_driver_error)?
                    .enable_cleartext_plugin(true);
                options.connect().await
            } else {
                MySqlConnection::connect(&url).await
            };
            conn.map_err(|e| PluginError::from(sqlx_driver_error(e)))
        })
    }

    fn recycle_pooled(conn: &mut Self::Pooled) -> RecyclePooledFuture<'_> {
        Box::pin(async move {
            // Liveness check first: a closed connection is discarded.
            if conn.ping().await.is_err() {
                return Err(PluginError::configuration("pooled connection is closed"));
            }

            // Roll back any active transaction (a no-op when none is active).
            // This must succeed before the autocommit reset: switching
            // autocommit from 0 to 1 implicitly commits an open transaction, so
            // a failed rollback discards the connection instead of continuing.
            if let Err(err) = conn.execute("ROLLBACK").await {
                log::warn!("ROLLBACK during pooled connection recycle failed: {err}");
                return Err(PluginError::configuration(
                    "pooled connection rollback failed",
                ));
            }

            // Restore autocommit: each checkout builds a wrapper that assumes
            // autocommit is on, so a stale `autocommit = 0` would desync the
            // wrapper's transaction tracking. Discard the connection if this
            // fails. Other session settings changed with raw SQL (`SET ...`)
            // are owned by the application and persist across checkouts.
            if let Err(err) = conn.execute("SET autocommit = 1").await {
                log::warn!("autocommit reset during pooled connection recycle failed: {err}");
                return Err(PluginError::configuration(
                    "pooled connection autocommit reset failed",
                ));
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
        // The unit IS the inner MySqlConnection.
        unit
    }

    fn wrap_pooled(guard: Box<dyn PooledConn<WrapperInner<Self>>>) -> Self::Wrapper {
        SqlxMySqlConnectionWrapper::from_pool_guard(guard)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A fake pool guard used only to build the `Pooled` variant offline. Its
    // `inner_mut` is never called by these shape tests.
    struct FakeGuard;

    impl PooledConn<MySqlConnection> for FakeGuard {
        fn inner_mut(&mut self) -> &mut MySqlConnection {
            unimplemented!("offline shape tests never dereference the pooled guard")
        }
    }

    #[test]
    fn wrap_pooled_builds_the_pooled_variant() {
        let boxed: Box<dyn PooledConn<MySqlConnection>> = Box::new(FakeGuard);
        let wrapper = SqlxMySqlDriverDialect::wrap_pooled(boxed);

        // The Debug output identifies the Pooled variant without dereferencing
        // the guard.
        let repr = format!("{wrapper:?}");
        assert!(repr.contains("SqlxMySqlConnectionWrapper::Pooled"));
    }

    // `pooled_inner_mut(unit)` is the identity projection: it returns the unit
    // itself (the unit IS the inner `MySqlConnection`). Because a live
    // `MySqlConnection` cannot be constructed offline and the projection is typed
    // to `&mut MySqlConnection`, its aliasing behavior is exercised offline by
    // the guard-level Property 1 test in `client_wrapper.rs`.
}
