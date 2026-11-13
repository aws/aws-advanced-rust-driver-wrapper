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

//! The deadpool manager for `AwsPgConnection` and the pool type alias.

use std::sync::Arc;

use aws_sqlx_postgres::{App, AwsPgConnection, SqlxPgDriverDialect};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};
use sqlx::Executor;

/// A `deadpool::managed::Manager` for `AwsPgConnection`.
///
/// Owns everything needed to open a wrapper connection: the connection URL
/// (carrying any wrapper properties), a shared `App` service root borrowed per
/// `create`, and an optional configuration profile name. It is plain and not
/// generic; the pooled connection carries no TLS type parameter.
///
/// `Debug` is intentionally not derived: `App` does not implement `Debug`, so
/// the `Arc<App<..>>` field would block the derive.
pub struct AwsSqlxPgManager {
    url: String,
    app: Arc<App<SqlxPgDriverDialect>>,
    profile_name: Option<String>,
}

impl AwsSqlxPgManager {
    /// Create a manager from a connection URL, a shared `App`, and an optional
    /// configuration profile name.
    pub fn new(
        url: String,
        app: Arc<App<SqlxPgDriverDialect>>,
        profile_name: Option<String>,
    ) -> Self {
        Self {
            url,
            app,
            profile_name,
        }
    }
}

impl Manager for AwsSqlxPgManager {
    type Type = AwsPgConnection;
    type Error = sqlx::Error;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        match &self.profile_name {
            None => AwsPgConnection::connect(&self.app, &self.url).await,
            Some(profile_name) => {
                AwsPgConnection::connect_with_profile(&self.app, &self.url, profile_name).await
            }
        }
    }

    async fn recycle(
        &self,
        conn: &mut Self::Type,
        _metrics: &Metrics,
    ) -> RecycleResult<Self::Error> {
        // End a transaction the previous borrower left open, or run a plain
        // health check when none is tracked: Postgres answers a bare ROLLBACK
        // with a warning that sqlx logs on every checkout. ROLLBACK runs instead
        // of the health check, not after it, because a transaction aborted by a
        // failed statement rejects every other statement until it is rolled
        // back. Either round trip proves the connection is alive; any error
        // (including a failover) discards it.
        //
        // Session settings changed with raw SQL (`SET ...`) are owned by the
        // application and persist across checkouts.
        // TODO: restore wrapper-tracked session state (read-only, isolation,
        // schema) once the session state service applies it to the server.
        let sql = if conn.in_transaction() {
            "ROLLBACK"
        } else {
            "SELECT 1"
        };
        (&mut *conn).execute(sql).await.map(drop).map_err(|err| {
            log::warn!("{sql} during pool recycle failed, discarding connection: {err}");
            RecycleError::Backend(err)
        })
    }
}

/// A `deadpool`-managed pool of `AwsPgConnection` values.
pub type AwsSqlxPgPool = deadpool::managed::Pool<AwsSqlxPgManager>;
