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

use aws_advanced_rust_wrapper_sqlx_postgres::{App, AwsPgConnection, SqlxPgDriverDialect};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};
use sqlx::Executor;

/// A `deadpool::managed::Manager` for `AwsPgConnection`.
///
/// Recycle runs `ROLLBACK` if a transaction may be open and `SELECT 1`
/// otherwise; any error discards the connection. Recycle runs through the
/// plugin chain and can trigger a failover, so keep a recycle timeout set.
pub struct AwsSqlxPgManager {
    url: String,
    app: Arc<App<SqlxPgDriverDialect>>,
    profile_name: Option<String>,
}

impl AwsSqlxPgManager {
    /// Create a manager. `profile_name` selects a configuration profile; `None`
    /// uses the default configuration.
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
        // ROLLBACK replaces the health check rather than following it: an
        // aborted transaction rejects every other statement until rolled back.
        // SELECT 1 is used otherwise because Postgres warns on a bare ROLLBACK.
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
