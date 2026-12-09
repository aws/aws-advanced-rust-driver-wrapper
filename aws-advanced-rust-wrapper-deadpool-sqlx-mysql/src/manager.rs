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

//! The deadpool manager for `AwsMySqlConnection` and the pool type alias.

use std::sync::Arc;

use aws_advanced_rust_wrapper_sqlx_mysql::{App, AwsMySqlConnection, SqlxMySqlDriverDialect};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};

/// A `deadpool::managed::Manager` for `AwsMySqlConnection`.
///
/// Recycle runs `ROLLBACK`; any error discards the connection. Session state,
/// including autocommit, carries over to the next checkout. Recycle runs
/// through the plugin chain and can trigger a failover, so keep a recycle
/// timeout set.
pub struct AwsSqlxMySqlManager {
    url: String,
    app: Arc<App<SqlxMySqlDriverDialect>>,
    profile_name: Option<String>,
}

impl AwsSqlxMySqlManager {
    /// Create a manager. `profile_name` selects a configuration profile; `None`
    /// uses the default configuration.
    pub fn new(
        url: String,
        app: Arc<App<SqlxMySqlDriverDialect>>,
        profile_name: Option<String>,
    ) -> Self {
        Self {
            url,
            app,
            profile_name,
        }
    }
}

impl Manager for AwsSqlxMySqlManager {
    type Type = AwsMySqlConnection;
    type Error = sqlx::Error;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        match &self.profile_name {
            None => AwsMySqlConnection::connect(&self.app, &self.url).await,
            Some(profile_name) => {
                AwsMySqlConnection::connect_with_profile(&self.app, &self.url, profile_name).await
            }
        }
    }

    async fn recycle(
        &self,
        conn: &mut Self::Type,
        _metrics: &Metrics,
    ) -> RecycleResult<Self::Error> {
        // Unconditional: tracking misses transactions opened after an untracked
        // `SET SESSION autocommit = 0`, and MySQL accepts a bare ROLLBACK
        // silently. The round trip doubles as the health check.
        sqlx::query("ROLLBACK")
            .execute(&mut *conn)
            .await
            .map(drop)
            .map_err(|err| {
                log::warn!("ROLLBACK during pool recycle failed, discarding connection: {err}");
                RecycleError::Backend(err)
            })
    }
}

/// A `deadpool`-managed pool of `AwsMySqlConnection` values.
pub type AwsSqlxMySqlPool = deadpool::managed::Pool<AwsSqlxMySqlManager>;
