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

use aws_sqlx_mysql::{App, AwsMySqlConnection, SqlxMySqlDriverDialect};
use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};

/// A `deadpool::managed::Manager` for `AwsMySqlConnection`.
///
/// Owns everything needed to open a wrapper connection: the connection URL
/// (carrying any wrapper properties), a shared `App` service root borrowed per
/// `create`, and an optional configuration profile name. It is plain and not
/// generic — the pooled connection carries no TLS type parameter.
///
/// `Debug` is intentionally not derived: `App` does not implement `Debug`, so
/// the `Arc<App<..>>` field would block the derive.
pub struct AwsSqlxMySqlManager {
    url: String,
    app: Arc<App<SqlxMySqlDriverDialect>>,
    profile_name: Option<String>,
}

impl AwsSqlxMySqlManager {
    /// Create a manager from a connection URL, a shared `App`, and an optional
    /// configuration profile name.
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
        // Health check: route a lightweight query through the wrapper's sqlx
        // Executor so a broken or failed-over connection surfaces as an error
        // and is discarded.
        sqlx::query("SELECT 1")
            .execute(&mut *conn)
            .await
            .map_err(RecycleError::Backend)?;

        // Session reset: clear any open transaction before handing the
        // connection back out. ROLLBACK is harmless when no transaction is
        // open; MySQL has no single-statement equivalent to Postgres
        // `DISCARD ALL`, so transaction state is all that is reset here.
        sqlx::query("ROLLBACK")
            .execute(&mut *conn)
            .await
            .map_err(RecycleError::Backend)?;

        Ok(())
    }
}

/// A `deadpool`-managed pool of `AwsMySqlConnection` values.
pub type AwsSqlxMySqlPool = deadpool::managed::Pool<AwsSqlxMySqlManager>;
