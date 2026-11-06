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
/// generic; the pooled connection carries no TLS type parameter.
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

        // End any transaction left open by the previous borrower. ROLLBACK is
        // harmless when no transaction is open, and it must run before the
        // autocommit reset, which would otherwise commit the open work.
        sqlx::query("ROLLBACK")
            .execute(&mut *conn)
            .await
            .map_err(RecycleError::Backend)?;

        // Restore autocommit, which the wrapper tracks and expects to be on
        // for the next borrower. Other session settings changed with raw SQL
        // (`SET ...`) are owned by the application and persist across
        // checkouts.
        // TODO: restore other wrapper-tracked session state (read-only,
        // isolation, schema) once the session state service applies it to
        // the server.
        sqlx::query("SET autocommit = 1")
            .execute(&mut *conn)
            .await
            .map_err(RecycleError::Backend)?;

        Ok(())
    }
}

/// A `deadpool`-managed pool of `AwsMySqlConnection` values.
pub type AwsSqlxMySqlPool = deadpool::managed::Pool<AwsSqlxMySqlManager>;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use deadpool::managed::{Manager, Metrics, Pool, PoolError, RecycleResult, Timeouts};

    /// A minimal deadpool manager that hands out unit objects and never fails.
    /// It exercises deadpool's own slot and wait-queue behavior without any
    /// real connection. `created` counts how many times `create` ran so object
    /// reuse can be asserted. This is deliberately not `AwsSqlxMySqlManager` and
    /// opens no `AwsMySqlConnection`.
    #[derive(Debug)]
    struct DummyManager {
        created: Arc<AtomicUsize>,
    }

    impl Manager for DummyManager {
        type Type = ();
        type Error = std::convert::Infallible;

        async fn create(&self) -> Result<(), Self::Error> {
            self.created.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn recycle(&self, _obj: &mut (), _metrics: &Metrics) -> RecycleResult<Self::Error> {
            Ok(())
        }
    }

    fn dummy_pool(
        max_size: usize,
        wait: Option<Duration>,
        created: Arc<AtomicUsize>,
    ) -> Pool<DummyManager> {
        Pool::builder(DummyManager { created })
            .max_size(max_size)
            .timeouts(Timeouts {
                wait,
                ..Timeouts::default()
            })
            .runtime(deadpool::Runtime::Tokio1)
            .build()
            .expect("dummy pool builds")
    }

    #[tokio::test]
    async fn get_times_out_when_pool_is_exhausted() {
        let created = Arc::new(AtomicUsize::new(0));
        // A short wait timeout so the exhausted checkout fails fast.
        let pool = dummy_pool(1, Some(Duration::from_millis(50)), Arc::clone(&created));

        // Hold the single slot for the whole test.
        let _held = pool.get().await.expect("first checkout succeeds");

        // A second checkout must time out because the pool is exhausted.
        let result = pool.get().await;
        assert!(
            matches!(result, Err(PoolError::Timeout(_))),
            "expected a timeout error, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn connection_is_returned_on_drop_and_reused() {
        let created = Arc::new(AtomicUsize::new(0));
        let pool = dummy_pool(1, None, Arc::clone(&created));

        {
            let _obj = pool.get().await.expect("first checkout");
        } // dropped here, returned to the pool

        let _obj = pool.get().await.expect("second checkout");

        assert_eq!(
            created.load(Ordering::SeqCst),
            1,
            "the object should be reused, so create runs exactly once"
        );
    }
}
