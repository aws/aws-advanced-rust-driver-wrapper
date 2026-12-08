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

//! The builder that assembles an [`AwsSqlxPgManager`] and the deadpool pool
//! configuration into an [`AwsSqlxPgPool`].

use std::sync::Arc;
use std::time::Duration;

use aws_advanced_rust_wrapper_sqlx_postgres::{App, SqlxPgDriverDialect};
use deadpool::Runtime;
use deadpool::managed::Timeouts;

use crate::manager::{AwsSqlxPgManager, AwsSqlxPgPool};

const DEFAULT_MAX_SIZE: usize = 10;

/// Bounds recycle so a hung socket cannot block `get()` indefinitely.
const DEFAULT_RECYCLE_TIMEOUT: Duration = Duration::from_secs(5);

fn default_timeouts() -> Timeouts {
    Timeouts {
        recycle: Some(DEFAULT_RECYCLE_TIMEOUT),
        ..Timeouts::default()
    }
}

/// A builder for an [`AwsSqlxPgPool`].
pub struct AwsSqlxPgPoolConfig {
    url: String,
    app: Arc<App<SqlxPgDriverDialect>>,
    max_size: usize,
    timeouts: Timeouts,
    runtime: Runtime,
    profile_name: Option<String>,
}

impl AwsSqlxPgPoolConfig {
    /// Defaults: `max_size` 10, a 5 second recycle timeout with no wait or
    /// create timeout, the Tokio runtime, and no configuration profile.
    pub fn new(url: impl Into<String>, app: Arc<App<SqlxPgDriverDialect>>) -> Self {
        Self {
            url: url.into(),
            app,
            max_size: DEFAULT_MAX_SIZE,
            timeouts: default_timeouts(),
            runtime: Runtime::Tokio1,
            profile_name: None,
        }
    }

    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    pub fn timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// The deadpool runtime used for timeouts.
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    pub fn profile_name(mut self, profile_name: impl Into<String>) -> Self {
        self.profile_name = Some(profile_name.into());
        self
    }

    /// Build the pool. Returns a [`sqlx::Error::Configuration`] if deadpool
    /// rejects the resulting configuration.
    pub fn build(self) -> Result<AwsSqlxPgPool, sqlx::Error> {
        let manager = AwsSqlxPgManager::new(self.url, self.app, self.profile_name);

        AwsSqlxPgPool::builder(manager)
            .max_size(self.max_size)
            .timeouts(self.timeouts)
            .runtime(self.runtime)
            .build()
            .map_err(|e| sqlx::Error::Configuration(Box::new(e)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use aws_advanced_rust_wrapper_sqlx_postgres::App;
    use deadpool::managed::Timeouts;
    use rstest::rstest;

    use super::{AwsSqlxPgPoolConfig, DEFAULT_RECYCLE_TIMEOUT};
    use crate::manager::AwsSqlxPgPool;

    fn test_app() -> Arc<App<aws_advanced_rust_wrapper_sqlx_postgres::SqlxPgDriverDialect>> {
        Arc::new(App::new())
    }

    fn timeouts(wait_ms: Option<u64>, create_ms: Option<u64>, recycle_ms: Option<u64>) -> Timeouts {
        Timeouts {
            wait: wait_ms.map(Duration::from_millis),
            create: create_ms.map(Duration::from_millis),
            recycle: recycle_ms.map(Duration::from_millis),
        }
    }

    /// Building a pool opens no connection, so this needs no database.
    fn build_pool(max_size: Option<usize>, timeouts: Timeouts) -> AwsSqlxPgPool {
        let mut config =
            AwsSqlxPgPoolConfig::new("postgres://u:p@localhost/db", test_app()).timeouts(timeouts);
        if let Some(n) = max_size {
            config = config.max_size(n);
        }
        config
            .build()
            .expect("build should succeed for valid config")
    }

    #[rstest]
    #[case(None, 10)]
    #[case(Some(1), 1)]
    #[case(Some(8), 8)]
    #[case(Some(64), 64)]
    fn builder_applies_max_size(#[case] max_size: Option<usize>, #[case] expected: usize) {
        let pool = build_pool(max_size, Timeouts::default());
        assert_eq!(pool.status().max_size, expected);
    }

    #[rstest]
    #[case(timeouts(Some(100), None, None))]
    #[case(timeouts(None, Some(250), Some(500)))]
    #[case(timeouts(Some(1), Some(2), Some(3)))]
    fn builder_applies_timeouts(#[case] t: Timeouts) {
        let pool = build_pool(Some(4), t);
        let applied = pool.timeouts();
        assert_eq!(applied.wait, t.wait);
        assert_eq!(applied.create, t.create);
        assert_eq!(applied.recycle, t.recycle);
    }

    #[rstest]
    fn default_timeouts_bound_recycle_only() {
        let pool = AwsSqlxPgPoolConfig::new("postgres://u:p@localhost/db", test_app())
            .build()
            .expect("build should succeed for default config");
        let applied = pool.timeouts();
        assert_eq!(applied.wait, None);
        assert_eq!(applied.create, None);
        assert_eq!(applied.recycle, Some(DEFAULT_RECYCLE_TIMEOUT));
    }
}
