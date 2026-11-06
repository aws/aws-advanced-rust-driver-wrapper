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

//! The builder that assembles an [`AwsSqlxMySqlManager`] and the deadpool pool
//! configuration into an [`AwsSqlxMySqlPool`].

use std::sync::Arc;
use std::time::Duration;

use aws_sqlx_mysql::{App, SqlxMySqlDriverDialect};
use deadpool::Runtime;
use deadpool::managed::Timeouts;

use crate::manager::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};

/// The default maximum pool size when the caller does not set one.
const DEFAULT_MAX_SIZE: usize = 10;

/// The default bound on recycling a connection at checkout, so a hung socket
/// cannot block `get()` indefinitely. A recycle that times out discards the
/// connection.
const DEFAULT_RECYCLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeouts: no wait or create bound (deadpool's defaults) and a
/// bounded recycle.
fn default_timeouts() -> Timeouts {
    Timeouts {
        recycle: Some(DEFAULT_RECYCLE_TIMEOUT),
        ..Timeouts::default()
    }
}

/// A builder for an [`AwsSqlxMySqlPool`].
///
/// Requires a wrapper connection URL and a shared [`App`]. Pool size, timeouts,
/// deadpool runtime, and an optional configuration profile have sensible
/// defaults and can be overridden with the fluent setters before calling
/// [`build`](Self::build). It is plain and not generic; the pooled connection
/// carries no TLS type parameter, so there is no TLS connector input.
pub struct AwsSqlxMySqlPoolConfig {
    url: String,
    app: Arc<App<SqlxMySqlDriverDialect>>,
    max_size: usize,
    timeouts: Timeouts,
    runtime: Runtime,
    profile_name: Option<String>,
}

impl AwsSqlxMySqlPoolConfig {
    /// Start a configuration from the required inputs: the wrapper connection
    /// URL and the shared [`App`]. All other settings take their defaults
    /// (`max_size` 10, a 5 second recycle timeout with no wait or create
    /// timeout, the Tokio runtime, and no configuration profile).
    pub fn new(url: impl Into<String>, app: Arc<App<SqlxMySqlDriverDialect>>) -> Self {
        Self {
            url: url.into(),
            app,
            max_size: DEFAULT_MAX_SIZE,
            timeouts: default_timeouts(),
            runtime: Runtime::Tokio1,
            profile_name: None,
        }
    }

    /// Set the maximum number of connections the pool will hold.
    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    /// Set the wait, create, and recycle timeouts.
    pub fn timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Set the deadpool runtime used for timeout support.
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    /// Open pooled connections against the named configuration profile.
    /// Leaving this unset uses the default configuration.
    pub fn profile_name(mut self, profile_name: impl Into<String>) -> Self {
        self.profile_name = Some(profile_name.into());
        self
    }

    /// Build the pool. Returns a [`sqlx::Error::Configuration`] if deadpool
    /// rejects the resulting configuration.
    pub fn build(self) -> Result<AwsSqlxMySqlPool, sqlx::Error> {
        let manager = AwsSqlxMySqlManager::new(self.url, self.app, self.profile_name);

        AwsSqlxMySqlPool::builder(manager)
            .max_size(self.max_size)
            .timeouts(self.timeouts)
            .runtime(self.runtime)
            .build()
            .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use aws_sqlx_mysql::App;
    use deadpool::managed::Timeouts;
    use proptest::prelude::*;
    use rstest::rstest;

    use super::{AwsSqlxMySqlPoolConfig, DEFAULT_MAX_SIZE};
    use crate::manager::AwsSqlxMySqlPool;

    /// Build a shared `App` offline. `App::new` performs no I/O and opens no
    /// connection, so it is safe to use in the offline suite.
    fn test_app() -> Arc<App<aws_sqlx_mysql::SqlxMySqlDriverDialect>> {
        Arc::new(App::new())
    }

    fn timeouts(wait_ms: Option<u64>, create_ms: Option<u64>, recycle_ms: Option<u64>) -> Timeouts {
        Timeouts {
            wait: wait_ms.map(Duration::from_millis),
            create: create_ms.map(Duration::from_millis),
            recycle: recycle_ms.map(Duration::from_millis),
        }
    }

    /// Build a pool from an optional `max_size` and the given timeouts. Building
    /// a pool opens no connection, so this stays offline.
    fn build_pool(max_size: Option<usize>, timeouts: Timeouts) -> AwsSqlxMySqlPool {
        let mut config =
            AwsSqlxMySqlPoolConfig::new("mysql://u:p@localhost/db", test_app()).timeouts(timeouts);
        if let Some(n) = max_size {
            config = config.max_size(n);
        }
        config
            .build()
            .expect("build should succeed for valid config")
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: external-pooling-sqlx-mysql, Property 5: The built pool reflects the configured size and timeouts
        #[test]
        fn built_pool_reflects_size_and_timeouts(
            max_size in proptest::option::of(1usize..=1024),
            wait in proptest::option::of(0u64..=10_000),
            create in proptest::option::of(0u64..=10_000),
            recycle in proptest::option::of(0u64..=10_000),
        ) {
            let t = timeouts(wait, create, recycle);
            let pool = build_pool(max_size, t);

            let expected_size = max_size.unwrap_or(DEFAULT_MAX_SIZE);
            prop_assert_eq!(pool.status().max_size, expected_size);

            let applied = pool.timeouts();
            prop_assert_eq!(applied.wait, t.wait);
            prop_assert_eq!(applied.create, t.create);
            prop_assert_eq!(applied.recycle, t.recycle);
        }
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

    #[test]
    fn default_timeouts_bound_recycle_only() {
        let pool = AwsSqlxMySqlPoolConfig::new("mysql://u:p@localhost/db", test_app())
            .build()
            .expect("build should succeed for default config");
        let applied = pool.timeouts();
        assert_eq!(applied.wait, None);
        assert_eq!(applied.create, None);
        assert_eq!(applied.recycle, Some(super::DEFAULT_RECYCLE_TIMEOUT));
    }
}
