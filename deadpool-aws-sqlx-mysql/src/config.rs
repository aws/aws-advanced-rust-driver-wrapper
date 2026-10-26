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

use aws_sqlx_mysql::{App, SqlxMySqlDriverDialect};
use deadpool::Runtime;
use deadpool::managed::Timeouts;

use crate::manager::{AwsSqlxMySqlManager, AwsSqlxMySqlPool};

/// The default maximum pool size when the caller does not set one.
const DEFAULT_MAX_SIZE: usize = 10;

/// A builder for an [`AwsSqlxMySqlPool`].
///
/// Requires a wrapper connection URL and a shared [`App`]. Pool size, timeouts,
/// deadpool runtime, and an optional configuration profile have sensible
/// defaults and can be overridden with the fluent setters before calling
/// [`build`](Self::build). It is plain and not generic — the pooled connection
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
    /// (`max_size` 10, default timeouts, the Tokio runtime, and no
    /// configuration profile).
    pub fn new(url: impl Into<String>, app: Arc<App<SqlxMySqlDriverDialect>>) -> Self {
        Self {
            url: url.into(),
            app,
            max_size: DEFAULT_MAX_SIZE,
            timeouts: Timeouts::default(),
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
