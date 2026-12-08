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

//! `pooled_profile` — build a `ConfigurationProfile` backed by a shared deadpool
//! provider instance.
//!
//! The profile carries ONE shared `Arc<dyn ConnectionProvider<D>>` in its
//! effective slot, so every connection resolving the profile reuses the same
//! per-host pools.

use std::sync::Arc;

use crate::dialect::SqlxPgDriverDialect;
use aws_advanced_rust_wrapper_core::connection_provider::ConnectionProvider;
use aws_advanced_rust_wrapper_core::profile::Builder;
use aws_advanced_rust_wrapper_core::{ConfigurationProfile, Error};
use aws_advanced_rust_wrapper_deadpool_internal_pooling::{DeadpoolConnectionProvider, PoolSizing};

/// Build a configuration profile whose effective slot holds one shared deadpool
/// provider instance for `cluster_id`.
///
/// `SqlxPgDriverDialect` is a zero-field unit struct, so no TLS generic is
/// threaded through. All connections that resolve the returned profile share the
/// same provider instance, and therefore the same per-host pools. Construction
/// opens no connection.
pub fn pooled_profile(
    name: impl Into<String>,
    config: PoolSizing,
    cluster_id: impl Into<String>,
) -> Result<ConfigurationProfile<SqlxPgDriverDialect>, Error> {
    let provider: Arc<dyn ConnectionProvider<SqlxPgDriverDialect>> = Arc::new(
        DeadpoolConnectionProvider::new(SqlxPgDriverDialect, config, cluster_id),
    );

    Builder::new()
        .name(name.into())
        .with_connection_provider(provider)
        .build()
}
