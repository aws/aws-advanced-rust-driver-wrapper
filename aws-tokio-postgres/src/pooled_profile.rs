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

use crate::dialect::TokioDriverDialect;
use aws_advanced_rust_driver_wrapper_core::connection_provider::ConnectionProvider;
use aws_advanced_rust_driver_wrapper_core::profile::Builder;
use aws_advanced_rust_driver_wrapper_core::{ConfigurationProfile, PluginError};
use aws_deadpool::{DeadpoolConnectionProvider, PoolSizing};
use tokio_postgres::Socket;

/// Build a configuration profile whose effective slot holds one shared deadpool
/// provider instance for `cluster_id`.
///
/// `tls` is required to construct the `TokioDriverDialect<Tls>` the provider uses
/// to open raw pooled connections. All connections that resolve the returned
/// profile share the same provider instance, and therefore the same per-host
/// pools.
pub fn pooled_profile<Tls>(
    name: impl Into<String>,
    config: PoolSizing,
    cluster_id: impl Into<String>,
    tls: Tls,
) -> Result<ConfigurationProfile<TokioDriverDialect<Tls>>, PluginError>
where
    Tls: tokio_postgres::tls::MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<Socket>>::Future: Send,
{
    let dialect = TokioDriverDialect::new(tls);
    let provider: Arc<dyn ConnectionProvider<TokioDriverDialect<Tls>>> =
        Arc::new(DeadpoolConnectionProvider::new(dialect, config, cluster_id));

    Builder::new()
        .name(name.into())
        .with_connection_provider(provider)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::App;
    use tokio_postgres::NoTls;

    // Shared-instance sharing: resolving one `pooled_profile` twice yields
    // Arc-clones of the SAME provider instance, so both share the per-host pools.
    // Constructing the profile/provider and resolving it opens no connection, so
    // no live DB is needed.
    // Validates: Requirements 2.2, 2.3
    #[test]
    fn resolving_pooled_profile_twice_shares_one_provider_instance() {
        let profile = pooled_profile("pooled", PoolSizing::default(), "cluster-1", NoTls).unwrap();

        let mut app: App<TokioDriverDialect<NoTls>> = App::new();
        app.add_or_replace_profile(profile);

        // Resolve the same profile twice and pull the effective-slot handle each time.
        let first = app
            .resolve_profile(Some("pooled"))
            .unwrap()
            .unwrap()
            .connection_provider()
            .expect("effective slot present");
        let second = app
            .profile("pooled")
            .unwrap()
            .connection_provider()
            .expect("effective slot present");

        // Both handles must point at the same provider instance.
        assert!(Arc::ptr_eq(&first, &second));
    }
}
