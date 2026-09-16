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

//! Connection provider resolution.
//!
//! [`ConnectionProviderManager`] decides which [`ConnectionProvider`] to use for
//! a connection and opens it: the configured non-default provider when present
//! and it accepts the URL, otherwise the default (driver-backed) provider.
//!
//! The manager owns only the optional non-default provider (e.g. an internal
//! connection pool), which does not borrow the driver dialect and so can be
//! stored for the life of the connection. The default `DriverConnectionProvider`
//! borrows the dialect, so it is constructed transiently at connect time — the
//! manager receives the dialect by reference on each call.

use std::sync::Arc;

use crate::connection_provider::{ConnectionProvider, DriverConnectionProvider};
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::properties::Properties;

/// Owns the optional non-default connection provider and resolves which provider
/// to use when opening a connection.
pub struct ConnectionProviderManager<D> {
    /// Optional non-default connection provider (e.g. an internal connection pool).
    ///
    /// A shared `Arc` so a pooling provider retains its per-host pools across the
    /// many logical connections that resolve the same App/profile.
    connection_provider: Option<Arc<dyn ConnectionProvider<D>>>,
}

impl<D: DriverDialect> Default for ConnectionProviderManager<D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<D: DriverDialect> ConnectionProviderManager<D> {
    /// Create a manager with no non-default provider. All connections use the
    /// default `DriverConnectionProvider`.
    pub fn new() -> Self {
        Self {
            connection_provider: None,
        }
    }

    /// Create a manager with a non-default provider (e.g. a connection pool).
    ///
    /// Takes a shared `Arc` so all connections resolving the same provider share
    /// its pools.
    pub fn with_connection_provider(connection_provider: Arc<dyn ConnectionProvider<D>>) -> Self {
        Self {
            connection_provider: Some(connection_provider),
        }
    }

    /// Open a connection to `host_spec`, resolving the provider.
    pub async fn connect(
        &self,
        dialect: &D,
        protocol: &str,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Result<D::Wrapper, PluginError> {
        if let Some(provider) = &self.connection_provider
            && provider.accepts_url(protocol, host_spec, props)
        {
            return provider.connect(host_spec, props).await;
        }
        DriverConnectionProvider::new(dialect)
            .connect(host_spec, props)
            .await
    }

    /// Open a connection using the default `DriverConnectionProvider` only,
    /// bypassing any configured non-default provider.
    pub async fn force_connect(
        &self,
        dialect: &D,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Result<D::Wrapper, PluginError> {
        DriverConnectionProvider::new(dialect)
            .connect(host_spec, props)
            .await
    }

    /// Whether a non-default connection provider is configured.
    pub fn has_connection_provider(&self) -> bool {
        self.connection_provider.is_some()
    }
}
