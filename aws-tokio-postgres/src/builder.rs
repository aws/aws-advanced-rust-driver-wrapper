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

//! Builder for `AwsClient` — fluent configuration before connecting.
//!
//! # Example
//!
//! ```ignore
//! use aws_tokio_postgres::{AwsClient, NoTls};
//!
//! let client = AwsClient::builder("host=localhost user=postgres", NoTls)
//!     .credentials_provider(my_handler)
//!     .build()
//!     .await?;
//! ```

use crate::client::AwsClient;
use crate::connection_props::TokioPgConnectionStringParser;
use crate::dialect::TokioDriverDialect;
use aws_advanced_rust_driver_wrapper_core::{
    AwsCredentialsProviderHandler, ConnectionConfig, ConnectionProvider, CoreServicesContainer,
    PluginError, service_utility,
};
use aws_advanced_rust_driver_wrapper_core::profile::ConfigurationProfile;
use std::sync::Arc;

/// Builder for constructing an [`AwsClient`] with optional configuration.
///
/// Created via [`AwsClient::builder()`].
pub struct AwsClientBuilder<Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    conn_str: String,
    tls: Tls,
    core_services: Arc<CoreServicesContainer>,
    config: ConnectionConfig<TokioDriverDialect<Tls>>,
}

impl<Tls> AwsClientBuilder<Tls>
where
    Tls:
        tokio_postgres::tls::MakeTlsConnect<tokio_postgres::Socket> + Clone + Send + Sync + 'static,
    Tls::Stream: Send + 'static,
    Tls::TlsConnect: Send,
    <Tls::TlsConnect as tokio_postgres::tls::TlsConnect<tokio_postgres::Socket>>::Future: Send,
{
    pub(crate) fn new(conn_str: &str, tls: Tls, core_services: Arc<CoreServicesContainer>) -> Self {
        Self {
            conn_str: conn_str.to_string(),
            tls,
            core_services,
            config: ConnectionConfig::default(),
        }
    }

    /// Set a custom AWS credentials provider handler for IAM authentication.
    pub fn credentials_provider(
        mut self,
        handler: impl AwsCredentialsProviderHandler + 'static,
    ) -> Self {
        self.config.credentials_handler = Some(Box::new(handler));
        self
    }

    /// Set a configuration profile (plugin presets, property overrides).
    pub fn configuration_profile(mut self, profile: ConfigurationProfile) -> Self {
        self.config.configuration_profile = Some(profile);
        self
    }

    /// Set a custom connection provider (e.g., a connection pool).
    pub fn connection_provider(
        mut self,
        provider: Box<dyn ConnectionProvider<TokioDriverDialect<Tls>>>,
    ) -> Self {
        self.config.connection_provider = Some(provider);
        self
    }

    /// Build the `AwsClient`, establishing the initial connection.
    pub async fn build(self) -> Result<AwsClient<Tls>, PluginError> {
        let dialect = TokioDriverDialect::new(self.tls);
        let parser = TokioPgConnectionStringParser;
        let container = service_utility::create_standard_service_container(
            dialect,
            parser,
            &self.conn_str,
            self.core_services,
            self.config,
        )
        .await?;
        Ok(AwsClient { container })
    }
}
