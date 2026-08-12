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

//! Builder for `AwsPgConnection` — fluent configuration before connecting.
//!
//! # Example
//!
//! ```ignore
//! use aws_sqlx_postgres::AwsPgConnection;
//!
//! let conn = AwsPgConnection::builder("postgres://localhost/mydb")
//!     .credentials_provider(my_handler)
//!     .build()
//!     .await?;
//! ```

use crate::connection::AwsPgConnection;
use crate::connection_props::SqlxPgConnectionStringParser;
use crate::dialect::SqlxPgDriverDialect;
use aws_advanced_rust_driver_wrapper_core::{
    AwsCredentialsProviderHandler, ConnectionConfig, ConnectionProvider, CoreServicesContainer,
    service_utility,
};
use aws_advanced_rust_driver_wrapper_core::profile::ConfigurationProfile;
use std::sync::Arc;

/// Builder for constructing an [`AwsPgConnection`] with optional configuration.
///
/// Created via [`AwsPgConnection::builder()`].
pub struct AwsPgConnectionBuilder {
    url: String,
    core_services: Arc<CoreServicesContainer>,
    config: ConnectionConfig<SqlxPgDriverDialect>,
}

impl AwsPgConnectionBuilder {
    pub(crate) fn new(url: &str, core_services: Arc<CoreServicesContainer>) -> Self {
        Self {
            url: url.to_string(),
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
        provider: Box<dyn ConnectionProvider<SqlxPgDriverDialect>>,
    ) -> Self {
        self.config.connection_provider = Some(provider);
        self
    }

    /// Build the `AwsPgConnection`, establishing the initial connection.
    pub async fn build(self) -> Result<AwsPgConnection, sqlx::Error> {
        let parser = SqlxPgConnectionStringParser;
        let container = service_utility::create_standard_service_container(
            SqlxPgDriverDialect,
            parser,
            &self.url,
            self.core_services,
            self.config,
        )
        .await
        .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;
        Ok(AwsPgConnection::from_container(container))
    }
}
