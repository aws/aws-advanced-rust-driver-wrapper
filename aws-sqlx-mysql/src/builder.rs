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

//! Builder for `AwsMySqlConnection` — fluent configuration before connecting.
//!
//! # Example
//!
//! ```ignore
//! use aws_sqlx_mysql::AwsMySqlConnection;
//!
//! let conn = AwsMySqlConnection::builder("mysql://localhost/mydb")
//!     .credentials_provider(my_handler)
//!     .build()
//!     .await?;
//! ```

use crate::connection::AwsMySqlConnection;
use crate::connection_props::SqlxMySqlConnectionStringParser;
use crate::dialect::SqlxMySqlDriverDialect;
use aws_advanced_rust_driver_wrapper_core::{
    AwsCredentialsProviderHandler, ConnectionConfig, ConnectionProvider, CoreServicesContainer,
    service_utility,
};
use aws_advanced_rust_driver_wrapper_core::profile::ConfigurationProfile;
use std::sync::Arc;

/// Builder for constructing an [`AwsMySqlConnection`] with optional configuration.
///
/// Created via [`AwsMySqlConnection::builder()`].
pub struct AwsMySqlConnectionBuilder {
    url: String,
    core_services: Arc<CoreServicesContainer>,
    config: ConnectionConfig<SqlxMySqlDriverDialect>,
}

impl AwsMySqlConnectionBuilder {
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
        provider: Box<dyn ConnectionProvider<SqlxMySqlDriverDialect>>,
    ) -> Self {
        self.config.connection_provider = Some(provider);
        self
    }

    /// Build the `AwsMySqlConnection`, establishing the initial connection.
    pub async fn build(self) -> Result<AwsMySqlConnection, sqlx::Error> {
        let parser = SqlxMySqlConnectionStringParser;
        let container = service_utility::create_standard_service_container(
            SqlxMySqlDriverDialect,
            parser,
            &self.url,
            self.core_services,
            self.config,
        )
        .await
        .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?;
        Ok(AwsMySqlConnection::from_container(container))
    }
}
