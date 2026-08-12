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

//! Connection configuration — aggregates optional settings passed through
//! the driver-crate builders into `create_standard_service_container`.
//!
//! This struct lives in core so all driver crates share a single definition.
//! New optional configuration fields are added here without changing function
//! signatures across the codebase.

use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_provider::ConnectionProvider;
use crate::driver_dialect::DriverDialect;
use crate::profile::ConfigurationProfile;

/// Aggregated connection configuration passed to `create_standard_service_container`.
///
/// All fields are optional — sensible defaults are used when absent.
/// Driver-crate builders assemble this struct from their fluent API.
pub struct ConnectionConfig<D: DriverDialect> {
    /// Optional configuration profile (plugin presets, property overrides).
    pub configuration_profile: Option<ConfigurationProfile>,

    /// Optional non-default connection provider (e.g., a connection pool).
    pub connection_provider: Option<Box<dyn ConnectionProvider<D>>>,

    /// Optional custom AWS credentials provider handler.
    /// When `None`, the default AWS credential chain is used.
    pub credentials_handler: Option<Box<dyn AwsCredentialsProviderHandler>>,
}

impl<D: DriverDialect> ConnectionConfig<D> {
    /// Create an empty configuration (all defaults).
    pub fn new() -> Self {
        Self {
            configuration_profile: None,
            connection_provider: None,
            credentials_handler: None,
        }
    }

    /// Set the configuration profile.
    pub fn with_configuration_profile(mut self, profile: ConfigurationProfile) -> Self {
        self.configuration_profile = Some(profile);
        self
    }

    /// Set a custom connection provider.
    pub fn with_connection_provider(mut self, provider: Box<dyn ConnectionProvider<D>>) -> Self {
        self.connection_provider = Some(provider);
        self
    }

    /// Set a custom AWS credentials provider handler.
    pub fn with_credentials_handler(
        mut self,
        handler: impl AwsCredentialsProviderHandler + 'static,
    ) -> Self {
        self.credentials_handler = Some(Box::new(handler));
        self
    }
}

impl<D: DriverDialect> Default for ConnectionConfig<D> {
    fn default() -> Self {
        Self::new()
    }
}
