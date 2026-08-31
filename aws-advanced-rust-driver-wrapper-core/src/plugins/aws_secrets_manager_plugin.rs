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

//! Stub implementation of the AWS Secrets Manager plugin.
//!
//! Full AWS Secrets Manager integration (fetching database credentials from a
//! secret and injecting them into the connection) is future work. This stub
//! subscribes to all methods and relies on the trait's default pass-through
//! implementations for `open` and `execute`.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::{db_method, plugins::connection_plugin_trait::ConnectionPlugin, properties::WrapperProperty, ConnectionStringParser, DriverDialect, HostSpec, PipelineContext, PluginError};
use crate::plugins::connection_plugin::ConnectionPlugin as ConnectionPluginEnum;
use crate::plugins::OpenFunc;

/// Default Secrets Manager credentials' expiration time, in seconds.
const DEFAULT_CREDENTIALS_EXPIRATION_SEC: &str = "870";

/// The name or the ARN of the secret to retrieve.
pub const SECRET_ID: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretId",
    None,
    "The name or the ARN of the secret to retrieve.",
);

/// The region of the secret to retrieve.
pub const REGION: WrapperProperty = WrapperProperty::new(
    "secretsManagerRegion",
    Some("us-east-1"),
    "The region of the secret to retrieve.",
);

/// The endpoint of the secret to retrieve.
pub const ENDPOINT: WrapperProperty = WrapperProperty::new(
    "secretsManagerEndpoint",
    None,
    "The endpoint of the secret to retrieve.",
);

/// The key in the JSON secret that contains the username for database connection.
pub const SECRET_USERNAME: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretUsernameProperty",
    Some("username"),
    "Set this value to be the key in the JSON secret that contains the username for database connection.",
);

/// The key in the JSON secret that contains the password for database connection.
pub const SECRET_PASSWORD: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretPasswordProperty",
    Some("password"),
    "Set this value to be the key in the JSON secret that contains the password for database connection.",
);

/// Secrets Manager credentials' expiration time in seconds.
pub const EXPIRATION_SEC: WrapperProperty = WrapperProperty::new(
    "secretsManagerExpirationTimeSec",
    Some(DEFAULT_CREDENTIALS_EXPIRATION_SEC),
    "Secrets Manager credentials' expiration time in seconds.",
);

/// Stub AWS Secrets Manager plugin.
///
/// Subscribes to all methods but performs no custom logic — delegates entirely
/// to the next plugin in the chain via the trait's default implementations.
/// Full AWS Secrets Manager credential retrieval is future work.
#[derive(Debug, PartialEq, Eq)]
pub struct AwsSecretsManagerPlugin {
    subscribed_methods: HashSet<&'static str>,
}

#[async_trait]
impl ConnectionPlugin for AwsSecretsManagerPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    async fn open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(host_spec, ctx, open_func).await
    }

    async fn force_open<D, P>(
        &self,
        _plugins: &[ConnectionPluginEnum],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        force_open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.open_internal(host_spec, ctx, force_open_func).await
    }
}

impl Default for AwsSecretsManagerPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl AwsSecretsManagerPlugin {
    pub fn new() -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::OPEN, db_method::FORCE_OPEN]),
        }
    }

    async fn open_internal<D: DriverDialect + 'static, P: ConnectionStringParser>(
        &self,
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, PluginError> {
        open_func(host_spec).await
    }
}

/// Database credentials retrieved from an AWS Secrets Manager secret.
///
/// Holds the username and password parsed from the JSON secret along with the
/// timestamp at which the cached credentials should be considered expired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Secret {
    username: String,
    password: String,
    expiration: jiff::Timestamp,
}

impl Secret {
    /// Create a new `Secret` from a username, password, and expiration timestamp.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        expiration: jiff::Timestamp,
    ) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            expiration,
        }
    }

    /// The username for the database connection.
    pub fn username(&self) -> &str {
        &self.username
    }

    /// The password for the database connection.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// The timestamp at which these cached credentials expire.
    pub fn expiration(&self) -> jiff::Timestamp {
        self.expiration
    }
}
