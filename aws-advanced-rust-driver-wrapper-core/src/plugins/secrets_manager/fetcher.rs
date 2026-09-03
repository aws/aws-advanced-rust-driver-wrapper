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

//! Retrieval of the raw secret payload from AWS Secrets Manager.
//!
//! [`SecretFetcher`] is the seam that decouples the shared plugin core from the
//! AWS SDK, mirroring the Java plugin's injectable `secretsManagerClientFunc`.
//! Tests supply a fake fetcher so they never touch the network; production uses
//! [`AwsSdkSecretFetcher`].

use async_trait::async_trait;

use crate::PluginError;

use super::property_definitions::SecretsManagerConfig;

/// Fetches the raw secret string (the JSON payload) for a configured secret.
///
/// The returned `String` is the `SecretString` from the `GetSecretValue`
/// response; parsing into username/password happens in the shared core so it is
/// identical across fetcher implementations.
#[async_trait]
pub trait SecretFetcher: Send + Sync {
    /// Retrieve the raw secret string for the secret described by `config`.
    async fn fetch_secret_string(
        &self,
        config: &SecretsManagerConfig,
    ) -> Result<String, PluginError>;
}

/// Production [`SecretFetcher`] backed by the AWS SDK for Rust.
///
/// Builds a `SecretsManagerClient` for the configured region (and optional
/// endpoint override) using the default AWS credential chain, then calls
/// `GetSecretValue`.
#[derive(Debug, Default)]
pub struct AwsSdkSecretFetcher;

impl AwsSdkSecretFetcher {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl SecretFetcher for AwsSdkSecretFetcher {
    async fn fetch_secret_string(
        &self,
        config: &SecretsManagerConfig,
    ) -> Result<String, PluginError> {
        use aws_config::BehaviorVersion;
        use aws_sdk_secretsmanager::Client;
        use aws_sdk_secretsmanager::config::Region;

        let region = Region::new(config.key.region().to_string());

        let mut loader =
            aws_config::defaults(BehaviorVersion::latest()).region(region);
        if let Some(endpoint) = &config.endpoint {
            loader = loader.endpoint_url(endpoint.clone());
        }
        let sdk_config = loader.load().await;
        let client = Client::new(&sdk_config);

        let response = client
            .get_secret_value()
            .secret_id(config.key.secret_id())
            .send()
            .await
            .map_err(|e| {
                PluginError::configuration(format!(
                    "Failed to fetch database credentials from AWS Secrets Manager: {}",
                    aws_sdk_secretsmanager::error::DisplayErrorContext(e)
                ))
            })?;

        response.secret_string().map(str::to_string).ok_or_else(|| {
            PluginError::configuration(
                "AWS Secrets Manager response did not contain a secret string".to_string(),
            )
        })
    }
}
