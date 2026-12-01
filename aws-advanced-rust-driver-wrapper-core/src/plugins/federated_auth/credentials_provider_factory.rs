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

//! Exchanging a SAML assertion for temporary AWS credentials.

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_sts::config::Region;
use aws_sdk_sts::error::SdkError;
use std::time::SystemTime;

use crate::errors::plugin_error::PluginError;
use crate::plugins::federated_auth::base_saml_auth_plugin::{IAM_IDP_ARN, IAM_ROLE_ARN};
use crate::plugins::iam::properties::IAM_REGION;
use crate::properties::Properties;

/// Resolves the AWS credentials a plugin uses to generate an authentication token.
#[async_trait]
pub(crate) trait CredentialsProviderFactory: Send + Sync {
    /// With `region` absent, STS uses the SDK default region chain. That happens
    /// when the credentials are needed to look up a global database's region.
    async fn get_aws_credentials_provider(
        &self,
        region: Option<&str>,
        props: &Properties,
    ) -> Result<SharedCredentialsProvider, PluginError>;

    fn cache_key_segments<'a>(&self, props: &'a Properties) -> Vec<Option<&'a str>>;
}

/// Trade a SAML assertion for temporary credentials via `sts:AssumeRoleWithSAML`.
pub(crate) async fn get_aws_credentials_provider_from_saml_assertion(
    saml_assertion: &str,
    region: Option<&str>,
    props: &Properties,
) -> Result<SharedCredentialsProvider, PluginError> {
    let region = match region {
        Some(region) => Region::new(region.to_string()),
        None => default_region().await.ok_or_else(|| {
            PluginError::configuration(format!(
                "No AWS region is configured for the STS client. Set the '{}' property, or set \
                 AWS_REGION.",
                IAM_REGION.name
            ))
        })?,
    };
    let config = aws_sdk_sts::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(region)
        .allow_no_auth()
        .build();

    let output = aws_sdk_sts::Client::from_conf(config)
        .assume_role_with_saml()
        .saml_assertion(saml_assertion)
        .set_role_arn(IAM_ROLE_ARN.get_string(props).map(str::to_string))
        .set_principal_arn(IAM_IDP_ARN.get_string(props).map(str::to_string))
        .send()
        .await
        .map_err(|e| {
            let message = format!(
                "AssumeRoleWithSAML failed: {}",
                aws_sdk_sts::error::DisplayErrorContext(&e)
            );
            if matches!(e, SdkError::TimeoutError(_)) {
                PluginError::timeout(message)
            } else {
                PluginError::configuration(message)
            }
        })?;

    let credentials = output.credentials().ok_or_else(|| {
        PluginError::configuration(
            "AssumeRoleWithSAML returned no credentials. Verify the 'iamRoleArn' and \
             'iamIdpArn' properties.",
        )
    })?;

    let expiry = SystemTime::try_from(*credentials.expiration()).ok();

    Ok(SharedCredentialsProvider::new(Credentials::new(
        credentials.access_key_id(),
        credentials.secret_access_key(),
        Some(credentials.session_token().to_string()),
        expiry,
        "AssumeRoleWithSAML",
    )))
}

/// The SDK default region chain (`AWS_REGION`, the shared config, IMDS). The
/// `awsProfile` property is not applied; it only selects credentials.
async fn default_region() -> Option<Region> {
    aws_config::default_provider::region::DefaultRegionChain::builder()
        .build()
        .region()
        .await
}
