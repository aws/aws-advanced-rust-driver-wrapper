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

//! Trait and default implementation for AWS credential resolution.
//!
//! Users implement [`AwsCredentialsProviderHandler`] to provide custom credential
//! selection logic (e.g., per-host, per-environment providers). The wrapper ships
//! a [`DefaultAwsCredentialsHandler`] that delegates to the AWS SDK's default
//! credential chain with optional profile name support.

use crate::host_info::HostSpec;
use crate::properties::Properties;
use crate::property_definition::AWS_PROFILE;
use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_credential_types::provider::SharedCredentialsProvider;

/// Trait for selecting an AWS credentials provider based on connection parameters.
///
/// Implement this to customize how credentials are resolved per-connection.
/// Return `None` to fall back to the default credential chain.
///
/// # Example
///
/// ```ignore
/// use async_trait::async_trait;
/// use aws_advanced_rust_driver_wrapper_core::authentication::AwsCredentialsProviderHandler;
/// use aws_credential_types::provider::SharedCredentialsProvider;
///
/// struct MyHandler;
///
/// #[async_trait]
/// impl AwsCredentialsProviderHandler for MyHandler {
///     async fn get_aws_credentials_provider(
///         &self,
///         host_spec: &HostSpec,
///         props: &Properties,
///     ) -> Option<SharedCredentialsProvider> {
///         // Return a custom provider, or None to use the default chain.
///         None
///     }
/// }
/// ```
#[async_trait]
pub trait AwsCredentialsProviderHandler: Send + Sync {
    /// Resolve an AWS credentials provider for the given host and properties.
    ///
    /// Return `Some(provider)` to use a custom provider, or `None` to fall back
    /// to the default credential chain (respecting `awsProfile` if set).
    async fn get_aws_credentials_provider(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider>;
}

/// Default credential handler that uses the AWS SDK's default credential chain.
///
/// Resolves credentials via `aws_config::defaults(...)`, which checks the full
/// chain (environment variables, shared config/credentials profile, STS web
/// identity, ECS/EKS container role, and EC2 IMDS). Respects the `awsProfile`
/// connection property when set; when it is unset this behaves identically to
/// `load_defaults`.
///
/// This is used as the fallback when no custom handler is provided, or when a
/// custom handler returns `None`.
#[derive(Debug, Clone, Default)]
pub struct DefaultAwsCredentialsHandler;

#[async_trait]
impl AwsCredentialsProviderHandler for DefaultAwsCredentialsHandler {
    async fn get_aws_credentials_provider(
        &self,
        _host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider> {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        if let Some(profile) = AWS_PROFILE.get_string(props) {
            loader = loader.profile_name(profile);
        }
        let config = loader.load().await;
        config.credentials_provider()
    }
}

/// Convenience wrapper to use a closure as a credentials handler.
///
/// # Example
///
/// ```ignore
/// use aws_advanced_rust_driver_wrapper_core::authentication::FnCredentialsHandler;
///
/// let handler = FnCredentialsHandler(|host_spec, props| {
///     Some(my_provider.clone())
/// });
/// ```
pub struct FnCredentialsHandler<F>(pub F)
where
    F: Fn(&HostSpec, &Properties) -> Option<SharedCredentialsProvider> + Send + Sync;

#[async_trait]
impl<F> AwsCredentialsProviderHandler for FnCredentialsHandler<F>
where
    F: Fn(&HostSpec, &Properties) -> Option<SharedCredentialsProvider> + Send + Sync,
{
    async fn get_aws_credentials_provider(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider> {
        (self.0)(host_spec, props)
    }
}
