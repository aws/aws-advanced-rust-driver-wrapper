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
use crate::property_definition::{ALLOW_AWS_LOGIN_SESSION, AWS_PROFILE};
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_credential_types::provider::SharedCredentialsProvider;

/// Trait for selecting an AWS credentials provider based on connection parameters.
///
/// Implement this to customize how credentials are resolved per-connection.
/// Return `None` to fall back to the default credential chain.
///
/// # Example
///
/// ```ignore
/// use aws_advanced_rust_driver_wrapper_core::authentication::AwsCredentialsProviderHandler;
/// use aws_credential_types::provider::SharedCredentialsProvider;
///
/// struct MyHandler;
///
/// impl AwsCredentialsProviderHandler for MyHandler {
///     fn get_aws_credentials_provider(
///         &self,
///         host_spec: &HostSpec,
///         props: &Properties,
///     ) -> Option<SharedCredentialsProvider> {
///         // Return a custom provider, or None to use the default chain.
///         None
///     }
/// }
/// ```
pub trait AwsCredentialsProviderHandler: Send + Sync {
    /// Resolve an AWS credentials provider for the given host and properties.
    ///
    /// Return `Some(provider)` to use a custom provider, or `None` to fall back
    /// to the default credential chain (respecting `awsProfile` if set).
    fn get_aws_credentials_provider(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider>;
}

/// Default credential handler that uses the AWS SDK's default credential chain.
///
/// Respects the `awsProfile` connection property when set.
/// This is used when no custom handler is provided.
#[derive(Debug, Clone, Default)]
pub struct DefaultAwsCredentialsHandler;

impl AwsCredentialsProviderHandler for DefaultAwsCredentialsHandler {
    fn get_aws_credentials_provider(
        &self,
        _host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider> {
        if ALLOW_AWS_LOGIN_SESSION.get_bool(props) {
            let profile_name = AWS_PROFILE.get_string(props).unwrap_or("default");

            let provider = ProfileFileCredentialsProvider::builder()
                .profile_name(profile_name)
                .build();

            return Some(SharedCredentialsProvider::new(provider));
        }

        // Return None to signal that the caller should use the default chain.
        // The actual DefaultCredentialsChain construction is async and happens
        // at the call site (e.g., in the IAM plugin) where async is available.
        None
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

impl<F> AwsCredentialsProviderHandler for FnCredentialsHandler<F>
where
    F: Fn(&HostSpec, &Properties) -> Option<SharedCredentialsProvider> + Send + Sync,
{
    fn get_aws_credentials_provider(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Option<SharedCredentialsProvider> {
        (self.0)(host_spec, props)
    }
}
