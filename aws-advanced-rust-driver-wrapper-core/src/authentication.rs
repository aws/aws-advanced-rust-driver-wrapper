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

//! AWS credential management for IAM authentication.
//!
//! Provides the [`AwsCredentialsProviderHandler`] trait for custom credential
//! resolution and a [`DefaultAwsCredentialsHandler`] that uses the standard
//! AWS SDK credential chain.

mod aws_credentials_provider_handler;

pub use aws_credentials_provider_handler::{
    AwsCredentialsProviderHandler, DefaultAwsCredentialsHandler, FnCredentialsHandler,
};

/// The two `aws-credential-types` items that appear in
/// [`AwsCredentialsProviderHandler`]'s signature, re-exported so implementing it
/// needs nothing but this crate.
pub use aws_credential_types::Credentials;
pub use aws_credential_types::provider::SharedCredentialsProvider;
