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

//! Shared core for the AWS Secrets Manager plugins.
//!
//! This module holds everything the Secrets Manager plugin variants have in
//! common — configuration parsing, region/ARN resolution, the credential
//! fetch/parse pipeline, the shared cache, and credential injection — so that
//! the thin plugin types differ only by their [`RefreshStrategy`].
//!
//! `AwsSecretsManagerPlugin` (the stale-while-revalidate variant) is
//! implemented today. The synchronous base plugin is future work and will reuse
//! this same core with [`RefreshStrategy::Synchronous`].

#[cfg(feature = "aws-secrets-manager")]
pub mod aws_secrets_manager_plugin;
#[cfg(feature = "aws-secrets-manager")]
pub mod core;
#[cfg(feature = "aws-secrets-manager")]
pub mod fetcher;
/// Ungated: these are plain `WrapperProperty` constants with no SDK dependency, and
/// `property_definition::ALL_WRAPPER_PROPERTIES` names them in every build so the wire
/// names are stripped even where the plugin itself is compiled out.
pub mod property_definitions;
#[cfg(feature = "aws-secrets-manager")]
pub mod secret;

#[cfg(feature = "aws-secrets-manager")]
pub use core::{RefreshStrategy, SecretOutcome, SecretsManagerCore};
#[cfg(feature = "aws-secrets-manager")]
pub use fetcher::{AwsSdkSecretFetcher, SecretFetcher};
pub use property_definitions::{
    ENDPOINT, EXPIRATION_SEC, REGION, SECRET_ID, SECRET_PASSWORD, SECRET_USERNAME, SecretKey,
    SecretsManagerConfig,
};
#[cfg(feature = "aws-secrets-manager")]
pub use secret::Secret;
