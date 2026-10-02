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

//! A thin [`KmsClient`] over the real `aws-sdk-kms` client.
//!
//! It maps the SDK's generate/decrypt operations onto the two the key manager
//! needs and classifies SDK errors into the [`KmsFailure`] kinds the retry logic
//! reads. The automatic callers that construct one are wired elsewhere.

use aws_sdk_kms::Client;
use aws_sdk_kms::error::ProvideErrorMetadata;
use aws_sdk_kms::primitives::Blob;
use aws_sdk_kms::types::{DataKeySpec, KeySpec, KeyUsageType};
use zeroize::Zeroizing;

use crate::encryption::key_management::key_manager::{GeneratedKms, KmsCallError, KmsClient};
use crate::encryption::key_management::retry::{KmsErrorCode, KmsFailure};

/// A [`KmsClient`] backed by the AWS SDK for KMS.
#[derive(Debug, Clone)]
pub struct SdkKmsClient {
    client: Client,
}

impl SdkKmsClient {
    /// Wraps an already-built SDK client.
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// Builds a client from loaded AWS config, honouring an optional custom KMS
    /// endpoint (for testing against a local or alternate endpoint).
    pub fn from_conf(sdk_config: &aws_config::SdkConfig, kms_endpoint: Option<&str>) -> Self {
        let mut builder = aws_sdk_kms::config::Builder::from(sdk_config);
        if let Some(endpoint) = kms_endpoint {
            builder = builder.endpoint_url(endpoint);
        }
        Self {
            client: Client::from_conf(builder.build()),
        }
    }
}

impl KmsClient for SdkKmsClient {
    async fn generate_data_key(&self, master_key_arn: &str) -> Result<GeneratedKms, KmsCallError> {
        let mut response = self
            .client
            .generate_data_key()
            .key_id(master_key_arn)
            .key_spec(DataKeySpec::Aes256)
            .send()
            .await
            .map_err(classify_error)?;

        // Take ownership of the plaintext so the SDK's own copy is moved into the
        // zeroizing buffer rather than cloned and left behind unwiped.
        let plaintext = response
            .plaintext
            .take()
            .map(|b| Zeroizing::new(b.into_inner()))
            .ok_or_else(|| KmsCallError::new(KmsFailure::Other, "kms returned no plaintext"))?;
        let ciphertext_blob = response
            .ciphertext_blob
            .take()
            .map(Blob::into_inner)
            .ok_or_else(|| KmsCallError::new(KmsFailure::Other, "kms returned no ciphertext"))?;

        Ok(GeneratedKms {
            plaintext,
            ciphertext_blob,
        })
    }

    async fn decrypt_data_key(
        &self,
        ciphertext_blob: &[u8],
        master_key_arn: Option<&str>,
    ) -> Result<Zeroizing<Vec<u8>>, KmsCallError> {
        let mut request = self
            .client
            .decrypt()
            .ciphertext_blob(Blob::new(ciphertext_blob.to_vec()));
        if let Some(arn) = master_key_arn {
            request = request.key_id(arn);
        }

        let mut response = request.send().await.map_err(classify_error)?;
        // Move the plaintext out of the response so no unwiped copy is left behind.
        response
            .plaintext
            .take()
            .map(|b| Zeroizing::new(b.into_inner()))
            .ok_or_else(|| KmsCallError::new(KmsFailure::Other, "kms returned no plaintext"))
    }

    async fn create_key(
        &self,
        description: &str,
        policy: Option<&str>,
    ) -> Result<String, KmsCallError> {
        let mut request = self
            .client
            .create_key()
            .description(description)
            .key_usage(KeyUsageType::EncryptDecrypt)
            .key_spec(KeySpec::SymmetricDefault);
        if let Some(policy) = policy {
            request = request.policy(policy);
        }

        let response = request.send().await.map_err(classify_error)?;
        response
            .key_metadata()
            .and_then(|m| m.arn())
            .map(str::to_string)
            .ok_or_else(|| KmsCallError::new(KmsFailure::Other, "kms returned no key arn"))
    }

    async fn create_alias(
        &self,
        alias_name: &str,
        target_key_arn: &str,
    ) -> Result<(), KmsCallError> {
        self.client
            .create_alias()
            .alias_name(alias_name)
            .target_key_id(target_key_arn)
            .send()
            .await
            .map_err(classify_error)?;
        Ok(())
    }

    async fn describe_key_usable(&self, master_key_arn: &str) -> Result<bool, KmsCallError> {
        let response = self
            .client
            .describe_key()
            .key_id(master_key_arn)
            .send()
            .await
            .map_err(classify_error)?;

        let usable = response
            .key_metadata()
            .is_some_and(|m| m.enabled() && m.key_usage() == Some(&KeyUsageType::EncryptDecrypt));
        Ok(usable)
    }

    async fn create_key(
        &self,
        description: &str,
        policy: Option<&str>,
    ) -> Result<String, KmsCallError> {
        let mut request = self
            .client
            .create_key()
            .description(description)
            .key_usage(KeyUsageType::EncryptDecrypt)
            .key_spec(KeySpec::SymmetricDefault);
        if let Some(policy) = policy {
            request = request.policy(policy);
        }

        let response = request.send().await.map_err(classify_error)?;
        response
            .key_metadata()
            .and_then(|m| m.arn())
            .map(str::to_string)
            .ok_or_else(|| KmsCallError::new(KmsFailure::Other, "kms returned no key arn"))
    }

    async fn create_alias(
        &self,
        alias_name: &str,
        target_key_arn: &str,
    ) -> Result<(), KmsCallError> {
        self.client
            .create_alias()
            .alias_name(alias_name)
            .target_key_id(target_key_arn)
            .send()
            .await
            .map_err(classify_error)?;
        Ok(())
    }

    async fn describe_key_usable(&self, master_key_arn: &str) -> Result<bool, KmsCallError> {
        let response = self
            .client
            .describe_key()
            .key_id(master_key_arn)
            .send()
            .await
            .map_err(classify_error)?;

        let usable = response
            .key_metadata()
            .is_some_and(|m| m.enabled() && m.key_usage() == Some(&KeyUsageType::EncryptDecrypt));
        Ok(usable)
    }
}

/// Classifies an SDK error into a [`KmsFailure`] and a redacted message. The
/// message carries only the error code and a short description, never key
/// material.
fn classify_error<E, R>(err: aws_sdk_kms::error::SdkError<E, R>) -> KmsCallError
where
    E: ProvideErrorMetadata + std::error::Error,
{
    use aws_sdk_kms::error::SdkError;

    let (failure, message) = match &err {
        SdkError::DispatchFailure(_) | SdkError::TimeoutError(_) => {
            (KmsFailure::Networking, "kms connection failed".to_string())
        }
        SdkError::ServiceError(service_err) => {
            let service = service_err.err();
            let code = service.code().unwrap_or("KmsServiceError").to_string();
            let failure = KmsErrorCode::from_code(&code)
                .map(KmsFailure::Code)
                .unwrap_or(KmsFailure::Other);
            (failure, code)
        }
        _ => (KmsFailure::Other, "kms error".to_string()),
    };

    KmsCallError::new(failure, message)
}
