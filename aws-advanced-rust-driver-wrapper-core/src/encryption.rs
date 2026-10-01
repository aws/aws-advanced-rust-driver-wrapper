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

//! Client-side column encryption primitives.
//!
//! Holds the driver-agnostic crypto and model types the encryption services use:
//! the structured error enums, the shared `TypeMarker`, and the recognised
//! `EncryptionAlgorithm`. The encrypt/decrypt free functions and key management
//! are added on top of these types.

pub mod audit_logger;
pub mod config;
pub mod encryption_service;
pub mod errors;
pub mod key_management;
pub mod metadata;
pub mod param_encoder;
pub mod schema_name;
pub mod schema_validator;
pub mod type_marker;

pub use audit_logger::{AuditLogger, AuditOp};
pub use config::EncryptionConfig;
pub use encryption_service::{decrypt, encrypt, looks_encrypted, peek_key_id};
pub use errors::{EncryptionError, KeyManagementError};
pub use key_management::{
    CacheStats, DataKeyCache, GeneratedKey, GeneratedKms, KeyManager, KeyMetadata, KeyStorage,
    KeyStorageError, KmsCallError, KmsClient, KmsErrorCode, KmsFailure, SdkKmsClient, backoff,
    data_key_cache_key, generate_key_id, is_retryable,
};
pub use metadata::{
    ColumnEncryptionConfig, InMemoryMetadataSource, MetadataConnectionSource, MetadataManager,
    MetadataQueryExecutor, MetadataRow, RefreshHandle, spawn_refresh,
};
pub use param_encoder::{NoParamEncoder, ParamEncoder};
pub use schema_name::SchemaName;
pub use schema_validator::{MetadataError, Row, SchemaQueryExecutor, SchemaValidator};
pub use type_marker::{
    AES_128_GCM, AES_256_GCM, EncryptionAlgorithm, TypeMarker, UnsupportedAlgorithm,
};

/// Masks a KMS master-key ARN for debug output, keeping the service, key-type
/// prefix and a short suffix while hiding the account id, region and the bulk of
/// the key id: `arn:aws:kms:***:***:key/***cdef`. A value that is not an ARN of
/// the expected shape is masked to `***` so an unexpected format never leaks.
pub(crate) fn mask_arn(arn: &str) -> String {
    // arn:aws:kms:<region>:<account>:key/<id>  (or alias/<name>)
    let parts: Vec<&str> = arn.split(':').collect();
    if parts.len() == 6 && parts[0] == "arn" {
        let resource = parts[5];
        let tail: String = resource.chars().rev().take(4).collect();
        let tail: String = tail.chars().rev().collect();
        let kind = resource.split('/').next().unwrap_or("key");
        return format!("{}:{}:kms:***:***:{kind}/***{tail}", parts[0], parts[1]);
    }
    "***".to_string()
}

/// Masks a key identifier for debug output, keeping only a short suffix:
/// `***cdef`. A short value is fully masked.
pub(crate) fn mask_key_id(key_id: &str) -> String {
    if key_id.len() <= 4 {
        return "***".to_string();
    }
    let tail: String = key_id.chars().rev().take(4).collect();
    let tail: String = tail.chars().rev().collect();
    format!("***{tail}")
}

#[cfg(all(test, feature = "kms"))]
mod mask_tests {
    use super::{mask_arn, mask_key_id};
    use rstest::rstest;

    #[rstest]
    #[case(
        "arn:aws:kms:us-east-1:123456789012:key/abcd1234-5678-90ab-cdef-1234567890ab",
        "arn:aws:kms:***:***:key/***90ab"
    )]
    #[case(
        "arn:aws:kms:eu-west-1:999999999999:alias/my-key",
        "arn:aws:kms:***:***:alias/***-key"
    )]
    // Neither the account id nor the region survives.
    #[case("not-an-arn", "***")]
    #[case("", "***")]
    fn mask_arn_hides_account_region_and_key(#[case] arn: &str, #[case] expected: &str) {
        let masked = mask_arn(arn);
        assert_eq!(masked, expected);
        assert!(!masked.contains("123456789012"));
        assert!(!masked.contains("us-east-1"));
    }

    #[rstest]
    #[case("abcd1234-5678-90ab-cdef-1234567890ab", "***90ab")]
    #[case("abcd", "***")]
    #[case("", "***")]
    fn mask_key_id_keeps_only_a_short_suffix(#[case] key_id: &str, #[case] expected: &str) {
        assert_eq!(mask_key_id(key_id), expected);
    }
}
