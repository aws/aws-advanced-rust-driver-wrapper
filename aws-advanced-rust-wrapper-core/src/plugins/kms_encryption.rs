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

//! The KMS client-side column encryption plugin.
//!
//! Holds the plugin, its per-connection services, the crypto and key
//! management primitives, the column metadata, and the provisioning helpers.
//! Everything except [`properties`] is compiled only with the `kms` feature.

#[cfg(feature = "kms")]
pub mod admin;
#[cfg(feature = "kms")]
pub mod audit_logger;
#[cfg(feature = "kms")]
pub mod config;
#[cfg(feature = "kms")]
pub mod encryption_service;
#[cfg(feature = "kms")]
pub mod enforcement;
#[cfg(feature = "kms")]
pub mod errors;
#[cfg(feature = "kms")]
pub mod key_management;
#[cfg(feature = "kms")]
pub mod kms_encryption_plugin;
#[cfg(feature = "kms")]
pub mod metadata;
#[cfg(feature = "kms")]
pub mod param_encoder;
/// Ungated: a build without `kms` must still recognize and strip these
/// property names rather than forward them to the driver.
pub mod properties;
#[cfg(feature = "kms")]
pub mod read_path;
#[cfg(feature = "kms")]
pub mod schema_name;
#[cfg(feature = "kms")]
pub mod schema_validator;
#[cfg(feature = "kms")]
pub mod services;
#[cfg(feature = "kms")]
pub mod type_marker;

#[cfg(feature = "kms")]
pub use admin::{
    columns_using_key, create_master_key, generate_and_store_data_key,
    initialize_encryption_for_column, install_column_trigger, install_enforcement_function,
    remove_encryption_for_column, rotate_data_key, validate_master_key,
};
#[cfg(feature = "kms")]
pub use audit_logger::{AuditLogger, AuditOp};
#[cfg(feature = "kms")]
pub use config::EncryptionConfig;
#[cfg(feature = "kms")]
pub use encryption_service::{decrypt, encrypt, looks_encrypted, peek_key_id};
#[cfg(feature = "kms")]
pub use enforcement::{
    ENFORCE_FUNCTION_NAME, ENFORCE_FUNCTION_VERSION, create_column_trigger_sql,
    create_enforcement_function_sql, trigger_name,
};
#[cfg(feature = "kms")]
pub use errors::{EncryptionError, KeyManagementError};
#[cfg(feature = "kms")]
pub use key_management::{
    CacheStats, DataKeyCache, GeneratedKey, GeneratedKms, KeyManager, KeyMetadata, KeyStorage,
    KeyStorageError, KmsCallError, KmsClient, KmsErrorCode, KmsFailure, SdkKmsClient, backoff,
    data_key_cache_key, generate_key_id, is_retryable,
};
#[cfg(feature = "kms")]
pub use kms_encryption_plugin::{
    KMS_ENCRYPTION_PLUGIN_CODE, KmsEncryptionPlugin, attach_encryption_services,
    encryption_services,
};
#[cfg(feature = "kms")]
pub use metadata::{
    ColumnEncryptionConfig, InMemoryMetadataSource, MetadataConnectionSource, MetadataManager,
    MetadataQueryExecutor, MetadataRow, RefreshHandle, WrapperKeyStorage, WrapperMetadataBootstrap,
    WrapperMetadataExecutor, WrapperMetadataSource, WrapperSchemaExecutor, spawn_refresh,
};
#[cfg(feature = "kms")]
pub use param_encoder::{EncodedParam, ParamEncoder};
#[cfg(feature = "kms")]
pub use read_path::{
    ResultKeyCache, UnverifiedAction, build_result_keys, peek_value_key_id, unverified_action,
};
#[cfg(feature = "kms")]
pub use schema_name::SchemaName;
#[cfg(feature = "kms")]
pub use schema_validator::{MetadataError, Row, SchemaQueryExecutor, SchemaValidator};
#[cfg(feature = "kms")]
pub use services::{
    DataKeyFuture, DataKeyPair, DataKeySource, EncryptionServices, InMemoryDataKeySource,
    KeyManagerDataKeySource,
};
#[cfg(feature = "kms")]
pub use type_marker::{
    AES_128_GCM, AES_256_GCM, EncryptionAlgorithm, TypeMarker, UnsupportedAlgorithm,
};

/// Masks a KMS master-key ARN for debug output, keeping the service, key-type
/// prefix and a short suffix while hiding the account id, region and the bulk of
/// the key id: `arn:aws:kms:***:***:key/***cdef`. A value that is not an ARN of
/// the expected shape is masked to `***` so an unexpected format never leaks.
#[cfg(feature = "kms")]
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
#[cfg(feature = "kms")]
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

/// Converts a time-based [`jiff::Span`] to a [`std::time::Duration`], flooring
/// negatives and unconvertible values at zero. Every duration setting is held as
/// a `Span` of time-based units, which converts straight to a `SignedDuration`.
#[cfg(feature = "kms")]
pub(crate) fn span_to_duration(span: jiff::Span) -> std::time::Duration {
    jiff::SignedDuration::try_from(span)
        .ok()
        .and_then(|signed| std::time::Duration::try_from(signed).ok())
        .unwrap_or(std::time::Duration::ZERO)
}

#[cfg(all(test, feature = "kms"))]
mod span_to_duration_tests {
    use super::span_to_duration;
    use jiff::Span;
    use rstest::rstest;
    use std::time::Duration;

    #[rstest]
    #[case(Span::new().milliseconds(100), 100)]
    #[case(Span::new().seconds(5), 5_000)]
    #[case(Span::new().minutes(2), 120_000)]
    #[case(Span::new().hours(1), 3_600_000)]
    #[case(Span::new().minutes(5), 300_000)]
    fn converts_time_based_units(#[case] span: Span, #[case] expected_ms: u128) {
        assert_eq!(span_to_duration(span).as_millis(), expected_ms);
    }

    #[test]
    fn negative_span_floors_to_zero() {
        assert_eq!(
            span_to_duration(Span::new().milliseconds(-1)),
            Duration::ZERO
        );
    }

    #[test]
    fn zero_span_is_zero() {
        assert_eq!(span_to_duration(Span::new()), Duration::ZERO);
    }
}
