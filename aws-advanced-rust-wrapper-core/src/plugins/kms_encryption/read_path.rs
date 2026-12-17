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

//! Read-path support for decrypting result values.
//!
//! A result row's value accessors are synchronous, but resolving the data key a
//! value was written with can require an asynchronous key lookup (a rotation
//! read, or a cold data-key cache). To keep the accessors synchronous, the keys
//! a result needs are fetched once, at result time, into a shared key cache keyed
//! by `key_storage.id`. Every row of the result then reads its keys from that
//! cache without awaiting.
//!
//! This module provides the cache type, the async pre-fetch that fills it, and
//! the synchronous decision for how an integrity or decrypt failure is handled
//! under the unverified-data setting.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::plugins::kms_encryption::encryption_service;
use crate::plugins::kms_encryption::errors::EncryptionError;
use crate::plugins::kms_encryption::metadata::ColumnEncryptionConfig;
use crate::plugins::kms_encryption::services::{DataKeyPair, EncryptionServices};

/// Data keys a result needs, keyed by `key_storage.id`.
///
/// Filled once per result by [`build_result_keys`] and shared across every row of
/// that result so a synchronous value accessor can resolve its key without an
/// `await`. Each pair holds the data key and HMAC key in `Zeroizing` buffers.
pub type ResultKeyCache = HashMap<i32, DataKeyPair>;

/// The least length a value can be and still carry a 4-byte key id after the
/// 32-byte HMAC tag. Shorter values cannot be probed for a key id, so their key
/// is resolved as the column's current key.
const MIN_KEY_ID_PROBE_LEN: usize = 36;

/// Pre-fetches every data key a result needs into a shared cache.
///
/// For each encrypted column the result's current key id is always fetched, so
/// an unrotated value is always covered. Any additional key id named in a
/// value's payload (`peeked_key_ids`) is fetched too, so a value written before a
/// rotation stays readable. A key id that cannot be fetched is skipped rather
/// than failing the whole result: a value naming it will fall back to the
/// current key on read and surface as an integrity failure, which is the correct
/// outcome for a value that is not one of this path's payloads.
pub async fn build_result_keys(
    enc: &EncryptionServices,
    encrypted_columns: &[(usize, ColumnEncryptionConfig)],
    peeked_key_ids: &HashSet<i32>,
) -> Result<Arc<ResultKeyCache>, EncryptionError> {
    let mut cache: ResultKeyCache = HashMap::new();

    // Every encrypted column's current key is always needed.
    for (_, config) in encrypted_columns {
        if cache.contains_key(&config.key_id) {
            continue;
        }
        match enc.keys().data_key_for(config).await {
            Ok(pair) => {
                cache.insert(config.key_id, pair);
            }
            // A column whose current key cannot be fetched is a genuine failure:
            // the common unrotated read would be unreadable. Surface it.
            Err(e) => return Err(EncryptionError::from(e)),
        }
    }

    // Any id a value actually names, beyond the current ids, is a rotation read.
    for &key_id in peeked_key_ids {
        if cache.contains_key(&key_id) {
            continue;
        }
        if let Ok(pair) = enc.keys().data_key_by_id(key_id).await {
            cache.insert(key_id, pair);
        }
    }

    Ok(Arc::new(cache))
}

/// Reads the key id a value names, for collecting the distinct ids a result
/// needs. Returns `None` for a value too short to carry a key id.
pub fn peek_value_key_id(raw: &[u8]) -> Option<i32> {
    if raw.len() < MIN_KEY_ID_PROBE_LEN {
        return None;
    }
    encryption_service::peek_key_id(raw)
        .ok()
        .map(|id| id as i32)
}

/// What a value accessor should do after `decrypt` returns an error.
///
/// Extracted so the branch logic is unit-testable without a live value: the
/// final `FromSql` decode needs a real wire type and bytes, but the decision of
/// whether to decode the stored bytes, or surface the error, does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnverifiedAction {
    /// Decode the stored bytes as-is through `FromSql`. Chosen for an integrity
    /// failure or short value when unverified data is allowed.
    DecodeStoredBytes,
    /// Surface the error to the caller. Chosen when unverified data is not
    /// allowed, or for a decrypt failure after a valid integrity check, which is
    /// surfaced regardless of the setting.
    SurfaceError,
}

/// Decides how a decrypt error is handled under the unverified-data setting.
///
/// An integrity failure (including a short value) may be returned as stored bytes
/// when `return_unverified_data` is on, because such a value is likely plaintext
/// written before encryption was enabled. A decrypt failure after a valid
/// integrity check (`DecryptionFailed`) always surfaces: the value is genuine
/// ciphertext whose key is wrong or whose bytes are corrupt, and returning it
/// as-is would be wrong. Any other error surfaces unchanged.
pub fn unverified_action(err: &EncryptionError, return_unverified_data: bool) -> UnverifiedAction {
    match err {
        EncryptionError::HmacVerificationFailed if return_unverified_data => {
            UnverifiedAction::DecodeStoredBytes
        }
        _ => UnverifiedAction::SurfaceError,
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use crate::plugins::kms_encryption::audit_logger::AuditLogger;
    use crate::plugins::kms_encryption::config::EncryptionConfig;
    use crate::plugins::kms_encryption::encryption_service::encrypt;
    use crate::plugins::kms_encryption::key_management::KeyMetadata;
    use crate::plugins::kms_encryption::metadata::MetadataManager;
    use crate::plugins::kms_encryption::schema_name::SchemaName;
    use crate::plugins::kms_encryption::services::{DataKeySource, InMemoryDataKeySource};
    use crate::plugins::kms_encryption::type_marker::{EncryptionAlgorithm, TypeMarker};
    use crate::properties::Properties;
    use jiff::Timestamp;

    const DATA_KEY_K1: [u8; 32] = [0x11; 32];
    const HMAC_KEY_K1: [u8; 32] = [0x22; 32];
    const DATA_KEY_K2: [u8; 32] = [0x33; 32];
    const HMAC_KEY_K2: [u8; 32] = [0x44; 32];

    fn ts() -> Timestamp {
        "2024-01-01T00:00:00Z".parse().unwrap()
    }

    fn config_for(key_id: i32) -> ColumnEncryptionConfig {
        ColumnEncryptionConfig {
            table_name: "users".to_string(),
            column_name: "ssn".to_string(),
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            key_id,
            key_metadata: KeyMetadata {
                id: Some(key_id),
                ..KeyMetadata::default()
            },
            created_at: ts(),
            updated_at: ts(),
        }
    }

    fn services_with(keys: Box<dyn DataKeySource>) -> EncryptionServices {
        let config = EncryptionConfig::from_properties(&Properties::new(), |_| {
            Some("us-east-1".to_string())
        })
        .unwrap();
        EncryptionServices::new(
            config,
            MetadataManager::new(SchemaName::default()),
            keys,
            AuditLogger::new(false),
        )
    }

    fn source_with_both_keys() -> InMemoryDataKeySource {
        InMemoryDataKeySource::new()
            .with_key(1, DATA_KEY_K1.to_vec(), HMAC_KEY_K1.to_vec())
            .with_key(2, DATA_KEY_K2.to_vec(), HMAC_KEY_K2.to_vec())
    }

    #[tokio::test]
    async fn build_result_keys_fetches_each_current_key() {
        let enc = services_with(Box::new(source_with_both_keys()));
        let columns = vec![(0usize, config_for(1)), (1usize, config_for(2))];
        let cache = build_result_keys(&enc, &columns, &HashSet::new())
            .await
            .unwrap();
        assert_eq!(cache.len(), 2);
        assert!(cache.contains_key(&1));
        assert!(cache.contains_key(&2));
    }

    #[tokio::test]
    async fn build_result_keys_fetches_peeked_rotation_key() {
        let enc = services_with(Box::new(source_with_both_keys()));
        // Column's current key is k2, but the result also names k1 (a pre-rotation
        // value), so both must be fetched.
        let columns = vec![(0usize, config_for(2))];
        let peeked = HashSet::from([1]);
        let cache = build_result_keys(&enc, &columns, &peeked).await.unwrap();
        assert!(cache.contains_key(&1));
        assert!(cache.contains_key(&2));
    }

    #[tokio::test]
    async fn build_result_keys_skips_unfetchable_peeked_id() {
        let enc = services_with(Box::new(source_with_both_keys()));
        let columns = vec![(0usize, config_for(1))];
        // 99 is not in storage; it is skipped rather than failing the result.
        let peeked = HashSet::from([99]);
        let cache = build_result_keys(&enc, &columns, &peeked).await.unwrap();
        assert!(cache.contains_key(&1));
        assert!(!cache.contains_key(&99));
    }

    #[tokio::test]
    async fn build_result_keys_errors_when_current_key_absent() {
        // Source has only k2; a column whose current key is k1 cannot be read.
        let source =
            InMemoryDataKeySource::new().with_key(2, DATA_KEY_K2.to_vec(), HMAC_KEY_K2.to_vec());
        let enc = services_with(Box::new(source));
        let columns = vec![(0usize, config_for(1))];
        let err = build_result_keys(&enc, &columns, &HashSet::new())
            .await
            .unwrap_err();
        assert!(matches!(err, EncryptionError::KeyManagement(_)));
    }

    #[test]
    fn peek_value_key_id_reads_the_embedded_id() {
        let payload = encrypt(
            b"hi",
            7,
            TypeMarker::String,
            &DATA_KEY_K1,
            &HMAC_KEY_K1,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        assert_eq!(peek_value_key_id(&payload), Some(7));
    }

    #[test]
    fn peek_value_key_id_is_none_for_short_value() {
        assert_eq!(peek_value_key_id(&[0u8; 10]), None);
    }

    #[test]
    fn unverified_action_decodes_stored_bytes_for_integrity_failure_when_allowed() {
        assert_eq!(
            unverified_action(&EncryptionError::HmacVerificationFailed, true),
            UnverifiedAction::DecodeStoredBytes
        );
    }

    #[test]
    fn unverified_action_surfaces_integrity_failure_when_not_allowed() {
        assert_eq!(
            unverified_action(&EncryptionError::HmacVerificationFailed, false),
            UnverifiedAction::SurfaceError
        );
    }

    #[test]
    fn unverified_action_surfaces_decrypt_failure_in_both_modes() {
        let err = EncryptionError::DecryptionFailed("tag mismatch".to_string());
        assert_eq!(
            unverified_action(&err, true),
            UnverifiedAction::SurfaceError
        );
        assert_eq!(
            unverified_action(&err, false),
            UnverifiedAction::SurfaceError
        );
    }

    #[test]
    fn unverified_action_surfaces_other_errors() {
        let err = EncryptionError::UnsupportedTypeMarker(8);
        assert_eq!(
            unverified_action(&err, true),
            UnverifiedAction::SurfaceError
        );
    }
}
