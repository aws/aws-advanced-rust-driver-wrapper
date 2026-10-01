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

//! The read context shared by every row of one encrypted result.
//!
//! Resolving which columns are encrypted and which data keys the result needs is
//! done once, at result time, in an async context. The result is an immutable
//! [`ResolvedRead`] shared behind an `Arc` so each row's synchronous value
//! accessors can decrypt without awaiting: the key a value names is already in
//! the pre-fetched cache.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use aws_advanced_rust_driver_wrapper_core::{
    ColumnEncryptionConfig, EncryptionError, EncryptionServices, ResultKeyCache, TypeMarker,
    build_result_keys, decrypt, peek_value_key_id,
};
use tokio_postgres::Row;
use zeroize::Zeroizing;

/// Which columns of a result are encrypted, and the data keys the whole result
/// needs, resolved once and shared across every row.
pub(crate) struct ResolvedRead {
    /// 0-based column ordinal to its encryption configuration.
    encrypted: HashMap<usize, ColumnEncryptionConfig>,
    /// Data keys the result needs, keyed by `key_storage.id`.
    keys: Arc<ResultKeyCache>,
    /// Whether an integrity failure returns the stored bytes undecrypted.
    return_unverified_data: bool,
}

impl ResolvedRead {
    /// Whether the column at `ordinal` (0-based) is encrypted.
    pub(crate) fn is_encrypted(&self, ordinal: usize) -> bool {
        self.encrypted.contains_key(&ordinal)
    }

    /// Whether an integrity failure returns the stored bytes undecrypted.
    pub(crate) fn return_unverified_data(&self) -> bool {
        self.return_unverified_data
    }

    /// Decrypts the stored value at `ordinal`, choosing the key by the payload's
    /// embedded id from the pre-fetched cache.
    ///
    /// The current key for every encrypted column, and every key id a value in
    /// this result named, were fetched into the cache at result time, so the
    /// lookup here never awaits. A value naming an id absent from the cache (a
    /// legacy or tampered value) falls back to the column's current key, which
    /// then fails the integrity check — the correct outcome.
    pub(crate) fn decrypt(
        &self,
        ordinal: usize,
        raw: &[u8],
    ) -> Result<(TypeMarker, Zeroizing<Vec<u8>>), EncryptionError> {
        let config = self
            .encrypted
            .get(&ordinal)
            .expect("decrypt called only for a resolved encrypted column");

        // Pick the key the value names, falling back to the column's current key.
        let key_id = peek_value_key_id(raw).unwrap_or(config.key_id);
        let (data_key, hmac_key) = self
            .keys
            .get(&key_id)
            .or_else(|| self.keys.get(&config.key_id))
            .ok_or(EncryptionError::UnknownKeyId(key_id as u32))?;

        decrypt(raw, data_key, hmac_key, config.algorithm)
    }
}

/// Builds the shared read context for a result, or `None` when nothing in it is
/// encrypted.
///
/// Returns `None` fast when no column at all is configured for encryption, so an
/// unencrypted result pays only one metadata check. Otherwise it resolves each
/// result column against the OID index, collects the key ids the values name, and
/// pre-fetches every needed data key once.
pub(crate) async fn resolve_result(
    enc: &EncryptionServices,
    rows: &[Row],
) -> Result<Option<Arc<ResolvedRead>>, EncryptionError> {
    if !enc.metadata().any_encrypted_columns() {
        return Ok(None);
    }

    // All rows of a result share one column set; the first row's columns suffice.
    let Some(first) = rows.first() else {
        return Ok(None);
    };

    let mut encrypted: HashMap<usize, ColumnEncryptionConfig> = HashMap::new();
    for (ordinal, column) in first.columns().iter().enumerate() {
        // A column with no base table/attribute (computed, aggregate, literal)
        // is never encrypted.
        if let (Some(oid), Some(col_id)) = (column.table_oid(), column.column_id())
            && let Some(config) = enc.column_config_by_oid(oid, col_id)
        {
            encrypted.insert(ordinal, config);
        }
    }

    if encrypted.is_empty() {
        return Ok(None);
    }

    // Collect every distinct key id the values actually name, so a pre-rotation
    // value's key is fetched alongside each column's current key.
    let mut peeked: HashSet<i32> = HashSet::new();
    for row in rows {
        for &ordinal in encrypted.keys() {
            if let Ok(Some(raw)) = row.try_get::<_, Option<Vec<u8>>>(ordinal)
                && let Some(key_id) = peek_value_key_id(&raw)
            {
                peeked.insert(key_id);
            }
        }
    }

    let encrypted_columns: Vec<(usize, ColumnEncryptionConfig)> = encrypted
        .iter()
        .map(|(ordinal, config)| (*ordinal, config.clone()))
        .collect();
    let keys = build_result_keys(enc, &encrypted_columns, &peeked).await?;

    Ok(Some(Arc::new(ResolvedRead {
        encrypted,
        keys,
        return_unverified_data: enc.return_unverified_data(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::{EncryptionAlgorithm, KeyMetadata, encrypt};
    use jiff::Timestamp;

    const DK1: [u8; 32] = [0x11; 32];
    const HK1: [u8; 32] = [0x22; 32];
    const DK2: [u8; 32] = [0x33; 32];
    const HK2: [u8; 32] = [0x44; 32];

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

    /// Builds a `ResolvedRead` for one encrypted column at ordinal 0 with a
    /// scripted key cache, bypassing the async result-time resolution.
    fn resolved(
        config: ColumnEncryptionConfig,
        keys: Vec<(i32, [u8; 32], [u8; 32])>,
        return_unverified_data: bool,
    ) -> ResolvedRead {
        let mut encrypted = HashMap::new();
        encrypted.insert(0usize, config);
        let mut cache: ResultKeyCache = HashMap::new();
        for (id, dk, hk) in keys {
            cache.insert(
                id,
                (Zeroizing::new(dk.to_vec()), Zeroizing::new(hk.to_vec())),
            );
        }
        ResolvedRead {
            encrypted,
            keys: Arc::new(cache),
            return_unverified_data,
        }
    }

    fn payload(key_id: u32, data_key: &[u8; 32], hmac_key: &[u8; 32]) -> Vec<u8> {
        encrypt(
            b"secret",
            key_id,
            TypeMarker::String,
            data_key,
            hmac_key,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap()
    }

    #[test]
    fn is_encrypted_reports_only_resolved_ordinals() {
        let read = resolved(config_for(1), vec![(1, DK1, HK1)], false);
        assert!(read.is_encrypted(0));
        assert!(!read.is_encrypted(1));
    }

    #[test]
    fn decrypt_round_trips_the_current_key() {
        let read = resolved(config_for(1), vec![(1, DK1, HK1)], false);
        let raw = payload(1, &DK1, &HK1);
        let (marker, plaintext) = read.decrypt(0, &raw).unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert_eq!(&plaintext[..], b"secret");
    }

    #[test]
    fn decrypt_reads_a_pre_rotation_value_from_the_cache() {
        // Column's current key is 2, but the value names key 1 and the cache
        // holds both; the pre-rotation value decrypts.
        let read = resolved(config_for(2), vec![(1, DK1, HK1), (2, DK2, HK2)], false);
        let raw = payload(1, &DK1, &HK1);
        let (_, plaintext) = read.decrypt(0, &raw).unwrap();
        assert_eq!(&plaintext[..], b"secret");
    }

    #[test]
    fn decrypt_falls_back_to_current_key_for_absent_id() {
        // The value names key 1 but only the current key 2 is cached; the lookup
        // falls back to key 2, which cannot verify it, so it fails integrity.
        let read = resolved(config_for(2), vec![(2, DK2, HK2)], false);
        let raw = payload(1, &DK1, &HK1);
        let err = read.decrypt(0, &raw).unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[test]
    fn decrypt_short_value_fails_integrity() {
        let read = resolved(config_for(1), vec![(1, DK1, HK1)], false);
        let err = read.decrypt(0, &[0u8; 8]).unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }
}
