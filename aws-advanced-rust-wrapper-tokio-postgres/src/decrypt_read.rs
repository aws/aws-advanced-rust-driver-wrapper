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

//! Result-time decryption of an encrypted result.
//!
//! The whole result is in hand when it is wrapped, so every encrypted cell is
//! decrypted then, in an async context, with the data keys the result needs
//! fetched once. Each row keeps only its own decrypted values; the key cache is
//! dropped (and its `Zeroizing` buffers wiped) before the rows are returned, so
//! no row holds key material however long the application keeps it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use aws_advanced_rust_wrapper_core::plugins::kms_encryption::{
    AuditOp, ColumnEncryptionConfig, EncryptionError, EncryptionServices, ResultKeyCache,
    TypeMarker, UnverifiedAction, build_result_keys, decrypt, peek_value_key_id, unverified_action,
};
use tokio_postgres::Row;
use zeroize::Zeroizing;

/// The result of decrypting one encrypted cell, retained by its row.
pub(crate) enum DecryptedValue {
    /// The stored value is SQL NULL; reads delegate to the driver so the caller's
    /// type sees a typed NULL.
    Null,
    /// The decrypted plaintext and the type marker it was written with.
    Plaintext(TypeMarker, Zeroizing<Vec<u8>>),
    /// Integrity verification failed and unverified data is allowed; reads decode
    /// the stored bytes as-is.
    Unverified,
    /// Decryption failed; the error surfaces when the column is read.
    Failed(EncryptionError),
}

/// One row's decrypted cells, indexed by 0-based column ordinal. `None` marks a
/// column that is not encrypted.
pub(crate) type DecryptedRow = Vec<Option<DecryptedValue>>;

/// The encrypted columns of one result and the data keys needed to decrypt
/// them. Lives only for the duration of [`decrypt_result`].
///
/// `on_decrypt` is called once for every cell that decrypts successfully, with
/// that column's configuration; production passes it to the audit logger.
struct ResultDecryptor<A> {
    /// 0-based column ordinal to its encryption configuration.
    encrypted: HashMap<usize, ColumnEncryptionConfig>,
    /// Data keys the result needs, keyed by `key_storage.id`.
    keys: Arc<ResultKeyCache>,
    /// Whether an integrity failure returns the stored bytes undecrypted.
    return_unverified_data: bool,
    on_decrypt: A,
}

impl<A> ResultDecryptor<A>
where
    A: Fn(&ColumnEncryptionConfig),
{
    /// Builds a decryptor over a result's encrypted columns and the data keys
    /// they need.
    fn new(
        encrypted: HashMap<usize, ColumnEncryptionConfig>,
        keys: Arc<ResultKeyCache>,
        return_unverified_data: bool,
        on_decrypt: A,
    ) -> Self {
        Self {
            encrypted,
            keys,
            return_unverified_data,
            on_decrypt,
        }
    }

    /// Decrypts the stored value at `ordinal`, choosing the key by the payload's
    /// embedded id.
    ///
    /// The current key for every encrypted column, and every key id a value in
    /// this result named, are in the cache. A value naming an id absent from the
    /// cache (a legacy or tampered value) falls back to the column's current key,
    /// which then fails the integrity check, the correct outcome.
    fn decrypt(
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

    /// Decrypts the cell at `ordinal` of `row` into the value the row retains.
    fn decrypt_cell(&self, row: &Row, ordinal: usize) -> DecryptedValue {
        let raw: Option<Vec<u8>> = match row.try_get(ordinal) {
            Ok(raw) => raw,
            // The stored value is not bytea, so it cannot be this plugin's
            // ciphertext; treat it as a failed integrity check.
            Err(_) => return self.failure(EncryptionError::HmacVerificationFailed),
        };
        self.decrypt_stored(ordinal, raw.as_deref())
    }

    /// Decrypts a stored bytea value (`None` for SQL NULL) at `ordinal`,
    /// reporting each successful decrypt to `on_decrypt`.
    fn decrypt_stored(&self, ordinal: usize, raw: Option<&[u8]>) -> DecryptedValue {
        let Some(raw) = raw else {
            return DecryptedValue::Null;
        };
        match self.decrypt(ordinal, raw) {
            Ok((marker, plaintext)) => {
                if let Some(config) = self.encrypted.get(&ordinal) {
                    (self.on_decrypt)(config);
                }
                DecryptedValue::Plaintext(marker, plaintext)
            }
            Err(e) => self.failure(e),
        }
    }

    /// Maps a decryption error to the value retained for it.
    fn failure(&self, err: EncryptionError) -> DecryptedValue {
        match unverified_action(&err, self.return_unverified_data) {
            UnverifiedAction::DecodeStoredBytes => DecryptedValue::Unverified,
            UnverifiedAction::SurfaceError => DecryptedValue::Failed(err),
        }
    }
}

/// Decrypts every encrypted cell of a result, or returns `None` when nothing in
/// it is encrypted.
///
/// Returns `None` fast when no column at all is configured for encryption, so an
/// unencrypted result pays only one metadata check. Otherwise it resolves each
/// result column against the OID index, collects the key ids the values name,
/// fetches every needed data key once, and decrypts each encrypted cell. The key
/// cache is dropped when this returns.
pub(crate) async fn decrypt_result(
    enc: &EncryptionServices,
    rows: &[Row],
) -> Result<Option<Vec<DecryptedRow>>, EncryptionError> {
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

    let audit = enc.audit();
    let decryptor = ResultDecryptor::new(
        encrypted,
        keys,
        enc.return_unverified_data(),
        |config: &ColumnEncryptionConfig| {
            audit.record(
                AuditOp::Decrypt,
                &config.column_identifier(),
                config.algorithm,
                config.key_id,
            );
        },
    );

    let column_count = first.len();
    let decrypted = rows
        .iter()
        .map(|row| {
            (0..column_count)
                .map(|ordinal| {
                    decryptor
                        .encrypted
                        .contains_key(&ordinal)
                        .then(|| decryptor.decrypt_cell(row, ordinal))
                })
                .collect()
        })
        .collect();

    Ok(Some(decrypted))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_wrapper_core::plugins::kms_encryption::{
        EncryptionAlgorithm, KeyMetadata, encrypt,
    };
    use jiff::Timestamp;
    use rstest::rstest;
    use std::sync::Mutex;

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

    /// Builds a decryptor for one encrypted column at ordinal 0 with a scripted
    /// key cache, bypassing the async result-time resolution.
    fn decryptor(
        config: ColumnEncryptionConfig,
        keys: Vec<(i32, [u8; 32], [u8; 32])>,
        return_unverified_data: bool,
    ) -> ResultDecryptor<impl Fn(&ColumnEncryptionConfig)> {
        recording_decryptor(config, keys, return_unverified_data, Arc::default())
    }

    /// Like [`decryptor`], recording the key id of every reported decrypt.
    fn recording_decryptor(
        config: ColumnEncryptionConfig,
        keys: Vec<(i32, [u8; 32], [u8; 32])>,
        return_unverified_data: bool,
        recorded: Arc<Mutex<Vec<i32>>>,
    ) -> ResultDecryptor<impl Fn(&ColumnEncryptionConfig)> {
        let mut encrypted = HashMap::new();
        encrypted.insert(0usize, config);
        let mut cache: ResultKeyCache = HashMap::new();
        for (id, dk, hk) in keys {
            cache.insert(
                id,
                (Zeroizing::new(dk.to_vec()), Zeroizing::new(hk.to_vec())),
            );
        }
        ResultDecryptor::new(
            encrypted,
            Arc::new(cache),
            return_unverified_data,
            move |c: &ColumnEncryptionConfig| recorded.lock().unwrap().push(c.key_id),
        )
    }

    #[rstest]
    #[case::decrypted(Some(payload(1, &DK1, &HK1)), vec![1])]
    #[case::null(None, vec![])]
    #[case::failed_integrity(Some(payload(1, &DK2, &HK2)), vec![])]
    fn decrypt_reports_only_successful_decrypts(
        #[case] raw: Option<Vec<u8>>,
        #[case] expected: Vec<i32>,
    ) {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let d = recording_decryptor(
            config_for(1),
            vec![(1, DK1, HK1)],
            false,
            Arc::clone(&recorded),
        );
        let _ = d.decrypt_stored(0, raw.as_deref());
        assert_eq!(*recorded.lock().unwrap(), expected);
    }

    #[rstest]
    fn decrypt_reports_once_per_cell() {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let d = recording_decryptor(
            config_for(1),
            vec![(1, DK1, HK1)],
            false,
            Arc::clone(&recorded),
        );
        let raw = payload(1, &DK1, &HK1);
        for _ in 0..3 {
            let _ = d.decrypt_stored(0, Some(&raw));
        }
        assert_eq!(*recorded.lock().unwrap(), vec![1, 1, 1]);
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
    fn decrypt_round_trips_the_current_key() {
        let d = decryptor(config_for(1), vec![(1, DK1, HK1)], false);
        let raw = payload(1, &DK1, &HK1);
        let (marker, plaintext) = d.decrypt(0, &raw).unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert_eq!(&plaintext[..], b"secret");
    }

    #[test]
    fn decrypt_reads_a_pre_rotation_value_from_the_cache() {
        // Column's current key is 2, but the value names key 1 and the cache
        // holds both; the pre-rotation value decrypts.
        let d = decryptor(config_for(2), vec![(1, DK1, HK1), (2, DK2, HK2)], false);
        let raw = payload(1, &DK1, &HK1);
        let (_, plaintext) = d.decrypt(0, &raw).unwrap();
        assert_eq!(&plaintext[..], b"secret");
    }

    #[test]
    fn decrypt_falls_back_to_current_key_for_absent_id() {
        // The value names key 1 but only the current key 2 is cached; the lookup
        // falls back to key 2, which cannot verify it, so it fails integrity.
        let d = decryptor(config_for(2), vec![(2, DK2, HK2)], false);
        let raw = payload(1, &DK1, &HK1);
        let err = d.decrypt(0, &raw).unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[test]
    fn decrypt_short_value_fails_integrity() {
        let d = decryptor(config_for(1), vec![(1, DK1, HK1)], false);
        let err = d.decrypt(0, &[0u8; 8]).unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[test]
    fn integrity_failure_is_retained_as_an_error_by_default() {
        let d = decryptor(config_for(1), vec![(1, DK1, HK1)], false);
        let value = d.failure(EncryptionError::HmacVerificationFailed);
        assert!(matches!(
            value,
            DecryptedValue::Failed(EncryptionError::HmacVerificationFailed)
        ));
    }

    #[test]
    fn integrity_failure_is_retained_as_unverified_when_allowed() {
        let d = decryptor(config_for(1), vec![(1, DK1, HK1)], true);
        let value = d.failure(EncryptionError::HmacVerificationFailed);
        assert!(matches!(value, DecryptedValue::Unverified));
    }
}
