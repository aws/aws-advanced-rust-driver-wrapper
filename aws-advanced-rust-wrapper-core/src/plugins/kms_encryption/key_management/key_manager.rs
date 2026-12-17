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

//! Ownership of data keys: generating them through KMS, storing their metadata,
//! and decrypting them again on the way back, caching the plaintext keys so a
//! read does not need a KMS call per statement.
//!
//! Plaintext data keys never reach the database; only the KMS-encrypted form is
//! stored. The plaintext copies handed out here are held in [`Zeroizing`] so they
//! are wiped once dropped.

use std::fmt;

use jiff::{Span, Timestamp};
use rand::Rng;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::plugins::kms_encryption::errors::KeyManagementError;
use crate::plugins::kms_encryption::key_management::base64;
use crate::plugins::kms_encryption::key_management::data_key_cache::DataKeyCache;
use crate::plugins::kms_encryption::key_management::retry::{self, KmsFailure};
use crate::plugins::kms_encryption::span_to_duration;

/// The length, in bytes, of the HMAC-SHA256 key generated alongside each data
/// key.
const HMAC_KEY_LENGTH: usize = 32;
/// The default key spec recorded in stored metadata. The only data key spec this
/// wrapper generates and stores; AES-128 is not offered.
pub(crate) const DEFAULT_KEY_SPEC: &str = "AES_256";
/// The prefix on every data key cache key.
const DATA_KEY_CACHE_PREFIX: &str = "datakey_";

/// A freshly generated data key in both its plaintext and stored forms.
pub struct GeneratedKey {
    /// The plaintext data key; wiped when dropped.
    pub plaintext: Zeroizing<Vec<u8>>,
    /// The base64-encoded, KMS-encrypted data key, as stored.
    pub encrypted_data_key: String,
    /// A fresh HMAC-SHA256 key generated alongside the data key; wiped when
    /// dropped.
    pub hmac_key: Zeroizing<Vec<u8>>,
}

/// Hand-written so a generated key can be logged without printing key bytes.
impl fmt::Debug for GeneratedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedKey")
            .field("plaintext", &"[REDACTED]")
            .field("encrypted_data_key", &"[REDACTED]")
            .field("hmac_key", &"[REDACTED]")
            .finish()
    }
}

/// A data key returned by KMS: the plaintext and the KMS-wrapped ciphertext blob.
pub struct GeneratedKms {
    /// The plaintext data key; wiped when dropped.
    pub plaintext: Zeroizing<Vec<u8>>,
    /// The KMS-encrypted data key, as raw bytes.
    pub ciphertext_blob: Vec<u8>,
}

/// A KMS call failed. Carries the classified failure kind the retry logic reads,
/// and a short operator-facing message that never holds key material.
#[derive(Debug, Clone)]
pub struct KmsCallError {
    /// The classified failure, used to decide whether the call is worth retrying.
    pub failure: KmsFailure,
    /// A short description of the failure for operator-facing errors.
    pub message: String,
}

impl KmsCallError {
    /// Builds a call error from a classified failure and a message.
    pub fn new(failure: KmsFailure, message: impl Into<String>) -> Self {
        Self {
            failure,
            message: message.into(),
        }
    }
}

/// A key storage access failed. The message is operator context, never key
/// material.
#[derive(Debug, Clone)]
pub struct KeyStorageError {
    /// A short description of the failure.
    pub message: String,
}

impl KeyStorageError {
    /// Builds a storage error with the given message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// One row of the key storage table: an encrypted data key, the master key that
/// wraps it, and the HMAC key used to sign the payloads it encrypts.
///
/// The data key is only ever held here in its encrypted form.
#[derive(Clone)]
pub struct KeyMetadata {
    /// The surrogate id, absent before the row is inserted.
    pub id: Option<i32>,
    /// The identifier recorded in the `key_id` column (a UUID).
    pub key_id: String,
    /// A human-readable name for the key.
    pub key_name: String,
    /// The ARN of the KMS master key wrapping the data key.
    pub master_key_arn: String,
    /// The base64-encoded, KMS-encrypted data key.
    pub encrypted_data_key: String,
    /// The binary HMAC-SHA256 key; wiped when dropped.
    pub hmac_key: Zeroizing<Vec<u8>>,
    /// The KMS data key spec, e.g. `AES_256`.
    pub key_spec: String,
    /// When the row was created.
    pub created_at: Option<Timestamp>,
    /// When the key was last used.
    pub last_used_at: Option<Timestamp>,
}

impl KeyMetadata {
    /// A key is usable once it names a master key and carries an encrypted data
    /// key.
    pub fn valid(&self) -> bool {
        !self.master_key_arn.trim().is_empty() && !self.encrypted_data_key.trim().is_empty()
    }
}

impl Default for KeyMetadata {
    fn default() -> Self {
        Self {
            id: None,
            key_id: String::new(),
            key_name: String::new(),
            master_key_arn: String::new(),
            encrypted_data_key: String::new(),
            hmac_key: Zeroizing::new(Vec::new()),
            key_spec: DEFAULT_KEY_SPEC.to_string(),
            created_at: None,
            last_used_at: None,
        }
    }
}

/// Hand-written so metadata can be logged with the key material redacted.
impl fmt::Debug for KeyMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyMetadata")
            .field("id", &self.id)
            .field(
                "key_id",
                &crate::plugins::kms_encryption::mask_key_id(&self.key_id),
            )
            .field("key_name", &self.key_name)
            .field(
                "master_key_arn",
                &crate::plugins::kms_encryption::mask_arn(&self.master_key_arn),
            )
            .field("encrypted_data_key", &"[REDACTED]")
            .field("hmac_key", &"[REDACTED]")
            .field("key_spec", &self.key_spec)
            .field("created_at", &self.created_at)
            .field("last_used_at", &self.last_used_at)
            .finish()
    }
}

/// A KMS client scoped to the two operations key management needs. Implemented by
/// a thin SDK wrapper in production and by an in-memory mock in tests.
///
/// The futures are `Send` so a key manager can be driven from a data-key source
/// shared across threads on the write path.
pub trait KmsClient {
    /// Asks KMS for a new 256-bit data key wrapped with `master_key_arn`.
    fn generate_data_key(
        &self,
        master_key_arn: &str,
    ) -> impl std::future::Future<Output = Result<GeneratedKms, KmsCallError>> + Send;

    /// Asks KMS to unwrap `ciphertext_blob`, optionally naming the master key the
    /// data was wrapped with.
    fn decrypt_data_key(
        &self,
        ciphertext_blob: &[u8],
        master_key_arn: Option<&str>,
    ) -> impl std::future::Future<Output = Result<Zeroizing<Vec<u8>>, KmsCallError>> + Send;

    /// Creates a symmetric encrypt/decrypt master key, returning its ARN. An
    /// optional key policy is attached when supplied.
    fn create_key(
        &self,
        description: &str,
        policy: Option<&str>,
    ) -> impl std::future::Future<Output = Result<String, KmsCallError>> + Send;

    /// Creates an alias pointing at a master key. A best-effort convenience; the
    /// key is usable by its ARN whether or not an alias exists.
    fn create_alias(
        &self,
        alias_name: &str,
        target_key_arn: &str,
    ) -> impl std::future::Future<Output = Result<(), KmsCallError>> + Send;

    /// Reports whether the master key exists, is enabled, and is usable for
    /// encrypt and decrypt.
    fn describe_key_usable(
        &self,
        master_key_arn: &str,
    ) -> impl std::future::Future<Output = Result<bool, KmsCallError>> + Send;
}

/// Persistence for key metadata rows. The SQL-backed implementation is wired
/// elsewhere; tests supply an in-memory store.
///
/// The futures are `Send` so a key manager can be driven from a data-key source
/// shared across threads on the write path.
pub trait KeyStorage {
    /// Inserts a metadata row, returning its surrogate id.
    fn insert_key(
        &self,
        meta: &KeyMetadata,
    ) -> impl std::future::Future<Output = Result<i32, KeyStorageError>> + Send;

    /// Reads one metadata row by its surrogate id.
    fn get_key_by_id(
        &self,
        id: i32,
    ) -> impl std::future::Future<Output = Result<Option<KeyMetadata>, KeyStorageError>> + Send;

    /// Stamps a key as used.
    fn touch_key(
        &self,
        key_id: &str,
    ) -> impl std::future::Future<Output = Result<(), KeyStorageError>> + Send;
}

/// Owns the data keys: generates, stores, and decrypts them, caching plaintext
/// data keys in a [`DataKeyCache`].
pub struct KeyManager<K, S> {
    kms_client: K,
    storage: S,
    cache: DataKeyCache,
    max_retries: u32,
    retry_backoff_base: Span,
}

impl<K, S> KeyManager<K, S>
where
    K: KmsClient,
    S: KeyStorage,
{
    /// Builds a key manager over a KMS client, a key storage, and a data key
    /// cache.
    pub fn new(
        kms_client: K,
        storage: S,
        cache: DataKeyCache,
        max_retries: u32,
        retry_backoff_base: Span,
    ) -> Self {
        Self {
            kms_client,
            storage,
            cache,
            max_retries,
            retry_backoff_base,
        }
    }

    /// Asks KMS for a new data key and generates the HMAC key that goes with it.
    ///
    /// The HMAC key never reaches KMS: it is generated here and stored beside the
    /// data key.
    pub async fn generate_data_key(
        &mut self,
        master_key_arn: &str,
    ) -> Result<GeneratedKey, KeyManagementError> {
        let mut attempt = 0;
        let generated = loop {
            match self.kms_client.generate_data_key(master_key_arn).await {
                Ok(generated) => break generated,
                Err(err) => self.handle_retry(err, attempt).await?,
            }
            attempt += 1;
        };

        let mut hmac_key = Zeroizing::new(vec![0u8; HMAC_KEY_LENGTH]);
        rand::rng().fill_bytes(hmac_key.as_mut_slice());

        Ok(GeneratedKey {
            plaintext: generated.plaintext,
            encrypted_data_key: base64::encode(&generated.ciphertext_blob),
            hmac_key,
        })
    }

    /// Decrypts a stored data key, using the in-memory cache when possible.
    ///
    /// An empty or blank encrypted key is rejected before any cache or KMS call.
    pub async fn decrypt_data_key(
        &mut self,
        encrypted_data_key: &str,
        master_key_arn: Option<&str>,
    ) -> Result<Zeroizing<Vec<u8>>, KeyManagementError> {
        if encrypted_data_key.trim().is_empty() {
            return Err(KeyManagementError::InvalidMetadata(
                "the stored key metadata has no encrypted data key".to_string(),
            ));
        }

        let cache_key = data_key_cache_key(encrypted_data_key);
        if let Some(cached) = self.cache.get_now(&cache_key) {
            return Ok(cached);
        }

        let ciphertext_blob = base64::decode(encrypted_data_key).map_err(|_| {
            KeyManagementError::InvalidMetadata("invalid base64 data key".to_string())
        })?;

        let mut attempt = 0;
        let plaintext = loop {
            match self
                .kms_client
                .decrypt_data_key(&ciphertext_blob, master_key_arn)
                .await
            {
                Ok(plaintext) => break plaintext,
                Err(err) => self.handle_retry(err, attempt).await?,
            }
            attempt += 1;
        };

        self.cache.put_now(cache_key, plaintext.clone());
        Ok(plaintext)
    }

    /// Inserts a metadata row, filling an absent key id and timestamps.
    ///
    /// Metadata that names no master key or carries no encrypted data key is
    /// refused before the insert.
    pub async fn store_key_metadata(
        &self,
        mut meta: KeyMetadata,
    ) -> Result<KeyMetadata, KeyManagementError> {
        if !meta.valid() {
            return Err(KeyManagementError::InvalidMetadata(
                "refusing to store key metadata that names no master key or carries no encrypted data key"
                    .to_string(),
            ));
        }

        if meta.key_id.trim().is_empty() {
            meta.key_id = generate_key_id();
        }
        let now = Timestamp::now();
        if meta.created_at.is_none() {
            meta.created_at = Some(now);
        }
        if meta.last_used_at.is_none() {
            meta.last_used_at = Some(now);
        }

        let id = self
            .storage
            .insert_key(&meta)
            .await
            .map_err(|e| KeyManagementError::Storage(e.message))?;
        meta.id = Some(id);
        Ok(meta)
    }

    /// Reads one metadata row by its surrogate id, or `None` when absent.
    pub async fn get_key_metadata(
        &self,
        id: i32,
    ) -> Result<Option<KeyMetadata>, KeyManagementError> {
        self.storage
            .get_key_by_id(id)
            .await
            .map_err(|e| KeyManagementError::Storage(e.message))
    }

    /// Decrypts the data key of an already-loaded key row and returns it with
    /// the row's HMAC key, without reading key storage.
    ///
    /// The data-key cache is checked before KMS, so a warm cache costs neither a
    /// database read nor a KMS call. A row with no encrypted data key (a metadata
    /// row whose key join found nothing) is refused.
    pub async fn data_key_for_metadata(
        &mut self,
        meta: &KeyMetadata,
    ) -> Result<(Zeroizing<Vec<u8>>, Zeroizing<Vec<u8>>), KeyManagementError> {
        let data_key = self
            .decrypt_data_key(&meta.encrypted_data_key, Some(&meta.master_key_arn))
            .await?;
        Ok((data_key, meta.hmac_key.clone()))
    }

    /// Reads a stored key by id and returns its decrypted data key and HMAC key.
    ///
    /// A missing row is a [`KeyManagementError::NotFound`].
    pub async fn data_key_by_id(
        &mut self,
        id: i32,
    ) -> Result<(Zeroizing<Vec<u8>>, Zeroizing<Vec<u8>>), KeyManagementError> {
        let meta = self
            .storage
            .get_key_by_id(id)
            .await
            .map_err(|e| KeyManagementError::Storage(e.message))?
            .ok_or(KeyManagementError::NotFound(id))?;

        self.data_key_for_metadata(&meta).await
    }

    /// Stamps a key as used. Best-effort: a failure is logged and swallowed, so
    /// bookkeeping never fails the query the application asked for.
    pub async fn touch_key(&self, key_id: &str) {
        if let Err(e) = self.storage.touch_key(key_id).await {
            log::debug!("failed to update last-used time for a key: {}", e.message);
        }
    }

    /// Classifies a KMS failure and either waits before the next attempt or
    /// surfaces a terminal error. Returns `Ok(())` when the caller should retry.
    async fn handle_retry(
        &self,
        err: KmsCallError,
        attempt: u32,
    ) -> Result<(), KeyManagementError> {
        if attempt >= self.max_retries || !retry::is_retryable(&err.failure) {
            return Err(self.terminal_error(err));
        }
        let delay = retry::backoff(self.retry_backoff_base, attempt, rand::random::<f64>());
        sleep_span(delay).await;
        Ok(())
    }

    /// Maps an exhausted or non-retryable KMS failure to a key management error.
    ///
    /// Only a throttling failure that ran out of attempts surfaces as
    /// [`KeyManagementError::Throttled`]. Any other retryable failure that ran out
    /// (a connection failure, a server error) surfaces as
    /// [`KeyManagementError::Kms`] carrying the last failure, and a non-retryable
    /// failure surfaces as [`KeyManagementError::Kms`] unchanged.
    fn terminal_error(&self, err: KmsCallError) -> KeyManagementError {
        if retry::is_throttling(&err.failure) {
            KeyManagementError::Throttled
        } else if retry::is_retryable(&err.failure) {
            KeyManagementError::Kms(format!("retries exhausted: {}", err.message))
        } else {
            KeyManagementError::Kms(err.message)
        }
    }
}

/// A fresh identifier for the `key_id` column.
pub fn generate_key_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// The cache key for a stored data key. Hashing keeps the encrypted key itself
/// out of the cache keys, which can end up in log messages.
pub fn data_key_cache_key(encrypted_data_key: &str) -> String {
    let digest = Sha256::digest(encrypted_data_key.as_bytes());
    format!("{DATA_KEY_CACHE_PREFIX}{}", base64::encode(&digest))
}

/// Waits for `delay`. In production this is a real timer; tokio's paused-time
/// test clock advances it with no wall-clock wait.
async fn sleep_span(delay: Span) {
    tokio::time::sleep(span_to_duration(delay)).await;
}

#[cfg(all(test, feature = "kms"))]
mod tests;
