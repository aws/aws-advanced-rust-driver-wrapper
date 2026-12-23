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

//! Per-connection encryption services.
//!
//! Owned by the connection's KMS encryption plugin, this is the
//! connection-scoped home for the encryption configuration, the metadata
//! manager, the data-key source the write path reads keys from, and the audit
//! logger. The plugin reads these on the write path; the read path reaches the
//! same instance through [`encryption_services`](super::encryption_services), so
//! a decrypted row uses the same configuration and keys the write path used.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::OnceCell;
use zeroize::Zeroizing;

use crate::errors::Error;
use crate::plugins::kms_encryption::audit_logger::AuditLogger;
use crate::plugins::kms_encryption::config::EncryptionConfig;
use crate::plugins::kms_encryption::encryption_service;
use crate::plugins::kms_encryption::errors::{EncryptionError, KeyManagementError};
use crate::plugins::kms_encryption::key_management::{KeyManager, KeyStorage, KmsClient};
use crate::plugins::kms_encryption::metadata::{
    ColumnEncryptionConfig, MetadataManager, RefreshHandle,
};
use crate::plugins::kms_encryption::span_to_duration;
use crate::plugins::kms_encryption::type_marker::TypeMarker;

/// The current data key and HMAC key for an encrypted column.
///
/// The write path uses the column's configured key; rotation only affects reads,
/// which pick the key named in the stored payload. The two keys are held in
/// [`Zeroizing`] so they are wiped once dropped.
pub type DataKeyPair = (Zeroizing<Vec<u8>>, Zeroizing<Vec<u8>>);

/// A boxed future a [`DataKeySource`] returns, so the source stays object-safe
/// and `EncryptionServices` can hold one source behind a trait object regardless
/// of its concrete KMS client and storage types.
pub type DataKeyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DataKeyPair, KeyManagementError>> + Send + 'a>>;

/// Resolves the current data key and HMAC key for an encrypted column.
///
/// Kept narrow so `EncryptionServices` can store it as a trait object: the write
/// path needs only the current key for a column's configured key id, and that is
/// the single operation here. The production implementation is backed by a
/// [`KeyManager`]; tests supply an in-memory source.
pub trait DataKeySource: Send + Sync {
    /// The current data key and HMAC key for `config`'s configured key id.
    ///
    /// New writes, and reads of unrotated values, use the column's current key.
    /// The key row is taken from `config.key_metadata`, loaded with the metadata
    /// index, so this needs no key-storage read.
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a>;

    /// The data key and HMAC key for a specific `key_storage.id`.
    ///
    /// The read path uses this to resolve the key a value was written with, which
    /// may differ from the column's current key after a rotation. Looked up by
    /// the id embedded in the stored payload.
    fn data_key_by_id(&self, key_id: i32) -> DataKeyFuture<'_>;
}

/// A [`DataKeySource`] backed by a [`KeyManager`].
///
/// The manager owns the KMS client, the key storage, and the plaintext data-key
/// cache. It needs `&mut self` to decrypt (the cache is updated on a miss), so it
/// is held behind an async mutex; contention is low because a cache hit is the
/// common path.
pub struct KeyManagerDataKeySource<K, S> {
    keys: AsyncMutex<KeyManager<K, S>>,
}

impl<K, S> KeyManagerDataKeySource<K, S> {
    /// Wraps a key manager as a data-key source.
    pub fn new(keys: KeyManager<K, S>) -> Self {
        Self {
            keys: AsyncMutex::new(keys),
        }
    }
}

impl<K, S> DataKeySource for KeyManagerDataKeySource<K, S>
where
    K: KmsClient + Send + Sync,
    S: KeyStorage + Send + Sync,
{
    /// Decrypts the column's current key from the key row the metadata index
    /// already joined, so no key-storage read (and no connection) is needed. A
    /// warm data-key cache costs no KMS call either.
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a> {
        Box::pin(async move {
            let mut keys = self.keys.lock().await;
            keys.data_key_for_metadata(&config.key_metadata).await
        })
    }

    /// Reads the key row by id, for a stored value that names a key other than
    /// its column's current one (written before a rotation). The read path calls
    /// this once per distinct such id per result.
    fn data_key_by_id(&self, key_id: i32) -> DataKeyFuture<'_> {
        Box::pin(async move {
            let mut keys = self.keys.lock().await;
            keys.data_key_by_id(key_id).await
        })
    }
}

/// Runs the one-time, DB-backed metadata bootstrap for a connection.
///
/// The connect-time wiring builds a generic metadata connection source but the
/// container holds a single non-generic `Arc<EncryptionServices>`, so the source
/// is stored here behind this object-safe trait rather than leaking its generic
/// parameters. [`MetadataConnectionSource`](crate::plugins::kms_encryption::MetadataConnectionSource)
/// itself is not object-safe (it has associated types), which is the reason for
/// this narrow wrapper.
///
/// The single implementation opens the metadata connection, validates and
/// optionally creates the schema, loads the metadata index into `manager`, and
/// spawns the background refresh, returning its handle so teardown can stop it.
pub trait MetadataBootstrap: Send + Sync {
    /// Validates the schema, loads `manager`, and starts the background refresh.
    fn load<'a>(
        &'a self,
        manager: Arc<MetadataManager>,
    ) -> Pin<Box<dyn Future<Output = Result<RefreshHandle, Error>> + Send + 'a>>;

    /// Reloads `manager` once over the metadata connection, returning any error.
    fn refresh<'a>(
        &'a self,
        manager: &'a MetadataManager,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
}

/// Encryption services scoped to a single connection.
///
/// Constructed once per connection and shared with the read path. Holds the
/// resolved configuration, the metadata manager, the data-key source, and the
/// audit logger.
///
/// The data-key source and the metadata bootstrap are boxed trait objects. These
/// are the two places a trait object is justified: the container holds a single,
/// non-generic `Arc<EncryptionServices>` so a connection's concrete KMS client,
/// storage, and connection-source types do not leak into the container's type,
/// while every other service here stays a concrete type.
///
/// The metadata manager is held behind an `Arc` so the background refresh task
/// can share the exact instance the read and write paths observe.
pub struct EncryptionServices {
    config: EncryptionConfig,
    metadata: Arc<MetadataManager>,
    keys: Box<dyn DataKeySource>,
    audit: AuditLogger,
    /// The DB-backed bootstrap, set at connect time and absent in test
    /// constructors. Run at most once by [`ensure_metadata_loaded`](Self::ensure_metadata_loaded).
    bootstrap: Option<Box<dyn MetadataBootstrap>>,
    /// Guards the bootstrap so it runs exactly once even under concurrent first
    /// statements. Holds the live refresh handle once the bootstrap has run.
    refresh: OnceCell<Mutex<Option<RefreshHandle>>>,
    /// Serializes on-demand reloads so concurrent statements that find the index
    /// stale trigger one reload, not one each.
    reload: AsyncMutex<()>,
}

impl EncryptionServices {
    /// Builds the encryption services from their parts, with no metadata
    /// bootstrap. The metadata manager is wrapped in an `Arc` so the background
    /// refresh can share it.
    pub fn new(
        config: EncryptionConfig,
        metadata: MetadataManager,
        keys: Box<dyn DataKeySource>,
        audit: AuditLogger,
    ) -> Self {
        Self {
            config,
            metadata: Arc::new(metadata),
            keys,
            audit,
            bootstrap: None,
            refresh: OnceCell::new(),
            reload: AsyncMutex::new(()),
        }
    }

    /// Attaches the DB-backed metadata bootstrap, consuming and returning `self`.
    ///
    /// Called at connect time once the metadata connection source is built;
    /// without it, [`ensure_metadata_loaded`](Self::ensure_metadata_loaded) is a
    /// no-op and the metadata index stays empty.
    pub(crate) fn with_metadata_bootstrap(mut self, bootstrap: Box<dyn MetadataBootstrap>) -> Self {
        self.bootstrap = Some(bootstrap);
        self
    }

    /// Runs the metadata bootstrap at most once.
    ///
    /// The first caller validates the schema, loads the metadata index, and
    /// starts the background refresh, storing its handle; concurrent and later
    /// callers wait on the same cell and then return. With no bootstrap attached
    /// (test constructors) this is a no-op.
    pub async fn ensure_metadata_loaded(&self) -> Result<(), Error> {
        let Some(bootstrap) = self.bootstrap.as_ref() else {
            return Ok(());
        };

        self.refresh
            .get_or_try_init(|| async {
                let handle = bootstrap.load(Arc::clone(&self.metadata)).await?;
                Ok::<_, Error>(Mutex::new(Some(handle)))
            })
            .await?;
        Ok(())
    }

    /// Bootstraps the metadata if needed, then reloads it when it is older than
    /// `encryption_metadata_cache_expiration`.
    ///
    /// Run before every statement. A fresh index costs one timestamp comparison.
    /// A stale one (the background refresh has been failing, or is disabled) is
    /// reloaded inline before the statement proceeds; if that reload fails the
    /// statement fails rather than encrypting under keys of unknown age.
    /// Concurrent callers that find the index stale share one reload.
    ///
    /// With `encryption_metadata_cache_enabled` off, every statement reloads,
    /// except the first, which the bootstrap has just loaded.
    pub async fn ensure_metadata_current(&self) -> Result<(), Error> {
        let Some(bootstrap) = self.bootstrap.as_ref() else {
            return Ok(());
        };
        if !self.config.metadata_cache_enabled {
            let first_load = self.refresh.get().is_none();
            self.ensure_metadata_loaded().await?;
            if first_load {
                return Ok(());
            }
            let _reload = self.reload.lock().await;
            return bootstrap.refresh(&self.metadata).await;
        }
        self.ensure_metadata_loaded().await?;

        let max_age = span_to_duration(self.config.metadata_cache_expiration);
        if !self.metadata.is_stale(max_age) {
            return Ok(());
        }
        let _reload = self.reload.lock().await;
        // Another caller may have reloaded while this one waited.
        if !self.metadata.is_stale(max_age) {
            return Ok(());
        }
        bootstrap.refresh(&self.metadata).await
    }

    /// Reloads the metadata index now.
    ///
    /// Call after provisioning, rotating, or removing a column's encryption so
    /// this connection picks up the change without waiting for the background
    /// refresh. Other connections still pick it up on their next refresh. A
    /// no-op when no metadata bootstrap is attached.
    pub async fn refresh_metadata(&self) -> Result<(), Error> {
        self.ensure_metadata_loaded().await?;
        let Some(bootstrap) = self.bootstrap.as_ref() else {
            return Ok(());
        };
        let _reload = self.reload.lock().await;
        bootstrap.refresh(&self.metadata).await
    }

    /// Signals the background refresh task to stop, if one is running.
    ///
    /// Best-effort and idempotent: safe to call when the bootstrap never ran. The
    /// physical metadata connection is short-lived and closed when each refresh
    /// finishes, so stopping the task is the whole of teardown.
    pub fn shutdown(&self) {
        if let Some(cell) = self.refresh.get()
            && let Ok(guard) = cell.lock()
            && let Some(handle) = guard.as_ref()
        {
            handle.signal_stop();
        }
    }

    /// The resolved encryption configuration.
    pub fn config(&self) -> &EncryptionConfig {
        &self.config
    }

    /// The metadata manager, holding which columns are encrypted and how.
    pub fn metadata(&self) -> &MetadataManager {
        &self.metadata
    }

    /// The data-key source the write path reads current keys from.
    pub fn keys(&self) -> &dyn DataKeySource {
        self.keys.as_ref()
    }

    /// The audit logger for per-column operations.
    pub fn audit(&self) -> &AuditLogger {
        &self.audit
    }

    /// Whether a value that fails integrity verification is returned undecrypted.
    pub fn return_unverified_data(&self) -> bool {
        self.config.return_unverified_data
    }

    /// The configuration for a resolved `(table_oid, column_id)`, if the column
    /// is encrypted. A pure in-memory lookup against the OID index; the catalog
    /// is not re-queried here.
    pub fn column_config_by_oid(
        &self,
        table_oid: u32,
        column_id: i16,
    ) -> Option<ColumnEncryptionConfig> {
        self.metadata.get_column_config_by_oid(table_oid, column_id)
    }

    /// Resolves the data key and HMAC key a stored value was written with,
    /// choosing by the payload's embedded key id so a value stays readable after
    /// its column's key is rotated.
    ///
    /// A value too short to carry a key id is read under the column's current
    /// key, which lets [`decrypt_value`](Self::decrypt_value) surface the short
    /// payload as an integrity failure. A value whose embedded id matches the
    /// column's current id uses the current key with no extra lookup. Otherwise
    /// the key is looked up by id, falling back to the current key when the
    /// lookup finds nothing or fails: a value that is not one of this path's
    /// payloads can carry an arbitrary id and must surface as an integrity
    /// failure from decryption, not as a lookup error.
    async fn resolve_read_key(
        &self,
        config: &ColumnEncryptionConfig,
        raw: &[u8],
    ) -> Result<DataKeyPair, KeyManagementError> {
        let Ok(key_id) = encryption_service::peek_key_id(raw) else {
            // Too short to hold a key id; read under the current key so the short
            // payload fails its integrity check rather than a lookup.
            return self.keys.data_key_for(config).await;
        };

        if key_id == config.key_id as u32 {
            return self.keys.data_key_for(config).await;
        }

        match self.keys.data_key_by_id(key_id as i32).await {
            Ok(pair) => Ok(pair),
            // The payload names a key that is absent or could not be fetched. Fall
            // back to the current key; the value then fails its integrity check.
            Err(_) => self.keys.data_key_for(config).await,
        }
    }

    /// Decrypts one stored value for a resolved column, choosing the key by the
    /// payload's embedded key id.
    ///
    /// Returns the stored type marker and the plaintext. An integrity or decrypt
    /// failure is returned as the corresponding [`EncryptionError`]. A key
    /// management failure on the current-key path surfaces through
    /// [`EncryptionError::KeyManagement`].
    pub async fn decrypt_value(
        &self,
        config: &ColumnEncryptionConfig,
        raw: &[u8],
    ) -> Result<(TypeMarker, Zeroizing<Vec<u8>>), EncryptionError> {
        let (data_key, hmac_key) = self.resolve_read_key(config, raw).await?;
        encryption_service::decrypt(raw, &data_key, &hmac_key, config.algorithm)
    }
}

/// Stops the background refresh task when the services drop, so a closed
/// connection does not leave a refresh loop running.
impl Drop for EncryptionServices {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Shows which services are present without printing any key material or
/// configuration secrets; the configuration is summarized to its region.
impl fmt::Debug for EncryptionServices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionServices")
            .field("kms_region", &self.config.kms_region)
            .field("audit_logging_enabled", &self.audit.enabled())
            .field(
                "any_encrypted_columns",
                &self.metadata.any_encrypted_columns(),
            )
            .finish_non_exhaustive()
    }
}

/// An in-memory [`DataKeySource`] that hands out a fixed key pair per key id, for
/// tests and for building services before the live key manager is wired.
///
/// Keyed by `key_storage.id`; a key id with no scripted entry yields
/// [`KeyManagementError::NotFound`].
pub struct InMemoryDataKeySource {
    by_key_id: Mutex<KeyMap>,
}

/// A scripted `key_storage.id` to `(data key, hmac key)` map for the in-memory
/// source.
type KeyMap = std::collections::HashMap<i32, (Vec<u8>, Vec<u8>)>;

impl InMemoryDataKeySource {
    /// An empty source. Add keys with [`InMemoryDataKeySource::with_key`].
    pub fn new() -> Self {
        Self {
            by_key_id: Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// Scripts the data key and HMAC key returned for `key_id`.
    pub fn with_key(self, key_id: i32, data_key: Vec<u8>, hmac_key: Vec<u8>) -> Self {
        self.by_key_id
            .lock()
            .expect("in-memory data key source lock poisoned")
            .insert(key_id, (data_key, hmac_key));
        self
    }
}

impl Default for InMemoryDataKeySource {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryDataKeySource {
    /// Looks up a scripted key pair by its `key_storage.id`, cloning it out from
    /// under the lock.
    fn lookup(&self, key_id: i32) -> Result<DataKeyPair, KeyManagementError> {
        let found = self
            .by_key_id
            .lock()
            .expect("in-memory data key source lock poisoned")
            .get(&key_id)
            .cloned();
        match found {
            Some((data_key, hmac_key)) => Ok((Zeroizing::new(data_key), Zeroizing::new(hmac_key))),
            None => Err(KeyManagementError::NotFound(key_id)),
        }
    }
}

impl DataKeySource for InMemoryDataKeySource {
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a> {
        let result = self.lookup(config.key_id);
        Box::pin(async move { result })
    }

    fn data_key_by_id(&self, key_id: i32) -> DataKeyFuture<'_> {
        let result = self.lookup(key_id);
        Box::pin(async move { result })
    }
}

impl EncryptionServices {
    /// A minimal services instance backed by an empty metadata manager, an
    /// in-memory data-key source, and disabled auditing. Test support for code
    /// that only needs a handle to attach to a container or context; it encrypts
    /// nothing because no column is configured.
    pub fn new_for_tests() -> Self {
        use crate::plugins::kms_encryption::schema_name::SchemaName;
        use crate::properties::Properties;

        let config = EncryptionConfig::from_properties(&Properties::new(), |_| {
            Some("us-east-1".to_string())
        })
        .expect("placeholder config builds");
        Self::new(
            config,
            MetadataManager::new(SchemaName::default()),
            Box::new(InMemoryDataKeySource::new()),
            AuditLogger::new(false),
        )
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use crate::plugins::kms_encryption::key_management::KeyMetadata;
    use crate::plugins::kms_encryption::schema_name::SchemaName;
    use crate::plugins::kms_encryption::type_marker::{EncryptionAlgorithm, TypeMarker};
    use crate::properties::Properties;
    use jiff::Timestamp;

    fn ts() -> Timestamp {
        "2024-01-01T00:00:00Z".parse().unwrap()
    }

    fn config_for(table: &str, column: &str, key_id: i32) -> ColumnEncryptionConfig {
        ColumnEncryptionConfig {
            table_name: table.to_string(),
            column_name: column.to_string(),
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

    #[tokio::test]
    async fn in_memory_source_returns_scripted_keys() {
        let source = InMemoryDataKeySource::new().with_key(3, vec![0xAA; 32], vec![0xBB; 32]);
        let config = config_for("users", "ssn", 3);
        let (data_key, hmac_key) = source.data_key_for(&config).await.unwrap();
        assert_eq!(&data_key[..], &[0xAA; 32]);
        assert_eq!(&hmac_key[..], &[0xBB; 32]);
    }

    #[tokio::test]
    async fn in_memory_source_reports_missing_key() {
        let source = InMemoryDataKeySource::new();
        let config = config_for("users", "ssn", 9);
        let err = source.data_key_for(&config).await.unwrap_err();
        assert!(matches!(err, KeyManagementError::NotFound(9)));
    }

    #[test]
    fn accessors_return_the_parts() {
        let services = services_with(Box::new(InMemoryDataKeySource::new().with_key(
            1,
            vec![1],
            vec![2],
        )));
        assert_eq!(services.config().kms_region, "us-east-1");
        assert!(!services.metadata().any_encrypted_columns());
        assert!(!services.audit().enabled());
    }

    #[test]
    fn debug_redacts_and_summarizes() {
        let services = services_with(Box::new(InMemoryDataKeySource::new()));
        let rendered = format!("{services:?}");
        assert!(rendered.contains("EncryptionServices"));
        assert!(rendered.contains("kms_region"));
        // No key bytes or boxed source internals leak.
        assert!(!rendered.contains("DataKeySource"));
    }

    // -- decrypt_value: rotation-aware read ------------------------------------

    use crate::plugins::kms_encryption::encryption_service::encrypt;

    const DK1: [u8; 32] = [0x11; 32];
    const HK1: [u8; 32] = [0x22; 32];
    const DK2: [u8; 32] = [0x33; 32];
    const HK2: [u8; 32] = [0x44; 32];

    fn both_keys_source() -> InMemoryDataKeySource {
        InMemoryDataKeySource::new()
            .with_key(1, DK1.to_vec(), HK1.to_vec())
            .with_key(2, DK2.to_vec(), HK2.to_vec())
    }

    #[tokio::test]
    async fn in_memory_source_by_id_returns_scripted_keys() {
        let source = both_keys_source();
        let (data_key, hmac_key) = source.data_key_by_id(2).await.unwrap();
        assert_eq!(&data_key[..], &DK2);
        assert_eq!(&hmac_key[..], &HK2);
    }

    #[tokio::test]
    async fn decrypt_value_round_trips_the_current_key() {
        let services = services_with(Box::new(both_keys_source()));
        let config = config_for("users", "ssn", 1);
        let payload = encrypt(
            b"123-45-6789",
            1,
            TypeMarker::String,
            &DK1,
            &HK1,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        let (marker, plaintext) = services.decrypt_value(&config, &payload).await.unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert_eq!(&plaintext[..], b"123-45-6789");
    }

    #[tokio::test]
    async fn decrypt_value_reads_a_pre_rotation_value_by_its_key_id() {
        // The value was written under key id 1; the column's current key is 2.
        // decrypt_value must peek id 1, look it up, and decrypt.
        let services = services_with(Box::new(both_keys_source()));
        let config = config_for("users", "ssn", 2);
        let payload = encrypt(
            b"old-secret",
            1,
            TypeMarker::String,
            &DK1,
            &HK1,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        let (marker, plaintext) = services.decrypt_value(&config, &payload).await.unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert_eq!(&plaintext[..], b"old-secret");
    }

    #[tokio::test]
    async fn decrypt_value_short_value_fails_integrity() {
        let services = services_with(Box::new(both_keys_source()));
        let config = config_for("users", "ssn", 1);
        let err = services
            .decrypt_value(&config, &[0u8; 10])
            .await
            .unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[tokio::test]
    async fn decrypt_value_tampered_value_fails_integrity() {
        let services = services_with(Box::new(both_keys_source()));
        let config = config_for("users", "ssn", 1);
        let mut payload = encrypt(
            b"secret",
            1,
            TypeMarker::String,
            &DK1,
            &HK1,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        // Flip a byte in the ciphertext region (past the HMAC tag).
        let last = payload.len() - 1;
        payload[last] ^= 0xFF;
        let err = services.decrypt_value(&config, &payload).await.unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[tokio::test]
    async fn decrypt_value_valid_hmac_wrong_key_fails_decryption() {
        // Write a payload under key 1's HMAC but a mismatched data key, so the
        // HMAC verifies yet AES-GCM fails. Script key id 1 to the HMAC used, with
        // a different data key.
        let wrong_data_key = [0x55u8; 32];
        let source =
            InMemoryDataKeySource::new().with_key(1, wrong_data_key.to_vec(), HK1.to_vec());
        let services = services_with(Box::new(source));
        let config = config_for("users", "ssn", 1);
        // Payload signed with HK1 (matches the source) but encrypted with DK1
        // (differs from the source's wrong_data_key).
        let payload = encrypt(
            b"secret",
            1,
            TypeMarker::String,
            &DK1,
            &HK1,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        let err = services.decrypt_value(&config, &payload).await.unwrap_err();
        assert!(matches!(err, EncryptionError::DecryptionFailed(_)));
    }

    #[tokio::test]
    async fn decrypt_value_unknown_key_id_falls_back_and_fails_integrity() {
        // A value naming key id 99 (absent) falls back to the current key, which
        // then fails the HMAC check and surfaces as an integrity failure, not a
        // lookup error.
        let services = services_with(Box::new(both_keys_source()));
        let config = config_for("users", "ssn", 1);
        // Build a value naming key id 99 but signed with an unrelated HMAC key,
        // so the fallback current key cannot verify it.
        let payload = encrypt(
            b"not-ours",
            99,
            TypeMarker::String,
            &DK2,
            &HK2,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        let err = services.decrypt_value(&config, &payload).await.unwrap_err();
        assert!(matches!(err, EncryptionError::HmacVerificationFailed));
    }

    #[test]
    fn column_config_by_oid_misses_on_empty_metadata() {
        let services = services_with(Box::new(InMemoryDataKeySource::new()));
        assert!(services.column_config_by_oid(42, 1).is_none());
    }

    #[test]
    fn return_unverified_data_defaults_off() {
        let services = services_with(Box::new(InMemoryDataKeySource::new()));
        assert!(!services.return_unverified_data());
    }

    // -- Metadata staleness and on-demand refresh ------------------------------

    use crate::plugins::kms_encryption::metadata::{
        InMemoryMetadataSource, MetadataQueryExecutor, MetadataRow, spawn_refresh,
    };
    use crate::plugins::kms_encryption::schema_validator::MetadataError;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    /// A metadata executor with no configured columns.
    struct EmptyExecutor;

    impl MetadataQueryExecutor for EmptyExecutor {
        async fn load_metadata_rows(
            &mut self,
            _sql: &str,
        ) -> Result<Vec<MetadataRow>, MetadataError> {
            Ok(Vec::new())
        }

        async fn resolve_oid(
            &mut self,
            _table: &str,
            _column: &str,
        ) -> Result<Vec<(u32, i16)>, MetadataError> {
            Ok(Vec::new())
        }
    }

    /// A bootstrap that loads an empty index and counts on-demand refreshes,
    /// optionally failing them.
    #[derive(Clone, Default)]
    struct CountingBootstrap {
        refreshes: Arc<AtomicUsize>,
        fail: Arc<AtomicBool>,
    }

    impl MetadataBootstrap for CountingBootstrap {
        fn load<'a>(
            &'a self,
            manager: Arc<MetadataManager>,
        ) -> Pin<Box<dyn Future<Output = Result<RefreshHandle, Error>> + Send + 'a>> {
            Box::pin(async move {
                manager.load_all_metadata(&mut EmptyExecutor).await?;
                // The background task never fires within a test.
                Ok(spawn_refresh(
                    manager,
                    Arc::new(InMemoryMetadataSource::new(EmptyExecutor)),
                    jiff::Span::new().hours(24 * 365),
                ))
            })
        }

        fn refresh<'a>(
            &'a self,
            manager: &'a MetadataManager,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
            Box::pin(async move {
                self.refreshes.fetch_add(1, Ordering::SeqCst);
                // Yield to the clock so concurrent callers queue behind the lock.
                tokio::time::sleep(Duration::from_millis(1)).await;
                if self.fail.load(Ordering::SeqCst) {
                    return Err(MetadataError::Query("metadata connection refused".into()).into());
                }
                manager.refresh(&mut EmptyExecutor).await?;
                Ok(())
            })
        }
    }

    /// Services with a one-hour metadata expiration and the given bootstrap.
    fn services_with_bootstrap(bootstrap: CountingBootstrap) -> EncryptionServices {
        services_with(Box::new(InMemoryDataKeySource::new()))
            .with_metadata_bootstrap(Box::new(bootstrap))
    }

    const EXPIRATION: Duration = Duration::from_secs(3600);

    #[tokio::test(start_paused = true)]
    async fn fresh_metadata_is_not_reloaded() {
        let bootstrap = CountingBootstrap::default();
        let services = services_with_bootstrap(bootstrap.clone());

        services.ensure_metadata_current().await.unwrap();
        tokio::time::advance(EXPIRATION / 2).await;
        services.ensure_metadata_current().await.unwrap();

        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stale_metadata_is_reloaded_once() {
        let bootstrap = CountingBootstrap::default();
        let services = services_with_bootstrap(bootstrap.clone());

        services.ensure_metadata_current().await.unwrap();
        tokio::time::advance(EXPIRATION + Duration::from_secs(1)).await;
        services.ensure_metadata_current().await.unwrap();
        // The reload reset the age, so the next statement does not reload again.
        services.ensure_metadata_current().await.unwrap();

        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_stale_statements_share_one_reload() {
        let bootstrap = CountingBootstrap::default();
        let services = services_with_bootstrap(bootstrap.clone());

        services.ensure_metadata_current().await.unwrap();
        tokio::time::advance(EXPIRATION + Duration::from_secs(1)).await;
        let (a, b, c) = tokio::join!(
            services.ensure_metadata_current(),
            services.ensure_metadata_current(),
            services.ensure_metadata_current(),
        );
        a.unwrap();
        b.unwrap();
        c.unwrap();

        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_reload_of_stale_metadata_fails_the_statement() {
        let bootstrap = CountingBootstrap::default();
        let services = services_with_bootstrap(bootstrap.clone());

        services.ensure_metadata_current().await.unwrap();
        tokio::time::advance(EXPIRATION + Duration::from_secs(1)).await;
        bootstrap.fail.store(true, Ordering::SeqCst);

        let err = services.ensure_metadata_current().await.unwrap_err();
        assert!(matches!(err, Error::Encryption(_)));
        // The failed reload did not reset the age; the next statement retries.
        assert!(services.ensure_metadata_current().await.is_err());
        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 2);

        bootstrap.fail.store(false, Ordering::SeqCst);
        services.ensure_metadata_current().await.unwrap();
        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_metadata_reloads_regardless_of_age() {
        let bootstrap = CountingBootstrap::default();
        let services = services_with_bootstrap(bootstrap.clone());

        services.refresh_metadata().await.unwrap();
        services.refresh_metadata().await.unwrap();

        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 2);
    }

    /// Services with `encryption_metadata_cache_enabled=false` and the given
    /// bootstrap.
    fn uncached_services_with_bootstrap(bootstrap: CountingBootstrap) -> EncryptionServices {
        let mut props = Properties::new();
        props.set(
            crate::plugins::kms_encryption::config::METADATA_CACHE_ENABLED.name,
            "false",
        );
        let config =
            EncryptionConfig::from_properties(&props, |_| Some("us-east-1".to_string())).unwrap();
        EncryptionServices::new(
            config,
            MetadataManager::new(SchemaName::default()),
            Box::new(InMemoryDataKeySource::new()),
            AuditLogger::new(false),
        )
        .with_metadata_bootstrap(Box::new(bootstrap))
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_cache_reloads_before_every_statement_after_the_first() {
        let bootstrap = CountingBootstrap::default();
        let services = uncached_services_with_bootstrap(bootstrap.clone());

        // The first statement's bootstrap load is enough for it.
        services.ensure_metadata_current().await.unwrap();
        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 0);

        services.ensure_metadata_current().await.unwrap();
        services.ensure_metadata_current().await.unwrap();
        assert_eq!(bootstrap.refreshes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_cache_fails_the_statement_when_the_reload_fails() {
        let bootstrap = CountingBootstrap::default();
        let services = uncached_services_with_bootstrap(bootstrap.clone());

        services.ensure_metadata_current().await.unwrap();
        bootstrap.fail.store(true, Ordering::SeqCst);
        let err = services.ensure_metadata_current().await.unwrap_err();
        assert!(matches!(err, Error::Encryption(_)));
    }

    #[tokio::test]
    async fn refresh_metadata_without_bootstrap_is_a_no_op() {
        let services = services_with(Box::new(InMemoryDataKeySource::new()));
        services.refresh_metadata().await.unwrap();
        services.ensure_metadata_current().await.unwrap();
    }
}
