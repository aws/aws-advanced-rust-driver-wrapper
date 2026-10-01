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
//! Owned by the service container and reached through `PipelineContext`, this is
//! the connection-scoped home for the encryption configuration, the metadata
//! manager, the data-key source the write path reads keys from, and the audit
//! logger. The write path reads these through `ctx.encryption()`; the read path
//! shares the same instance so a decrypted row reaches the same configuration and
//! keys the write path used.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use tokio::sync::Mutex as AsyncMutex;
use zeroize::Zeroizing;

use crate::encryption::audit_logger::AuditLogger;
use crate::encryption::config::EncryptionConfig;
use crate::encryption::errors::KeyManagementError;
use crate::encryption::key_management::{KeyManager, KeyStorage, KmsClient};
use crate::encryption::metadata::{ColumnEncryptionConfig, MetadataManager};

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
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a>;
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
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a> {
        Box::pin(async move {
            let mut keys = self.keys.lock().await;
            keys.data_key_by_id(config.key_id).await
        })
    }
}

/// Encryption services scoped to a single connection.
///
/// Constructed once per connection and shared with the read path. Holds the
/// resolved configuration, the metadata manager, the data-key source, and the
/// audit logger.
///
/// The data-key source is a boxed trait object. This is the one place a trait
/// object is justified: the container holds a single, non-generic
/// `Arc<EncryptionServices>` so a connection's concrete KMS client and storage
/// types do not leak into the container's type, while every other service here
/// stays a concrete type.
pub struct EncryptionServices {
    config: EncryptionConfig,
    metadata: MetadataManager,
    keys: Box<dyn DataKeySource>,
    audit: AuditLogger,
}

impl EncryptionServices {
    /// Builds the encryption services from their parts.
    pub fn new(
        config: EncryptionConfig,
        metadata: MetadataManager,
        keys: Box<dyn DataKeySource>,
        audit: AuditLogger,
    ) -> Self {
        Self {
            config,
            metadata,
            keys,
            audit,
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

impl DataKeySource for InMemoryDataKeySource {
    fn data_key_for<'a>(&'a self, config: &'a ColumnEncryptionConfig) -> DataKeyFuture<'a> {
        let key_id = config.key_id;
        let found = self
            .by_key_id
            .lock()
            .expect("in-memory data key source lock poisoned")
            .get(&key_id)
            .cloned();
        Box::pin(async move {
            match found {
                Some((data_key, hmac_key)) => {
                    Ok((Zeroizing::new(data_key), Zeroizing::new(hmac_key)))
                }
                None => Err(KeyManagementError::NotFound(key_id)),
            }
        })
    }
}

impl EncryptionServices {
    /// A minimal services instance backed by an empty metadata manager, an
    /// in-memory data-key source, and disabled auditing. Test support for code
    /// that only needs a handle to attach to a container or context; it encrypts
    /// nothing because no column is configured.
    pub fn new_for_tests() -> Self {
        use crate::encryption::schema_name::SchemaName;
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
    use crate::encryption::key_management::KeyMetadata;
    use crate::encryption::schema_name::SchemaName;
    use crate::encryption::type_marker::EncryptionAlgorithm;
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
}
