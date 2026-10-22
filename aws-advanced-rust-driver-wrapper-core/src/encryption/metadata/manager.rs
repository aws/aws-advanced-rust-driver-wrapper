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

//! The metadata manager and the executor abstraction it loads through.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use jiff::Timestamp;
use zeroize::Zeroizing;

use crate::encryption::key_management::KeyMetadata;
use crate::encryption::schema_name::SchemaName;
use crate::encryption::schema_validator::MetadataError;
use crate::encryption::type_marker::EncryptionAlgorithm;

/// How one encrypted column is configured: the algorithm, the key that protects
/// it, and when the configuration was written.
#[derive(Debug, Clone)]
pub struct ColumnEncryptionConfig {
    /// The table name as stored in `encryption_metadata`.
    pub table_name: String,
    /// The column name as stored in `encryption_metadata`.
    pub column_name: String,
    /// The symmetric algorithm this column is encrypted with.
    pub algorithm: EncryptionAlgorithm,
    /// The `key_storage.id` surrogate referenced by `encryption_metadata.key_id`.
    /// This is the integer surrogate, not the key UUID.
    pub key_id: i32,
    /// The joined key storage row for `key_id`.
    pub key_metadata: KeyMetadata,
    /// When the metadata row was created.
    pub created_at: Timestamp,
    /// When the metadata row was last updated.
    pub updated_at: Timestamp,
}

impl ColumnEncryptionConfig {
    /// The `"table.column"` identifier this configuration is keyed by.
    pub fn column_identifier(&self) -> String {
        format!("{}.{}", self.table_name, self.column_name)
    }
}

/// One row of the `encryption_metadata` JOIN `key_storage` query, with the key
/// storage columns absent when the join found no matching key row.
///
/// Hand-written `Debug` keeps the HMAC key bytes out of logs.
#[derive(Clone, Default)]
pub struct MetadataRow {
    /// `encryption_metadata.table_name`.
    pub table_name: String,
    /// `encryption_metadata.column_name`.
    pub column_name: String,
    /// `encryption_metadata.encryption_algorithm`.
    pub encryption_algorithm: String,
    /// `encryption_metadata.key_id` (the `key_storage.id` surrogate).
    pub key_id: i32,
    /// `encryption_metadata.created_at`.
    pub created_at: Timestamp,
    /// `encryption_metadata.updated_at`.
    pub updated_at: Timestamp,
    /// `key_storage.key_id` (a UUID); empty when the join found no key row.
    pub key_uuid: String,
    /// `key_storage.name`; empty when the join found no key row.
    pub key_name: String,
    /// `key_storage.master_key_arn`; empty when the join found no key row.
    pub master_key_arn: String,
    /// `key_storage.encrypted_data_key`; empty when the join found no key row.
    pub encrypted_data_key: String,
    /// `key_storage.hmac_key`; empty when the join found no key row.
    pub hmac_key: Vec<u8>,
    /// `key_storage.key_spec`; empty when the join found no key row.
    pub key_spec: String,
    /// `key_storage.created_at`; absent when the join found no key row.
    pub key_created_at: Option<Timestamp>,
    /// `key_storage.last_used_at`; absent when the join found no key row.
    pub last_used_at: Option<Timestamp>,
}

impl std::fmt::Debug for MetadataRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataRow")
            .field("table_name", &self.table_name)
            .field("column_name", &self.column_name)
            .field("encryption_algorithm", &self.encryption_algorithm)
            .field("key_id", &self.key_id)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .field("key_uuid", &self.key_uuid)
            .field("key_name", &self.key_name)
            .field("master_key_arn", &self.master_key_arn)
            .field("encrypted_data_key", &"[REDACTED]")
            .field("hmac_key", &"[REDACTED]")
            .field("key_spec", &self.key_spec)
            .field("key_created_at", &self.key_created_at)
            .field("last_used_at", &self.last_used_at)
            .finish()
    }
}

impl MetadataRow {
    /// Builds a column configuration from this joined row.
    ///
    /// A row whose key join found nothing yields a configuration carrying a
    /// [`KeyMetadata`] with an empty master key and encrypted data key, which a
    /// later validation step rejects rather than silently accepting.
    fn into_config(self) -> Result<ColumnEncryptionConfig, MetadataError> {
        let algorithm =
            EncryptionAlgorithm::try_from(self.encryption_algorithm.as_str()).map_err(|e| {
                MetadataError::LoadFailed(format!(
                    "column {}.{} names an {e}",
                    self.table_name, self.column_name
                ))
            })?;

        let key_metadata = KeyMetadata {
            id: Some(self.key_id),
            key_id: self.key_uuid,
            key_name: self.key_name,
            master_key_arn: self.master_key_arn,
            encrypted_data_key: self.encrypted_data_key,
            hmac_key: Zeroizing::new(self.hmac_key),
            key_spec: self.key_spec,
            created_at: self.key_created_at,
            last_used_at: self.last_used_at,
        };

        Ok(ColumnEncryptionConfig {
            table_name: self.table_name,
            column_name: self.column_name,
            algorithm,
            key_id: self.key_id,
            key_metadata,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

/// The two queries the manager runs: the metadata JOIN and the catalog OID
/// resolution. Implemented over a dedicated connection in production and by an
/// in-memory mock in tests, so the manager never needs a live database.
///
/// The futures are `Send` so the manager's load and refresh can run inside the
/// spawned background refresh task.
pub trait MetadataQueryExecutor {
    /// Loads the rows of the `encryption_metadata` LEFT JOIN `key_storage` query.
    ///
    /// The join is a LEFT JOIN on `em.key_id` and `ks.id` so a metadata row whose
    /// key row is absent still appears, with its key storage columns empty.
    fn load_metadata_rows(
        &mut self,
        sql: &str,
    ) -> impl std::future::Future<Output = Result<Vec<MetadataRow>, MetadataError>> + Send;

    /// Resolves a `table.column` to its `(table_oid, column_id)` through the
    /// catalog, or `None` when the name is absent from the catalog.
    fn resolve_oid(
        &mut self,
        table: &str,
        column: &str,
    ) -> impl std::future::Future<Output = Result<Option<(u32, i16)>, MetadataError>> + Send;
}

/// The `encryption_metadata` LEFT JOIN `key_storage` query. The schema name is
/// the validated quoted identifier; the join keeps metadata rows whose key row is
/// missing so a later validation can reject them.
fn metadata_join_query(schema: &SchemaName) -> String {
    let schema = schema.quoted();
    format!(
        "SELECT em.table_name, em.column_name, em.encryption_algorithm, em.key_id, \
em.created_at, em.updated_at, \
ks.key_id, ks.name, ks.master_key_arn, ks.encrypted_data_key, ks.hmac_key, ks.key_spec, \
ks.created_at, ks.last_used_at \
FROM {schema}.encryption_metadata em \
LEFT JOIN {schema}.key_storage ks ON em.key_id OPERATOR(pg_catalog.=) ks.id"
    )
}

/// Both indexes, swapped together under one lock so a reader never sees one
/// updated without the other.
#[derive(Default)]
struct MetadataIndex {
    /// `"table.column"` → configuration.
    by_name: HashMap<String, ColumnEncryptionConfig>,
    /// `(table_oid, column_id)` → configuration.
    by_oid: HashMap<(u32, i16), ColumnEncryptionConfig>,
    /// `(table_oid, column_name)` pairs known to carry no encrypted column, so a
    /// repeated miss does not re-query the catalog. Keying by name as well as OID
    /// means a miss on one column (an unencrypted `id`, say) does not mark the
    /// whole table negative. Cleared on every refresh.
    negative_oids: HashSet<(u32, String)>,
}

/// Holds which columns are encrypted and how, indexed by name and by catalog OID.
pub struct MetadataManager {
    index: RwLock<MetadataIndex>,
    schema: SchemaName,
}

impl MetadataManager {
    /// Builds an empty manager for the given metadata schema.
    pub fn new(schema: SchemaName) -> Self {
        Self {
            index: RwLock::new(MetadataIndex::default()),
            schema,
        }
    }

    /// Loads every metadata row, resolves each to a catalog OID, and atomically
    /// replaces both indexes.
    ///
    /// A name that the catalog cannot resolve is logged at warn and omitted from
    /// the OID index; it still appears in the name index and does not fail the
    /// load. The negative OID cache is cleared as part of the replacement.
    pub async fn load_all_metadata(
        &self,
        executor: &mut impl MetadataQueryExecutor,
    ) -> Result<(), MetadataError> {
        let sql = metadata_join_query(&self.schema);
        let rows = executor.load_metadata_rows(&sql).await?;

        let mut by_name = HashMap::with_capacity(rows.len());
        for row in rows {
            let config = row.into_config()?;
            by_name.insert(config.column_identifier(), config);
        }

        let mut by_oid = HashMap::new();
        for config in by_name.values() {
            match executor
                .resolve_oid(&config.table_name, &config.column_name)
                .await?
            {
                Some(oid) => {
                    by_oid.insert(oid, config.clone());
                }
                None => {
                    log::warn!(
                        "encryption metadata names column {} which is absent from the catalog; \
                         it will not be matched by result-column id until it exists",
                        config.column_identifier()
                    );
                }
            }
        }

        let new_index = MetadataIndex {
            by_name,
            by_oid,
            negative_oids: HashSet::new(),
        };
        *self.index.write().expect("metadata index lock poisoned") = new_index;
        Ok(())
    }

    /// Reloads the metadata, discarding the negative OID cache on completion.
    pub async fn refresh(
        &self,
        executor: &mut impl MetadataQueryExecutor,
    ) -> Result<(), MetadataError> {
        self.load_all_metadata(executor).await
    }

    /// Whether `table.column` is configured for encryption.
    pub fn is_column_encrypted(&self, table: &str, column: &str) -> bool {
        let key = format!("{table}.{column}");
        self.index
            .read()
            .expect("metadata index lock poisoned")
            .by_name
            .contains_key(&key)
    }

    /// The configuration for `table.column`, if any.
    pub fn get_column_config(&self, table: &str, column: &str) -> Option<ColumnEncryptionConfig> {
        let key = format!("{table}.{column}");
        self.index
            .read()
            .expect("metadata index lock poisoned")
            .by_name
            .get(&key)
            .cloned()
    }

    /// The configuration for a resolved `(table_oid, column_id)`, if any.
    ///
    /// A pure in-memory lookup: the catalog is not re-queried here. The miss path
    /// that re-resolves a configured table lives in
    /// [`MetadataManager::resolve_on_miss`].
    pub fn get_column_config_by_oid(
        &self,
        table_oid: u32,
        column_id: i16,
    ) -> Option<ColumnEncryptionConfig> {
        self.index
            .read()
            .expect("metadata index lock poisoned")
            .by_oid
            .get(&(table_oid, column_id))
            .cloned()
    }

    /// Whether any configured column belongs to `table`.
    pub fn table_has_encrypted_columns(&self, table: &str) -> bool {
        self.index
            .read()
            .expect("metadata index lock poisoned")
            .by_name
            .values()
            .any(|config| config.table_name == table)
    }

    /// Whether any column at all is configured for encryption.
    pub fn any_encrypted_columns(&self) -> bool {
        !self
            .index
            .read()
            .expect("metadata index lock poisoned")
            .by_name
            .is_empty()
    }

    /// Resolves an OID lookup that missed by re-resolving configured columns once.
    ///
    /// When [`MetadataManager::get_column_config_by_oid`] misses for a result
    /// column, the column's name may belong to a configured `table.column` whose
    /// table has not yet been resolved to this `table_oid` (for example the first
    /// time a table is seen, or after a table is dropped and recreated with a new
    /// OID). Several configured tables may carry a column of this name, so this
    /// tries *every* configured column whose name matches: for each, it resolves
    /// `(table_oid, column_id)` through the catalog and, on the first whose OID
    /// equals `table_oid`, inserts that entry into the OID index and returns its
    /// configuration.
    ///
    /// The negative cache is keyed by `(table_oid, column_name)`, not by
    /// `table_oid` alone: a miss on one column marks only that `(oid, name)` pair
    /// negative, never the whole table, so a later miss on a different column of
    /// the same `table_oid` still gets resolved. A `(table_oid, column_name)`
    /// already recorded as negative short-circuits to `None` without querying;
    /// when no matching configured column resolves to `table_oid`, the pair is
    /// cached as negative so a repeated identical miss does not query again. The
    /// negative cache is cleared on refresh.
    pub async fn resolve_on_miss(
        &self,
        executor: &mut impl MetadataQueryExecutor,
        table_oid: u32,
        column_name: &str,
    ) -> Result<Option<ColumnEncryptionConfig>, MetadataError> {
        // A (table_oid, column_name) already known to carry no encrypted column
        // needs no query.
        {
            let index = self.index.read().expect("metadata index lock poisoned");
            if index
                .negative_oids
                .contains(&(table_oid, column_name.to_string()))
            {
                return Ok(None);
            }
        }

        // Collect every configured column with this name; a name may be shared by
        // several tables, so all must be tried against the catalog.
        let candidates: Vec<ColumnEncryptionConfig> = {
            let index = self.index.read().expect("metadata index lock poisoned");
            index
                .by_name
                .values()
                .filter(|config| config.column_name == column_name)
                .cloned()
                .collect()
        };

        for config in candidates {
            if let Some(resolved @ (resolved_oid, _)) = executor
                .resolve_oid(&config.table_name, &config.column_name)
                .await?
                && resolved_oid == table_oid
            {
                self.index
                    .write()
                    .expect("metadata index lock poisoned")
                    .by_oid
                    .insert(resolved, config.clone());
                return Ok(Some(config));
            }
        }

        self.cache_negative(table_oid, column_name);
        Ok(None)
    }

    /// Records `(table_oid, column_name)` as carrying no encrypted column.
    fn cache_negative(&self, table_oid: u32, column_name: &str) {
        self.index
            .write()
            .expect("metadata index lock poisoned")
            .negative_oids
            .insert((table_oid, column_name.to_string()));
    }
}
