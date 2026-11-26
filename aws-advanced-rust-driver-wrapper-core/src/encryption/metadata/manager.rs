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
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use tokio::time::Instant;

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
            .field("key_uuid", &crate::encryption::mask_key_id(&self.key_uuid))
            .field("key_name", &self.key_name)
            .field(
                "master_key_arn",
                &crate::encryption::mask_arn(&self.master_key_arn),
            )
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

    /// Resolves a `table.column` to every `(table_oid, column_id)` the catalog
    /// matches by name, across all schemas. `encryption_metadata` has no schema
    /// column, so a result column is decrypted when its OID matches any
    /// same-named table's; returning every match mirrors that. An empty vec means
    /// the name is absent from the catalog.
    fn resolve_oid(
        &mut self,
        table: &str,
        column: &str,
    ) -> impl std::future::Future<Output = Result<Vec<(u32, i16)>, MetadataError>> + Send;

    /// The names of the views (plain or materialized) defined directly over any
    /// of `relations`, matched by name across all schemas. The default finds
    /// none, for an executor with no catalog to ask.
    fn dependent_views(
        &mut self,
        _relations: &[String],
    ) -> impl std::future::Future<Output = Result<Vec<String>, MetadataError>> + Send {
        async { Ok(Vec::new()) }
    }
}

/// How many levels of views over views the view lookup follows.
const MAX_VIEW_DEPTH: usize = 8;

/// Every view built over `tables`, directly or through other views. A lookup
/// failure is logged and ends the search: the view list only drives a
/// warning, so it never fails the metadata load.
async fn views_over(
    executor: &mut impl MetadataQueryExecutor,
    tables: HashSet<String>,
) -> HashSet<String> {
    let mut views = HashSet::new();
    let mut frontier: Vec<String> = tables.into_iter().collect();
    for _ in 0..MAX_VIEW_DEPTH {
        if frontier.is_empty() {
            break;
        }
        let found = match executor.dependent_views(&frontier).await {
            Ok(found) => found,
            Err(e) => {
                log::warn!("could not list views over encrypted tables: {e}");
                break;
            }
        };
        frontier = found
            .into_iter()
            .filter(|view| views.insert(view.clone()))
            .collect();
    }
    views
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
    /// Names of views built over a table with encrypted columns. Views are not
    /// supported: they are tracked only so a statement naming one is warned
    /// about.
    views: HashSet<String>,
}

/// Holds which columns are encrypted and how, indexed by name and by catalog OID.
pub struct MetadataManager {
    index: RwLock<MetadataIndex>,
    schema: SchemaName,
    /// When the index was last loaded successfully; `None` until the first load.
    last_loaded: Mutex<Option<Instant>>,
}

impl MetadataManager {
    /// Builds an empty manager for the given metadata schema.
    pub fn new(schema: SchemaName) -> Self {
        Self {
            index: RwLock::new(MetadataIndex::default()),
            schema,
            last_loaded: Mutex::new(None),
        }
    }

    /// Whether the index has never loaded, or was last loaded more than
    /// `max_age` ago. A failed load does not reset the age.
    pub fn is_stale(&self, max_age: Duration) -> bool {
        match *self
            .last_loaded
            .lock()
            .expect("metadata load time lock poisoned")
        {
            Some(loaded) => loaded.elapsed() > max_age,
            None => true,
        }
    }

    /// Loads every metadata row, resolves each to a catalog OID, and atomically
    /// replaces both indexes.
    ///
    /// A name that the catalog cannot resolve is logged at warn and omitted from
    /// the OID index; it still appears in the name index and does not fail the
    /// load.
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
            let matches = executor
                .resolve_oid(&config.table_name, &config.column_name)
                .await?;
            if matches.is_empty() {
                log::warn!(
                    "encryption metadata names column {} which is absent from the catalog; \
                     it will not be matched by result-column id until it exists",
                    config.column_identifier()
                );
                continue;
            }
            // A same-named table may exist in several schemas; index the column
            // under every matching OID so a read from any of them decrypts.
            for oid in matches {
                by_oid.insert(oid, config.clone());
            }
        }

        let tables: HashSet<String> = by_name.values().map(|c| c.table_name.clone()).collect();
        let views = if tables.is_empty() {
            HashSet::new()
        } else {
            views_over(executor, tables).await
        };

        let new_index = MetadataIndex {
            by_name,
            by_oid,
            views,
        };
        *self.index.write().expect("metadata index lock poisoned") = new_index;
        *self
            .last_loaded
            .lock()
            .expect("metadata load time lock poisoned") = Some(Instant::now());
        Ok(())
    }

    /// Reloads the metadata, replacing both indexes atomically.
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
    /// A pure in-memory lookup: the catalog is not re-queried here.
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

    /// The views over an encrypted table that `words` name, deduplicated in
    /// first-seen order. `words` are identifier words of a statement, folded
    /// the way relation names are stored.
    pub fn views_named<'w>(&self, words: impl IntoIterator<Item = &'w str>) -> Vec<String> {
        let index = self.index.read().expect("metadata index lock poisoned");
        if index.views.is_empty() {
            return Vec::new();
        }
        let mut named: Vec<String> = Vec::new();
        for word in words {
            if index.views.contains(word) && !named.iter().any(|v| v == word) {
                named.push(word.to_string());
            }
        }
        named
    }

    /// Whether any view over an encrypted table is known.
    pub fn any_views_over_encrypted_tables(&self) -> bool {
        !self
            .index
            .read()
            .expect("metadata index lock poisoned")
            .views
            .is_empty()
    }
}
