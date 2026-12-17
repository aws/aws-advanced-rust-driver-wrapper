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

//! Administrative helpers for provisioning column encryption.
//!
//! These free functions drive the one-time setup an operator performs: creating
//! a KMS master key, configuring a column for encryption, rotating its data key,
//! removing a configuration, and installing the server-side enforcement
//! function and per-column triggers. They operate on a supplied metadata
//! connection through the narrow [`SchemaQueryExecutor`] seam and on a
//! [`KeyManager`] for data-key generation and storage, so they can be exercised
//! without a live database.
//!
//! A data key's plaintext is never persisted: only its KMS-encrypted form and
//! the accompanying HMAC key reach `key_storage`. Old key rows are left in place
//! on rotation and removal so values written under a previous key stay
//! decryptable.

use jiff::Timestamp;

use crate::plugins::kms_encryption::enforcement;
use crate::plugins::kms_encryption::errors::KeyManagementError;
use crate::plugins::kms_encryption::key_management::key_manager::{
    DEFAULT_KEY_SPEC, KeyManager, KeyMetadata, KeyStorage, KmsCallError, KmsClient,
};
use crate::plugins::kms_encryption::schema_name::SchemaName;
use crate::plugins::kms_encryption::schema_validator::{MetadataError, SchemaQueryExecutor};
use crate::plugins::kms_encryption::type_marker::EncryptionAlgorithm;

/// Maps a KMS call failure onto a key management error for the admin surface.
fn kms_error(err: KmsCallError) -> KeyManagementError {
    KeyManagementError::Kms(err.message)
}

/// The current epoch time in milliseconds, used to build unique alias and key
/// names.
fn now_millis() -> i64 {
    Timestamp::now().as_millisecond()
}

/// Creates a symmetric encrypt/decrypt master key, returning its ARN.
///
/// When `create_alias` is set, an alias named `alias/rust-kms-encryption-<millis>`
/// is pointed at the new key. An alias failure is logged and swallowed: the key
/// is usable by its ARN whether or not the alias was created.
pub async fn create_master_key(
    kms: &impl KmsClient,
    description: &str,
    policy: Option<&str>,
    create_alias: bool,
) -> Result<String, KeyManagementError> {
    let arn = kms
        .create_key(description, policy)
        .await
        .map_err(kms_error)?;

    if create_alias {
        let alias_name = format!("alias/rust-kms-encryption-{}", now_millis());
        if let Err(e) = kms.create_alias(&alias_name, &arn).await {
            log::warn!(
                "failed to create a KMS alias for a new master key: {}",
                e.message
            );
        }
    }

    Ok(arn)
}

/// Reports whether a master key exists, is enabled, and can encrypt and decrypt.
pub async fn validate_master_key(
    kms: &impl KmsClient,
    master_key_arn: &str,
) -> Result<bool, KeyManagementError> {
    kms.describe_key_usable(master_key_arn)
        .await
        .map_err(kms_error)
}

/// Configures a column for encryption, generating and storing a fresh data key
/// and inserting the metadata row.
///
/// Refuses to run when the column is already configured, leaving any existing
/// key and configuration untouched. Returns the surrogate id of the new
/// `key_storage` row.
pub async fn initialize_encryption_for_column<K, S, E>(
    keys: &mut KeyManager<K, S>,
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
    master_key_arn: &str,
    algorithm: EncryptionAlgorithm,
) -> Result<i32, KeyManagementError>
where
    K: KmsClient,
    S: KeyStorage,
    E: SchemaQueryExecutor,
{
    if column_is_configured(exec, schema, table, column).await? {
        return Err(KeyManagementError::InvalidMetadata(format!(
            "column {table}.{column} is already configured for encryption"
        )));
    }

    generate_and_store_data_key(keys, exec, schema, table, column, master_key_arn, algorithm).await
}

/// Generates a fresh data key through KMS, stores its metadata, and upserts the
/// `encryption_metadata` row that points the column at the new key.
///
/// Returns the surrogate id of the stored `key_storage` row. The generated
/// plaintext data key is dropped here; only its encrypted form and HMAC key are
/// persisted.
pub async fn generate_and_store_data_key<K, S, E>(
    keys: &mut KeyManager<K, S>,
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
    master_key_arn: &str,
    algorithm: EncryptionAlgorithm,
) -> Result<i32, KeyManagementError>
where
    K: KmsClient,
    S: KeyStorage,
    E: SchemaQueryExecutor,
{
    let generated = keys.generate_data_key(master_key_arn).await?;

    let meta = KeyMetadata {
        key_name: format!("key-{table}-{column}-{}", now_millis()),
        master_key_arn: master_key_arn.to_string(),
        encrypted_data_key: generated.encrypted_data_key,
        hmac_key: generated.hmac_key,
        key_spec: DEFAULT_KEY_SPEC.to_string(),
        ..KeyMetadata::default()
    };
    let stored = keys.store_key_metadata(meta).await?;
    let key_id = stored.id.ok_or_else(|| {
        KeyManagementError::Storage("stored key metadata carries no id".to_string())
    })?;

    upsert_metadata_row(exec, schema, table, column, algorithm, key_id)
        .await
        .map_err(metadata_to_key_error)?;

    Ok(key_id)
}

/// Rotates a configured column to a freshly generated data key.
///
/// The new master key ARN is `new_master_key_arn` when supplied, else the
/// column's current master key ARN read from `key_storage`. A new data key is
/// generated and stored, and the column's `encryption_metadata` row is pointed
/// at the new key id. The old `key_storage` row is left in place so existing
/// values stay decryptable. Returns the new `key_storage` id. Errors when the
/// column is not configured.
pub async fn rotate_data_key<K, S, E>(
    keys: &mut KeyManager<K, S>,
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
    new_master_key_arn: Option<&str>,
) -> Result<i32, KeyManagementError>
where
    K: KmsClient,
    S: KeyStorage,
    E: SchemaQueryExecutor,
{
    let current_arn = current_master_key_arn(exec, schema, table, column)
        .await
        .map_err(metadata_to_key_error)?
        .ok_or_else(|| {
            KeyManagementError::InvalidMetadata(format!(
                "column {table}.{column} is not configured for encryption"
            ))
        })?;

    let master_key_arn = new_master_key_arn.unwrap_or(&current_arn);

    let generated = keys.generate_data_key(master_key_arn).await?;
    let meta = KeyMetadata {
        key_name: format!("key-{table}-{column}-{}", now_millis()),
        master_key_arn: master_key_arn.to_string(),
        encrypted_data_key: generated.encrypted_data_key,
        hmac_key: generated.hmac_key,
        key_spec: DEFAULT_KEY_SPEC.to_string(),
        ..KeyMetadata::default()
    };
    let stored = keys.store_key_metadata(meta).await?;
    let new_id = stored.id.ok_or_else(|| {
        KeyManagementError::Storage("stored key metadata carries no id".to_string())
    })?;

    let updated = update_metadata_key_id(exec, schema, table, column, new_id)
        .await
        .map_err(metadata_to_key_error)?;
    if !updated {
        return Err(KeyManagementError::InvalidMetadata(format!(
            "column {table}.{column} is not configured for encryption"
        )));
    }

    Ok(new_id)
}

/// Removes a column's encryption configuration, returning whether a row was
/// deleted.
///
/// The column's `key_storage` row is deliberately left in place so values
/// written under it stay decryptable.
pub async fn remove_encryption_for_column<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
) -> Result<bool, MetadataError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "DELETE FROM {schema}.encryption_metadata \
WHERE table_name = $1 AND column_name = $2 RETURNING 1"
    );
    let rows = exec.query_scalars(&sql, &[table, column]).await?;
    Ok(!rows.is_empty())
}

/// Lists the columns configured to use a given `key_storage` id, as
/// `"table.column"` strings.
pub async fn columns_using_key<E>(
    exec: &mut E,
    schema: &SchemaName,
    key_id: i32,
) -> Result<Vec<String>, MetadataError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "SELECT table_name, column_name FROM {schema}.encryption_metadata WHERE key_id = $1"
    );
    let key_id = key_id.to_string();
    let rows = exec.query_scalars(&sql, &[&key_id]).await?;
    Ok(rows
        .iter()
        .filter_map(|row| match (row.text(0), row.text(1)) {
            (Some(table), Some(column)) => Some(format!("{table}.{column}")),
            _ => None,
        })
        .collect())
}

/// Installs the shared server-side enforcement function in the metadata schema.
///
/// The generated SQL carries a `CREATE EXTENSION` statement and a dollar-quoted
/// `CREATE FUNCTION`; it is split into top-level statements so an executor that
/// runs one statement at a time can issue each separately.
pub async fn install_enforcement_function<E>(
    exec: &mut E,
    schema: &SchemaName,
) -> Result<(), MetadataError>
where
    E: SchemaQueryExecutor,
{
    let sql = enforcement::create_enforcement_function_sql(schema);
    for statement in split_top_level_statements(&sql) {
        exec.execute(&statement).await?;
    }
    Ok(())
}

/// Installs the `BEFORE INSERT OR UPDATE` trigger enforcing a column.
///
/// The generated SQL carries a `DROP TRIGGER` and a `CREATE TRIGGER` statement;
/// each top-level statement is issued separately.
pub async fn install_column_trigger<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
) -> Result<(), MetadataError>
where
    E: SchemaQueryExecutor,
{
    let sql = enforcement::create_column_trigger_sql(schema, table, column);
    for statement in split_top_level_statements(&sql) {
        exec.execute(&statement).await?;
    }
    Ok(())
}

// -- internal helpers ---------------------------------------------------------

/// The dollar-quote tag the enforcement function body is wrapped in. A `;`
/// inside this region is part of the function body, not a statement separator.
const DOLLAR_TAG: &str = "$enforce$";

/// Splits SQL into top-level statements on `;`, ignoring any `;` inside a
/// `$enforce$ ... $enforce$` dollar-quoted block, and drops blank statements.
fn split_top_level_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut rest = sql;
    let mut in_dollar = false;

    while !rest.is_empty() {
        if rest.starts_with(DOLLAR_TAG) {
            in_dollar = !in_dollar;
            current.push_str(DOLLAR_TAG);
            rest = &rest[DOLLAR_TAG.len()..];
            continue;
        }

        let ch = rest.chars().next().expect("rest is non-empty");
        if ch == ';' && !in_dollar {
            let trimmed = current.trim();
            if !trimmed.is_empty() {
                statements.push(trimmed.to_string());
            }
            current.clear();
        } else {
            current.push(ch);
        }
        rest = &rest[ch.len_utf8()..];
    }

    let trimmed = current.trim();
    if !trimmed.is_empty() {
        statements.push(trimmed.to_string());
    }
    statements
}

/// Maps a metadata-SQL failure onto a key management error so the admin
/// functions that return [`KeyManagementError`] can surface it.
fn metadata_to_key_error(err: MetadataError) -> KeyManagementError {
    KeyManagementError::Storage(err.to_string())
}

/// Whether a `table.column` already has an `encryption_metadata` row.
async fn column_is_configured<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
) -> Result<bool, KeyManagementError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "SELECT 1 FROM {schema}.encryption_metadata WHERE table_name = $1 AND column_name = $2"
    );
    let rows = exec
        .query_scalars(&sql, &[table, column])
        .await
        .map_err(metadata_to_key_error)?;
    Ok(!rows.is_empty())
}

/// Reads a configured column's current master key ARN from `key_storage`, or
/// `None` when the column is not configured.
async fn current_master_key_arn<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
) -> Result<Option<String>, MetadataError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "SELECT ks.master_key_arn FROM {schema}.encryption_metadata em \
JOIN {schema}.key_storage ks ON em.key_id = ks.id \
WHERE em.table_name = $1 AND em.column_name = $2"
    );
    let rows = exec.query_scalars(&sql, &[table, column]).await?;
    Ok(rows.first().and_then(|row| row.text(0)).map(str::to_string))
}

/// Upserts the `encryption_metadata` row pointing a column at a key id.
async fn upsert_metadata_row<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
    algorithm: EncryptionAlgorithm,
    key_id: i32,
) -> Result<(), MetadataError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "INSERT INTO {schema}.encryption_metadata \
(table_name, column_name, encryption_algorithm, key_id, created_at, updated_at) \
VALUES ($1, $2, $3, $4, now(), now()) \
ON CONFLICT (table_name, column_name) DO UPDATE SET \
encryption_algorithm = EXCLUDED.encryption_algorithm, key_id = EXCLUDED.key_id, updated_at = now() \
RETURNING 1"
    );
    let algorithm = algorithm.as_metadata_str();
    let key_id = key_id.to_string();
    exec.query_scalars(&sql, &[table, column, algorithm, &key_id])
        .await?;
    Ok(())
}

/// Points a configured column's `encryption_metadata` row at a new key id,
/// returning whether a row was updated.
async fn update_metadata_key_id<E>(
    exec: &mut E,
    schema: &SchemaName,
    table: &str,
    column: &str,
    new_key_id: i32,
) -> Result<bool, MetadataError>
where
    E: SchemaQueryExecutor,
{
    let schema = schema.quoted();
    let sql = format!(
        "UPDATE {schema}.encryption_metadata SET key_id = $1, updated_at = now() \
WHERE table_name = $2 AND column_name = $3 RETURNING 1"
    );
    let new_key_id = new_key_id.to_string();
    let rows = exec
        .query_scalars(&sql, &[&new_key_id, table, column])
        .await?;
    Ok(!rows.is_empty())
}

#[cfg(all(test, feature = "kms"))]
mod tests;
