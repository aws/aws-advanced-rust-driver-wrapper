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

//! The production metadata connection source, backed by the driver wrapper.
//!
//! Metadata and key rows are read over a dedicated connection, never the
//! application connection. This source opens its own short-lived connection
//! whose plugin chain excludes the KMS encryption plugin, so a metadata read is
//! never itself intercepted and re-encrypted. The connection is opened through
//! the force-open pipeline so authentication plugins contribute credentials
//! exactly as they do for application connections, while failover and initial
//! connection routing do not act on it.
//!
//! `SqlValue` carries no binary variant, so the `hmac_key` `bytea` column is read
//! as base64 text via `encode(hmac_key, 'base64')` and decoded here into the
//! `Vec<u8>` the metadata and key-storage rows expect. The timestamp columns are
//! cast to text with a fixed format and parsed with `jiff`.
//!
//! The driver query executor has no parameter binding, so the few string values
//! these queries interpolate (a base64 blob, an ARN, a UUID, a name, a key spec)
//! are single-quote escaped. The values are server-controlled key metadata, not
//! application input.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;

#[cfg(feature = "iam")]
use crate::authentication::AwsCredentialsProviderHandler;
use crate::connection_plugin_service::{PartialPluginService, PluginServiceHolder};
use crate::connection_props::ConnectionStringParser;
use crate::connection_provider::ConnectionProviderManager;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::{DriverDialect, QueryExecutor, SqlValue};
use crate::encryption::key_management::base64;
use crate::encryption::key_management::{KeyMetadata, KeyStorage, KeyStorageError};
use crate::encryption::metadata::connection_source::MetadataConnectionSource;
use crate::encryption::metadata::manager::{MetadataQueryExecutor, MetadataRow};
use crate::encryption::schema_name::SchemaName;
use crate::encryption::schema_validator::{MetadataError, Row, SchemaQueryExecutor};
use crate::errors::plugin_error::{DriverError, PluginError};
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::{build_plugin_chain, run_force_open};
use crate::plugins::kms_encryption_plugin::KMS_ENCRYPTION_PLUGIN_CODE;
use crate::profile::ConfigurationProfile;
use crate::properties::Properties;
use crate::property_definition;

use jiff::Timestamp;
use zeroize::Zeroizing;

/// The timestamp text format the metadata and key queries cast columns to, which
/// `jiff` parses directly as a UTC [`Timestamp`].
const TIMESTAMP_FORMAT: &str = "YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"";

/// Single-quote escapes a value for interpolation into a SQL string literal by
/// doubling any embedded quote.
fn sql_escape(value: &str) -> String {
    value.replace('\'', "''")
}

/// Parses a Postgres timestamp rendered in [`TIMESTAMP_FORMAT`], defaulting to
/// the current time with a warn log when the text is absent or unparseable so a
/// single odd row does not fail the whole load.
fn parse_timestamp(text: Option<&str>, column: &str) -> Timestamp {
    match text.and_then(|t| t.parse::<Timestamp>().ok()) {
        Some(ts) => ts,
        None => {
            log::warn!("metadata column {column} held an unparseable timestamp; using now");
            Timestamp::now()
        }
    }
}

/// Parses an optional Postgres timestamp, returning `None` when the column is
/// null and `Some` otherwise, defaulting an unparseable value to the current
/// time with a warn log.
fn parse_optional_timestamp(text: Option<&str>, column: &str) -> Option<Timestamp> {
    text.map(|t| match t.parse::<Timestamp>().ok() {
        Some(ts) => ts,
        None => {
            log::warn!("metadata column {column} held an unparseable timestamp; using now");
            Timestamp::now()
        }
    })
}

/// Returns the text of a column, or an empty string when it is null or non-text.
fn text_or_empty(row: &[SqlValue], index: usize) -> String {
    row.get(index)
        .and_then(SqlValue::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Returns the text of a column, if present and non-null.
fn text_opt(row: &[SqlValue], index: usize) -> Option<&str> {
    row.get(index).and_then(SqlValue::as_str)
}

/// Returns the integer of a column, or an error naming it when it is null or
/// non-integer.
fn int_or_err(row: &[SqlValue], index: usize, column: &str) -> Result<i64, MetadataError> {
    row.get(index)
        .and_then(SqlValue::as_int)
        .ok_or_else(|| MetadataError::LoadFailed(format!("column {column} was not an integer")))
}

/// Decodes a base64 `hmac_key` column, treating a null or empty column as no key.
fn decode_hmac(text: Option<&str>) -> Result<Vec<u8>, MetadataError> {
    match text.filter(|t| !t.is_empty()) {
        Some(encoded) => base64::decode(encoded)
            .map_err(|_| MetadataError::LoadFailed("hmac_key was not valid base64".to_string())),
        None => Ok(Vec::new()),
    }
}

/// Maps a [`DriverError`] from a metadata query to a [`MetadataError`], keeping
/// only operator context.
fn query_error(err: DriverError) -> MetadataError {
    MetadataError::Query(err.to_string())
}

// -- Connection opening -------------------------------------------------------

/// The owned handles needed to open a metadata connection through the plugin
/// chain. Modeled on the blue/green monitor connection context: a plugin only
/// borrows these from its pipeline context, so they are gathered where they are
/// owned and reach the source through the service container.
pub struct WrapperMetadataSource<D: DriverDialect, P> {
    dialect: Arc<D>,
    parser: Arc<P>,
    original_url: String,
    configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
    core_services: Arc<CoreServicesContainer>,
    db_dialect: DatabaseDialect,
    host: HostSpec,
    props: Properties,
    schema: SchemaName,
    #[cfg(feature = "iam")]
    credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
}

impl<D, P> WrapperMetadataSource<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    /// Gathers the handles for opening metadata connections.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dialect: Arc<D>,
        parser: Arc<P>,
        original_url: String,
        configuration_profile: Option<Arc<ConfigurationProfile<D>>>,
        core_services: Arc<CoreServicesContainer>,
        db_dialect: DatabaseDialect,
        host: HostSpec,
        props: Properties,
        schema: SchemaName,
        #[cfg(feature = "iam")] credentials_handler: Option<Arc<dyn AwsCredentialsProviderHandler>>,
    ) -> Self {
        Self {
            dialect,
            parser,
            original_url,
            configuration_profile,
            core_services,
            db_dialect,
            host,
            props,
            schema,
            #[cfg(feature = "iam")]
            credentials_handler,
        }
    }

    /// The metadata schema these connections read from.
    pub fn schema(&self) -> &SchemaName {
        &self.schema
    }

    /// Opens a fresh connection whose plugin chain excludes the KMS encryption
    /// plugin, so a metadata read is never itself intercepted.
    pub async fn open_connection(&self) -> Result<D::Wrapper, PluginError> {
        let props = properties_without_kms_plugin(&self.props);

        let partial =
            PartialPluginService::new(props.clone(), self.original_url.clone(), self.db_dialect);
        let holder = PluginServiceHolder::<D>::Partial(partial);

        let plugins = build_plugin_chain(
            &props,
            self.configuration_profile.as_deref(),
            self.dialect.network_bound_methods(),
        )?;
        let cpm = ConnectionProviderManager::<D>::new();

        let ctx = PipelineContext::new(
            props,
            &*self.dialect,
            &*self.parser,
            &holder,
            Arc::clone(&self.core_services),
            &cpm,
            #[cfg(feature = "iam")]
            self.credentials_handler.as_deref(),
        );

        // Force-open: authentication plugins still supply credentials, while
        // plugins that manage the application connection (failover, initial
        // connection routing) leave this side connection alone.
        run_force_open::<D, P>(&plugins, &self.host, &ctx, None, true).await
    }
}

/// Clones `props` with the KMS encryption plugin code stripped from the
/// `wrapperPlugins` list, so the metadata connection's chain never carries it.
///
/// The chain builder reads plugin codes from this property; removing the code
/// here keeps the KMS plugin out of the built chain. When the property is unset
/// the default codes are used, which already exclude the KMS plugin, so no change
/// is needed. An emptied list is written back as the empty string so the builder
/// treats it as "no plugins" rather than falling back to the defaults.
fn properties_without_kms_plugin(props: &Properties) -> Properties {
    let mut out = props.clone();
    if let Some(raw) = out.get(property_definition::PLUGINS.name) {
        let remaining: Vec<&str> = raw
            .split(',')
            .map(str::trim)
            .filter(|code| !code.is_empty() && *code != KMS_ENCRYPTION_PLUGIN_CODE)
            .collect();
        out.set(property_definition::PLUGINS.name, remaining.join(","));
    }
    out
}

// -- Metadata executor --------------------------------------------------------

/// A [`MetadataQueryExecutor`] over one opened wrapper connection.
///
/// Holds the connection and the dialect so each query runs through
/// `dialect.query_executor(&mut wrapper).query_rows(...)`.
pub struct WrapperMetadataExecutor<D: DriverDialect> {
    wrapper: D::Wrapper,
    dialect: Arc<D>,
    schema: SchemaName,
}

impl<D: DriverDialect + 'static> WrapperMetadataExecutor<D> {
    /// The metadata join query, reading `hmac_key` as base64 text and the
    /// timestamp columns as fixed-format text so they map onto `SqlValue::Text`.
    fn metadata_join_query(&self) -> String {
        let schema = self.schema.quoted();
        format!(
            "SELECT em.table_name, em.column_name, em.encryption_algorithm, em.key_id, \
pg_catalog.to_char(em.created_at, '{fmt}'), pg_catalog.to_char(em.updated_at, '{fmt}'), \
ks.key_id, ks.name, ks.master_key_arn, ks.encrypted_data_key, \
pg_catalog.encode(ks.hmac_key, 'base64'), \
ks.key_spec, pg_catalog.to_char(ks.created_at, '{fmt}'), \
pg_catalog.to_char(ks.last_used_at, '{fmt}') \
FROM {schema}.encryption_metadata em \
LEFT JOIN {schema}.key_storage ks ON em.key_id OPERATOR(pg_catalog.=) ks.id",
            fmt = TIMESTAMP_FORMAT
        )
    }

    /// Maps one result row to a [`MetadataRow`], decoding the base64 `hmac_key`
    /// and parsing the fixed-format timestamp columns.
    fn map_row(row: &[SqlValue]) -> Result<MetadataRow, MetadataError> {
        let key_id = int_or_err(row, 3, "key_id")? as i32;
        Ok(MetadataRow {
            table_name: text_or_empty(row, 0),
            column_name: text_or_empty(row, 1),
            encryption_algorithm: text_or_empty(row, 2),
            key_id,
            created_at: parse_timestamp(text_opt(row, 4), "created_at"),
            updated_at: parse_timestamp(text_opt(row, 5), "updated_at"),
            key_uuid: text_or_empty(row, 6),
            key_name: text_or_empty(row, 7),
            master_key_arn: text_or_empty(row, 8),
            encrypted_data_key: text_or_empty(row, 9),
            hmac_key: decode_hmac(text_opt(row, 10))?,
            key_spec: text_or_empty(row, 11),
            key_created_at: parse_optional_timestamp(text_opt(row, 12), "key_created_at"),
            last_used_at: parse_optional_timestamp(text_opt(row, 13), "last_used_at"),
        })
    }
}

impl<D: DriverDialect + 'static> MetadataQueryExecutor for WrapperMetadataExecutor<D> {
    async fn load_metadata_rows(&mut self, _sql: &str) -> Result<Vec<MetadataRow>, MetadataError> {
        // The passed SQL selects the raw `bytea` hmac_key, which `SqlValue` cannot
        // carry; run the base64-wrapping variant built here instead.
        let sql = self.metadata_join_query();
        let mut executor = self.dialect.query_executor(&mut self.wrapper);
        let rows = executor.query_rows(&sql).await.map_err(query_error)?;
        rows.iter().map(|row| Self::map_row(row)).collect()
    }

    async fn resolve_oid(
        &mut self,
        table: &str,
        column: &str,
    ) -> Result<Vec<(u32, i16)>, MetadataError> {
        // Resolve the catalog object id and attribute number for a table.column,
        // reading both as integers. The table name is matched by its last segment
        // against pg_class.relname. Every same-named table across schemas is
        // returned (no LIMIT), restricted to relations that can carry a stored
        // column: ordinary and partitioned tables, views, materialized views, and
        // foreign tables.
        let relname = table.rsplit('.').next().unwrap_or(table);
        let sql = format!(
            "SELECT c.oid::int8, a.attnum::int8 \
FROM pg_catalog.pg_class c \
JOIN pg_catalog.pg_attribute a ON a.attrelid OPERATOR(pg_catalog.=) c.oid \
WHERE c.relname OPERATOR(pg_catalog.=) '{}' AND a.attname OPERATOR(pg_catalog.=) '{}' \
AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped \
AND c.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['r', 'p', 'v', 'm', 'f']::pg_catalog.\"char\"[])",
            sql_escape(relname),
            sql_escape(column)
        );
        let mut executor = self.dialect.query_executor(&mut self.wrapper);
        let rows = executor.query_rows(&sql).await.map_err(query_error)?;
        rows.iter()
            .map(|row| {
                let oid = int_or_err(row, 0, "oid")? as u32;
                let attnum = int_or_err(row, 1, "attnum")? as i16;
                Ok((oid, attnum))
            })
            .collect()
    }

    async fn dependent_views(
        &mut self,
        relations: &[String],
    ) -> Result<Vec<String>, MetadataError> {
        // A view's rewrite rule depends on every relation its definition reads,
        // so the views over a relation are the rule owners that depend on it.
        let names = relations
            .iter()
            .map(|name| format!("'{}'", sql_escape(name)))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT DISTINCT v.relname::pg_catalog.text \
FROM pg_catalog.pg_depend d \
JOIN pg_catalog.pg_rewrite r ON r.oid OPERATOR(pg_catalog.=) d.objid \
JOIN pg_catalog.pg_class v ON v.oid OPERATOR(pg_catalog.=) r.ev_class \
JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) d.refobjid \
WHERE d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_rewrite'::pg_catalog.regclass \
AND d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass \
AND v.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['v', 'm']::pg_catalog.\"char\"[]) \
AND v.oid OPERATOR(pg_catalog.<>) t.oid \
AND t.relname OPERATOR(pg_catalog.=) ANY (ARRAY[{names}]::pg_catalog.name[])"
        );
        let mut executor = self.dialect.query_executor(&mut self.wrapper);
        let rows = executor.query_rows(&sql).await.map_err(query_error)?;
        Ok(rows.iter().map(|row| text_or_empty(row, 0)).collect())
    }
}

/// An owning guard that yields a [`WrapperMetadataExecutor`] for one metadata
/// operation and drops its connection when the guard drops.
///
/// Dropping the wrapper closes the physical connection: the driver closes the
/// underlying connection on drop, so no async close is needed (and none is
/// possible from `Drop`).
pub struct WrapperMetadataGuard<D: DriverDialect> {
    executor: WrapperMetadataExecutor<D>,
}

impl<D: DriverDialect> Deref for WrapperMetadataGuard<D> {
    type Target = WrapperMetadataExecutor<D>;
    fn deref(&self) -> &Self::Target {
        &self.executor
    }
}

impl<D: DriverDialect> DerefMut for WrapperMetadataGuard<D> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.executor
    }
}

impl<D, P> MetadataConnectionSource for WrapperMetadataSource<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    type Executor = WrapperMetadataExecutor<D>;
    type Guard<'a>
        = WrapperMetadataGuard<D>
    where
        Self: 'a;

    async fn acquire(&self) -> Result<Self::Guard<'_>, MetadataError> {
        let wrapper = self
            .open_connection()
            .await
            .map_err(|e| MetadataError::Query(e.to_string()))?;
        Ok(WrapperMetadataGuard {
            executor: WrapperMetadataExecutor {
                wrapper,
                dialect: Arc::clone(&self.dialect),
                schema: self.schema.clone(),
            },
        })
    }
}

// -- Schema validation executor -----------------------------------------------

/// A [`SchemaQueryExecutor`] over one opened wrapper connection.
///
/// The driver executor has no parameter binding, so the `$1`/`$2` placeholders
/// the schema validator passes are substituted with single-quote-escaped values
/// before the query runs. The values are a schema name and a table name, both
/// validated identifiers rather than application input.
pub struct WrapperSchemaExecutor<D: DriverDialect> {
    wrapper: D::Wrapper,
    dialect: Arc<D>,
}

impl<D: DriverDialect + 'static> WrapperSchemaExecutor<D> {
    /// Builds a schema executor over an opened connection.
    pub fn new(wrapper: D::Wrapper, dialect: Arc<D>) -> Self {
        Self { wrapper, dialect }
    }
}

/// Substitutes `$1`, `$2`, ... placeholders with single-quote-escaped, quoted
/// literals.
///
/// Scans the SQL once, left to right, parsing the full run of digits after each
/// `$` so `$10` reads as index 10 rather than `$1` followed by `0`. Each
/// substituted literal is written to the output and never re-examined, so a
/// value that itself contains a `$N` sequence is left intact rather than treated
/// as a further placeholder. An index with no matching parameter is emitted
/// unchanged.
fn interpolate(sql: &str, params: &[&str]) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.char_indices().peekable();
    while let Some((_, ch)) = chars.next() {
        if ch != '$' {
            out.push(ch);
            continue;
        }
        // Read the run of digits following the `$`.
        let mut index = 0usize;
        let mut digits = String::new();
        while let Some(&(_, d)) = chars.peek()
            && let Some(value) = d.to_digit(10)
        {
            index = index * 10 + value as usize;
            digits.push(d);
            chars.next();
        }
        match params.get(index.wrapping_sub(1)) {
            // `$N` with a bound parameter: emit its escaped literal, which is not
            // re-scanned for further placeholders.
            Some(value) if !digits.is_empty() => {
                out.push('\'');
                out.push_str(&sql_escape(value));
                out.push('\'');
            }
            // A bare `$`, or an index with no parameter: leave it as written.
            _ => {
                out.push('$');
                out.push_str(&digits);
            }
        }
    }
    out
}

impl<D: DriverDialect + 'static> SchemaQueryExecutor for WrapperSchemaExecutor<D> {
    async fn query_scalars(
        &mut self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<Row>, MetadataError> {
        let interpolated = interpolate(sql, params);
        let mut executor = self.dialect.query_executor(&mut self.wrapper);
        let rows = executor
            .query_rows(&interpolated)
            .await
            .map_err(query_error)?;
        Ok(rows
            .into_iter()
            .map(|row| {
                Row::new(
                    row.into_iter()
                        .map(|value| match value {
                            SqlValue::Null => None,
                            SqlValue::Text(s) => Some(s),
                            SqlValue::Int(i) => Some(i.to_string()),
                            SqlValue::Bool(b) => Some(b.to_string()),
                        })
                        .collect(),
                )
            })
            .collect())
    }

    async fn execute(&mut self, sql: &str) -> Result<(), MetadataError> {
        let mut executor = self.dialect.query_executor(&mut self.wrapper);
        executor.query_rows(sql).await.map_err(query_error)?;
        Ok(())
    }
}

// -- Key storage --------------------------------------------------------------

/// Maps a [`DriverError`] to a [`KeyStorageError`], keeping only operator
/// context.
fn storage_error(err: DriverError) -> KeyStorageError {
    KeyStorageError::new(err.to_string())
}

/// SQL-backed [`KeyStorage`] over freshly opened wrapper connections.
///
/// Each operation opens its own short-lived connection whose chain excludes the
/// KMS plugin, runs its statement, and drops the connection. Values are
/// interpolated because the executor seam has no parameter binding; every
/// interpolated value is server-controlled key metadata (a base64 blob, an ARN,
/// a UUID, a name, a key spec, integer ids), single-quote escaped.
pub struct WrapperKeyStorage<D: DriverDialect, P> {
    source: Arc<WrapperMetadataSource<D, P>>,
}

impl<D, P> WrapperKeyStorage<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    /// Builds a key storage that opens connections through `source`.
    pub fn new(source: Arc<WrapperMetadataSource<D, P>>) -> Self {
        Self { source }
    }

    /// Opens a short-lived connection for one key-storage statement.
    async fn open(&self) -> Result<D::Wrapper, KeyStorageError> {
        self.source
            .open_connection()
            .await
            .map_err(|e| KeyStorageError::new(e.to_string()))
    }

    /// The quoted metadata schema.
    fn schema(&self) -> String {
        self.source.schema().quoted()
    }
}

impl<D, P> KeyStorage for WrapperKeyStorage<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    async fn insert_key(&self, meta: &KeyMetadata) -> Result<i32, KeyStorageError> {
        let created = meta
            .created_at
            .map(|t| t.to_string())
            .unwrap_or_else(|| Timestamp::now().to_string());
        let last_used = meta
            .last_used_at
            .map(|t| t.to_string())
            .unwrap_or_else(|| Timestamp::now().to_string());
        let hmac_b64 = base64::encode(&meta.hmac_key);
        let sql = format!(
            "INSERT INTO {schema}.key_storage \
(key_id, name, master_key_arn, encrypted_data_key, hmac_key, key_spec, created_at, last_used_at) \
VALUES ('{key_id}', '{name}', '{arn}', '{edk}', pg_catalog.decode('{hmac}', 'base64'), '{spec}', \
'{created}'::pg_catalog.timestamp, '{last_used}'::pg_catalog.timestamp) RETURNING id",
            schema = self.schema(),
            key_id = sql_escape(&meta.key_id),
            name = sql_escape(&meta.key_name),
            arn = sql_escape(&meta.master_key_arn),
            edk = sql_escape(&meta.encrypted_data_key),
            hmac = sql_escape(&hmac_b64),
            spec = sql_escape(&meta.key_spec),
            created = sql_escape(&created),
            last_used = sql_escape(&last_used),
        );

        let mut wrapper = self.open().await?;
        let mut executor = self.source.dialect.query_executor(&mut wrapper);
        let rows = executor.query_rows(&sql).await.map_err(storage_error)?;
        rows.first()
            .and_then(|row| row.first())
            .and_then(SqlValue::as_int)
            .map(|id| id as i32)
            .ok_or_else(|| KeyStorageError::new("insert did not return an id"))
    }

    async fn get_key_by_id(&self, id: i32) -> Result<Option<KeyMetadata>, KeyStorageError> {
        let sql = format!(
            "SELECT id, key_id, name, master_key_arn, encrypted_data_key, \
pg_catalog.encode(hmac_key, 'base64'), key_spec, \
pg_catalog.to_char(created_at, '{fmt}'), pg_catalog.to_char(last_used_at, '{fmt}') \
FROM {schema}.key_storage WHERE id OPERATOR(pg_catalog.=) {id}",
            fmt = TIMESTAMP_FORMAT,
            schema = self.schema(),
            id = id,
        );

        let mut wrapper = self.open().await?;
        let mut executor = self.source.dialect.query_executor(&mut wrapper);
        let rows = executor.query_rows(&sql).await.map_err(storage_error)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };

        let hmac_key = decode_hmac(text_opt(row, 5)).map_err(storage_error_from)?;
        Ok(Some(KeyMetadata {
            id: row.first().and_then(SqlValue::as_int).map(|v| v as i32),
            key_id: text_or_empty(row, 1),
            key_name: text_or_empty(row, 2),
            master_key_arn: text_or_empty(row, 3),
            encrypted_data_key: text_or_empty(row, 4),
            hmac_key: Zeroizing::new(hmac_key),
            key_spec: text_or_empty(row, 6),
            created_at: parse_optional_timestamp(text_opt(row, 7), "created_at"),
            last_used_at: parse_optional_timestamp(text_opt(row, 8), "last_used_at"),
        }))
    }

    async fn touch_key(&self, key_id: &str) -> Result<(), KeyStorageError> {
        let sql = format!(
            "UPDATE {schema}.key_storage SET last_used_at = pg_catalog.now() \
WHERE key_id OPERATOR(pg_catalog.=) '{key_id}'",
            schema = self.schema(),
            key_id = sql_escape(key_id),
        );
        let mut wrapper = self.open().await?;
        let mut executor = self.source.dialect.query_executor(&mut wrapper);
        executor.query_rows(&sql).await.map_err(storage_error)?;
        Ok(())
    }
}

/// Maps a [`MetadataError`] from base64 decoding to a [`KeyStorageError`].
fn storage_error_from(err: MetadataError) -> KeyStorageError {
    KeyStorageError::new(err.to_string())
}

// -- Metadata bootstrap -------------------------------------------------------

/// The DB-backed metadata bootstrap: validates the schema, loads the index, and
/// starts the background refresh.
///
/// Stored on `EncryptionServices` behind the object-safe
/// [`MetadataBootstrap`](crate::encryption_services::MetadataBootstrap) trait so
/// its generic parameters do not leak into the non-generic services handle.
pub struct WrapperMetadataBootstrap<D: DriverDialect, P> {
    source: Arc<WrapperMetadataSource<D, P>>,
    refresh_interval: jiff::Span,
    background_refresh_enabled: bool,
}

impl<D, P> WrapperMetadataBootstrap<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    /// Builds the bootstrap over a metadata source, carrying the refresh cadence.
    pub fn new(
        source: Arc<WrapperMetadataSource<D, P>>,
        refresh_interval: jiff::Span,
        background_refresh_enabled: bool,
    ) -> Self {
        Self {
            source,
            refresh_interval,
            background_refresh_enabled,
        }
    }
}

impl<D, P> crate::encryption_services::MetadataBootstrap for WrapperMetadataBootstrap<D, P>
where
    D: DriverDialect + 'static,
    P: ConnectionStringParser + 'static,
{
    fn load<'a>(
        &'a self,
        manager: Arc<crate::encryption::metadata::MetadataManager>,
    ) -> Pin<
        Box<dyn Future<Output = Result<crate::encryption::RefreshHandle, PluginError>> + Send + 'a>,
    > {
        Box::pin(async move {
            use crate::encryption::schema_validator::SchemaValidator;
            use crate::encryption::spawn_refresh;

            // Validate the schema over a dedicated connection, then load the
            // metadata index into the shared manager.
            let validator = SchemaValidator::new(self.source.schema().clone());
            {
                let wrapper = self.source.open_connection().await?;
                let mut schema_executor =
                    WrapperSchemaExecutor::new(wrapper, Arc::clone(&self.source.dialect));
                validator.validate(&mut schema_executor).await?;
            }

            {
                let mut guard = self.source.acquire().await?;
                manager.load_all_metadata(&mut *guard).await?;
            }

            // Start the background refresh. When disabled, spawn a task on an
            // interval far enough out that it never fires before shutdown stops
            // it; this keeps one handle type without a background read.
            let interval = if self.background_refresh_enabled {
                self.refresh_interval
            } else {
                jiff::Span::new().hours(24 * 365)
            };
            Ok(spawn_refresh(manager, Arc::clone(&self.source), interval))
        })
    }

    fn refresh<'a>(
        &'a self,
        manager: &'a crate::encryption::metadata::MetadataManager,
    ) -> Pin<Box<dyn Future<Output = Result<(), PluginError>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.source.acquire().await?;
            manager.refresh(&mut *guard).await?;
            Ok(())
        })
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::{interpolate, sql_escape};
    use rstest::rstest;

    #[rstest]
    #[case("SELECT 1 WHERE a = $1", &["x"], "SELECT 1 WHERE a = 'x'")]
    #[case("a = $1 AND b = $2", &["x", "y"], "a = 'x' AND b = 'y'")]
    // A single quote in a value is doubled, not left to break out of the literal.
    #[case("a = $1", &["O'Brien"], "a = 'O''Brien'")]
    // $10 is one index, not $1 followed by a literal 0.
    #[case(
        "a = $1 AND j = $10",
        &["one", "", "", "", "", "", "", "", "", "ten"],
        "a = 'one' AND j = 'ten'"
    )]
    fn interpolate_substitutes_each_placeholder(
        #[case] sql: &str,
        #[case] params: &[&str],
        #[case] expected: &str,
    ) {
        assert_eq!(interpolate(sql, params), expected);
    }

    #[test]
    fn interpolate_does_not_re_substitute_a_value_that_looks_like_a_placeholder() {
        // The value bound to $2 contains the text "$1". A pass that re-scanned
        // substituted text could replace that "$1" with the first value; a
        // single left-to-right pass leaves it intact.
        let out = interpolate("a = $1 AND b = $2", &["a", "b$1"]);
        assert_eq!(out, "a = 'a' AND b = 'b$1'");
    }

    #[test]
    fn interpolate_leaves_an_index_with_no_parameter_untouched() {
        assert_eq!(interpolate("a = $2", &["only-one"]), "a = $2");
    }

    #[test]
    fn interpolate_leaves_a_bare_dollar_sign_untouched() {
        assert_eq!(interpolate("cost $ and $1", &["x"]), "cost $ and 'x'");
    }

    #[test]
    fn sql_escape_doubles_single_quotes() {
        assert_eq!(sql_escape("O'Brien"), "O''Brien");
        assert_eq!(sql_escape("plain"), "plain");
    }

    mod open_connection {
        use std::sync::Arc;

        use rstest::rstest;

        use super::super::WrapperMetadataSource;
        use crate::core_services_container::CoreServicesContainer;
        use crate::database_dialect::DatabaseDialect;
        use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
        use crate::encryption::schema_name::SchemaName;
        use crate::host_info::{HostRole, HostSpec};
        use crate::properties::Properties;
        use crate::property_definition;
        use crate::tests::mock::{MockDialect, MockParser};

        const CLUSTER: &str = "my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com";

        fn source(plugins: &str) -> WrapperMetadataSource<MockDialect, MockParser> {
            let mut props = Properties::new();
            props.set("host", CLUSTER);
            props.set("port", "5432");
            props.set(property_definition::PLUGINS.name, plugins);
            WrapperMetadataSource::new(
                Arc::new(MockDialect),
                Arc::new(MockParser),
                format!("mock://{CLUSTER}:5432"),
                None,
                Arc::new(CoreServicesContainer::new()),
                DatabaseDialect::AuroraPg(AuroraPgDialect),
                HostSpec::new(
                    "my-cluster".to_string(),
                    CLUSTER.to_string(),
                    5432,
                    HostRole::Writer,
                    0,
                ),
                props,
                SchemaName::default(),
                #[cfg(feature = "iam")]
                None,
            )
        }

        // The metadata connection is a side connection: plugins that only make
        // sense on the application connection, such as failover, must not stop it
        // from opening.
        #[rstest]
        #[case::kms_only("sqlParser,kmsEncryption")]
        #[case::failover_before_kms("sqlParser,failover,kmsEncryption")]
        #[case::failover_after_kms("sqlParser,kmsEncryption,failover")]
        #[tokio::test]
        async fn test_open_connection_with_plugin_chain_opens(#[case] plugins: &str) {
            let result = source(plugins).open_connection().await;
            assert!(result.is_ok(), "open_connection failed: {:?}", result.err());
        }
    }
}
