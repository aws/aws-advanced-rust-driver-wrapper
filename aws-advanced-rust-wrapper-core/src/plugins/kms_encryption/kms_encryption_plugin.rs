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

//! Client-side column encryption plugin.
//!
//! Consumes the SQL analysis produced by the SQL parser plugin and encrypts the
//! bound parameters of a write before the statement reaches the database. It
//! must run after the SQL parser so the analysis it reads is already in the
//! shared [`SqlContext`]; the chain builder enforces
//! that ordering and this plugin keeps a backstop that refuses to run a SQL
//! statement whose analysis is absent.
//!
//! The write-side encryption is layered on top in a later change; for now
//! `execute` initializes once and passes through after the backstop.
//!
//! Views are not supported. A column read through a view is not matched to its
//! base table's encryption metadata, so it is returned as stored ciphertext, and
//! a write through a view is not encrypted by the wrapper. Read and write the
//! base table directly.

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::Error;
use crate::parameter_substitution::ParameterSubstitution;
use crate::parser::sql_context::{AnalysisLimitation, SqlContext};
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager::PluginChain;
use crate::plugins::connection_plugin::{
    ConnectionPlugin as ConnectionPluginEnum, ExecuteFunc, ExecuteOutput,
};
use crate::plugins::connection_plugin_trait::ConnectionPlugin;
use crate::plugins::kms_encryption::audit_logger::AuditOp;
use crate::plugins::kms_encryption::config::EncryptionConfig;
use crate::plugins::kms_encryption::encryption_service;
use crate::plugins::kms_encryption::errors::EncryptionError;
use crate::plugins::kms_encryption::param_encoder::ParamEncoder;
use crate::plugins::kms_encryption::services::EncryptionServices;
use crate::plugins::sql_parser_plugin::SQL_PARSER_PLUGIN_CODE;

/// Plugin code used in `wrapper_plugins` to enable client-side column encryption.
pub const KMS_ENCRYPTION_PLUGIN_CODE: &str = ConnectionPluginEnum::KMS_ENCRYPTION_CODE;

/// Consumer plugin that encrypts write parameters using the shared SQL analysis.
///
/// Subscribes to every method so it observes each statement, and reads the
/// analysis the SQL parser recorded in the pipeline `SqlContext`. Before each
/// statement it makes sure the connection's metadata index is loaded and
/// current. The plugin chain is built per connection, so a plugin instance is
/// per connection, and it owns that connection's [`EncryptionServices`].
pub struct KmsEncryptionPlugin {
    subscribed_methods: HashSet<&'static str>,
    config: EncryptionConfig,
    /// Set once at connect time, after the open pipeline has run: building the
    /// services needs the connected host and the confirmed database dialect.
    services: OnceLock<Arc<EncryptionServices>>,
}

impl KmsEncryptionPlugin {
    /// A plugin for the given resolved encryption configuration, with no
    /// services attached yet.
    pub fn new(config: EncryptionConfig) -> Self {
        Self {
            subscribed_methods: HashSet::from([db_method::ALL]),
            config,
            services: OnceLock::new(),
        }
    }

    /// This connection's encryption services, if they have been attached.
    pub fn services(&self) -> Option<&Arc<EncryptionServices>> {
        self.services.get()
    }

    /// Attaches this connection's encryption services. Returns `false`, leaving
    /// the existing services in place, when services were already attached.
    pub fn attach_services(&self, services: Arc<EncryptionServices>) -> bool {
        self.services.set(services).is_ok()
    }

    /// Makes sure the metadata index is loaded and not older than the cache
    /// expiration before the statement runs.
    ///
    /// The first statement runs the bootstrap (schema validation, first load,
    /// background refresh); later statements only check the index's age, see
    /// [`EncryptionServices::ensure_metadata_current`]. With no services (plugin
    /// enabled but nothing attached) this is a no-op.
    async fn ensure_initialized(&self) -> Result<(), Error> {
        if let Some(services) = self.services() {
            services.ensure_metadata_current().await?;
        }
        Ok(())
    }
}

/// The encryption services of the KMS encryption plugin in `plugins`, or `None`
/// when the chain has no KMS plugin or its services are not attached.
pub fn encryption_services(plugins: &PluginChain) -> Option<&Arc<EncryptionServices>> {
    kms_plugin(plugins).and_then(KmsEncryptionPlugin::services)
}

/// Attaches `services` to the KMS encryption plugin in `plugins`. Returns
/// `false` when the chain has no KMS plugin or its services were already
/// attached.
pub fn attach_encryption_services(
    plugins: &PluginChain,
    services: Arc<EncryptionServices>,
) -> bool {
    kms_plugin(plugins).is_some_and(|plugin| plugin.attach_services(services))
}

/// The KMS encryption plugin in `plugins`, if the chain has one.
fn kms_plugin(plugins: &PluginChain) -> Option<&KmsEncryptionPlugin> {
    plugins.as_slice().iter().find_map(|plugin| match plugin {
        ConnectionPluginEnum::KmsEncryptionPlugin(kms) => Some(kms.as_ref()),
        _ => None,
    })
}

/// Whether `execute` must refuse the statement because its SQL analysis is
/// missing. A statement carrying SQL needs the parser's analysis ahead of it; a
/// parser that ran always records `statement_types`, so its absence is the
/// signal that the parser never ran. A call with no SQL needs no analysis.
fn needs_analysis_backstop(sql: Option<&str>, analysis_present: bool) -> bool {
    sql.is_some() && !analysis_present
}

/// The error returned when a statement reaches this plugin without the SQL
/// parser's analysis ahead of it. Names both plugin codes so the misconfiguration
/// is actionable.
fn missing_analysis_error() -> Error {
    Error::configuration(format!(
        "{KMS_ENCRYPTION_PLUGIN_CODE} requires {SQL_PARSER_PLUGIN_CODE} ahead of it in the plugin \
         chain, but the statement carried no SQL analysis"
    ))
}

/// The config is identity for comparison via its stable scalar fields; the
/// subscription is fixed, so compare the region,
/// metadata schema, and flags that distinguish one configuration from another.
impl PartialEq for KmsEncryptionPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
            && self.config.kms_region == other.config.kms_region
            && self.config.encryption_metadata_schema == other.config.encryption_metadata_schema
            && self.config.metadata_cache_enabled == other.config.metadata_cache_enabled
            && self.config.data_key_cache_enabled == other.config.data_key_cache_enabled
            && self.config.audit_logging_enabled == other.config.audit_logging_enabled
            && self.config.write_mapping == other.config.write_mapping
            && self.config.return_unverified_data == other.config.return_unverified_data
    }
}

impl Eq for KmsEncryptionPlugin {}

impl std::fmt::Debug for KmsEncryptionPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KmsEncryptionPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ConnectionPlugin for KmsEncryptionPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    /// Initialize once, refuse a SQL statement whose analysis is missing, then
    /// encrypt the write's mapped parameters before the statement reaches the
    /// database.
    async fn execute<'a, D, P>(
        &'a self,
        _plugins: &[ConnectionPluginEnum],
        wrapper: D::Wrapper,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
        execute_func: ExecuteFunc<'a, D>,
    ) -> ExecuteOutput<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
        D::Wrapper: 'a,
    {
        if let Err(e) = self.ensure_initialized().await {
            return (Some(wrapper), Err(e));
        }

        let analysis_present = ctx.sql_context().statement_types.is_some();
        if needs_analysis_backstop(ctx.sql, analysis_present) {
            return (Some(wrapper), Err(missing_analysis_error()));
        }

        // Only a call carrying encryption services can encrypt; without them
        // (the plugin is enabled but no services were attached yet) pass through.
        let Some(services) = self.services() else {
            return execute_func(wrapper).await;
        };

        // Parameters are encrypted when the statement runs, not when it is
        // prepared.
        if binds_no_values(method) {
            return execute_func(wrapper).await;
        }

        let analysis = ctx.sql_context();
        let plan = match plan_substitution(&analysis, ctx.param_encoder(), services).await {
            Ok(plan) => plan,
            Err(e) => return (Some(wrapper), Err(e)),
        };

        if !plan.is_empty() {
            ctx.set_parameter_substitution(plan);
        }
        execute_func(wrapper).await
    }
}

/// Whether `method` prepares or inspects a statement without binding parameter
/// values.
fn binds_no_values(method: &DBMethod) -> bool {
    matches!(
        method.name(),
        db_method::PREPARE | db_method::PREPARE_TYPED | db_method::DESCRIBE
    )
}

/// Splits a `"table.column"` identifier on its last `.`, so a schema-qualified
/// or dotted table name keeps its column as the final segment. A string with no
/// `.` has no column and yields `None`.
fn split_table_column(identifier: &str) -> Option<(&str, &str)> {
    identifier
        .rsplit_once('.')
        .filter(|(table, column)| !table.is_empty() && !column.is_empty())
}

/// Whether `tables` names any table the metadata marks as having encrypted
/// columns.
fn any_table_encrypted(tables: Option<&Vec<String>>, services: &EncryptionServices) -> bool {
    tables.is_some_and(|tables| {
        tables
            .iter()
            .any(|table| services.metadata().table_has_encrypted_columns(table))
    })
}

/// Builds the parameter-substitution plan for a write, applying the refusal
/// policy for statement shapes that cannot be encrypted safely.
///
/// Returns an empty plan to pass the statement through unchanged, a populated
/// plan to substitute the encrypted ordinals, or
/// [`EncryptionError::UnsupportedStatement`] to refuse the statement before any
/// database call. The error message is a fixed shape description and never
/// carries a value or literal from the statement.
async fn plan_substitution(
    analysis: &SqlContext,
    encoder: Option<&(dyn ParamEncoder + Sync)>,
    services: &EncryptionServices,
) -> Result<ParameterSubstitution, Error> {
    let empty_mapping = std::collections::HashMap::new();
    let mapping = analysis.param_mapping.as_ref().unwrap_or(&empty_mapping);
    let no_limitations = Vec::new();
    let limitations = analysis.limitations.as_ref().unwrap_or(&no_limitations);
    let has_encrypted_table = any_table_encrypted(analysis.tables.as_ref(), services);

    // Zero-overhead pass-through: nothing mapped and no encrypted table involved,
    // so there is nothing to encrypt and no shape to refuse.
    if mapping.is_empty() && !has_encrypted_table && limitations.is_empty() {
        return Ok(ParameterSubstitution::default());
    }

    // Refuse unsafe shapes before encrypting anything.
    refuse_unsafe_shapes(limitations, analysis.tables.as_ref(), services)?;

    let mut plan = ParameterSubstitution::default();

    // Every encrypted column an ordinal touches, from writes (the mapping) and
    // from WHERE comparisons (a limitation). A WHERE-compared parameter is
    // encrypted like a written one: randomized encryption means the ciphertext
    // differs every time and the equality never matches stored data (the query
    // returns no rows), but the value goes to the server as ciphertext, never
    // plaintext.
    let mut targets: Vec<(u32, String, String)> = mapping
        .iter()
        .filter_map(|(ordinal, identifier)| {
            let (table, column) = split_table_column(identifier)?;
            services
                .metadata()
                .get_column_config(table, column)
                .map(|_| (*ordinal, table.to_string(), column.to_string()))
        })
        .collect();
    targets.extend(compared_encrypted_ordinals(limitations, services));

    // Nothing resolves to a configured encrypted column: a shape-only refusal
    // pass (e.g. multi-statement) has already run, so there is nothing to
    // substitute.
    if targets.is_empty() {
        return Ok(plan);
    }

    // An encrypted target with no encoder cannot be probed. Passing it through
    // would send an encrypted column as plaintext with no error, so fail loud.
    let Some(encoder) = encoder else {
        return Err(EncryptionError::UnsupportedStatement(
            "a parameter maps an encrypted column but no parameter encoder is attached".to_string(),
        )
        .into());
    };

    // Encrypt in sorted ordinal order so audit and substitution order is stable.
    targets.sort_by_key(|(ordinal, _, _)| *ordinal);
    for (ordinal, table, column) in targets {
        encrypt_ordinal(&mut plan, ordinal, &table, &column, encoder, services).await?;
    }

    Ok(plan)
}

/// Encrypts one `$N` parameter and records the substitution, looking up the
/// column's key and encoding the bound value. A SQL NULL is left unsubstituted.
async fn encrypt_ordinal(
    plan: &mut ParameterSubstitution,
    ordinal: u32,
    table: &str,
    column: &str,
    encoder: &(dyn ParamEncoder + Sync),
    services: &EncryptionServices,
) -> Result<(), Error> {
    let Some(config) = services.metadata().get_column_config(table, column) else {
        return Ok(());
    };

    let (marker, bytes) = encoder.encode(ordinal)?;
    // SQL NULL stays NULL: no substitution for this ordinal.
    let Some(plaintext) = bytes else {
        return Ok(());
    };

    let (data_key, hmac_key) = services.keys().data_key_for(&config).await?;
    let ciphertext = encryption_service::encrypt(
        &plaintext,
        config.key_id as u32,
        marker,
        &data_key,
        &hmac_key,
        config.algorithm,
    )?;
    plan.by_ordinal.insert(ordinal, ciphertext);
    services.audit().record(
        AuditOp::Encrypt,
        &config.column_identifier(),
        config.algorithm,
        config.key_id,
    );
    Ok(())
}

/// The `(ordinal, table, column)` of every parameter compared against a
/// configured encrypted column, read from the `ParameterComparedToColumn`
/// limitations. A comparison against an unencrypted column is ignored.
fn compared_encrypted_ordinals(
    limitations: &[AnalysisLimitation],
    services: &EncryptionServices,
) -> Vec<(u32, String, String)> {
    limitations
        .iter()
        .filter_map(|limitation| match limitation {
            AnalysisLimitation::ParameterComparedToColumn { ordinal, column } => {
                let (table, column_name) = split_table_column(column)?;
                services
                    .metadata()
                    .get_column_config(table, column_name)
                    .map(|_| (*ordinal, table.to_string(), column_name.to_string()))
            }
            _ => None,
        })
        .collect()
}

/// Applies the refusal policy for statement shapes, inspecting the recorded
/// limitations against the metadata. Returns an error to refuse the statement
/// before any database call; `Ok(())` lets it proceed.
fn refuse_unsafe_shapes(
    limitations: &[AnalysisLimitation],
    tables: Option<&Vec<String>>,
    services: &EncryptionServices,
) -> Result<(), Error> {
    let metadata = services.metadata();

    for limitation in limitations {
        match limitation {
            // A literal, expression, or sub-query written to an encrypted column
            // cannot be encrypted, so refuse rather than write plaintext.
            AnalysisLimitation::NonParameterValueWritten { column } => {
                if let Some((table, column)) = split_table_column(column)
                    && metadata.is_column_encrypted(table, column)
                {
                    return Err(unsupported(
                        "a non-parameter value is written to an encrypted column",
                    ));
                }
            }
            // A parameter compared against an encrypted column is encrypted (in
            // plan_substitution) rather than sent as plaintext. Randomized
            // encryption means the ciphertext differs every time, so the
            // comparison never matches stored data and returns no rows; warn so a
            // silent empty result is explained.
            AnalysisLimitation::ParameterComparedToColumn { column, .. } => {
                if let Some((table, column_name)) = split_table_column(column)
                    && metadata.is_column_encrypted(table, column_name)
                {
                    log::warn!(
                        "a parameter is compared against encrypted column {column}; \
                         it is encrypted before being sent, and because encryption is randomized \
                         the comparison will not match stored data and returns no rows"
                    );
                }
            }
            // An unreadable statement, or a write whose target columns could not
            // be established, is only unsafe when it involves a confirmed
            // encrypted table; otherwise warn and run.
            AnalysisLimitation::UnreadableStatement => {
                if any_table_encrypted(tables, services) {
                    return Err(unsupported(
                        "a statement that could not be parsed involves an encrypted table",
                    ));
                }
                log::warn!(
                    "a statement could not be parsed; it involves no confirmed encrypted table and will run as written"
                );
            }
            // A write whose target columns cannot be listed (no column list,
            // `INSERT ... SELECT`, `DEFAULT VALUES`) may never touch an encrypted
            // column, so it runs. Parameters an annotation mapped are still
            // encrypted; any plaintext that reaches an encrypted column is
            // rejected by the required enforcement trigger.
            AnalysisLimitation::WriteColumnsNotEstablished { table } => {
                let table_encrypted = table
                    .as_deref()
                    .is_some_and(|t| metadata.table_has_encrypted_columns(t))
                    || any_table_encrypted(tables, services);
                if table_encrypted {
                    log::warn!(
                        "a write to a table with encrypted columns has target columns that could \
                         not be established; it runs as written and relies on the enforcement \
                         trigger to reject plaintext"
                    );
                }
            }
            // A computed select-list item over an encrypted column is evaluated
            // by the server on ciphertext, and the result column carries no
            // base column to decrypt. The statement runs; warn that the value
            // returned is not the decrypted column.
            AnalysisLimitation::ColumnReadThroughExpression { column } => {
                if let Some((table, column_name)) = split_table_column(column)
                    && metadata.is_column_encrypted(table, column_name)
                {
                    log::warn!(
                        "encrypted column {column} is used in an expression or set operation \
                         in the select list; the server computes that value from ciphertext, \
                         so it is returned as computed and not decrypted"
                    );
                }
            }
            // One parameter written to several columns cannot be mapped to a
            // single column; if any target is encrypted, refuse.
            AnalysisLimitation::ParameterWrittenToSeveralColumns { columns, .. } => {
                let any_encrypted = columns.iter().any(|column| {
                    split_table_column(column)
                        .is_some_and(|(table, column)| metadata.is_column_encrypted(table, column))
                });
                if any_encrypted {
                    return Err(unsupported(
                        "one parameter is written to several columns, at least one encrypted",
                    ));
                }
            }
        }
    }

    Ok(())
}

/// An `UnsupportedStatement` error for a refused shape. The `description` is fixed
/// text describing the shape, never a value or literal from the statement.
fn unsupported(description: &str) -> Error {
    Error::Encryption(EncryptionError::UnsupportedStatement(
        description.to_string(),
    ))
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use crate::parser::statement_type::StatementType;
    use crate::plugins::kms_encryption::MetadataManager;
    use crate::plugins::kms_encryption::audit_logger::AuditLogger;
    use crate::plugins::kms_encryption::metadata::{MetadataQueryExecutor, MetadataRow};
    use crate::plugins::kms_encryption::param_encoder::EncodedParam;
    use crate::plugins::kms_encryption::schema_name::SchemaName;
    use crate::plugins::kms_encryption::schema_validator::MetadataError;
    use crate::plugins::kms_encryption::services::{
        DataKeyFuture, DataKeySource, InMemoryDataKeySource,
    };
    use crate::plugins::kms_encryption::type_marker::{
        AES_256_GCM, EncryptionAlgorithm, TypeMarker,
    };
    use crate::properties::Properties;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use zeroize::Zeroizing;

    /// A placeholder config built from empty properties with a fixed region, so
    /// tests exercise the plugin without touching process environment.
    fn test_config() -> EncryptionConfig {
        EncryptionConfig::from_properties(&Properties::new(), |_| Some("us-east-1".to_string()))
            .expect("placeholder config builds")
    }

    // -- Write-path test harness ----------------------------------------------

    /// A fixed data key and HMAC key the mock source hands out, so a ciphertext
    /// can be decrypted back in the assertions.
    const TEST_DATA_KEY: [u8; 32] = [0x11; 32];
    const TEST_HMAC_KEY: [u8; 32] = [0x22; 32];

    /// A fixed timestamp for metadata rows.
    fn ts() -> jiff::Timestamp {
        "2024-01-01T00:00:00Z".parse().unwrap()
    }

    /// A metadata executor returning scripted rows and `table.column` → OID
    /// resolutions, so a `MetadataManager` can be populated without a database.
    #[derive(Default)]
    struct MockMetaExecutor {
        rows: Vec<MetadataRow>,
        oids: HashMap<(String, String), Vec<(u32, i16)>>,
    }

    impl MockMetaExecutor {
        fn with_column(mut self, table: &str, column: &str, key_id: i32) -> Self {
            self.rows.push(MetadataRow {
                table_name: table.to_string(),
                column_name: column.to_string(),
                encryption_algorithm: AES_256_GCM.to_string(),
                key_id,
                created_at: ts(),
                updated_at: ts(),
                key_uuid: "11111111-1111-1111-1111-111111111111".to_string(),
                key_name: "primary".to_string(),
                master_key_arn: "arn:aws:kms:us-east-1:0:key/abc".to_string(),
                encrypted_data_key: "ZW5jcnlwdGVk".to_string(),
                hmac_key: TEST_HMAC_KEY.to_vec(),
                key_spec: "AES_256".to_string(),
                key_created_at: Some(ts()),
                last_used_at: Some(ts()),
            });
            let oid = 16384 + self.oids.len() as u32;
            self.oids
                .insert((table.to_string(), column.to_string()), vec![(oid, 1)]);
            self
        }
    }

    impl MetadataQueryExecutor for MockMetaExecutor {
        async fn load_metadata_rows(
            &mut self,
            _sql: &str,
        ) -> Result<Vec<MetadataRow>, MetadataError> {
            Ok(self.rows.clone())
        }

        async fn resolve_oid(
            &mut self,
            table: &str,
            column: &str,
        ) -> Result<Vec<(u32, i16)>, MetadataError> {
            Ok(self
                .oids
                .get(&(table.to_string(), column.to_string()))
                .cloned()
                .unwrap_or_default())
        }
    }

    /// Builds a metadata manager pre-populated with the executor's scripted
    /// columns through the normal load path.
    async fn metadata_with(executor: MockMetaExecutor) -> MetadataManager {
        let manager = MetadataManager::new(SchemaName::default());
        let mut executor = executor;
        manager.load_all_metadata(&mut executor).await.unwrap();
        manager
    }

    /// Builds encryption services whose metadata is populated with `columns`
    /// (each `(table, column, key_id)`) and whose data-key source hands out the
    /// fixed test keys for every key id used.
    async fn services_with_columns(columns: &[(&str, &str, i32)]) -> EncryptionServices {
        let mut executor = MockMetaExecutor::default();
        let mut source = InMemoryDataKeySource::new();
        for (table, column, key_id) in columns {
            executor = executor.with_column(table, column, *key_id);
            source = source.with_key(*key_id, TEST_DATA_KEY.to_vec(), TEST_HMAC_KEY.to_vec());
        }
        EncryptionServices::new(
            test_config(),
            metadata_with(executor).await,
            Box::new(source),
            AuditLogger::new(false),
        )
    }

    /// A scripted probe result for one ordinal.
    #[derive(Clone)]
    enum Probe {
        /// A non-null value: marker plus plaintext wire bytes.
        Value(TypeMarker, Vec<u8>),
        /// SQL NULL: a marker and no bytes.
        Null(TypeMarker),
        /// The value's type has no cross-wrapper serialization.
        Unsupported,
    }

    /// A mock encoder scripted per ordinal. Records every ordinal it was asked to
    /// encode so a test can assert it was only read, never mutated.
    struct MockEncoder {
        by_ordinal: HashMap<u32, Probe>,
        encode_calls: Mutex<Vec<u32>>,
        len: usize,
    }

    impl MockEncoder {
        fn new(entries: &[(u32, Probe)]) -> Self {
            let by_ordinal: HashMap<u32, Probe> = entries.iter().cloned().collect();
            let len = by_ordinal.keys().copied().max().unwrap_or(0) as usize;
            Self {
                by_ordinal,
                encode_calls: Mutex::new(Vec::new()),
                len,
            }
        }

        fn encode_calls(&self) -> Vec<u32> {
            self.encode_calls.lock().unwrap().clone()
        }
    }

    impl ParamEncoder for MockEncoder {
        fn encode(&self, ordinal: u32) -> Result<EncodedParam, EncryptionError> {
            self.encode_calls.lock().unwrap().push(ordinal);
            match self.by_ordinal.get(&ordinal) {
                Some(Probe::Value(marker, bytes)) => {
                    Ok((*marker, Some(zeroize::Zeroizing::new(bytes.clone()))))
                }
                Some(Probe::Null(marker)) => Ok((*marker, None)),
                Some(Probe::Unsupported) | None => Err(EncryptionError::UnsupportedParameterType),
            }
        }

        fn len(&self) -> usize {
            self.len
        }
    }

    /// A data-key source that records every key id requested, to confirm the
    /// write path never reaches keys for a column it did not encrypt.
    struct RecordingKeySource {
        requested: Mutex<Vec<i32>>,
    }

    impl RecordingKeySource {
        fn new() -> Self {
            Self {
                requested: Mutex::new(Vec::new()),
            }
        }
    }

    impl DataKeySource for RecordingKeySource {
        fn data_key_for<'a>(
            &'a self,
            config: &'a crate::plugins::kms_encryption::ColumnEncryptionConfig,
        ) -> DataKeyFuture<'a> {
            self.requested.lock().unwrap().push(config.key_id);
            Box::pin(async {
                Ok((
                    Zeroizing::new(TEST_DATA_KEY.to_vec()),
                    Zeroizing::new(TEST_HMAC_KEY.to_vec()),
                ))
            })
        }

        fn data_key_by_id(&self, key_id: i32) -> DataKeyFuture<'_> {
            self.requested.lock().unwrap().push(key_id);
            Box::pin(async {
                Ok((
                    Zeroizing::new(TEST_DATA_KEY.to_vec()),
                    Zeroizing::new(TEST_HMAC_KEY.to_vec()),
                ))
            })
        }
    }

    /// A `SqlContext` carrying the write-analysis fields the plan reads, with
    /// `statement_types` set so it is a complete analysis.
    fn analysis(
        tables: Vec<&str>,
        mapping: &[(u32, &str)],
        limitations: Vec<AnalysisLimitation>,
    ) -> SqlContext {
        SqlContext {
            statement_types: Some(vec![StatementType::Write]),
            tables: Some(tables.into_iter().map(str::to_string).collect()),
            param_mapping: Some(
                mapping
                    .iter()
                    .map(|(ord, col)| (*ord, col.to_string()))
                    .collect(),
            ),
            limitations: Some(limitations),
            ..Default::default()
        }
    }

    #[test]
    fn subscribes_to_all_methods() {
        let plugin = KmsEncryptionPlugin::new(test_config());
        assert!(plugin.subscribed_methods().contains(db_method::ALL));
    }

    // -- Write-path behavior ---------------------------------------------------

    #[tokio::test]
    async fn mapped_encrypted_column_is_encrypted_and_audited() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder =
            MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, b"123-45-6789".to_vec()))]);
        let ctx = analysis(vec!["users"], &[(1, "users.ssn")], vec![]);

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        let ciphertext = plan.get(1).expect("ordinal 1 is substituted");
        // The ciphertext decrypts back to the original plaintext with the keys the
        // mock source handed out.
        let (marker, plaintext) = encryption_service::decrypt(
            ciphertext,
            &TEST_DATA_KEY,
            &TEST_HMAC_KEY,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert_eq!(&plaintext[..], b"123-45-6789");
    }

    #[tokio::test]
    async fn parameter_compared_to_encrypted_column_is_encrypted() {
        // `WHERE ssn = $1` against an encrypted column: the compared parameter is
        // encrypted before being sent, so the plaintext never reaches the server.
        // The comparison is recorded as a limitation, not a write mapping.
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder =
            MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, b"123-45-6789".to_vec()))]);
        let ctx = analysis(
            vec!["users"],
            &[],
            vec![AnalysisLimitation::ParameterComparedToColumn {
                ordinal: 1,
                column: "users.ssn".to_string(),
            }],
        );

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        let ciphertext = plan.get(1).expect("the compared ordinal is encrypted");
        let (_, plaintext) = encryption_service::decrypt(
            ciphertext,
            &TEST_DATA_KEY,
            &TEST_HMAC_KEY,
            EncryptionAlgorithm::Aes256Gcm,
        )
        .unwrap();
        assert_eq!(&plaintext[..], b"123-45-6789");
    }

    #[tokio::test]
    async fn parameter_compared_to_unencrypted_column_is_not_substituted() {
        // A comparison against a column that is not configured for encryption is
        // left untouched.
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, b"Alice".to_vec()))]);
        let ctx = analysis(
            vec!["users"],
            &[],
            vec![AnalysisLimitation::ParameterComparedToColumn {
                ordinal: 1,
                column: "users.name".to_string(),
            }],
        );

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        assert!(plan.is_empty());
    }

    /// Scripted encoder entries for a parameterized write-path case.
    type EncoderEntries = Vec<(u32, Probe)>;
    /// Scripted analysis inputs: tables, ordinal→identifier mapping, limitations.
    type AnalysisInputs = (
        Vec<&'static str>,
        Vec<(u32, &'static str)>,
        Vec<AnalysisLimitation>,
    );

    /// Write-path cases that leave the statement unchanged: planning yields an
    /// empty plan. Each case scripts the encoder entries and the analysis; the
    /// services always configure only `users.ssn` for encryption.
    #[rstest::rstest]
    // SQL NULL on the encrypted column: a marker, no bytes, so no substitution.
    #[case::sql_null_adds_no_substitution(
        vec![(1, Probe::Null(TypeMarker::String))],
        (vec!["users"], vec![(1, "users.ssn")], vec![])
    )]
    // Mapped to a non-configured column of an encrypted table: left untouched.
    #[case::mapped_non_encrypted_column_is_left_untouched(
        vec![(1, Probe::Value(TypeMarker::String, b"Alice".to_vec()))],
        (vec!["users"], vec![(1, "users.name")], vec![])
    )]
    // An unreadable statement involving no encrypted table passes through.
    #[case::unreadable_shape_with_no_encrypted_table_passes_through(
        vec![],
        (vec!["logs"], vec![], vec![AnalysisLimitation::UnreadableStatement])
    )]
    // A write to a table with no encrypted column, mapped to a non-encrypted
    // column.
    #[case::no_encrypted_table_passes_through_unchanged(
        vec![(1, Probe::Value(TypeMarker::String, b"x".to_vec()))],
        (vec!["logs"], vec![(1, "logs.message")], vec![])
    )]
    // Mapped to a column name that is not in the metadata name index.
    #[case::column_absent_from_name_index_is_not_encrypted(
        vec![(1, Probe::Value(TypeMarker::String, b"x".to_vec()))],
        (vec!["users"], vec![(1, "users.unknown")], vec![])
    )]
    // Multi-statement analysis with merged tables and an unreadable limitation,
    // none of them encrypted.
    #[case::multi_statement_no_encrypted_table_passes_through(
        vec![],
        (vec!["logs", "events"], vec![], vec![AnalysisLimitation::UnreadableStatement])
    )]
    // `INSERT INTO users (name, created_at) SELECT ... FROM staging`: the target
    // columns of the SELECT cannot be listed, but the statement may never touch
    // an encrypted column, so it runs and relies on the trigger.
    #[case::unlisted_columns_on_encrypted_table_runs(
        vec![],
        (vec!["users"], vec![], vec![AnalysisLimitation::WriteColumnsNotEstablished {
            table: Some("users".to_string()),
        }])
    )]
    #[tokio::test]
    async fn write_path_passes_through(
        #[case] encoder_entries: EncoderEntries,
        #[case] inputs: AnalysisInputs,
    ) {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&encoder_entries);
        let (tables, mapping, limitations) = inputs;
        let ctx = analysis(tables, &mapping, limitations);

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        assert!(plan.is_empty());
    }

    /// Write-path cases that refuse the statement with an
    /// `UnsupportedStatement` error before any database call. The services
    /// always configure only `users.ssn` for encryption.
    #[rstest::rstest]
    // A non-parameter value written to an encrypted column cannot be encrypted.
    #[case::non_parameter_value_written_to_encrypted_column_is_refused(
        vec!["users"],
        vec![AnalysisLimitation::NonParameterValueWritten {
            column: "users.ssn".to_string(),
        }]
    )]
    // An unreadable statement involving a confirmed encrypted table is refused.
    #[case::unreadable_shape_with_encrypted_table_is_refused(
        vec!["users"],
        vec![AnalysisLimitation::UnreadableStatement]
    )]
    // Multi-statement write to an encrypted column: merged tables, empty mapping.
    #[case::multi_statement_write_to_encrypted_column_is_refused(
        vec!["logs", "users"],
        vec![AnalysisLimitation::NonParameterValueWritten {
            column: "users.ssn".to_string(),
        }]
    )]
    #[tokio::test]
    async fn write_path_refuses_unsafe_shape(
        #[case] tables: Vec<&'static str>,
        #[case] limitations: Vec<AnalysisLimitation>,
    ) {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&[]);
        let ctx = analysis(tables, &[], limitations);

        let err = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Encryption(EncryptionError::UnsupportedStatement(_))
        ));
    }

    #[tokio::test]
    async fn annotated_parameter_is_encrypted_when_write_columns_are_not_established() {
        // `INSERT INTO users (id, ssn) SELECT $1, /*@encrypt:users.ssn*/ $2`: the
        // SELECT's target columns cannot be listed, but the annotation maps $2 to
        // the encrypted column, so the statement runs and $2 is encrypted.
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&[
            (
                1,
                Probe::Value(TypeMarker::Integer, 7i32.to_be_bytes().to_vec()),
            ),
            (2, Probe::Value(TypeMarker::String, b"123-45-6789".to_vec())),
        ]);
        let ctx = analysis(
            vec!["users"],
            &[(2, "users.ssn")],
            vec![AnalysisLimitation::WriteColumnsNotEstablished {
                table: Some("users".to_string()),
            }],
        );

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        assert!(plan.by_ordinal.contains_key(&2));
        assert!(!plan.by_ordinal.contains_key(&1));
    }

    #[tokio::test]
    async fn application_parameters_are_only_read_never_mutated() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let original = b"123-45-6789".to_vec();
        let encoder = MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, original.clone()))]);
        let ctx = analysis(vec!["users"], &[(1, "users.ssn")], vec![]);

        let _ = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        // The encoder was consulted read-only exactly once for the one ordinal;
        // its scripted bytes are unchanged.
        assert_eq!(encoder.encode_calls(), vec![1]);
        match encoder.by_ordinal.get(&1).unwrap() {
            Probe::Value(_, bytes) => assert_eq!(bytes, &original),
            _ => panic!("ordinal 1 should still carry its scripted value"),
        }
    }

    #[tokio::test]
    async fn keys_are_fetched_only_for_encrypted_mapped_columns() {
        let mut executor = MockMetaExecutor::default();
        executor = executor.with_column("users", "ssn", 5);
        let keys = std::sync::Arc::new(RecordingKeySource::new());
        let services = EncryptionServices::new(
            test_config(),
            metadata_with(executor).await,
            Box::new(ArcKeySource(keys.clone())),
            AuditLogger::new(false),
        );
        let encoder = MockEncoder::new(&[
            (1, Probe::Value(TypeMarker::String, b"secret".to_vec())),
            (2, Probe::Value(TypeMarker::String, b"public".to_vec())),
        ]);
        // Ordinal 1 → encrypted column, ordinal 2 → non-encrypted column.
        let ctx = analysis(
            vec!["users"],
            &[(1, "users.ssn"), (2, "users.name")],
            vec![],
        );

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        assert!(plan.get(1).is_some());
        assert!(plan.get(2).is_none());
        // Only the encrypted column's key was fetched, by its configured key id.
        assert_eq!(keys.requested.lock().unwrap().as_slice(), &[5]);
    }

    #[tokio::test]
    async fn empty_analysis_passes_through() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&[]);
        let ctx = SqlContext {
            statement_types: Some(vec![StatementType::Read]),
            ..Default::default()
        };

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        assert!(plan.is_empty());
    }

    // A computed read of an encrypted column is warned about, never refused,
    // and substitutes nothing.
    #[rstest::rstest]
    #[case::encrypted("users.ssn")]
    #[case::unencrypted("users.name")]
    #[tokio::test]
    async fn column_read_through_expression_runs_unchanged(#[case] column: &str) {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder = MockEncoder::new(&[]);
        let ctx = SqlContext {
            statement_types: Some(vec![StatementType::Read]),
            limitations: Some(vec![AnalysisLimitation::ColumnReadThroughExpression {
                column: column.to_string(),
            }]),
            ..Default::default()
        };

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .expect("a computed read is not refused");
        assert!(plan.is_empty());
        assert!(encoder.encode_calls().is_empty());
    }

    #[tokio::test]
    async fn unsupported_parameter_type_on_encrypted_column_errors() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        // The encoder cannot serialize this ordinal's type.
        let encoder = MockEncoder::new(&[(1, Probe::Unsupported)]);
        let ctx = analysis(vec!["users"], &[(1, "users.ssn")], vec![]);

        let err = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Encryption(EncryptionError::UnsupportedParameterType)
        ));
    }

    #[tokio::test]
    async fn mapping_encrypted_column_without_encoder_fails_loud() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        // A parameter maps a configured encrypted column, but no encoder is
        // attached. Passing through would send plaintext, so it must fail loud.
        let ctx = analysis(vec!["users"], &[(1, "users.ssn")], vec![]);

        let err = plan_substitution(&ctx, None, &services).await.unwrap_err();
        assert!(matches!(
            err,
            Error::Encryption(EncryptionError::UnsupportedStatement(_))
        ));
    }

    #[tokio::test]
    async fn mapping_without_encoder_passes_through_when_no_encrypted_column() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        // The mapped column is not configured for encryption, so with no encoder
        // there is nothing to encrypt and the statement passes through.
        let ctx = analysis(vec!["users"], &[(1, "users.name")], vec![]);

        let plan = plan_substitution(&ctx, None, &services).await.unwrap();
        assert!(plan.is_empty());
    }

    /// Adapts an `Arc<RecordingKeySource>` to `DataKeySource` so a test can keep a
    /// handle for assertions while the services own the boxed source.
    struct ArcKeySource(std::sync::Arc<RecordingKeySource>);

    impl DataKeySource for ArcKeySource {
        fn data_key_for<'a>(
            &'a self,
            config: &'a crate::plugins::kms_encryption::ColumnEncryptionConfig,
        ) -> DataKeyFuture<'a> {
            self.0.data_key_for(config)
        }

        fn data_key_by_id(&self, key_id: i32) -> DataKeyFuture<'_> {
            self.0.data_key_by_id(key_id)
        }
    }

    #[test]
    fn plugin_code_is_kms_encryption() {
        assert_eq!(KMS_ENCRYPTION_PLUGIN_CODE, "kms_encryption");
    }

    #[test]
    fn plugins_with_the_same_config_are_equal() {
        let a = KmsEncryptionPlugin::new(test_config());
        let b = KmsEncryptionPlugin::new(test_config());
        assert_eq!(a, b);
    }

    #[test]
    fn plugins_with_different_regions_differ() {
        let a = KmsEncryptionPlugin::new(test_config());
        let other = EncryptionConfig::from_properties(&Properties::new(), |_| {
            Some("eu-west-1".to_string())
        })
        .expect("config builds");
        let b = KmsEncryptionPlugin::new(other);
        assert_ne!(a, b);
    }

    #[test]
    fn debug_omits_the_config() {
        let plugin = KmsEncryptionPlugin::new(test_config());
        let rendered = format!("{plugin:?}");
        assert!(rendered.contains("KmsEncryptionPlugin"));
        assert!(rendered.contains("subscribed_methods"));
        // The region is config state and must not leak into the debug output.
        assert!(!rendered.contains("us-east-1"));
    }

    #[rstest::rstest]
    // A statement with SQL and no analysis must be refused.
    #[case::sql_without_analysis(Some("SELECT 1"), false, true)]
    // A statement with SQL and analysis present passes through.
    #[case::sql_with_analysis(Some("SELECT 1"), true, false)]
    // A call with no SQL needs no analysis.
    #[case::no_sql(None, false, false)]
    #[case::no_sql_with_analysis(None, true, false)]
    fn backstop_decision(
        #[case] sql: Option<&str>,
        #[case] analysis_present: bool,
        #[case] expected: bool,
    ) {
        assert_eq!(needs_analysis_backstop(sql, analysis_present), expected);
    }

    #[rstest::rstest]
    #[case::prepare(db_method::PREPARE, true)]
    #[case::prepare_typed(db_method::PREPARE_TYPED, true)]
    #[case::describe(db_method::DESCRIBE, true)]
    // Every method that binds values is encrypted, and refused without an encoder.
    #[case::execute(db_method::EXECUTE, false)]
    #[case::query(db_method::QUERY, false)]
    #[case::query_one(db_method::QUERY_ONE, false)]
    #[case::query_opt(db_method::QUERY_OPT, false)]
    fn inspecting_a_statement_binds_no_values(#[case] name: &str, #[case] expected: bool) {
        let method = DBMethod::new(name, false, false, false, false);
        assert_eq!(binds_no_values(&method), expected);
    }

    #[test]
    fn missing_analysis_error_names_both_codes() {
        let message = missing_analysis_error().to_string();
        assert!(message.contains(KMS_ENCRYPTION_PLUGIN_CODE));
        assert!(message.contains(SQL_PARSER_PLUGIN_CODE));
    }

    // -- Planning + substitution parity ---------------------------------------
    //
    // These exercise the plan-then-bind contract: planning reads the encoder's
    // plaintext and produces a separate substitution keyed by ordinal, never
    // writing back into the parameters. Re-running a statement re-reads the
    // original plaintext, a per-ordinal failure yields no partial plan, and each
    // encrypted ordinal carries its own ciphertext.

    /// Re-running the same statement plans from the application's original value
    /// each time, so a value is never encrypted on top of a prior ciphertext.
    #[tokio::test]
    async fn re_execution_does_not_double_encrypt() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder =
            MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, b"123-45-6789".to_vec()))]);
        let ctx = analysis(vec!["users"], &[(1, "users.ssn")], vec![]);

        let first = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        let second = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        // Both runs decrypt back to the same original plaintext: the second run
        // did not encrypt the first run's ciphertext.
        for plan in [&first, &second] {
            let (_, plaintext) = encryption_service::decrypt(
                plan.get(1).expect("ordinal 1 substituted"),
                &TEST_DATA_KEY,
                &TEST_HMAC_KEY,
                EncryptionAlgorithm::Aes256Gcm,
            )
            .unwrap();
            assert_eq!(&plaintext[..], b"123-45-6789");
        }
        // The encoder handed out plaintext on both reads, never ciphertext.
        assert_eq!(encoder.encode_calls(), vec![1, 1]);
    }

    /// A failure encoding one ordinal aborts planning with no partial plan, so a
    /// later bind cannot apply a half-built substitution.
    #[tokio::test]
    async fn a_per_ordinal_failure_yields_no_partial_plan() {
        let services = services_with_columns(&[("users", "ssn", 1), ("users", "dob", 1)]).await;
        // Ordinal 1 encodes fine; ordinal 2's type cannot be serialized.
        let encoder = MockEncoder::new(&[
            (1, Probe::Value(TypeMarker::String, b"123-45-6789".to_vec())),
            (2, Probe::Unsupported),
        ]);
        let ctx = analysis(vec!["users"], &[(1, "users.ssn"), (2, "users.dob")], vec![]);

        let err = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Encryption(EncryptionError::UnsupportedParameterType)
        ));
    }

    /// Several encrypted ordinals each carry their own ciphertext, and only the
    /// mapped encrypted ordinals appear in the plan.
    #[tokio::test]
    async fn each_encrypted_ordinal_carries_its_own_ciphertext() {
        let services = services_with_columns(&[("users", "ssn", 1), ("users", "dob", 1)]).await;
        let encoder = MockEncoder::new(&[
            (1, Probe::Value(TypeMarker::String, b"ssn-value".to_vec())),
            (
                2,
                Probe::Value(TypeMarker::String, b"not-encrypted".to_vec()),
            ),
            (3, Probe::Value(TypeMarker::String, b"dob-value".to_vec())),
        ]);
        // Ordinal 2 maps to a non-encrypted column and must not appear in the plan.
        let ctx = analysis(
            vec!["users"],
            &[(1, "users.ssn"), (2, "users.name"), (3, "users.dob")],
            vec![],
        );

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();

        assert!(plan.get(2).is_none());
        let decrypt = |ordinal: u32| {
            encryption_service::decrypt(
                plan.get(ordinal).expect("ordinal substituted"),
                &TEST_DATA_KEY,
                &TEST_HMAC_KEY,
                EncryptionAlgorithm::Aes256Gcm,
            )
            .unwrap()
            .1
        };
        assert_eq!(&decrypt(1)[..], b"ssn-value");
        assert_eq!(&decrypt(3)[..], b"dob-value");
        // The two ciphertexts differ even though both use the same key: a fresh
        // IV per value makes them distinct.
        assert_ne!(plan.get(1).unwrap(), plan.get(3).unwrap());
    }

    /// Nothing bound to an encrypted column leaves planning with an empty plan,
    /// so the statement runs with the application's parameters untouched.
    #[tokio::test]
    async fn nothing_to_encrypt_leaves_an_empty_plan() {
        let services = services_with_columns(&[("users", "ssn", 1)]).await;
        let encoder =
            MockEncoder::new(&[(1, Probe::Value(TypeMarker::String, b"Vancouver".to_vec()))]);
        // Only a non-encrypted column is written.
        let ctx = analysis(vec!["users"], &[(1, "users.city")], vec![]);

        let plan = plan_substitution(&ctx, Some(&encoder), &services)
            .await
            .unwrap();
        assert!(plan.is_empty());
    }

    // -- Services ownership ---------------------------------------------------

    use crate::plugin_manager::build_plugin_chain;
    use crate::tests::mock::MockDialect;
    use rstest::rstest;

    /// A built chain for `wrapper_plugins`, with the region the KMS factory needs.
    fn chain(wrapper_plugins: &str) -> PluginChain {
        let mut props = Properties::new();
        props.set("wrapper_plugins", wrapper_plugins);
        props.set("encryption_kms_region", "us-east-1");
        build_plugin_chain::<MockDialect>(&props, None, &[]).expect("chain builds")
    }

    #[rstest]
    fn new_plugin_has_no_services() {
        assert!(KmsEncryptionPlugin::new(test_config()).services().is_none());
    }

    #[rstest]
    fn attach_services_sets_once_and_keeps_the_first() {
        let plugin = KmsEncryptionPlugin::new(test_config());
        let first = Arc::new(EncryptionServices::new_for_tests());
        let second = Arc::new(EncryptionServices::new_for_tests());

        assert!(plugin.attach_services(Arc::clone(&first)));
        assert!(!plugin.attach_services(Arc::clone(&second)));
        assert!(Arc::ptr_eq(plugin.services().unwrap(), &first));
    }

    #[rstest]
    fn chain_without_kms_plugin_has_no_services_and_refuses_attach() {
        let plugins = chain("sql_parser");
        assert!(encryption_services(&plugins).is_none());
        assert!(!attach_encryption_services(
            &plugins,
            Arc::new(EncryptionServices::new_for_tests())
        ));
    }

    #[rstest]
    fn services_attached_to_the_chain_are_read_back() {
        let plugins = chain("sql_parser,kms_encryption");
        assert!(encryption_services(&plugins).is_none());

        let services = Arc::new(EncryptionServices::new_for_tests());
        assert!(attach_encryption_services(&plugins, Arc::clone(&services)));
        assert!(Arc::ptr_eq(
            encryption_services(&plugins).unwrap(),
            &services
        ));
    }

    /// A plugin with no services passes the statement through after the
    /// analysis backstop instead of failing.
    #[tokio::test]
    async fn execute_without_services_passes_through() {
        use crate::connection_plugin_service::{PluginService, PluginServiceHolder};
        use crate::connection_provider::ConnectionProviderManager;
        use crate::core_services_container::CoreServicesContainer;
        use crate::driver_dialect::DatabaseFamily;
        use crate::tests::mock::{MockParser, MockWrapper};

        let plugin = KmsEncryptionPlugin::new(test_config());
        let holder = PluginServiceHolder::Full(
            PluginService::<MockDialect>::new(
                Properties::new(),
                "mock://db:5432".to_string(),
                DatabaseFamily::Postgres,
                None,
            )
            .unwrap(),
        );
        let cpm = ConnectionProviderManager::new();
        let ctx = PipelineContext::new(
            Properties::new(),
            &MockDialect,
            &MockParser,
            &holder,
            Arc::new(CoreServicesContainer::new()),
            &cpm,
            #[cfg(feature = "iam")]
            None,
        );
        let method = DBMethod::new(db_method::EXECUTE, false, false, false, false);
        let next: ExecuteFunc<'_, MockDialect> = Box::new(|w: MockWrapper| {
            Box::pin(async move {
                let result: crate::plugins::connection_plugin::AnyResult = Box::new(());
                (Some(w), Ok(result))
            })
        });
        let (wrapper, result) = plugin
            .execute(&[], MockWrapper::new(), &method, &ctx, next)
            .await;
        assert!(wrapper.is_some());
        assert!(result.is_ok());
    }
}
