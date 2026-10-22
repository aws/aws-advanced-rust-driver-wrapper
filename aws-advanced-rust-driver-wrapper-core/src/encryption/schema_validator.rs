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

//! Validates the encryption metadata schema.
//!
//! Confirms that `key_storage` and `encryption_metadata` exist in the configured
//! schema with every required column. Schema and table creation is a documented
//! administrator step run under an admin role, not something the plugin performs
//! from the application's connection. The validator runs its queries through a
//! narrow executor abstraction so it can be driven by an in-memory mock without a
//! live database. The information_schema lookups pass the schema and table names
//! as parameters rather than interpolating them.

use thiserror::Error;

use crate::PluginError;
use crate::encryption::schema_name::SchemaName;

/// The `key_storage` table name.
const KEY_STORAGE_TABLE: &str = "key_storage";
/// The `encryption_metadata` table name.
const ENCRYPTION_METADATA_TABLE: &str = "encryption_metadata";

/// The columns `key_storage` must have.
const KEY_STORAGE_COLUMNS: &[&str] = &[
    "id",
    "key_id",
    "name",
    "master_key_arn",
    "encrypted_data_key",
    "hmac_key",
    "key_spec",
    "created_at",
    "last_used_at",
];

/// The columns `encryption_metadata` must have.
const ENCRYPTION_METADATA_COLUMNS: &[&str] = &[
    "table_name",
    "column_name",
    "encryption_algorithm",
    "key_id",
    "created_at",
    "updated_at",
];

/// A failure validating or creating the encryption metadata schema. Messages
/// carry only schema, table, and column names, never a value or key.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum MetadataError {
    /// A metadata query failed. The payload is operator context, never a value.
    #[error("metadata query failed: {0}")]
    Query(String),

    /// The metadata schema is absent. Carries the schema name.
    #[error("metadata schema {0} is missing")]
    SchemaMissing(String),

    /// A required metadata table is absent. Carries the table name.
    #[error("metadata table {0} is missing")]
    TableMissing(String),

    /// A required column is absent from a metadata table.
    #[error("metadata table {table} is missing column {column}")]
    ColumnMissing {
        /// The table that lacks the column.
        table: String,
        /// The missing column.
        column: String,
    },

    /// A configured `table.column` could not be resolved to a catalog object id.
    /// Carries the `"table.column"` identifier, never a value or key.
    #[error("could not resolve metadata column {0} to a catalog object id")]
    OidUnresolved(String),

    /// Loading the metadata index failed. The payload is operator context, never
    /// a value or key.
    #[error("loading encryption metadata failed: {0}")]
    LoadFailed(String),
}

impl From<MetadataError> for PluginError {
    fn from(err: MetadataError) -> Self {
        PluginError::Encryption(crate::encryption::errors::EncryptionError::Metadata(err))
    }
}

/// One row read from a metadata query: its columns as optional text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    columns: Vec<Option<String>>,
}

impl Row {
    /// Builds a row from its text columns.
    pub fn new(columns: Vec<Option<String>>) -> Self {
        Self { columns }
    }

    /// The text column at `index`, if present and non-null.
    pub fn text(&self, index: usize) -> Option<&str> {
        self.columns.get(index).and_then(|c| c.as_deref())
    }
}

/// A narrow executor the schema validator and admin utility run their queries
/// through.
///
/// Deliberately smaller than the driver's query executor: a parameterized scalar
/// query for validation, and a statement execute the admin utility uses to
/// install the enforcement function and column triggers under an admin role.
/// This keeps the in-memory test mock trivial and keeps the callers independent
/// of a live connection.
#[allow(async_fn_in_trait)]
pub trait SchemaQueryExecutor {
    /// Runs a parameterized query and returns its rows.
    async fn query_scalars(
        &mut self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<Row>, MetadataError>;

    /// Runs a statement for its effect.
    async fn execute(&mut self, sql: &str) -> Result<(), MetadataError>;
}

/// The information_schema query listing a schema's tables by name.
const TABLES_QUERY: &str = "SELECT table_name FROM information_schema.tables \
WHERE table_schema OPERATOR(pg_catalog.=) $1 AND table_name OPERATOR(pg_catalog.=) $2";

/// The information_schema query listing a table's columns by name.
const COLUMNS_QUERY: &str = "SELECT column_name FROM information_schema.columns \
WHERE table_schema OPERATOR(pg_catalog.=) $1 AND table_name OPERATOR(pg_catalog.=) $2";

/// Validates the encryption metadata schema.
pub struct SchemaValidator {
    schema: SchemaName,
}

impl SchemaValidator {
    /// Builds a validator for `schema`.
    pub fn new(schema: SchemaName) -> Self {
        Self { schema }
    }

    /// Validates the metadata schema.
    ///
    /// Collects every issue (a missing table, each missing column) and returns
    /// the first as a [`MetadataError`]. Schema and table creation is a
    /// documented administrator step run under an admin role, not something the
    /// plugin performs from the application's connection.
    pub async fn validate(
        &self,
        executor: &mut impl SchemaQueryExecutor,
    ) -> Result<(), MetadataError> {
        let issues = self.collect_issues(executor).await?;
        if let Some(first) = issues.into_iter().next() {
            return Err(first);
        }
        Ok(())
    }

    /// Collects every missing table and column across both metadata tables.
    async fn collect_issues(
        &self,
        executor: &mut impl SchemaQueryExecutor,
    ) -> Result<Vec<MetadataError>, MetadataError> {
        let mut issues = Vec::new();
        self.collect_table_issues(
            executor,
            KEY_STORAGE_TABLE,
            KEY_STORAGE_COLUMNS,
            &mut issues,
        )
        .await?;
        self.collect_table_issues(
            executor,
            ENCRYPTION_METADATA_TABLE,
            ENCRYPTION_METADATA_COLUMNS,
            &mut issues,
        )
        .await?;
        Ok(issues)
    }

    /// Appends the issues for one table: a missing table, else each missing column.
    async fn collect_table_issues(
        &self,
        executor: &mut impl SchemaQueryExecutor,
        table: &str,
        required_columns: &[&str],
        issues: &mut Vec<MetadataError>,
    ) -> Result<(), MetadataError> {
        let table_rows = executor
            .query_scalars(TABLES_QUERY, &[self.schema.as_str(), table])
            .await?;
        if table_rows.is_empty() {
            issues.push(MetadataError::TableMissing(table.to_string()));
            return Ok(());
        }

        let column_rows = executor
            .query_scalars(COLUMNS_QUERY, &[self.schema.as_str(), table])
            .await?;
        let present: Vec<&str> = column_rows.iter().filter_map(|r| r.text(0)).collect();
        for required in required_columns {
            if !present.contains(required) {
                issues.push(MetadataError::ColumnMissing {
                    table: table.to_string(),
                    column: (*required).to_string(),
                });
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::collections::HashSet;

    /// An in-memory executor reporting a configurable set of existing tables and
    /// columns.
    #[derive(Default)]
    struct MockExecutor {
        /// Columns present per table name.
        tables: HashMap<String, HashSet<String>>,
    }

    impl MockExecutor {
        /// A mock reporting both tables fully populated with their required columns.
        fn fully_populated() -> Self {
            let mut mock = Self::default();
            mock.add_table(KEY_STORAGE_TABLE, KEY_STORAGE_COLUMNS);
            mock.add_table(ENCRYPTION_METADATA_TABLE, ENCRYPTION_METADATA_COLUMNS);
            mock
        }

        fn add_table(&mut self, table: &str, columns: &[&str]) {
            self.tables.insert(
                table.to_string(),
                columns.iter().map(|c| c.to_string()).collect(),
            );
        }
    }

    impl SchemaQueryExecutor for MockExecutor {
        async fn query_scalars(
            &mut self,
            sql: &str,
            params: &[&str],
        ) -> Result<Vec<Row>, MetadataError> {
            // params = [schema, table]; the schema is validated upstream.
            let table = params[1];
            if sql == TABLES_QUERY {
                return Ok(if self.tables.contains_key(table) {
                    vec![Row::new(vec![Some(table.to_string())])]
                } else {
                    Vec::new()
                });
            }
            if sql == COLUMNS_QUERY {
                let rows = self
                    .tables
                    .get(table)
                    .into_iter()
                    .flatten()
                    .map(|c| Row::new(vec![Some(c.clone())]))
                    .collect();
                return Ok(rows);
            }
            unimplemented!("MockExecutor received an unexpected query: {sql}")
        }

        async fn execute(&mut self, _sql: &str) -> Result<(), MetadataError> {
            unimplemented!("MockExecutor::execute is not needed for the validator tests")
        }
    }

    fn validator() -> SchemaValidator {
        SchemaValidator::new(SchemaName::new("encrypt").unwrap())
    }

    #[tokio::test]
    async fn validate_passes_when_tables_and_columns_present() {
        let mut executor = MockExecutor::fully_populated();
        validator().validate(&mut executor).await.unwrap();
    }

    #[tokio::test]
    async fn validate_reports_missing_table() {
        let mut executor = MockExecutor::default();
        executor.add_table(ENCRYPTION_METADATA_TABLE, ENCRYPTION_METADATA_COLUMNS);
        let err = validator().validate(&mut executor).await.unwrap_err();
        assert_eq!(
            err,
            MetadataError::TableMissing(KEY_STORAGE_TABLE.to_string())
        );
    }

    #[tokio::test]
    async fn validate_reports_each_missing_column() {
        let mut executor = MockExecutor::default();
        // key_storage present but missing hmac_key; encryption_metadata complete.
        executor.add_table(
            KEY_STORAGE_TABLE,
            &[
                "id",
                "key_id",
                "name",
                "master_key_arn",
                "encrypted_data_key",
                "key_spec",
                "created_at",
                "last_used_at",
            ],
        );
        executor.add_table(ENCRYPTION_METADATA_TABLE, ENCRYPTION_METADATA_COLUMNS);
        let err = validator().validate(&mut executor).await.unwrap_err();
        assert_eq!(
            err,
            MetadataError::ColumnMissing {
                table: KEY_STORAGE_TABLE.to_string(),
                column: "hmac_key".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn missing_item_surfaces_as_plugin_encryption_error() {
        let mut executor = MockExecutor::default();
        let err = validator().validate(&mut executor).await.unwrap_err();
        let plugin_err: PluginError = err.into();
        assert!(matches!(plugin_err, PluginError::Encryption(_)));
    }
}
