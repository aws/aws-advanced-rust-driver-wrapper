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

//! Deterministic tests for metadata management. Loading runs against an
//! in-memory mock executor with scripted rows and a catalog resolution map, so
//! no live database is needed. The background refresh tests run under tokio's
//! paused clock, so advancing the interval never waits in wall-clock time.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use jiff::{Span, Timestamp};

use super::*;
use crate::encryption::schema_name::SchemaName;
use crate::encryption::schema_validator::MetadataError;
use crate::encryption::type_marker::{AES_128_GCM, AES_256_GCM, EncryptionAlgorithm};

/// A mock executor: scripted metadata rows plus a `table.column` → OID map. A
/// name may map to several OIDs, mirroring same-named tables across schemas.
#[derive(Default)]
struct MockExecutor {
    rows: Vec<MetadataRow>,
    oids: HashMap<(String, String), Vec<(u32, i16)>>,
    resolve_calls: Arc<AtomicU32>,
    /// Relation name → the views defined directly over it.
    views: HashMap<String, Vec<String>>,
    /// When set, the view lookup fails.
    views_fail: bool,
}

impl MockExecutor {
    fn new() -> Self {
        Self::default()
    }

    fn with_row(mut self, row: MetadataRow) -> Self {
        self.rows.push(row);
        self
    }

    fn with_oid(mut self, table: &str, column: &str, oid: u32, column_id: i16) -> Self {
        self.oids
            .entry((table.to_string(), column.to_string()))
            .or_default()
            .push((oid, column_id));
        self
    }

    fn with_view(mut self, over: &str, view: &str) -> Self {
        self.views
            .entry(over.to_string())
            .or_default()
            .push(view.to_string());
        self
    }

    fn with_failing_view_lookup(mut self) -> Self {
        self.views_fail = true;
        self
    }
}

impl MetadataQueryExecutor for MockExecutor {
    async fn load_metadata_rows(&mut self, _sql: &str) -> Result<Vec<MetadataRow>, MetadataError> {
        Ok(self.rows.clone())
    }

    async fn resolve_oid(
        &mut self,
        table: &str,
        column: &str,
    ) -> Result<Vec<(u32, i16)>, MetadataError> {
        self.resolve_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .oids
            .get(&(table.to_string(), column.to_string()))
            .cloned()
            .unwrap_or_default())
    }

    async fn dependent_views(
        &mut self,
        relations: &[String],
    ) -> Result<Vec<String>, MetadataError> {
        if self.views_fail {
            return Err(MetadataError::Query("view lookup failed".to_string()));
        }
        Ok(relations
            .iter()
            .flat_map(|r| self.views.get(r).cloned().unwrap_or_default())
            .collect())
    }
}

/// Loads `executor` into a fresh manager.
async fn loaded(executor: MockExecutor) -> MetadataManager {
    let manager = manager();
    let mut executor = executor;
    manager.load_all_metadata(&mut executor).await.unwrap();
    manager
}

#[tokio::test]
async fn views_over_an_encrypted_table_are_found_directly_and_through_views() {
    let executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_view("users", "v_users")
        .with_view("v_users", "v_users_recent")
        .with_view("orders", "v_orders");
    let manager = loaded(executor).await;

    assert!(manager.any_views_over_encrypted_tables());
    assert_eq!(
        manager.views_named([
            "select",
            "ssn",
            "from",
            "v_users_recent",
            "v_orders",
            "v_users"
        ]),
        vec!["v_users_recent".to_string(), "v_users".to_string()]
    );
}

#[tokio::test]
async fn a_failed_view_lookup_does_not_fail_the_load() {
    let executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_failing_view_lookup();
    let manager = loaded(executor).await;

    assert!(manager.is_column_encrypted("users", "ssn"));
    assert!(!manager.any_views_over_encrypted_tables());
}

#[tokio::test]
async fn views_are_not_looked_up_without_encrypted_columns() {
    // The lookup would fail; with no encrypted table it is never called.
    let manager = loaded(MockExecutor::new().with_failing_view_lookup()).await;
    assert!(!manager.any_views_over_encrypted_tables());
    assert!(manager.views_named(["users"]).is_empty());
}

#[tokio::test]
async fn a_view_cycle_terminates() {
    let executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_view("users", "a")
        .with_view("a", "b")
        .with_view("b", "a");
    let manager = loaded(executor).await;
    assert_eq!(manager.views_named(["a", "b"]), vec!["a", "b"]);
}

/// A fixed timestamp for metadata rows, so configurations compare equal.
fn ts() -> Timestamp {
    "2024-01-01T00:00:00Z".parse().unwrap()
}

/// A metadata row with a populated key join, for `table.column`.
fn row(table: &str, column: &str, algorithm: &str) -> MetadataRow {
    MetadataRow {
        table_name: table.to_string(),
        column_name: column.to_string(),
        encryption_algorithm: algorithm.to_string(),
        key_id: 1,
        created_at: ts(),
        updated_at: ts(),
        key_uuid: "11111111-1111-1111-1111-111111111111".to_string(),
        key_name: "primary".to_string(),
        master_key_arn: "arn:aws:kms:us-east-1:0:key/abc".to_string(),
        encrypted_data_key: "ZW5jcnlwdGVk".to_string(),
        hmac_key: vec![1, 2, 3, 4],
        key_spec: "AES_256".to_string(),
        key_created_at: Some(ts()),
        last_used_at: Some(ts()),
    }
}

/// A metadata row whose key join found nothing: the key storage columns are
/// empty, so a later validation step can reject it.
fn row_without_key(table: &str, column: &str) -> MetadataRow {
    MetadataRow {
        table_name: table.to_string(),
        column_name: column.to_string(),
        encryption_algorithm: AES_256_GCM.to_string(),
        key_id: 7,
        created_at: ts(),
        updated_at: ts(),
        ..MetadataRow::default()
    }
}

fn manager() -> MetadataManager {
    MetadataManager::new(SchemaName::default())
}

#[tokio::test]
async fn load_builds_both_indexes_for_resolvable_names() {
    let mut executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2);
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    // Name index.
    assert!(manager.is_column_encrypted("users", "ssn"));
    let by_name = manager.get_column_config("users", "ssn").unwrap();
    assert_eq!(by_name.algorithm, EncryptionAlgorithm::Aes256Gcm);
    assert_eq!(by_name.key_id, 1);
    assert_eq!(by_name.column_identifier(), "users.ssn");

    // OID index.
    let by_oid = manager.get_column_config_by_oid(16384, 2).unwrap();
    assert_eq!(by_oid.column_identifier(), "users.ssn");
}

#[tokio::test]
async fn same_named_tables_across_schemas_are_all_indexed_by_oid() {
    // One configured "users.ssn", but the catalog has a "users" in two schemas
    // (public and archive), each with its own OID. Both OIDs must map to the
    // configuration so a read from either table decrypts.
    let mut executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_oid("users", "ssn", 24576, 2);
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    let first = manager.get_column_config_by_oid(16384, 2).unwrap();
    let second = manager.get_column_config_by_oid(24576, 2).unwrap();
    assert_eq!(first.column_identifier(), "users.ssn");
    assert_eq!(second.column_identifier(), "users.ssn");
}

#[tokio::test]
async fn unresolvable_name_is_skipped_without_error() {
    let mut executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_row(row("orders", "card", AES_128_GCM))
        // Only "users.ssn" resolves; "orders.card" is absent from the catalog.
        .with_oid("users", "ssn", 16384, 2);
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    // Both are in the name index.
    assert!(manager.is_column_encrypted("users", "ssn"));
    assert!(manager.is_column_encrypted("orders", "card"));

    // Only the resolvable one is in the OID index.
    assert!(manager.get_column_config_by_oid(16384, 2).is_some());
    assert_eq!(
        manager.get_column_config("orders", "card").unwrap().key_id,
        1
    );
}

#[tokio::test]
async fn lookup_helpers_report_correctly() {
    let mut executor = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_row(row("users", "dob", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_oid("users", "dob", 16384, 3);
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    assert!(manager.any_encrypted_columns());
    assert!(manager.table_has_encrypted_columns("users"));
    assert!(!manager.table_has_encrypted_columns("orders"));
    assert!(manager.is_column_encrypted("users", "ssn"));
    assert!(!manager.is_column_encrypted("users", "name"));
    assert!(manager.get_column_config("users", "name").is_none());
    assert!(manager.get_column_config_by_oid(16384, 3).is_some());
    assert!(manager.get_column_config_by_oid(99999, 1).is_none());
}

#[tokio::test]
async fn empty_metadata_reports_nothing_encrypted() {
    let mut executor = MockExecutor::new();
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    assert!(!manager.any_encrypted_columns());
    assert!(!manager.table_has_encrypted_columns("users"));
    assert!(!manager.is_column_encrypted("users", "ssn"));
}

#[tokio::test]
async fn refresh_picks_up_a_newly_added_column() {
    let manager = manager();

    let mut first = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2);
    manager.load_all_metadata(&mut first).await.unwrap();
    assert!(!manager.is_column_encrypted("users", "dob"));

    // Second load has an extra row.
    let mut second = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_row(row("users", "dob", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2)
        .with_oid("users", "dob", 16384, 3);
    manager.refresh(&mut second).await.unwrap();

    assert!(manager.is_column_encrypted("users", "dob"));
    assert!(manager.get_column_config_by_oid(16384, 3).is_some());
}

#[tokio::test]
async fn both_indexes_are_replaced_together() {
    let manager = manager();

    let mut first = MockExecutor::new()
        .with_row(row("users", "ssn", AES_256_GCM))
        .with_oid("users", "ssn", 16384, 2);
    manager.load_all_metadata(&mut first).await.unwrap();
    assert!(manager.get_column_config("users", "ssn").is_some());
    assert!(manager.get_column_config_by_oid(16384, 2).is_some());

    // A refresh that replaces the data: a reader observes the new name and OID
    // entries together, never one without the other.
    let mut second = MockExecutor::new()
        .with_row(row("orders", "card", AES_128_GCM))
        .with_oid("orders", "card", 20000, 5);
    manager.refresh(&mut second).await.unwrap();

    // The old entries are gone and the new ones are present as a consistent pair.
    assert!(manager.get_column_config("users", "ssn").is_none());
    assert!(manager.get_column_config_by_oid(16384, 2).is_none());
    assert!(manager.get_column_config("orders", "card").is_some());
    assert!(manager.get_column_config_by_oid(20000, 5).is_some());
}

#[tokio::test]
async fn left_join_missing_key_still_appears_in_name_index() {
    let mut executor = MockExecutor::new()
        .with_row(row_without_key("users", "ssn"))
        .with_oid("users", "ssn", 16384, 2);
    let manager = manager();
    manager.load_all_metadata(&mut executor).await.unwrap();

    // The column is present...
    let config = manager.get_column_config("users", "ssn").unwrap();
    // ...but its key metadata is empty, so validation can reject it later.
    assert!(config.key_metadata.master_key_arn.is_empty());
    assert!(config.key_metadata.encrypted_data_key.is_empty());
    assert!(!config.key_metadata.valid());
}

#[tokio::test]
async fn load_errors_on_unparseable_algorithm() {
    let mut executor = MockExecutor::new().with_row(row("users", "ssn", "AES-512-GCM"));
    let manager = manager();
    let err = manager.load_all_metadata(&mut executor).await.unwrap_err();
    assert!(matches!(err, MetadataError::LoadFailed(_)));
}

#[tokio::test]
async fn metadata_error_surfaces_as_plugin_encryption_error() {
    let err = MetadataError::OidUnresolved("users.ssn".to_string());
    let plugin_err: crate::PluginError = err.into();
    assert!(matches!(plugin_err, crate::PluginError::Encryption(_)));
}

#[tokio::test(start_paused = true)]
async fn background_refresh_triggers_on_interval_and_stops_on_signal() {
    // A source whose executor records how many times its rows were loaded, so the
    // test can count refreshes.
    #[derive(Default)]
    struct CountingExecutor {
        loads: Arc<AtomicU32>,
    }

    impl MetadataQueryExecutor for CountingExecutor {
        async fn load_metadata_rows(
            &mut self,
            _sql: &str,
        ) -> Result<Vec<MetadataRow>, MetadataError> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }

        async fn resolve_oid(
            &mut self,
            _table: &str,
            _column: &str,
        ) -> Result<Vec<(u32, i16)>, MetadataError> {
            unimplemented!("the counting executor loads no rows, so no OID is resolved")
        }
    }

    let loads = Arc::new(AtomicU32::new(0));
    let executor = CountingExecutor {
        loads: loads.clone(),
    };
    let source = Arc::new(InMemoryMetadataSource::new(executor));
    let manager = Arc::new(manager());

    let interval = Span::new().seconds(60);
    let handle = spawn_refresh(manager, source, interval);

    // No refresh before the first interval elapses.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(loads.load(Ordering::SeqCst), 0);

    // Advancing one interval triggers a refresh.
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert_eq!(loads.load(Ordering::SeqCst), 1);

    // A second interval triggers another.
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert_eq!(loads.load(Ordering::SeqCst), 2);

    // Signalling shutdown stops the loop; no further refreshes occur.
    handle.shutdown().await;
    let after_stop = loads.load(Ordering::SeqCst);
    tokio::time::sleep(std::time::Duration::from_secs(180)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        loads.load(Ordering::SeqCst),
        after_stop,
        "no refresh runs after shutdown"
    );
}
