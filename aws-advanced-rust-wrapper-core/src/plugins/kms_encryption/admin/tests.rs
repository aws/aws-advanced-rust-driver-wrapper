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

//! Deterministic tests for the admin helpers. Each test scripts a mock KMS, an
//! in-memory key storage, and a recording executor so no live database or KMS is
//! touched.

use std::collections::HashMap;
use std::sync::Mutex;

use jiff::Span;
use rstest::rstest;
use zeroize::Zeroizing;

use super::*;
use crate::plugins::kms_encryption::key_management::data_key_cache::DataKeyCache;
use crate::plugins::kms_encryption::key_management::key_manager::{
    GeneratedKms, KeyMetadata, KeyStorageError,
};
use crate::plugins::kms_encryption::key_management::retry::KmsFailure;
use crate::plugins::kms_encryption::schema_validator::Row;

const ARN: &str = "arn:aws:kms:us-east-1:111122223333:key/master";
const NEW_ARN: &str = "arn:aws:kms:us-east-1:111122223333:key/rotated";

// --- mock KMS ---------------------------------------------------------------

/// A KMS mock that scripts the admin operations and a single data-key generation
/// outcome, recording the aliases it was asked to create.
struct MockKms {
    create_key_result: Result<String, KmsFailure>,
    describe_usable_result: Result<bool, KmsFailure>,
    create_alias_result: Result<(), KmsFailure>,
    created_aliases: Mutex<Vec<String>>,
    create_key_calls: Mutex<u32>,
}

impl MockKms {
    fn new() -> Self {
        Self {
            create_key_result: Ok(ARN.to_string()),
            describe_usable_result: Ok(true),
            create_alias_result: Ok(()),
            created_aliases: Mutex::new(Vec::new()),
            create_key_calls: Mutex::new(0),
        }
    }

    fn with_create_key(mut self, result: Result<String, KmsFailure>) -> Self {
        self.create_key_result = result;
        self
    }

    fn with_describe_usable(mut self, result: Result<bool, KmsFailure>) -> Self {
        self.describe_usable_result = result;
        self
    }

    fn with_alias_failure(mut self) -> Self {
        self.create_alias_result = Err(KmsFailure::Other);
        self
    }

    fn alias_count(&self) -> usize {
        self.created_aliases.lock().unwrap().len()
    }

    fn create_key_calls(&self) -> u32 {
        *self.create_key_calls.lock().unwrap()
    }
}

impl KmsClient for MockKms {
    async fn generate_data_key(&self, _master_key_arn: &str) -> Result<GeneratedKms, KmsCallError> {
        Ok(GeneratedKms {
            plaintext: Zeroizing::new(vec![b'a'; 32]),
            ciphertext_blob: b"wrapped-key-bytes".to_vec(),
        })
    }

    async fn decrypt_data_key(
        &self,
        _ciphertext_blob: &[u8],
        _master_key_arn: Option<&str>,
    ) -> Result<Zeroizing<Vec<u8>>, KmsCallError> {
        unimplemented!("MockKms::decrypt_data_key is not exercised by admin tests")
    }

    async fn create_key(
        &self,
        _description: &str,
        _policy: Option<&str>,
    ) -> Result<String, KmsCallError> {
        *self.create_key_calls.lock().unwrap() += 1;
        self.create_key_result
            .clone()
            .map_err(|failure| KmsCallError::new(failure, "scripted failure"))
    }

    async fn create_alias(
        &self,
        alias_name: &str,
        _target_key_arn: &str,
    ) -> Result<(), KmsCallError> {
        self.created_aliases
            .lock()
            .unwrap()
            .push(alias_name.to_string());
        self.create_alias_result
            .clone()
            .map_err(|failure| KmsCallError::new(failure, "scripted failure"))
    }

    async fn describe_key_usable(&self, _master_key_arn: &str) -> Result<bool, KmsCallError> {
        self.describe_usable_result
            .clone()
            .map_err(|failure| KmsCallError::new(failure, "scripted failure"))
    }
}

// --- in-memory key storage --------------------------------------------------

/// An in-memory key storage assigning monotonically increasing ids.
struct MockStorage {
    rows: Mutex<HashMap<i32, KeyMetadata>>,
    next_id: Mutex<i32>,
}

impl MockStorage {
    fn new() -> Self {
        Self {
            rows: Mutex::new(HashMap::new()),
            next_id: Mutex::new(1),
        }
    }
}

impl KeyStorage for MockStorage {
    async fn insert_key(&self, meta: &KeyMetadata) -> Result<i32, KeyStorageError> {
        let mut next = self.next_id.lock().unwrap();
        let id = *next;
        *next += 1;
        self.rows.lock().unwrap().insert(id, meta.clone());
        Ok(id)
    }

    async fn get_key_by_id(&self, id: i32) -> Result<Option<KeyMetadata>, KeyStorageError> {
        Ok(self.rows.lock().unwrap().get(&id).cloned())
    }

    async fn touch_key(&self, _key_id: &str) -> Result<(), KeyStorageError> {
        Ok(())
    }
}

// --- recording executor -----------------------------------------------------

/// A `SchemaQueryExecutor` that records every statement it runs and returns
/// scripted rows for `query_scalars`, keyed by a substring of the SQL.
#[derive(Default)]
struct MockExecutor {
    /// Scripted results: the first entry whose key is a substring of the SQL is
    /// returned.
    scripted: Vec<(String, Vec<Row>)>,
    /// Statements passed to `query_scalars`, in order.
    queried: Mutex<Vec<String>>,
    /// Statements passed to `execute`, in order.
    executed: Mutex<Vec<String>>,
}

impl MockExecutor {
    fn new() -> Self {
        Self::default()
    }

    /// Scripts the rows returned when a query contains `needle`.
    fn script(mut self, needle: &str, rows: Vec<Row>) -> Self {
        self.scripted.push((needle.to_string(), rows));
        self
    }

    fn queried(&self) -> Vec<String> {
        self.queried.lock().unwrap().clone()
    }

    fn executed(&self) -> Vec<String> {
        self.executed.lock().unwrap().clone()
    }
}

impl SchemaQueryExecutor for MockExecutor {
    async fn query_scalars(
        &mut self,
        sql: &str,
        _params: &[&str],
    ) -> Result<Vec<Row>, MetadataError> {
        self.queried.lock().unwrap().push(sql.to_string());
        for (needle, rows) in &self.scripted {
            if sql.contains(needle.as_str()) {
                return Ok(rows.clone());
            }
        }
        Ok(Vec::new())
    }

    async fn execute(&mut self, sql: &str) -> Result<(), MetadataError> {
        self.executed.lock().unwrap().push(sql.to_string());
        Ok(())
    }
}

// --- helpers ----------------------------------------------------------------

fn schema() -> SchemaName {
    SchemaName::new("encrypt").unwrap()
}

fn manager(kms: MockKms) -> KeyManager<MockKms, MockStorage> {
    KeyManager::new(
        kms,
        MockStorage::new(),
        DataKeyCache::new(10, Span::new().hours(1)),
        0,
        Span::new().milliseconds(1),
    )
}

/// A single-column row of scalar text, for scripting query results.
fn row(values: &[&str]) -> Row {
    Row::new(values.iter().map(|v| Some(v.to_string())).collect())
}

// --- create_master_key ------------------------------------------------------

/// The usable key ARN is returned whether or not an alias is requested, and a
/// requested alias is attempted exactly once. A swallowed alias failure still
/// returns the ARN. `create_key` always runs once.
#[rstest]
// Alias requested and created.
#[case::with_alias(false, true, 1)]
// No alias requested, so none created.
#[case::without_alias(false, false, 0)]
// Alias requested but its creation fails; the attempt is still recorded.
#[case::swallows_alias_failure(true, true, 1)]
#[tokio::test]
async fn create_master_key_returns_arn_and_handles_alias(
    #[case] alias_fails: bool,
    #[case] create_alias: bool,
    #[case] expected_alias_count: usize,
) {
    let mut kms = MockKms::new();
    if alias_fails {
        kms = kms.with_alias_failure();
    }
    let arn = create_master_key(&kms, "desc", None, create_alias)
        .await
        .unwrap();
    assert_eq!(arn, ARN);
    assert_eq!(kms.create_key_calls(), 1);
    assert_eq!(kms.alias_count(), expected_alias_count);
}

#[tokio::test]
async fn create_master_key_surfaces_a_create_key_failure() {
    let kms = MockKms::new().with_create_key(Err(KmsFailure::Other));
    let err = create_master_key(&kms, "desc", None, true)
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::Kms(_)));
    assert_eq!(kms.alias_count(), 0);
}

// --- validate_master_key ----------------------------------------------------

#[rstest]
#[case(Ok(true), true)]
#[case(Ok(false), false)]
#[tokio::test]
async fn validate_master_key_delegates_to_describe(
    #[case] scripted: Result<bool, KmsFailure>,
    #[case] expected: bool,
) {
    let kms = MockKms::new().with_describe_usable(scripted);
    assert_eq!(validate_master_key(&kms, ARN).await.unwrap(), expected);
}

// --- initialize_encryption_for_column ---------------------------------------

#[tokio::test]
async fn initialize_on_a_fresh_column_stores_a_key_and_inserts_metadata() {
    let mut keys = manager(MockKms::new());
    // No scripted rows: the "already configured" check finds nothing.
    let mut exec = MockExecutor::new();

    let id = initialize_encryption_for_column(
        &mut keys,
        &mut exec,
        &schema(),
        "users",
        "ssn",
        ARN,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .await
    .unwrap();
    assert_eq!(id, 1);

    let queried = exec.queried();
    // A configuration check, then the upsert insert.
    assert!(queried.iter().any(|s| s.contains("SELECT 1 FROM")));
    assert!(queried.iter().any(
        |s| s.contains("INSERT INTO \"encrypt\".encryption_metadata") && s.contains("ON CONFLICT")
    ));
}

#[tokio::test]
async fn initialize_on_a_configured_column_errors_and_generates_no_key() {
    let mut keys = manager(MockKms::new());
    // The existence check returns a row, so the column is already configured.
    let mut exec = MockExecutor::new().script("SELECT 1 FROM", vec![row(&["1"])]);

    let err = initialize_encryption_for_column(
        &mut keys,
        &mut exec,
        &schema(),
        "users",
        "ssn",
        ARN,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, KeyManagementError::InvalidMetadata(_)));

    // No INSERT was issued: generation never ran.
    assert!(!exec.queried().iter().any(|s| s.contains("INSERT INTO")));
}

// --- rotate_data_key --------------------------------------------------------

/// A successful rotation updates only `key_id` on `encryption_metadata` for the
/// column, preserving old key rows, whether rotating in place (reusing the
/// current master key) or onto a supplied new master key.
#[rstest]
// Reuse the current master key.
#[case::reuses_current_master_key(None)]
// Rotate onto a supplied new master key.
#[case::uses_supplied_new_master_key(Some(NEW_ARN))]
#[tokio::test]
async fn rotate_updates_only_the_metadata_key_id(#[case] new_master_key: Option<&str>) {
    let mut keys = manager(MockKms::new());
    let mut exec = MockExecutor::new()
        // The current master key lookup returns the existing ARN.
        .script("JOIN", vec![row(&[ARN])])
        // The UPDATE reports one affected row.
        .script("UPDATE", vec![row(&["1"])]);

    let new_id = rotate_data_key(
        &mut keys,
        &mut exec,
        &schema(),
        "users",
        "ssn",
        new_master_key,
    )
    .await
    .unwrap();
    assert_eq!(new_id, 1);

    let queried = exec.queried();
    let update = queried
        .iter()
        .find(|s| s.contains("UPDATE"))
        .expect("an UPDATE was issued");
    // The UPDATE targets only key_id on encryption_metadata for this column.
    assert!(update.contains("UPDATE \"encrypt\".encryption_metadata SET key_id ="));
    assert!(update.contains("WHERE table_name = $2 AND column_name = $3"));

    // No DELETE and no delete against key_storage: old key rows are preserved.
    assert!(!queried.iter().any(|s| s.contains("DELETE")));
    assert!(
        !queried
            .iter()
            .any(|s| s.to_uppercase().contains("DELETE") && s.contains("key_storage"))
    );
}

#[tokio::test]
async fn rotate_of_an_unconfigured_column_errors() {
    let mut keys = manager(MockKms::new());
    // The current master key lookup returns no rows.
    let mut exec = MockExecutor::new();

    let err = rotate_data_key(&mut keys, &mut exec, &schema(), "users", "ssn", None)
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::InvalidMetadata(_)));
    // No UPDATE was issued because the column is not configured.
    assert!(!exec.queried().iter().any(|s| s.contains("UPDATE")));
}

// --- remove_encryption_for_column -------------------------------------------

#[tokio::test]
async fn remove_returns_true_when_a_row_is_deleted() {
    let mut exec = MockExecutor::new().script("DELETE", vec![row(&["1"])]);
    let removed = remove_encryption_for_column(&mut exec, &schema(), "users", "ssn")
        .await
        .unwrap();
    assert!(removed);

    let queried = exec.queried();
    assert!(
        queried
            .iter()
            .any(|s| s.contains("DELETE FROM \"encrypt\".encryption_metadata"))
    );
    // key_storage is never deleted.
    assert!(!queried.iter().any(|s| s.contains("key_storage")));
}

#[tokio::test]
async fn remove_returns_false_when_no_row_matches() {
    let mut exec = MockExecutor::new();
    let removed = remove_encryption_for_column(&mut exec, &schema(), "users", "ssn")
        .await
        .unwrap();
    assert!(!removed);
}

// --- columns_using_key ------------------------------------------------------

#[tokio::test]
async fn columns_using_key_maps_rows_to_table_dot_column() {
    let mut exec = MockExecutor::new().script(
        "SELECT table_name, column_name",
        vec![row(&["users", "ssn"]), row(&["orders", "card"])],
    );
    let columns = columns_using_key(&mut exec, &schema(), 7).await.unwrap();
    assert_eq!(columns, vec!["users.ssn", "orders.card"]);
}

// --- install_enforcement_function / install_column_trigger ------------------

#[tokio::test]
async fn install_enforcement_function_runs_the_generated_function_sql() {
    let mut exec = MockExecutor::new();
    install_enforcement_function(&mut exec, &schema())
        .await
        .unwrap();

    let executed = exec.executed();
    let joined = executed.join("\n");
    // The extension and the schema-qualified function are both installed.
    assert!(joined.contains("CREATE EXTENSION IF NOT EXISTS pgcrypto"));
    assert!(joined.contains("\"encrypt\".enforce_encrypted_column()"));
    // The dollar-quoted body is kept intact in a single statement, not split on
    // its internal semicolons.
    assert!(
        executed
            .iter()
            .any(|s| s.contains("$enforce$") && s.contains("RAISE EXCEPTION"))
    );
}

#[tokio::test]
async fn install_column_trigger_runs_drop_and_create_separately() {
    let mut exec = MockExecutor::new();
    install_column_trigger(&mut exec, &schema(), "users", "ssn")
        .await
        .unwrap();

    let executed = exec.executed();
    // The DROP and CREATE are issued as separate top-level statements.
    assert_eq!(executed.len(), 2);
    assert!(executed[0].contains("DROP TRIGGER IF EXISTS \"users_ssn_encrypted\""));
    assert!(executed[1].contains("CREATE TRIGGER \"users_ssn_encrypted\""));
    assert!(executed[1].contains("\"encrypt\".enforce_encrypted_column('ssn')"));
}

// --- statement splitting ----------------------------------------------------

#[test]
fn split_keeps_dollar_quoted_body_intact() {
    let sql = create_enforcement_function_sql_for_test();
    let statements = super::split_top_level_statements(&sql);
    // Exactly three top-level statements: the extension, the function, and the
    // version comment.
    assert_eq!(statements.len(), 3);
    assert!(statements[0].contains("CREATE EXTENSION"));
    assert!(statements[1].contains("CREATE OR REPLACE FUNCTION"));
    assert!(statements[2].starts_with("COMMENT ON FUNCTION"));
    // The function body's internal semicolons stayed in the one function
    // statement.
    assert!(statements[1].contains("RAISE EXCEPTION"));
}

/// The enforcement SQL for the split test, reusing the generator so the test
/// tracks the real output.
fn create_enforcement_function_sql_for_test() -> String {
    crate::plugins::kms_encryption::enforcement::create_enforcement_function_sql(&schema())
}
