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

//! Deterministic tests for the key manager. Retrying never waits in wall-clock
//! time: the tests run under tokio's paused clock, so an awaited backoff advances
//! virtual time instantly.

use std::collections::HashMap;
use std::sync::Mutex;

use jiff::Span;
use zeroize::Zeroizing;

use super::*;
use crate::plugins::kms_encryption::key_management::retry::{KmsErrorCode, KmsFailure};

/// A scripted KMS mock: each call pops the next programmed outcome. Outcomes may
/// be a success or a classified failure, letting a test drive retry behavior
/// exactly.
#[derive(Clone)]
enum Outcome {
    DataKey {
        plaintext: Vec<u8>,
        ciphertext: Vec<u8>,
    },
    Plaintext(Vec<u8>),
    Fail(KmsFailure),
}

struct MockKms {
    generate: Mutex<Vec<Outcome>>,
    decrypt: Mutex<Vec<Outcome>>,
    generate_calls: Mutex<u32>,
    decrypt_calls: Mutex<u32>,
    last_decrypt_arn: Mutex<Option<String>>,
    last_ciphertext: Mutex<Option<Vec<u8>>>,
}

impl MockKms {
    fn new() -> Self {
        Self {
            generate: Mutex::new(Vec::new()),
            decrypt: Mutex::new(Vec::new()),
            generate_calls: Mutex::new(0),
            decrypt_calls: Mutex::new(0),
            last_decrypt_arn: Mutex::new(None),
            last_ciphertext: Mutex::new(None),
        }
    }

    /// Programs the decrypt script. Each outcome is consumed by one call, in
    /// order.
    fn with_decrypt(self, outcomes: Vec<Outcome>) -> Self {
        *self.decrypt.lock().unwrap() = outcomes;
        self
    }

    fn with_generate(self, outcomes: Vec<Outcome>) -> Self {
        *self.generate.lock().unwrap() = outcomes;
        self
    }

    fn decrypt_calls(&self) -> u32 {
        *self.decrypt_calls.lock().unwrap()
    }

    fn generate_calls(&self) -> u32 {
        *self.generate_calls.lock().unwrap()
    }
}

impl KmsClient for MockKms {
    async fn generate_data_key(&self, _master_key_arn: &str) -> Result<GeneratedKms, KmsCallError> {
        *self.generate_calls.lock().unwrap() += 1;
        let outcome = {
            let mut script = self.generate.lock().unwrap();
            if script.is_empty() {
                unimplemented!("MockKms::generate_data_key has no scripted outcome for this call")
            }
            script.remove(0)
        };
        match outcome {
            Outcome::DataKey {
                plaintext,
                ciphertext,
            } => Ok(GeneratedKms {
                plaintext: Zeroizing::new(plaintext),
                ciphertext_blob: ciphertext,
            }),
            Outcome::Fail(failure) => Err(KmsCallError::new(failure, "scripted failure")),
            Outcome::Plaintext(_) => {
                unimplemented!("generate_data_key does not use a Plaintext outcome")
            }
        }
    }

    async fn decrypt_data_key(
        &self,
        ciphertext_blob: &[u8],
        master_key_arn: Option<&str>,
    ) -> Result<Zeroizing<Vec<u8>>, KmsCallError> {
        *self.decrypt_calls.lock().unwrap() += 1;
        *self.last_decrypt_arn.lock().unwrap() = master_key_arn.map(str::to_string);
        *self.last_ciphertext.lock().unwrap() = Some(ciphertext_blob.to_vec());
        let outcome = {
            let mut script = self.decrypt.lock().unwrap();
            if script.is_empty() {
                unimplemented!("MockKms::decrypt_data_key has no scripted outcome for this call")
            }
            script.remove(0)
        };
        match outcome {
            Outcome::Plaintext(plaintext) => Ok(Zeroizing::new(plaintext)),
            Outcome::Fail(failure) => Err(KmsCallError::new(failure, "scripted failure")),
            Outcome::DataKey { .. } => {
                unimplemented!("decrypt_data_key does not use a DataKey outcome")
            }
        }
    }

    async fn create_key(
        &self,
        _description: &str,
        _policy: Option<&str>,
    ) -> Result<String, KmsCallError> {
        unimplemented!("MockKms::create_key is not exercised by key manager tests")
    }

    async fn create_alias(
        &self,
        _alias_name: &str,
        _target_key_arn: &str,
    ) -> Result<(), KmsCallError> {
        unimplemented!("MockKms::create_alias is not exercised by key manager tests")
    }

    async fn describe_key_usable(&self, _master_key_arn: &str) -> Result<bool, KmsCallError> {
        unimplemented!("MockKms::describe_key_usable is not exercised by key manager tests")
    }
}

/// An in-memory key storage. Insert assigns a monotonically increasing id.
struct MockStorage {
    rows: Mutex<HashMap<i32, KeyMetadata>>,
    next_id: Mutex<i32>,
    insert_fails: bool,
    touch_fails: bool,
    touch_calls: Mutex<u32>,
}

impl MockStorage {
    fn new() -> Self {
        Self {
            rows: Mutex::new(HashMap::new()),
            next_id: Mutex::new(1),
            insert_fails: false,
            touch_fails: false,
            touch_calls: Mutex::new(0),
        }
    }

    fn failing_insert() -> Self {
        Self {
            insert_fails: true,
            ..Self::new()
        }
    }

    fn failing_touch() -> Self {
        Self {
            touch_fails: true,
            ..Self::new()
        }
    }

    fn with_row(self, id: i32, meta: KeyMetadata) -> Self {
        self.rows.lock().unwrap().insert(id, meta);
        self
    }

    fn insert_count(&self) -> usize {
        self.rows.lock().unwrap().len()
    }

    fn touch_calls(&self) -> u32 {
        *self.touch_calls.lock().unwrap()
    }
}

impl KeyStorage for MockStorage {
    async fn insert_key(&self, meta: &KeyMetadata) -> Result<i32, KeyStorageError> {
        if self.insert_fails {
            return Err(KeyStorageError::new("duplicate key value"));
        }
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
        *self.touch_calls.lock().unwrap() += 1;
        if self.touch_fails {
            return Err(KeyStorageError::new("deadlock detected"));
        }
        Ok(())
    }
}

const ARN: &str = "arn:aws:kms:us-east-1:1:key/abcd";

fn manager(
    kms: MockKms,
    storage: MockStorage,
    max_retries: u32,
) -> KeyManager<MockKms, MockStorage> {
    KeyManager::new(
        kms,
        storage,
        DataKeyCache::new(10, Span::new().hours(1)),
        max_retries,
        // A tiny base keeps the computed backoff small; under the paused clock it
        // is never actually waited in real time regardless.
        Span::new().milliseconds(1),
    )
}

/// The base64 of a known ciphertext blob, as the stored form.
fn encrypted(blob: &[u8]) -> String {
    super::base64::encode(blob)
}

// --- decrypt_data_key -------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn decrypt_unwraps_the_stored_key() {
    let blob = b"wrapped-key-bytes";
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let plaintext = mgr.decrypt_data_key(&encrypted(blob), None).await.unwrap();
    assert_eq!(plaintext.to_vec(), vec![b'a'; 32]);
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
    assert_eq!(
        mgr.kms_client.last_ciphertext.lock().unwrap().as_deref(),
        Some(blob.as_slice())
    );
}

#[tokio::test(start_paused = true)]
async fn decrypt_names_the_master_key() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.decrypt_data_key(&encrypted(b"blob"), Some(ARN))
        .await
        .unwrap();
    assert_eq!(
        mgr.kms_client.last_decrypt_arn.lock().unwrap().as_deref(),
        Some(ARN)
    );
}

#[tokio::test(start_paused = true)]
async fn decrypt_returns_a_wipeable_copy() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let stored = encrypted(b"blob");
    let mut first = mgr.decrypt_data_key(&stored, None).await.unwrap();
    first.iter_mut().for_each(|b| *b = 0);
    drop(first);

    // The cached entry is unaffected by wiping the returned copy.
    let again = mgr.decrypt_data_key(&stored, None).await.unwrap();
    assert_eq!(again.to_vec(), vec![b'a'; 32]);
}

#[tokio::test(start_paused = true)]
async fn decrypt_accepts_a_base64_key_stored_with_line_breaks() {
    let blob = b"wrapped-key-bytes";
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let wrapped = encrypted(blob)
        .as_bytes()
        .chunks(4)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    let plaintext = mgr.decrypt_data_key(&wrapped, None).await.unwrap();
    assert_eq!(plaintext.to_vec(), vec![b'a'; 32]);
    assert_eq!(
        mgr.kms_client.last_ciphertext.lock().unwrap().as_deref(),
        Some(blob.as_slice())
    );
}

#[tokio::test(start_paused = true)]
async fn decrypt_calls_kms_once_for_a_repeated_key() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let stored = encrypted(b"blob");
    for _ in 0..3 {
        mgr.decrypt_data_key(&stored, None).await.unwrap();
    }
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn decrypt_calls_kms_again_for_a_different_key() {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Plaintext(vec![b'a'; 32]),
        Outcome::Plaintext(vec![b'b'; 32]),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.decrypt_data_key(&encrypted(b"blob-one"), None)
        .await
        .unwrap();
    mgr.decrypt_data_key(&encrypted(b"blob-two"), None)
        .await
        .unwrap();
    assert_eq!(mgr.kms_client.decrypt_calls(), 2);
}

#[rstest::rstest]
#[case("")]
#[case("   ")]
#[tokio::test(start_paused = true)]
async fn decrypt_rejects_empty_before_any_call(#[case] empty: &str) {
    let kms = MockKms::new();
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr.decrypt_data_key(empty, Some(ARN)).await.unwrap_err();
    assert!(matches!(err, KeyManagementError::InvalidMetadata(_)));
    assert_eq!(mgr.kms_client.decrypt_calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn decrypt_reports_a_hard_kms_refusal() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Fail(KmsFailure::HttpStatus(400))]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::Kms(_)));
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

// --- retry behavior ---------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn retries_a_throttled_request_then_succeeds() {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(KmsFailure::Code(KmsErrorCode::Throttling)),
        Outcome::Fail(KmsFailure::Code(KmsErrorCode::Throttling)),
        Outcome::Plaintext(vec![b'a'; 32]),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let plaintext = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap();
    assert_eq!(plaintext.to_vec(), vec![b'a'; 32]);
    // Two failures then one success: three attempts total.
    assert_eq!(mgr.kms_client.decrypt_calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn gives_up_after_the_configured_retries() {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(KmsFailure::Code(KmsErrorCode::Throttling)),
        Outcome::Fail(KmsFailure::Code(KmsErrorCode::Throttling)),
        Outcome::Fail(KmsFailure::Code(KmsErrorCode::Throttling)),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::Throttled));
    // max_retries + 1 attempts.
    assert_eq!(mgr.kms_client.decrypt_calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn retries_a_server_error() {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(KmsFailure::HttpStatus(503)),
        Outcome::Fail(KmsFailure::HttpStatus(503)),
        Outcome::Fail(KmsFailure::HttpStatus(503)),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert_eq!(mgr.kms_client.decrypt_calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn retries_a_rate_limited_request() {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(KmsFailure::HttpStatus(429)),
        Outcome::Plaintext(vec![b'a'; 32]),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap();
    assert_eq!(mgr.kms_client.decrypt_calls(), 2);
}

// Exhausting retries on anything but throttling reports the last real failure,
// so an unreachable endpoint is not misreported as throttling.
#[rstest::rstest]
#[case::networking(KmsFailure::Networking)]
#[case::server_error(KmsFailure::HttpStatus(503))]
#[case::internal_code(KmsFailure::Code(KmsErrorCode::KmsInternal))]
#[tokio::test(start_paused = true)]
async fn exhausted_non_throttling_failure_reports_the_last_failure(#[case] failure: KmsFailure) {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(failure.clone()),
        Outcome::Fail(failure.clone()),
        Outcome::Fail(failure),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    match err {
        KeyManagementError::Kms(message) => {
            assert_eq!(message, "retries exhausted: scripted failure");
        }
        other => panic!("expected Kms, got {other:?}"),
    }
    assert_eq!(mgr.kms_client.decrypt_calls(), 3);
}

#[rstest::rstest]
#[case::throttling_code(KmsFailure::Code(KmsErrorCode::Throttling))]
#[case::limit_exceeded(KmsFailure::Code(KmsErrorCode::LimitExceeded))]
#[case::too_many_requests(KmsFailure::HttpStatus(429))]
#[tokio::test(start_paused = true)]
async fn exhausted_throttling_reports_throttled(#[case] failure: KmsFailure) {
    let kms = MockKms::new().with_decrypt(vec![
        Outcome::Fail(failure.clone()),
        Outcome::Fail(failure.clone()),
        Outcome::Fail(failure),
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::Throttled));
    assert_eq!(mgr.kms_client.decrypt_calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn non_retryable_failure_reports_its_message_without_retrying() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Fail(KmsFailure::HttpStatus(400))]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr
        .decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    match err {
        KeyManagementError::Kms(message) => assert_eq!(message, "scripted failure"),
        other => panic!("expected Kms, got {other:?}"),
    }
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn does_not_retry_a_request_refused_outright() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Fail(KmsFailure::HttpStatus(400))]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn does_not_retry_when_retries_are_turned_off() {
    let kms = MockKms::new().with_decrypt(vec![Outcome::Fail(KmsFailure::Code(
        KmsErrorCode::Throttling,
    ))]);
    let mut mgr = manager(kms, MockStorage::new(), 0);

    mgr.decrypt_data_key(&encrypted(b"blob"), None)
        .await
        .unwrap_err();
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

// --- generate_data_key ------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn generate_returns_plaintext_and_stored_form() {
    let blob = b"wrapped-key-bytes";
    let kms = MockKms::new().with_generate(vec![Outcome::DataKey {
        plaintext: vec![b'a'; 32],
        ciphertext: blob.to_vec(),
    }]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let generated = mgr.generate_data_key(ARN).await.unwrap();
    assert_eq!(generated.plaintext.to_vec(), vec![b'a'; 32]);
    assert_eq!(generated.encrypted_data_key, encrypted(blob));
    assert_eq!(mgr.kms_client.generate_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn generate_produces_a_fresh_32_byte_hmac_key_each_call() {
    let kms = MockKms::new().with_generate(vec![
        Outcome::DataKey {
            plaintext: vec![b'a'; 32],
            ciphertext: b"blob".to_vec(),
        },
        Outcome::DataKey {
            plaintext: vec![b'a'; 32],
            ciphertext: b"blob".to_vec(),
        },
    ]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let first = mgr.generate_data_key(ARN).await.unwrap();
    let second = mgr.generate_data_key(ARN).await.unwrap();

    assert_eq!(first.hmac_key.len(), 32);
    assert_eq!(second.hmac_key.len(), 32);
    assert_ne!(first.hmac_key.to_vec(), second.hmac_key.to_vec());
}

#[tokio::test(start_paused = true)]
async fn generate_reports_a_kms_refusal() {
    let kms = MockKms::new().with_generate(vec![Outcome::Fail(KmsFailure::Other)]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let err = mgr.generate_data_key(ARN).await.unwrap_err();
    assert!(matches!(err, KeyManagementError::Kms(_)));
}

// --- store_key_metadata -----------------------------------------------------

fn valid_metadata() -> KeyMetadata {
    KeyMetadata {
        key_name: "users.ssn".to_string(),
        master_key_arn: ARN.to_string(),
        encrypted_data_key: encrypted(b"blob"),
        hmac_key: Zeroizing::new(vec![b'h'; 32]),
        ..KeyMetadata::default()
    }
}

#[tokio::test(start_paused = true)]
async fn store_fills_id_uuid_and_timestamps() {
    let mgr = manager(MockKms::new(), MockStorage::new(), 2);
    let stored = mgr.store_key_metadata(valid_metadata()).await.unwrap();

    assert_eq!(stored.id, Some(1));
    // A fresh UUID v4: 36 chars with hyphens.
    assert_eq!(stored.key_id.len(), 36);
    assert_eq!(stored.key_id.matches('-').count(), 4);
    assert!(stored.created_at.is_some());
    assert!(stored.last_used_at.is_some());
}

#[tokio::test(start_paused = true)]
async fn store_keeps_a_caller_chosen_key_id() {
    let mgr = manager(MockKms::new(), MockStorage::new(), 2);
    let mut meta = valid_metadata();
    meta.key_id = "chosen-id".to_string();

    let stored = mgr.store_key_metadata(meta).await.unwrap();
    assert_eq!(stored.key_id, "chosen-id");
}

#[rstest::rstest]
#[case::no_master_key("", encrypted_blob())]
#[case::no_encrypted_key(ARN, String::new())]
#[tokio::test(start_paused = true)]
async fn store_rejects_invalid_metadata_without_touching_storage(
    #[case] master_key_arn: &str,
    #[case] encrypted_data_key: String,
) {
    let mgr = manager(MockKms::new(), MockStorage::new(), 2);
    let mut meta = valid_metadata();
    meta.master_key_arn = master_key_arn.to_string();
    meta.encrypted_data_key = encrypted_data_key;

    let err = mgr.store_key_metadata(meta).await.unwrap_err();
    assert!(matches!(err, KeyManagementError::InvalidMetadata(_)));
    assert_eq!(mgr.storage.insert_count(), 0);
}

/// Helper for the parameterized case above (a `#[case]` cannot call a method).
fn encrypted_blob() -> String {
    super::base64::encode(b"blob")
}

#[tokio::test(start_paused = true)]
async fn store_reports_a_failed_insert() {
    let mgr = manager(MockKms::new(), MockStorage::failing_insert(), 2);
    let err = mgr.store_key_metadata(valid_metadata()).await.unwrap_err();
    assert!(matches!(err, KeyManagementError::Storage(_)));
}

// --- get_key_metadata / data_key_by_id --------------------------------------

#[tokio::test(start_paused = true)]
async fn get_is_none_when_absent() {
    let mgr = manager(MockKms::new(), MockStorage::new(), 2);
    assert!(mgr.get_key_metadata(7).await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn get_returns_a_stored_row() {
    let storage = MockStorage::new().with_row(7, valid_metadata());
    let mgr = manager(MockKms::new(), storage, 2);
    assert_eq!(mgr.get_key_metadata(7).await.unwrap().unwrap().id, None);
}

#[tokio::test(start_paused = true)]
async fn data_key_by_id_decrypts_and_returns_the_hmac_key() {
    let mut meta = valid_metadata();
    meta.hmac_key = Zeroizing::new(vec![b'h'; 32]);
    let storage = MockStorage::new().with_row(7, meta);
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, storage, 2);

    let (data_key, hmac_key) = mgr.data_key_by_id(7).await.unwrap();
    assert_eq!(data_key.to_vec(), vec![b'a'; 32]);
    assert_eq!(hmac_key.to_vec(), vec![b'h'; 32]);
}

#[tokio::test(start_paused = true)]
async fn data_key_for_metadata_needs_no_key_storage_read() {
    // Storage is empty, so any read by id would be NotFound; the metadata path
    // succeeds because it uses the already-loaded key row.
    let mut meta = valid_metadata();
    meta.hmac_key = Zeroizing::new(vec![b'h'; 32]);
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    let (data_key, hmac_key) = mgr.data_key_for_metadata(&meta).await.unwrap();
    assert_eq!(data_key.to_vec(), vec![b'a'; 32]);
    assert_eq!(hmac_key.to_vec(), vec![b'h'; 32]);
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn data_key_for_metadata_reuses_the_data_key_cache() {
    // One scripted KMS outcome: a second call that reached KMS would panic.
    let meta = valid_metadata();
    let kms = MockKms::new().with_decrypt(vec![Outcome::Plaintext(vec![b'a'; 32])]);
    let mut mgr = manager(kms, MockStorage::new(), 2);

    mgr.data_key_for_metadata(&meta).await.unwrap();
    let (data_key, _) = mgr.data_key_for_metadata(&meta).await.unwrap();
    assert_eq!(data_key.to_vec(), vec![b'a'; 32]);
    assert_eq!(mgr.kms_client.decrypt_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn data_key_for_metadata_refuses_a_missing_key_row() {
    // A metadata row whose key join found nothing carries empty key metadata.
    let mut mgr = manager(MockKms::new(), MockStorage::new(), 2);
    let err = mgr
        .data_key_for_metadata(&KeyMetadata::default())
        .await
        .unwrap_err();
    assert!(matches!(err, KeyManagementError::InvalidMetadata(_)));
    assert_eq!(mgr.kms_client.decrypt_calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn data_key_by_id_is_not_found_when_absent() {
    let kms = MockKms::new();
    let mut mgr = manager(kms, MockStorage::new(), 2);
    let err = mgr.data_key_by_id(7).await.unwrap_err();
    assert!(matches!(err, KeyManagementError::NotFound(7)));
}

// --- touch_key --------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn touch_key_stamps_the_key() {
    let mgr = manager(MockKms::new(), MockStorage::new(), 2);
    mgr.touch_key("key-uuid").await;
    assert_eq!(mgr.storage.touch_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn touch_key_swallows_a_failure() {
    let mgr = manager(MockKms::new(), MockStorage::failing_touch(), 2);
    // Returns unit even though the storage call failed.
    mgr.touch_key("key-uuid").await;
    assert_eq!(mgr.storage.touch_calls(), 1);
}

// --- helpers ----------------------------------------------------------------

#[test]
fn generate_key_id_is_a_fresh_uuid_each_time() {
    let first = generate_key_id();
    let second = generate_key_id();
    assert_eq!(first.len(), 36);
    assert_eq!(first.matches('-').count(), 4);
    assert_ne!(first, second);
}

#[test]
fn data_key_cache_key_hashes_the_encrypted_key() {
    let stored = encrypted(b"wrapped-key-bytes");
    let cache_key = data_key_cache_key(&stored);
    assert!(cache_key.starts_with("datakey_"));
    assert!(!cache_key.contains(&stored));
}

#[test]
fn data_key_cache_key_is_stable_and_differs_for_different_inputs() {
    let a = encrypted(b"one");
    let b = encrypted(b"two");
    assert_eq!(data_key_cache_key(&a), data_key_cache_key(&a));
    assert_ne!(data_key_cache_key(&a), data_key_cache_key(&b));
}

#[test]
fn valid_rejects_blank_fields() {
    let mut meta = valid_metadata();
    assert!(meta.valid());

    meta.master_key_arn = "   ".to_string();
    assert!(!meta.valid());

    let mut meta = valid_metadata();
    meta.encrypted_data_key = String::new();
    assert!(!meta.valid());
}

#[test]
fn debug_redacts_key_material() {
    let meta = valid_metadata();
    let rendered = format!("{meta:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(!rendered.contains("hhhh"));
}
