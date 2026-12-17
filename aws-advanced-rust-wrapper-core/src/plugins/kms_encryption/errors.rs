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

//! Structured error types for client-side column encryption.
//!
//! Every variant is pattern-matchable without downcasting. Messages carry only
//! fixed text, lengths, type markers, and key ids: never plaintext, ciphertext,
//! or key material. The `String` payloads on a few variants hold operator-facing
//! context (an operation name, a statement shape), and callers must never place
//! a value or key byte buffer into them.

use thiserror::Error;

/// A failure in the encryption or decryption path.
#[derive(Debug, Clone, Error)]
pub enum EncryptionError {
    /// Encryption of a value failed. The payload is fixed operator context, never
    /// the value being encrypted.
    #[error("encryption failed: {0}")]
    EncryptionFailed(String),

    /// The HMAC did not verify. The value may be plaintext written before
    /// encryption was enabled, or it may have been tampered with. Kept distinct
    /// from [`EncryptionError::DecryptionFailed`] because the two call for
    /// different operator responses.
    #[error("integrity check failed; the value may not be ciphertext written by this plugin")]
    HmacVerificationFailed,

    /// The HMAC verified but AES-GCM decryption failed: a wrong data key or
    /// genuine corruption. The payload is fixed operator context, never the value.
    #[error("decryption failed after a valid integrity check: {0}")]
    DecryptionFailed(String),

    /// A key did not match the length its algorithm requires.
    #[error("invalid key length: expected {expected}, got {got}")]
    InvalidKeyLength {
        /// The length, in bytes, the algorithm requires.
        expected: usize,
        /// The length, in bytes, actually supplied.
        got: usize,
    },

    /// The bound value's type has no cross-wrapper serialization this wrapper
    /// writes.
    #[error(
        "unsupported parameter type; only text, int4, int8, float4, float8, bool, and bytea can be encrypted"
    )]
    UnsupportedParameterType,

    /// A stored type marker this wrapper cannot decode (written by another wrapper,
    /// or `GENERIC`). Carries only the marker byte.
    #[error("unsupported type marker: {0}")]
    UnsupportedTypeMarker(u8),

    /// A statement shape that cannot be processed safely. The payload is a fixed
    /// shape description, never a value or literal from the statement.
    #[error("unsupported statement: {0}")]
    UnsupportedStatement(String),

    /// Result columns could not be described, so encrypted columns cannot be
    /// identified.
    #[error("result columns could not be described, so encrypted columns cannot be identified")]
    ResultNotDescribable,

    /// A payload names a key id that is not present in key storage. Carries only
    /// the key id.
    #[error("payload names key id {0}, which is not present in key storage")]
    UnknownKeyId(u32),

    /// A key management operation failed. Surfaced through `EncryptionError` so a
    /// single error type reaches callers of the encryption path.
    #[error(transparent)]
    KeyManagement(#[from] KeyManagementError),

    /// Validating or creating the encryption metadata schema failed. Surfaced
    /// through `EncryptionError` so a single error type reaches callers.
    #[error(transparent)]
    Metadata(#[from] crate::plugins::kms_encryption::schema_validator::MetadataError),
}

/// A failure in key management: a KMS call, retry exhaustion, key storage access,
/// or a missing key.
///
/// Messages carry only fixed text and the key id, never key material.
#[derive(Debug, Clone, Error)]
pub enum KeyManagementError {
    /// A KMS request failed. The payload is the KMS error context, never key
    /// material.
    #[error("kms error: {0}")]
    Kms(String),

    /// KMS retries were exhausted on a throttling error.
    #[error("kms request throttled; retries exhausted")]
    Throttled,

    /// Reading or writing key storage failed. The payload is operator context,
    /// never key material.
    #[error("key storage error: {0}")]
    Storage(String),

    /// The requested key id was not found in key storage. Carries only the key id.
    #[error("key id {0} not found in key storage")]
    NotFound(i32),

    /// Stored key metadata is unusable: it names no master key or carries no
    /// encrypted data key. The payload is a fixed description, never key material.
    #[error("invalid key metadata: {0}")]
    InvalidMetadata(String),
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;

    /// A sentinel standing in for value or key byte content. No error's rendered
    /// output may contain it unless it was explicitly passed as operator context,
    /// which these constructions never do.
    const SECRET_SENTINEL: &str = "PLAINTEXT_OR_KEY_BYTES";

    fn assert_no_secret(rendered: &str) {
        assert!(
            !rendered.contains(SECRET_SENTINEL),
            "error output leaked value/key content: {rendered}"
        );
    }

    #[test]
    fn fixed_text_variants_have_stable_messages_without_secrets() {
        let cases: Vec<(EncryptionError, &str)> = vec![
            (
                EncryptionError::HmacVerificationFailed,
                "integrity check failed; the value may not be ciphertext written by this plugin",
            ),
            (
                EncryptionError::UnsupportedParameterType,
                "unsupported parameter type; only text, int4, int8, float4, float8, bool, and bytea can be encrypted",
            ),
            (
                EncryptionError::ResultNotDescribable,
                "result columns could not be described, so encrypted columns cannot be identified",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected);
            assert_no_secret(&err.to_string());
            assert_no_secret(&format!("{err:?}"));
        }
    }

    #[test]
    fn length_marker_and_id_variants_render_only_their_fields() {
        let invalid_len = EncryptionError::InvalidKeyLength {
            expected: 32,
            got: 7,
        };
        assert_eq!(
            invalid_len.to_string(),
            "invalid key length: expected 32, got 7"
        );
        assert_no_secret(&invalid_len.to_string());
        assert_no_secret(&format!("{invalid_len:?}"));

        let marker = EncryptionError::UnsupportedTypeMarker(200);
        assert_eq!(marker.to_string(), "unsupported type marker: 200");
        assert_no_secret(&marker.to_string());
        assert_no_secret(&format!("{marker:?}"));

        let unknown_key = EncryptionError::UnknownKeyId(4242);
        assert_eq!(
            unknown_key.to_string(),
            "payload names key id 4242, which is not present in key storage"
        );
        assert_no_secret(&unknown_key.to_string());
        assert_no_secret(&format!("{unknown_key:?}"));
    }

    #[test]
    fn context_variants_carry_only_their_context_never_value_bytes() {
        // These variants are constructed only with fixed operator context. A
        // caller must never place value or key bytes in them; here we confirm the
        // rendering is exactly the context supplied and nothing more.
        let enc = EncryptionError::EncryptionFailed("gcm seal error".to_string());
        assert_eq!(enc.to_string(), "encryption failed: gcm seal error");
        assert_no_secret(&enc.to_string());
        assert_no_secret(&format!("{enc:?}"));

        let dec = EncryptionError::DecryptionFailed("tag mismatch".to_string());
        assert_eq!(
            dec.to_string(),
            "decryption failed after a valid integrity check: tag mismatch"
        );
        assert_no_secret(&dec.to_string());
        assert_no_secret(&format!("{dec:?}"));

        let stmt = EncryptionError::UnsupportedStatement("INSERT ... SELECT".to_string());
        assert_eq!(stmt.to_string(), "unsupported statement: INSERT ... SELECT");
        assert_no_secret(&stmt.to_string());
        assert_no_secret(&format!("{stmt:?}"));
    }

    #[test]
    fn key_management_errors_render_without_key_material() {
        let kms = KeyManagementError::Kms("AccessDeniedException".to_string());
        assert_eq!(kms.to_string(), "kms error: AccessDeniedException");
        assert_no_secret(&kms.to_string());
        assert_no_secret(&format!("{kms:?}"));

        let throttled = KeyManagementError::Throttled;
        assert_eq!(
            throttled.to_string(),
            "kms request throttled; retries exhausted"
        );
        assert_no_secret(&throttled.to_string());
        assert_no_secret(&format!("{throttled:?}"));

        let storage = KeyManagementError::Storage("connection reset".to_string());
        assert_eq!(storage.to_string(), "key storage error: connection reset");
        assert_no_secret(&storage.to_string());
        assert_no_secret(&format!("{storage:?}"));

        let not_found = KeyManagementError::NotFound(9);
        assert_eq!(not_found.to_string(), "key id 9 not found in key storage");
        assert_no_secret(&not_found.to_string());
        assert_no_secret(&format!("{not_found:?}"));
    }

    #[test]
    fn key_management_error_surfaces_through_encryption_error() {
        let surfaced = EncryptionError::from(KeyManagementError::Throttled);
        match surfaced {
            EncryptionError::KeyManagement(KeyManagementError::Throttled) => {}
            other => panic!("expected KeyManagement(Throttled), got {other:?}"),
        }
        // transparent: the surfaced error renders as the inner key error.
        assert_eq!(
            surfaced.to_string(),
            "kms request throttled; retries exhausted"
        );
    }
}
