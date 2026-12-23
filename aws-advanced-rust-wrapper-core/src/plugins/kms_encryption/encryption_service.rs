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

//! AES-GCM encryption of single column values, signed with a separate
//! HMAC-SHA256 key.
//!
//! The payload stored in the database is:
//!
//! ```text
//! [ HMAC-SHA256 tag : 32 ][ key id : 4 ][ type marker : 1 ][ GCM IV : 12 ][ ciphertext ][ GCM tag : 16 ]
//! ```
//!
//! The HMAC covers everything after itself (the key id, marker, IV, ciphertext,
//! and GCM tag), which lets a reader verify a payload has not been tampered with
//! without ever holding the data key. The key id records which stored data key a
//! value was encrypted with, so a value stays decryptable after its column's key
//! is rotated; it sits inside the HMAC-covered region, so tampering with it is
//! detected. The type marker records how the plaintext was serialized so the
//! original value can be recovered on read.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes128Gcm, Aes256Gcm, Nonce};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::plugins::kms_encryption::errors::EncryptionError;
use crate::plugins::kms_encryption::type_marker::{EncryptionAlgorithm, TypeMarker};

type HmacSha256 = Hmac<Sha256>;

/// Length of the HMAC-SHA256 tag that prefixes every payload.
const HMAC_TAG_LEN: usize = 32;
/// Length of the big-endian key id that follows the HMAC.
const KEY_ID_LEN: usize = 4;
/// Length of the type marker byte.
const MARKER_LEN: usize = 1;
/// Length of the AES-GCM initialization vector.
const IV_LEN: usize = 12;
/// Length of the AES-GCM authentication tag appended to the ciphertext.
const GCM_TAG_LEN: usize = 16;
/// The HMAC key must be exactly this many bytes.
const HMAC_KEY_LEN: usize = 32;

/// The shortest a valid payload can be: the fixed-size regions plus an empty
/// ciphertext (just its GCM tag).
const MIN_ENCRYPTED_LEN: usize = HMAC_TAG_LEN + KEY_ID_LEN + MARKER_LEN + IV_LEN + GCM_TAG_LEN;

/// Absolute offset of the key id within a payload.
const KEY_ID_OFFSET: usize = HMAC_TAG_LEN;
/// Absolute offset of the type marker within a payload.
const MARKER_OFFSET: usize = HMAC_TAG_LEN + KEY_ID_LEN;
/// Absolute offset of the IV within a payload.
const IV_OFFSET: usize = MARKER_OFFSET + MARKER_LEN;
/// Absolute offset of the ciphertext (and trailing GCM tag) within a payload.
const CIPHERTEXT_OFFSET: usize = IV_OFFSET + IV_LEN;

/// The reason reported when AES-GCM decryption fails after a valid HMAC check:
/// the data key is wrong or the ciphertext is corrupt.
const GCM_FAILURE_REASON: &str = "the authentication tag does not match this data key";

/// Encrypts `plaintext` into a stored payload, generating a fresh random IV.
///
/// `marker` records how `plaintext` was serialized, `key_id` records which stored
/// data key was used, and `algorithm` selects the AES variant (and so the
/// required `data_key` length). `hmac_key` must be 32 bytes.
pub fn encrypt(
    plaintext: &[u8],
    key_id: u32,
    marker: TypeMarker,
    data_key: &[u8],
    hmac_key: &[u8],
    algorithm: EncryptionAlgorithm,
) -> Result<Vec<u8>, EncryptionError> {
    let iv: [u8; IV_LEN] = rand::random();
    encrypt_with_iv(
        plaintext, key_id, marker, &iv, data_key, hmac_key, algorithm,
    )
}

/// Encrypts `plaintext` with a caller-supplied IV.
///
/// Identical to [`encrypt`] but deterministic for a fixed IV, so it drives both
/// production (via [`encrypt`]) and the deterministic/vector tests.
pub(crate) fn encrypt_with_iv(
    plaintext: &[u8],
    key_id: u32,
    marker: TypeMarker,
    iv: &[u8; IV_LEN],
    data_key: &[u8],
    hmac_key: &[u8],
    algorithm: EncryptionAlgorithm,
) -> Result<Vec<u8>, EncryptionError> {
    validate_data_key(data_key, algorithm)?;
    validate_hmac_key(hmac_key)?;

    let nonce = Nonce::from(*iv);
    // AES-GCM returns ciphertext || tag; no additional authenticated data.
    let ciphertext_and_tag = match algorithm {
        EncryptionAlgorithm::Aes256Gcm => {
            let cipher = Aes256Gcm::new_from_slice(data_key)
                .map_err(|e| EncryptionError::EncryptionFailed(e.to_string()))?;
            cipher.encrypt(&nonce, plaintext)
        }
        EncryptionAlgorithm::Aes128Gcm => {
            let cipher = Aes128Gcm::new_from_slice(data_key)
                .map_err(|e| EncryptionError::EncryptionFailed(e.to_string()))?;
            cipher.encrypt(&nonce, plaintext)
        }
    }
    .map_err(|e| EncryptionError::EncryptionFailed(e.to_string()))?;

    // body = [ key id : 4 ][ marker : 1 ][ IV : 12 ][ ciphertext ][ GCM tag : 16 ]
    let body_len = KEY_ID_LEN + MARKER_LEN + IV_LEN + ciphertext_and_tag.len();
    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(&key_id.to_be_bytes());
    body.push(marker.as_byte());
    body.extend_from_slice(iv);
    body.extend_from_slice(&ciphertext_and_tag);

    // The HMAC covers the whole body and is prepended to it.
    let mut mac = <HmacSha256 as hmac::KeyInit>::new_from_slice(hmac_key)
        .map_err(|e| EncryptionError::EncryptionFailed(e.to_string()))?;
    mac.update(&body);
    let tag = mac.finalize().into_bytes();

    let mut out = Vec::with_capacity(HMAC_TAG_LEN + body.len());
    out.extend_from_slice(&tag);
    out.extend_from_slice(&body);
    Ok(out)
}

/// Decrypts a payload produced by [`encrypt`].
///
/// Returns the stored type marker and the plaintext wrapped in [`Zeroizing`] so
/// it is wiped when dropped. The HMAC is verified before any key material is used
/// to decrypt, so a tampered or non-ciphertext value fails fast.
pub fn decrypt(
    payload: &[u8],
    data_key: &[u8],
    hmac_key: &[u8],
    algorithm: EncryptionAlgorithm,
) -> Result<(TypeMarker, Zeroizing<Vec<u8>>), EncryptionError> {
    // A payload shorter than the minimum cannot be ciphertext this path wrote;
    // decide that before touching any key material.
    if payload.len() < MIN_ENCRYPTED_LEN {
        return Err(EncryptionError::HmacVerificationFailed);
    }

    validate_data_key(data_key, algorithm)?;
    validate_hmac_key(hmac_key)?;

    // Recompute the HMAC over everything after the tag and compare in constant
    // time. `verify_slice` performs the constant-time comparison.
    let mut mac = <HmacSha256 as hmac::KeyInit>::new_from_slice(hmac_key)
        .map_err(|_| EncryptionError::HmacVerificationFailed)?;
    mac.update(&payload[HMAC_TAG_LEN..]);
    mac.verify_slice(&payload[..HMAC_TAG_LEN])
        .map_err(|_| EncryptionError::HmacVerificationFailed)?;

    // HMAC verified: the marker, IV, and ciphertext regions can be trusted to be
    // the ones that were signed.
    let marker = TypeMarker::from_byte(payload[MARKER_OFFSET])?;
    // The minimum-length check above guarantees the IV region is IV_LEN bytes.
    let iv: [u8; IV_LEN] = payload[IV_OFFSET..CIPHERTEXT_OFFSET]
        .try_into()
        .map_err(|_| EncryptionError::HmacVerificationFailed)?;
    let nonce = Nonce::from(iv);
    let ciphertext_and_tag = &payload[CIPHERTEXT_OFFSET..];

    let plaintext = match algorithm {
        EncryptionAlgorithm::Aes256Gcm => {
            let cipher = Aes256Gcm::new_from_slice(data_key)
                .map_err(|_| EncryptionError::DecryptionFailed(GCM_FAILURE_REASON.to_string()))?;
            cipher.decrypt(&nonce, ciphertext_and_tag)
        }
        EncryptionAlgorithm::Aes128Gcm => {
            let cipher = Aes128Gcm::new_from_slice(data_key)
                .map_err(|_| EncryptionError::DecryptionFailed(GCM_FAILURE_REASON.to_string()))?;
            cipher.decrypt(&nonce, ciphertext_and_tag)
        }
    }
    .map_err(|_| EncryptionError::DecryptionFailed(GCM_FAILURE_REASON.to_string()))?;

    Ok((marker, Zeroizing::new(plaintext)))
}

/// Reads the key id recorded in a payload without verifying or decrypting it.
///
/// Used to pick the data key a value was written with before its HMAC is checked.
/// A payload too short to hold a key id is rejected as non-ciphertext.
pub fn peek_key_id(payload: &[u8]) -> Result<u32, EncryptionError> {
    if payload.len() < HMAC_TAG_LEN + KEY_ID_LEN {
        return Err(EncryptionError::HmacVerificationFailed);
    }
    let bytes: [u8; KEY_ID_LEN] = payload[KEY_ID_OFFSET..KEY_ID_OFFSET + KEY_ID_LEN]
        .try_into()
        .expect("slice is KEY_ID_LEN bytes");
    Ok(u32::from_be_bytes(bytes))
}

/// A cheap heuristic for whether `bytes` could be a payload this path wrote, used
/// only to decide whether to warn about an apparently-plaintext value. It checks
/// the minimum length only and does not verify the HMAC, so a `true` result does
/// not guarantee the value is genuine ciphertext.
pub fn looks_encrypted(bytes: &[u8]) -> bool {
    bytes.len() >= MIN_ENCRYPTED_LEN
}

/// A data key must match the length its algorithm requires.
fn validate_data_key(
    data_key: &[u8],
    algorithm: EncryptionAlgorithm,
) -> Result<(), EncryptionError> {
    let expected = algorithm.key_len();
    if data_key.len() != expected {
        return Err(EncryptionError::InvalidKeyLength {
            expected,
            got: data_key.len(),
        });
    }
    Ok(())
}

/// The HMAC key must be exactly 32 bytes.
fn validate_hmac_key(hmac_key: &[u8]) -> Result<(), EncryptionError> {
    if hmac_key.len() != HMAC_KEY_LEN {
        return Err(EncryptionError::InvalidKeyLength {
            expected: HMAC_KEY_LEN,
            got: hmac_key.len(),
        });
    }
    Ok(())
}

#[cfg(all(test, feature = "kms"))]
mod tests;
