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

use super::*;
use proptest::prelude::*;
use rstest::rstest;

// Fixed, RNG-free key material and IV for deterministic and vector tests.
const DATA_KEY_32: [u8; 32] = [
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
];
const DATA_KEY_16: [u8; 16] = [
    0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
];
const HMAC_KEY_32: [u8; 32] = [
    0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f,
    0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f,
];
const FIXED_IV: [u8; 12] = [
    0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab,
];
const FIXED_KEY_ID: u32 = 7;

// A deterministic marker usable by property tests that only need "some writable
// marker"; mapped from an arbitrary byte to the markers this path writes.
fn writable_marker(sel: u8) -> TypeMarker {
    match sel % 7 {
        0 => TypeMarker::String,
        1 => TypeMarker::Integer,
        2 => TypeMarker::Long,
        3 => TypeMarker::Double,
        4 => TypeMarker::Float,
        5 => TypeMarker::Boolean,
        _ => TypeMarker::ByteArray,
    }
}

// Minimal local hex codec so the vector tests need no new dependency.
fn hex_decode(s: &str) -> Vec<u8> {
    assert!(
        s.len().is_multiple_of(2),
        "hex string must have even length"
    );
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex"))
        .collect()
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

// -------------------------------------------------------------------------
// Property tests
// -------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    /// A payload decrypts back to the exact marker and bytes it was built from.
    #[test]
    fn round_trip_identity(plaintext in proptest::collection::vec(any::<u8>(), 0..256), sel in any::<u8>(), key_id in any::<u32>()) {
        let marker = writable_marker(sel);
        let payload = encrypt(&plaintext, key_id, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        let (got_marker, got_plaintext) = decrypt(&payload, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        prop_assert_eq!(got_marker, marker);
        prop_assert_eq!(got_plaintext.as_slice(), plaintext.as_slice());
    }

    /// Two encryptions of identical inputs differ, because a fresh random IV is
    /// drawn each time; the difference shows up in the IV region (and so the
    /// ciphertext and HMAC).
    #[test]
    fn iv_freshness(plaintext in proptest::collection::vec(any::<u8>(), 0..128), sel in any::<u8>()) {
        let marker = writable_marker(sel);
        let a = encrypt(&plaintext, FIXED_KEY_ID, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        let b = encrypt(&plaintext, FIXED_KEY_ID, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        prop_assert_ne!(&a, &b);
        // Specifically, the IV regions differ (with overwhelming probability).
        prop_assert_ne!(&a[IV_OFFSET..CIPHERTEXT_OFFSET], &b[IV_OFFSET..CIPHERTEXT_OFFSET]);
    }

    /// Flipping any byte at or after the HMAC-covered region is detected by the
    /// integrity check.
    #[test]
    fn tamper_detected(plaintext in proptest::collection::vec(any::<u8>(), 0..128), sel in any::<u8>(), bit in any::<u8>()) {
        let marker = writable_marker(sel);
        let mut payload = encrypt(&plaintext, FIXED_KEY_ID, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        // Pick a byte anywhere in the HMAC tag or the body and flip a bit.
        let idx = (bit as usize) % payload.len();
        payload[idx] ^= 1;
        match decrypt(&payload, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm) {
            Err(EncryptionError::HmacVerificationFailed) => {}
            other => prop_assert!(false, "expected HmacVerificationFailed, got {other:?}"),
        }
    }

    /// A correctly signed payload decrypted with the wrong data key fails the GCM
    /// check (not the HMAC check), yielding `DecryptionFailed`.
    #[test]
    fn wrong_key_rejected(plaintext in proptest::collection::vec(any::<u8>(), 0..128), sel in any::<u8>()) {
        let marker = writable_marker(sel);
        let payload = encrypt(&plaintext, FIXED_KEY_ID, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        // A different 32-byte data key; same hmac_key so the HMAC still verifies.
        let mut wrong = DATA_KEY_32;
        wrong[0] ^= 0xff;
        match decrypt(&payload, &wrong, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm) {
            Err(EncryptionError::DecryptionFailed(_)) => {}
            other => prop_assert!(false, "expected DecryptionFailed, got {other:?}"),
        }
    }

    /// The recorded key id round-trips through `peek_key_id`, and the key id sits
    /// inside the HMAC-covered region so tampering with it is detected.
    #[test]
    fn key_id_integrity(key_id in any::<u32>(), sel in any::<u8>()) {
        let marker = writable_marker(sel);
        let mut payload = encrypt(b"value", key_id, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        prop_assert_eq!(peek_key_id(&payload).unwrap(), key_id);
        // Tamper the key id bytes; the HMAC no longer matches.
        payload[KEY_ID_OFFSET] ^= 0xff;
        match decrypt(&payload, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm) {
            Err(EncryptionError::HmacVerificationFailed) => {}
            other => prop_assert!(false, "expected HmacVerificationFailed, got {other:?}"),
        }
    }

    /// The two failure modes are distinct error variants: a bad HMAC yields
    /// `HmacVerificationFailed`, while a valid HMAC with the wrong data key yields
    /// `DecryptionFailed`.
    #[test]
    fn failure_modes_distinct(plaintext in proptest::collection::vec(any::<u8>(), 0..64), sel in any::<u8>()) {
        let marker = writable_marker(sel);
        let payload = encrypt(&plaintext, FIXED_KEY_ID, marker, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();

        // Bad HMAC: a short payload is rejected without touching keys.
        let short = &payload[..MIN_ENCRYPTED_LEN - 1];
        let bad_hmac = decrypt(short, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm);

        // Valid HMAC, wrong data key.
        let mut wrong = DATA_KEY_32;
        wrong[1] ^= 0xff;
        let wrong_key = decrypt(&payload, &wrong, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm);

        prop_assert!(matches!(bad_hmac, Err(EncryptionError::HmacVerificationFailed)));
        prop_assert!(matches!(wrong_key, Err(EncryptionError::DecryptionFailed(_))));
    }

    /// The payload layout is exactly the documented fixed regions plus the
    /// ciphertext and GCM tag.
    #[test]
    fn layout_is_exact(plaintext in proptest::collection::vec(any::<u8>(), 0..256), sel in any::<u8>(), key_id in any::<u32>()) {
        let marker = writable_marker(sel);
        let payload = encrypt_with_iv(&plaintext, key_id, marker, &FIXED_IV, &DATA_KEY_32, &HMAC_KEY_32, EncryptionAlgorithm::Aes256Gcm).unwrap();
        prop_assert_eq!(payload.len(), HMAC_TAG_LEN + KEY_ID_LEN + MARKER_LEN + IV_LEN + plaintext.len() + GCM_TAG_LEN);
        // key id is big-endian at [32..36].
        let key_id_bytes: [u8; 4] = payload[KEY_ID_OFFSET..KEY_ID_OFFSET + KEY_ID_LEN].try_into().unwrap();
        prop_assert_eq!(u32::from_be_bytes(key_id_bytes), key_id);
        // marker at [36], IV at [37..49].
        prop_assert_eq!(payload[MARKER_OFFSET], marker.as_byte());
        prop_assert_eq!(&payload[IV_OFFSET..CIPHERTEXT_OFFSET], &FIXED_IV);
        // The HMAC region is the first 32 bytes and verifies over the rest.
        let mut mac = <HmacSha256 as hmac::KeyInit>::new_from_slice(&HMAC_KEY_32).unwrap();
        mac.update(&payload[HMAC_TAG_LEN..]);
        prop_assert!(mac.verify_slice(&payload[..HMAC_TAG_LEN]).is_ok());
    }
}

// -------------------------------------------------------------------------
// Deterministic tests
// -------------------------------------------------------------------------

/// With a fixed IV and keys, `encrypt_with_iv` is a pure function: the same
/// inputs always produce the same bytes.
#[rstest]
#[case(b"".as_slice(), TypeMarker::String)]
#[case(b"123-45-6789".as_slice(), TypeMarker::String)]
#[case(&[0x00, 0x01, 0xfe, 0xff], TypeMarker::ByteArray)]
fn encrypt_with_iv_is_deterministic(#[case] plaintext: &[u8], #[case] marker: TypeMarker) {
    let a = encrypt_with_iv(
        plaintext,
        FIXED_KEY_ID,
        marker,
        &FIXED_IV,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    let b = encrypt_with_iv(
        plaintext,
        FIXED_KEY_ID,
        marker,
        &FIXED_IV,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    assert_eq!(a, b);
    // And it round-trips.
    let (got_marker, got_plaintext) = decrypt(
        &a,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    assert_eq!(got_marker, marker);
    assert_eq!(got_plaintext.as_slice(), plaintext);
}

/// An empty plaintext yields exactly the minimum-length payload.
#[test]
fn empty_plaintext_is_minimum_length() {
    let payload = encrypt(
        b"",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    assert_eq!(payload.len(), MIN_ENCRYPTED_LEN);
    assert_eq!(payload.len(), 65);
}

/// Both algorithms round-trip with a correctly sized data key.
#[rstest]
#[case(EncryptionAlgorithm::Aes256Gcm, DATA_KEY_32.as_slice())]
#[case(EncryptionAlgorithm::Aes128Gcm, DATA_KEY_16.as_slice())]
fn both_algorithms_round_trip(#[case] algorithm: EncryptionAlgorithm, #[case] data_key: &[u8]) {
    let payload = encrypt(
        b"payload",
        FIXED_KEY_ID,
        TypeMarker::String,
        data_key,
        &HMAC_KEY_32,
        algorithm,
    )
    .unwrap();
    let (marker, plaintext) = decrypt(&payload, data_key, &HMAC_KEY_32, algorithm).unwrap();
    assert_eq!(marker, TypeMarker::String);
    assert_eq!(plaintext.as_slice(), b"payload");
}

/// A payload shorter than the minimum is rejected before any key material is
/// touched.
#[test]
fn short_payload_fails_integrity() {
    let short = [0u8; MIN_ENCRYPTED_LEN - 1];
    match decrypt(
        &short,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::HmacVerificationFailed) => {}
        other => panic!("expected HmacVerificationFailed, got {other:?}"),
    }
    // A short payload also has no readable key id.
    match peek_key_id(&short[..HMAC_TAG_LEN]) {
        Err(EncryptionError::HmacVerificationFailed) => {}
        other => panic!("expected HmacVerificationFailed, got {other:?}"),
    }
}

/// A wrong-length data key is rejected on both the encrypt and decrypt paths.
#[test]
fn wrong_data_key_length_rejected() {
    let short_key = [0u8; 31];
    match encrypt(
        b"x",
        FIXED_KEY_ID,
        TypeMarker::String,
        &short_key,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::InvalidKeyLength {
            expected: 32,
            got: 31,
        }) => {}
        other => panic!("expected InvalidKeyLength on encrypt, got {other:?}"),
    }

    // A valid payload decrypted with a wrong-length key is rejected on length.
    let payload = encrypt(
        b"x",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    match decrypt(
        &payload,
        &short_key,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::InvalidKeyLength {
            expected: 32,
            got: 31,
        }) => {}
        other => panic!("expected InvalidKeyLength on decrypt, got {other:?}"),
    }
}

/// An empty or wrong-length HMAC key is rejected on both paths.
#[rstest]
#[case(&[])]
#[case(&[0u8; 16])]
#[case(&[0u8; 31])]
fn wrong_hmac_key_length_rejected(#[case] hmac_key: &[u8]) {
    match encrypt(
        b"x",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        hmac_key,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::InvalidKeyLength { expected: 32, got }) => {
            assert_eq!(got, hmac_key.len())
        }
        other => panic!("expected InvalidKeyLength, got {other:?}"),
    }

    let payload = encrypt(
        b"x",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    match decrypt(
        &payload,
        &DATA_KEY_32,
        hmac_key,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::InvalidKeyLength { expected: 32, got }) => {
            assert_eq!(got, hmac_key.len())
        }
        other => panic!("expected InvalidKeyLength, got {other:?}"),
    }
}

/// A tampered ciphertext byte fails the integrity check.
#[test]
fn tampered_ciphertext_fails_integrity() {
    let mut payload = encrypt(
        b"abcdef",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    let last = payload.len() - 1;
    payload[last] ^= 0x01;
    match decrypt(
        &payload,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::HmacVerificationFailed) => {}
        other => panic!("expected HmacVerificationFailed, got {other:?}"),
    }
}

/// A body re-signed with a marker byte that no marker decodes to surfaces as an
/// unsupported marker (the HMAC passes, then the marker lookup fails).
#[test]
fn unknown_marker_after_valid_hmac() {
    let mut payload = encrypt(
        b"abc",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    // Set an undefined marker byte, then re-sign the body so the HMAC still
    // matches and the marker lookup is reached.
    payload[MARKER_OFFSET] = 0xaa;
    let mut mac = <HmacSha256 as hmac::KeyInit>::new_from_slice(&HMAC_KEY_32).unwrap();
    mac.update(&payload[HMAC_TAG_LEN..]);
    let tag = mac.finalize().into_bytes();
    payload[..HMAC_TAG_LEN].copy_from_slice(&tag);

    match decrypt(
        &payload,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::UnsupportedTypeMarker(0xaa)) => {}
        other => panic!("expected UnsupportedTypeMarker(0xaa), got {other:?}"),
    }
}

/// A valid payload decrypted with the wrong data key fails GCM, not the HMAC.
#[test]
fn wrong_data_key_fails_decryption() {
    let payload = encrypt(
        b"secret",
        FIXED_KEY_ID,
        TypeMarker::String,
        &DATA_KEY_32,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    )
    .unwrap();
    let mut wrong = DATA_KEY_32;
    wrong[5] ^= 0xff;
    match decrypt(
        &payload,
        &wrong,
        &HMAC_KEY_32,
        EncryptionAlgorithm::Aes256Gcm,
    ) {
        Err(EncryptionError::DecryptionFailed(_)) => {}
        other => panic!("expected DecryptionFailed, got {other:?}"),
    }
}

/// `looks_encrypted` is a length-only heuristic.
#[rstest]
#[case(0, false)]
#[case(64, false)]
#[case(65, true)]
#[case(200, true)]
fn looks_encrypted_is_length_heuristic(#[case] len: usize, #[case] expected: bool) {
    assert_eq!(looks_encrypted(&vec![0u8; len]), expected);
}

// -------------------------------------------------------------------------
// Cross-wrapper vectors
// -------------------------------------------------------------------------

#[derive(serde::Deserialize)]
struct Vector {
    marker: u8,
    plaintext_hex: String,
    key_id: u32,
    iv_hex: String,
    data_key_hex: String,
    hmac_key_hex: String,
    algorithm: String,
    payload_hex: String,
}

fn load_vectors() -> Vec<Vector> {
    let raw = include_str!("../../../../test/fixtures/kms/vectors.json");
    serde_json::from_str(raw).expect("vectors.json parses")
}

/// Every recorded vector decrypts to its recorded marker and plaintext, and
/// re-encrypting the recorded plaintext with the recorded IV reproduces the
/// recorded payload byte-for-byte.
#[test]
fn cross_wrapper_vectors_match() {
    let vectors = load_vectors();
    assert!(!vectors.is_empty(), "expected at least one vector");

    for v in &vectors {
        let algorithm: EncryptionAlgorithm = v.algorithm.parse().expect("known algorithm");
        let plaintext = hex_decode(&v.plaintext_hex);
        let data_key = hex_decode(&v.data_key_hex);
        let hmac_key = hex_decode(&v.hmac_key_hex);
        let iv_vec = hex_decode(&v.iv_hex);
        let iv: [u8; 12] = iv_vec.as_slice().try_into().expect("12-byte IV");
        let expected_payload = hex_decode(&v.payload_hex);
        let marker = TypeMarker::from_byte(v.marker).expect("known marker");

        // Decrypt the recorded payload.
        let (got_marker, got_plaintext) =
            decrypt(&expected_payload, &data_key, &hmac_key, algorithm).unwrap();
        assert_eq!(got_marker.as_byte(), v.marker, "marker mismatch");
        assert_eq!(
            got_plaintext.as_slice(),
            plaintext.as_slice(),
            "plaintext mismatch"
        );

        // Re-encrypt with the recorded IV and compare bytes.
        let rebuilt = encrypt_with_iv(
            &plaintext, v.key_id, marker, &iv, &data_key, &hmac_key, algorithm,
        )
        .unwrap();
        assert_eq!(
            hex_encode(&rebuilt),
            v.payload_hex,
            "payload mismatch for marker {}",
            v.marker
        );
    }
}
