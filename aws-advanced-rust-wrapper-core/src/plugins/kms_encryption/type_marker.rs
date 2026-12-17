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

//! The 1-byte type marker shared across wrappers, and the symmetric algorithms
//! recognised in the encryption metadata.

use thiserror::Error;

use crate::plugins::kms_encryption::errors::EncryptionError;

/// The single byte stored ahead of the ciphertext that records how the plaintext
/// was serialized, so a decrypted payload can be turned back into a value.
///
/// The numbering is part of the stored data format and is identical across every
/// wrapper; it must never change. The enum is `#[non_exhaustive]` because new
/// markers may be defined for cross-wrapper work, so matches must carry a wildcard
/// arm.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TypeMarker {
    /// UTF-8 string.
    String = 1,
    /// 32-bit signed integer.
    Integer = 2,
    /// 64-bit signed integer.
    Long = 3,
    /// 64-bit IEEE-754 float.
    Double = 4,
    /// 32-bit IEEE-754 float.
    Float = 5,
    /// Boolean.
    Boolean = 6,
    /// Arbitrary-precision decimal.
    BigDecimal = 7,
    /// Calendar date.
    Date = 8,
    /// Time of day.
    Time = 9,
    /// Instant.
    Timestamp = 10,
    /// Local calendar date.
    LocalDate = 11,
    /// Local time of day.
    LocalTime = 12,
    /// Local date and time.
    LocalDateTime = 13,
    /// Raw bytes.
    ByteArray = 14,
    /// Opaque value serialized by another wrapper.
    Generic = 99,
}

impl TypeMarker {
    /// Resolves a marker byte read from a payload. An undefined byte is an error,
    /// not a panic, and the error carries the offending byte.
    pub fn from_byte(b: u8) -> Result<Self, EncryptionError> {
        let marker = match b {
            1 => Self::String,
            2 => Self::Integer,
            3 => Self::Long,
            4 => Self::Double,
            5 => Self::Float,
            6 => Self::Boolean,
            7 => Self::BigDecimal,
            8 => Self::Date,
            9 => Self::Time,
            10 => Self::Timestamp,
            11 => Self::LocalDate,
            12 => Self::LocalTime,
            13 => Self::LocalDateTime,
            14 => Self::ByteArray,
            99 => Self::Generic,
            other => return Err(EncryptionError::UnsupportedTypeMarker(other)),
        };
        Ok(marker)
    }

    /// The marker's stored byte value.
    pub fn as_byte(self) -> u8 {
        self as u8
    }
}

/// The stored algorithm name was not one this wrapper supports. Carries the
/// offending name, which is a metadata configuration value, never key material.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("unsupported encryption algorithm: {0}")]
pub struct UnsupportedAlgorithm(pub String);

/// The symmetric algorithms recognised in the encryption metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptionAlgorithm {
    /// AES-256 in GCM mode; 32-byte data key.
    Aes256Gcm,
    /// AES-128 in GCM mode; 16-byte data key.
    Aes128Gcm,
}

impl EncryptionAlgorithm {
    /// The data key length, in bytes, this algorithm requires.
    pub fn key_len(self) -> usize {
        match self {
            Self::Aes256Gcm => 32,
            Self::Aes128Gcm => 16,
        }
    }

    /// The name stored in the metadata `encryption_algorithm` column for this
    /// algorithm.
    pub fn as_metadata_str(self) -> &'static str {
        match self {
            Self::Aes256Gcm => AES_256_GCM,
            Self::Aes128Gcm => AES_128_GCM,
        }
    }
}

/// The metadata string for AES-256-GCM, shared with the other wrappers.
pub const AES_256_GCM: &str = "AES-256-GCM";
/// The metadata string for AES-128-GCM, shared with the other wrappers.
pub const AES_128_GCM: &str = "AES-128-GCM";

impl std::str::FromStr for EncryptionAlgorithm {
    type Err = UnsupportedAlgorithm;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            AES_256_GCM => Ok(Self::Aes256Gcm),
            AES_128_GCM => Ok(Self::Aes128Gcm),
            other => Err(UnsupportedAlgorithm(other.to_string())),
        }
    }
}

impl TryFrom<&str> for EncryptionAlgorithm {
    type Error = UnsupportedAlgorithm;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        s.parse()
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case(TypeMarker::String, 1)]
    #[case(TypeMarker::Integer, 2)]
    #[case(TypeMarker::Long, 3)]
    #[case(TypeMarker::Double, 4)]
    #[case(TypeMarker::Float, 5)]
    #[case(TypeMarker::Boolean, 6)]
    #[case(TypeMarker::BigDecimal, 7)]
    #[case(TypeMarker::Date, 8)]
    #[case(TypeMarker::Time, 9)]
    #[case(TypeMarker::Timestamp, 10)]
    #[case(TypeMarker::LocalDate, 11)]
    #[case(TypeMarker::LocalTime, 12)]
    #[case(TypeMarker::LocalDateTime, 13)]
    #[case(TypeMarker::ByteArray, 14)]
    #[case(TypeMarker::Generic, 99)]
    fn marker_round_trips_through_byte(#[case] marker: TypeMarker, #[case] byte: u8) {
        assert_eq!(marker.as_byte(), byte);
        assert_eq!(TypeMarker::from_byte(byte).unwrap(), marker);
        assert_eq!(TypeMarker::from_byte(marker.as_byte()).unwrap(), marker);
    }

    #[rstest]
    #[case(0)]
    #[case(15)]
    #[case(98)]
    #[case(100)]
    #[case(255)]
    fn undefined_byte_is_unsupported_marker(#[case] byte: u8) {
        match TypeMarker::from_byte(byte) {
            Err(EncryptionError::UnsupportedTypeMarker(b)) => assert_eq!(b, byte),
            other => panic!("expected UnsupportedTypeMarker({byte}), got {other:?}"),
        }
    }

    #[rstest]
    #[case(EncryptionAlgorithm::Aes256Gcm, 32)]
    #[case(EncryptionAlgorithm::Aes128Gcm, 16)]
    fn algorithm_key_len(#[case] algorithm: EncryptionAlgorithm, #[case] expected: usize) {
        assert_eq!(algorithm.key_len(), expected);
    }

    #[rstest]
    #[case(AES_256_GCM, EncryptionAlgorithm::Aes256Gcm)]
    #[case(AES_128_GCM, EncryptionAlgorithm::Aes128Gcm)]
    fn algorithm_parses_from_metadata_string(
        #[case] s: &str,
        #[case] expected: EncryptionAlgorithm,
    ) {
        assert_eq!(s.parse::<EncryptionAlgorithm>(), Ok(expected));
        assert_eq!(EncryptionAlgorithm::try_from(s), Ok(expected));
        // Round-trip: the parsed algorithm renders back to the same string.
        assert_eq!(expected.as_metadata_str(), s);
    }

    #[rstest]
    #[case("")]
    #[case("AES-512-GCM")]
    #[case("aes-256-gcm")]
    #[case("AES-256-CBC")]
    fn unknown_algorithm_string_errors(#[case] s: &str) {
        assert_eq!(
            s.parse::<EncryptionAlgorithm>(),
            Err(UnsupportedAlgorithm(s.to_string()))
        );
    }
}
