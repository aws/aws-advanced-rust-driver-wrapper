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

//! Standard-alphabet base64 for the stored form of a wrapped data key.
//!
//! A thin wrapper over the AWS SDK's `aws_smithy_types::base64`, which is
//! already in the dependency graph via `aws-sdk-kms` and uses the same standard
//! alphabet with padding, so stored keys stay byte-compatible with the other
//! wrappers. The only behaviour added here is tolerating ASCII whitespace on
//! decode, so a value stored with embedded newlines still decodes; the SDK
//! decoder rejects whitespace on its own.

/// A base64 string could not be decoded: it had an invalid character or an
/// invalid length.
#[derive(Debug, PartialEq, Eq)]
pub struct DecodeError;

/// Encodes `input` as standard base64 with padding.
pub fn encode(input: &[u8]) -> String {
    aws_smithy_types::base64::encode(input)
}

/// Decodes standard base64, ignoring ASCII whitespace (so a value stored with
/// embedded newlines still decodes).
pub fn decode(input: &str) -> Result<Vec<u8>, DecodeError> {
    let compact: String = input.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    aws_smithy_types::base64::decode(&compact).map_err(|_| DecodeError)
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case(b"", "")]
    #[case(b"f", "Zg==")]
    #[case(b"fo", "Zm8=")]
    #[case(b"foo", "Zm9v")]
    #[case(b"foob", "Zm9vYg==")]
    #[case(b"fooba", "Zm9vYmE=")]
    #[case(b"foobar", "Zm9vYmFy")]
    fn encodes_known_vectors(#[case] input: &[u8], #[case] expected: &str) {
        assert_eq!(encode(input), expected);
    }

    #[rstest]
    #[case("", b"")]
    #[case("Zg==", b"f")]
    #[case("Zm8=", b"fo")]
    #[case("Zm9v", b"foo")]
    #[case("Zm9vYg==", b"foob")]
    #[case("Zm9vYmE=", b"fooba")]
    #[case("Zm9vYmFy", b"foobar")]
    fn decodes_known_vectors(#[case] input: &str, #[case] expected: &[u8]) {
        assert_eq!(decode(input).unwrap(), expected);
    }

    #[test]
    fn round_trips_arbitrary_bytes() {
        let bytes: Vec<u8> = (0u16..=255).map(|b| b as u8).collect();
        assert_eq!(decode(&encode(&bytes)).unwrap(), bytes);
    }

    #[test]
    fn decode_tolerates_embedded_newlines() {
        let encoded = encode(b"wrapped-key-bytes");
        let with_breaks = encoded
            .as_bytes()
            .chunks(4)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(decode(&with_breaks).unwrap(), b"wrapped-key-bytes");
    }

    #[rstest]
    #[case("Zg=")]
    #[case("Zg")]
    #[case("@@@@")]
    #[case("Zm9v=g==")]
    // A non-pad byte following a pad byte within the final quad.
    #[case("=A==")]
    #[case("A=B=")]
    #[case("AB=C")]
    // Padding in a non-final quad.
    #[case("Zg==Zm9v")]
    fn rejects_invalid_input(#[case] input: &str) {
        assert_eq!(decode(input), Err(DecodeError));
    }
}
