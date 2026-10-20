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

//! A minimal standard-alphabet base64 encode/decode, kept local so the stored
//! form of a wrapped data key stays byte-compatible with the other wrappers
//! without pulling in an extra dependency.

/// The standard base64 alphabet (RFC 4648, with `+` and `/`).
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
/// The padding character.
const PAD: u8 = b'=';

/// A base64 string could not be decoded: it had an invalid character or an
/// invalid length.
#[derive(Debug, PartialEq, Eq)]
pub struct DecodeError;

/// Encodes `input` as standard base64 with padding.
pub fn encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;

        out.push(ALPHABET[((triple >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push(PAD as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(triple & 0x3f) as usize] as char);
        } else {
            out.push(PAD as char);
        }
    }
    out
}

/// Decodes standard base64, ignoring ASCII whitespace (so a value stored with
/// embedded newlines still decodes). Padding is required to complete a quad.
pub fn decode(input: &str) -> Result<Vec<u8>, DecodeError> {
    let filtered: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();

    if !filtered.len().is_multiple_of(4) {
        return Err(DecodeError);
    }

    let mut out = Vec::with_capacity(filtered.len() / 4 * 3);
    let last_quad = filtered.len() / 4;
    for (quad_index, quad) in filtered.chunks(4).enumerate() {
        let mut acc: u32 = 0;
        let mut pad = 0;
        for &c in quad {
            acc <<= 6;
            if c == PAD {
                pad += 1;
            } else {
                // A non-pad byte after a pad byte means the padding was not at
                // the end of the quad, which is never valid.
                if pad > 0 {
                    return Err(DecodeError);
                }
                acc |= decode_char(c)? as u32;
            }
        }
        // Padding completes the final quad only; a non-final quad with any pad
        // byte is malformed.
        if pad > 0 && quad_index + 1 != last_quad {
            return Err(DecodeError);
        }
        match pad {
            0 => {
                out.push((acc >> 16) as u8);
                out.push((acc >> 8) as u8);
                out.push(acc as u8);
            }
            1 => {
                out.push((acc >> 16) as u8);
                out.push((acc >> 8) as u8);
            }
            2 => {
                out.push((acc >> 16) as u8);
            }
            _ => return Err(DecodeError),
        }
    }
    Ok(out)
}

/// Maps a single base64 alphabet byte to its 6-bit value.
fn decode_char(c: u8) -> Result<u8, DecodeError> {
    match c {
        b'A'..=b'Z' => Ok(c - b'A'),
        b'a'..=b'z' => Ok(c - b'a' + 26),
        b'0'..=b'9' => Ok(c - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err(DecodeError),
    }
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
