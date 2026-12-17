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

//! Driver-agnostic probe for the plaintext wire encoding of an application
//! parameter.
//!
//! A plugin that needs the cross-wrapper serialization of a bound parameter asks
//! the driver's encoder for a 1-based ordinal. The encoder returns the parameter's
//! [`TypeMarker`] and plaintext wire bytes without ever handing the plugin a typed
//! value, so the plugin stays free of any driver's value types. The driver crate
//! owns the concrete encoder; this trait is the only surface the plugin sees.

use zeroize::Zeroizing;

use crate::plugins::kms_encryption::errors::EncryptionError;
use crate::plugins::kms_encryption::type_marker::TypeMarker;

/// A probed parameter: its [`TypeMarker`] and plaintext wire bytes, or `None`
/// bytes for SQL NULL. The bytes are plaintext, held in [`Zeroizing`] so they are
/// wiped once dropped.
pub type EncodedParam = (TypeMarker, Option<Zeroizing<Vec<u8>>>);

/// Resolves bound parameters to their marker and plaintext wire bytes by ordinal.
///
/// Implementors live in driver crates and wrap that driver's parameter list.
pub trait ParamEncoder {
    /// Resolve the 1-based `ordinal`'s marker and plaintext wire bytes.
    ///
    /// `Ok((marker, Some(bytes)))` is a non-null value, `Ok((marker, None))` is
    /// SQL NULL. The bytes are plaintext, so they are returned in [`Zeroizing`]
    /// and wiped once the caller drops them. An ordinal of 0 or one past the end
    /// has no parameter and yields [`EncryptionError::UnsupportedParameterType`];
    /// a plugin guards with [`len`] to skip ordinals past the end.
    ///
    /// [`len`]: ParamEncoder::len
    fn encode(&self, ordinal: u32) -> Result<EncodedParam, EncryptionError>;

    /// The number of parameters available to probe.
    fn len(&self) -> usize;

    /// Whether there are no parameters to probe.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A test encoder with no parameters: a plugin skips every ordinal, and any
/// `encode` call is an error because there is nothing to encode.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NoParamEncoder;

#[cfg(test)]
impl ParamEncoder for NoParamEncoder {
    fn encode(&self, _ordinal: u32) -> Result<EncodedParam, EncryptionError> {
        Err(EncryptionError::UnsupportedParameterType)
    }

    fn len(&self) -> usize {
        0
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use rstest::rstest;

    #[test]
    fn no_param_encoder_reports_empty() {
        let encoder = NoParamEncoder;
        assert_eq!(encoder.len(), 0);
        assert!(encoder.is_empty());
    }

    #[rstest]
    #[case(0)]
    #[case(1)]
    #[case(2)]
    #[case(u32::MAX)]
    fn no_param_encoder_encode_is_unsupported(#[case] ordinal: u32) {
        let encoder = NoParamEncoder;
        assert!(matches!(
            encoder.encode(ordinal),
            Err(EncryptionError::UnsupportedParameterType)
        ));
    }
}
