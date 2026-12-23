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

//! Resolves a bound parameter to its cross-wrapper marker and plaintext wire
//! bytes by probing tokio-postgres' `ToSql` encoding, without the caller ever
//! handling the typed value.

use aws_advanced_rust_wrapper_core::plugins::kms_encryption::{
    EncodedParam, EncryptionError, ParamEncoder, TypeMarker,
};
use bytes::BytesMut;
use tokio_postgres::types::{IsNull, ToSql, Type};
use zeroize::{Zeroize, Zeroizing};

/// The types whose binary wire encoding equals this wrapper's cross-wrapper
/// serialization, each paired with its marker. The order is fixed for
/// determinism; no standard `ToSql` type accepts two of these candidates, so the
/// first acceptor is unambiguous.
const CANDIDATES: &[(Type, TypeMarker)] = &[
    (Type::TEXT, TypeMarker::String),
    (Type::INT4, TypeMarker::Integer),
    (Type::INT8, TypeMarker::Long),
    (Type::BOOL, TypeMarker::Boolean),
    (Type::FLOAT8, TypeMarker::Double),
    (Type::FLOAT4, TypeMarker::Float),
    (Type::BYTEA, TypeMarker::ByteArray),
];

/// Resolve a parameter's marker and plaintext wire bytes by probing
/// `to_sql_checked` against each candidate type; the first acceptor wins.
///
/// `Ok((marker, Some(bytes)))` is a non-null value, `Ok((marker, None))` is SQL
/// NULL. The bytes are plaintext, so they are returned in [`Zeroizing`] and the
/// probe buffer is wiped before it drops. If no candidate accepts the value, its
/// type has no cross-wrapper serialization this wrapper writes, so the result is
/// [`EncryptionError::UnsupportedParameterType`].
pub fn encode_param(param: &(dyn ToSql + Sync)) -> Result<EncodedParam, EncryptionError> {
    for (ty, marker) in CANDIDATES {
        let mut buf = BytesMut::new();
        let result = param.to_sql_checked(ty, &mut buf);
        let out = match result {
            Ok(IsNull::No) => Some(Ok((*marker, Some(Zeroizing::new(buf.to_vec()))))),
            Ok(IsNull::Yes) => Some(Ok((*marker, None))),
            Err(_) => None,
        };
        buf.zeroize();
        if let Some(out) = out {
            return out;
        }
    }
    Err(EncryptionError::UnsupportedParameterType)
}

/// The candidate `Type` this wrapper writes for a marker, or `None` for a marker
/// this wrapper never writes (markers with no candidate above).
pub fn wire_type(marker: TypeMarker) -> Option<Type> {
    match marker {
        TypeMarker::String => Some(Type::TEXT),
        TypeMarker::Integer => Some(Type::INT4),
        TypeMarker::Long => Some(Type::INT8),
        TypeMarker::Boolean => Some(Type::BOOL),
        TypeMarker::Double => Some(Type::FLOAT8),
        TypeMarker::Float => Some(Type::FLOAT4),
        TypeMarker::ByteArray => Some(Type::BYTEA),
        _ => None,
    }
}

/// A [`ParamEncoder`] over a tokio-postgres parameter slice. It borrows the
/// application's parameters and probes each by ordinal without exposing the
/// typed value to the caller.
pub(crate) struct TokioParamEncoder<'p> {
    params: &'p [&'p (dyn ToSql + Sync)],
}

impl<'p> TokioParamEncoder<'p> {
    /// Wrap a parameter slice for probing. Ordinals are 1-based `$N` positions.
    pub(crate) fn new(params: &'p [&'p (dyn ToSql + Sync)]) -> Self {
        Self { params }
    }
}

impl ParamEncoder for TokioParamEncoder<'_> {
    fn encode(&self, ordinal: u32) -> Result<EncodedParam, EncryptionError> {
        let index = (ordinal as usize)
            .checked_sub(1)
            .ok_or(EncryptionError::UnsupportedParameterType)?;
        let param = self
            .params
            .get(index)
            .ok_or(EncryptionError::UnsupportedParameterType)?;
        encode_param(*param)
    }

    fn len(&self) -> usize {
        self.params.len()
    }
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;

    // -- 11.4: the seven supported types resolve to their markers and bytes ---

    #[rstest]
    #[case(TypeMarker::String)]
    #[case(TypeMarker::Integer)]
    #[case(TypeMarker::Long)]
    #[case(TypeMarker::Boolean)]
    #[case(TypeMarker::Double)]
    #[case(TypeMarker::Float)]
    #[case(TypeMarker::ByteArray)]
    fn wire_type_round_trips_for_writable_markers(#[case] marker: TypeMarker) {
        let ty = wire_type(marker).expect("writable marker has a wire type");
        // Probing a value of that type yields the same marker whose candidate
        // produced it.
        let value: Box<dyn ToSql + Sync> = sample_value(marker);
        let (probed, _) = encode_param(value.as_ref()).unwrap();
        assert_eq!(probed, marker);
        // The candidate for the marker is exactly `ty`.
        assert_eq!(wire_type(probed), Some(ty));
    }

    /// A representative non-null value for a writable marker.
    fn sample_value(marker: TypeMarker) -> Box<dyn ToSql + Sync> {
        match marker {
            TypeMarker::String => Box::new("hello".to_string()),
            TypeMarker::Integer => Box::new(42i32),
            TypeMarker::Long => Box::new(42i64),
            TypeMarker::Boolean => Box::new(true),
            TypeMarker::Double => Box::new(2.5f64),
            TypeMarker::Float => Box::new(2.5f32),
            TypeMarker::ByteArray => Box::new(vec![1u8, 2, 3]),
            other => panic!("no sample value for {other:?}"),
        }
    }

    /// Each supported value resolves to its marker and to the exact wire bytes
    /// the cross-wrapper format expects. The marker alone is covered by the
    /// round-trip and property tests; this pins the byte encoding, which is what
    /// makes a stored value readable by the other wrappers.
    #[rstest]
    #[case(&"hello".to_string(), TypeMarker::String, b"hello".to_vec())]
    #[case(&"world", TypeMarker::String, b"world".to_vec())]
    #[case(&42i32, TypeMarker::Integer, 42i32.to_be_bytes().to_vec())]
    #[case(&42i64, TypeMarker::Long, 42i64.to_be_bytes().to_vec())]
    #[case(&true, TypeMarker::Boolean, vec![1])]
    #[case(&2.5f64, TypeMarker::Double, 2.5f64.to_be_bytes().to_vec())]
    #[case(&2.5f32, TypeMarker::Float, 2.5f32.to_be_bytes().to_vec())]
    #[case(&vec![9u8, 8, 7], TypeMarker::ByteArray, vec![9, 8, 7])]
    fn supported_value_resolves_to_marker_and_bytes(
        #[case] value: &(dyn ToSql + Sync),
        #[case] expected_marker: TypeMarker,
        #[case] expected_bytes: Vec<u8>,
    ) {
        let (marker, bytes) = encode_param(value).unwrap();
        assert_eq!(marker, expected_marker);
        assert_eq!(bytes.unwrap().as_slice(), expected_bytes.as_slice());
    }

    // -- 11.4: SQL NULL (typed None) resolves to its marker with no bytes ------

    #[rstest]
    #[case(None::<i32>, TypeMarker::Integer)]
    #[case(None::<i64>, TypeMarker::Long)]
    #[case(None::<bool>, TypeMarker::Boolean)]
    #[case(None::<f64>, TypeMarker::Double)]
    #[case(None::<f32>, TypeMarker::Float)]
    fn typed_none_is_sql_null<T>(#[case] value: Option<T>, #[case] expected: TypeMarker)
    where
        T: ToSql + Sync,
    {
        let (marker, bytes) = encode_param(&value).unwrap();
        assert_eq!(marker, expected);
        assert!(bytes.is_none());
    }

    #[test]
    fn none_string_is_sql_null() {
        let value: Option<String> = None;
        let (marker, bytes) = encode_param(&value).unwrap();
        assert_eq!(marker, TypeMarker::String);
        assert!(bytes.is_none());
    }

    #[test]
    fn none_vec_u8_is_sql_null() {
        let value: Option<Vec<u8>> = None;
        let (marker, bytes) = encode_param(&value).unwrap();
        assert_eq!(marker, TypeMarker::ByteArray);
        assert!(bytes.is_none());
    }

    // -- 11.4: unsupported types return UnsupportedParameterType ---------------
    // `i16`/`INT2` and `u32`/`OID` are no-dep negatives: their `ToSql` accepts
    // only a type that is not among the seven candidates.

    #[rstest]
    #[case::i16(&1i16)]
    #[case::u32(&1u32)]
    fn unsupported_type_errors(#[case] param: &(dyn ToSql + Sync)) {
        assert!(matches!(
            encode_param(param),
            Err(EncryptionError::UnsupportedParameterType)
        ));
    }

    // -- 11.4: wire_type coverage ---------------------------------------------

    #[rstest]
    #[case(TypeMarker::String, Type::TEXT)]
    #[case(TypeMarker::Integer, Type::INT4)]
    #[case(TypeMarker::Long, Type::INT8)]
    #[case(TypeMarker::Boolean, Type::BOOL)]
    #[case(TypeMarker::Double, Type::FLOAT8)]
    #[case(TypeMarker::Float, Type::FLOAT4)]
    #[case(TypeMarker::ByteArray, Type::BYTEA)]
    fn wire_type_maps_writable_markers(#[case] marker: TypeMarker, #[case] expected: Type) {
        assert_eq!(wire_type(marker), Some(expected));
    }

    #[rstest]
    #[case(TypeMarker::BigDecimal)]
    #[case(TypeMarker::Date)]
    #[case(TypeMarker::Time)]
    #[case(TypeMarker::Timestamp)]
    #[case(TypeMarker::LocalDate)]
    #[case(TypeMarker::LocalTime)]
    #[case(TypeMarker::LocalDateTime)]
    #[case(TypeMarker::Generic)]
    fn wire_type_is_none_for_non_writable_markers(#[case] marker: TypeMarker) {
        assert_eq!(wire_type(marker), None);
    }

    // -- 11.3: encode-type determinism property -------------------------------

    /// The marker a value probes to, for asserting the property's expectation.
    #[derive(Debug, Clone)]
    enum Probe {
        I32(i32),
        I64(i64),
        F32(f32),
        F64(f64),
        Bool(bool),
        Text(String),
        Bytes(Vec<u8>),
    }

    impl Probe {
        fn encode(&self) -> Result<EncodedParam, EncryptionError> {
            match self {
                Probe::I32(v) => encode_param(v),
                Probe::I64(v) => encode_param(v),
                Probe::F32(v) => encode_param(v),
                Probe::F64(v) => encode_param(v),
                Probe::Bool(v) => encode_param(v),
                Probe::Text(v) => encode_param(v),
                Probe::Bytes(v) => encode_param(v),
            }
        }

        fn expected_marker(&self) -> TypeMarker {
            match self {
                Probe::I32(_) => TypeMarker::Integer,
                Probe::I64(_) => TypeMarker::Long,
                Probe::F32(_) => TypeMarker::Float,
                Probe::F64(_) => TypeMarker::Double,
                Probe::Bool(_) => TypeMarker::Boolean,
                Probe::Text(_) => TypeMarker::String,
                Probe::Bytes(_) => TypeMarker::ByteArray,
            }
        }
    }

    fn arb_probe() -> impl Strategy<Value = Probe> {
        prop_oneof![
            any::<i32>().prop_map(Probe::I32),
            any::<i64>().prop_map(Probe::I64),
            any::<f32>().prop_map(Probe::F32),
            any::<f64>().prop_map(Probe::F64),
            any::<bool>().prop_map(Probe::Bool),
            ".*".prop_map(Probe::Text),
            prop::collection::vec(any::<u8>(), 0..64).prop_map(Probe::Bytes),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn encode_marker_is_stable_and_matches_wire_type(probe in arb_probe()) {
            let (first, _) = probe.encode().unwrap();
            let (second, _) = probe.encode().unwrap();
            // Repeated calls on the same value yield the same marker.
            prop_assert_eq!(first, second);
            // The value probes to the marker its generating type expects.
            prop_assert_eq!(first, probe.expected_marker());
            // `wire_type` of that marker is the candidate `Type` that produced it:
            // re-probing a sample of that marker yields the same marker.
            let ty = wire_type(first).unwrap();
            let sample = sample_value(first);
            let (reprobed, _) = encode_param(sample.as_ref()).unwrap();
            prop_assert_eq!(reprobed, first);
            prop_assert_eq!(wire_type(reprobed), Some(ty));
        }
    }

    // -- TokioParamEncoder seam -----------------------------------------------

    #[test]
    fn encoder_reports_len_and_resolves_ordinals() {
        let a = 7i32;
        let b = "text".to_string();
        let params: [&(dyn ToSql + Sync); 2] = [&a, &b];
        let encoder = TokioParamEncoder::new(&params);
        assert_eq!(encoder.len(), 2);
        assert!(!encoder.is_empty());
        assert_eq!(encoder.encode(1).unwrap().0, TypeMarker::Integer);
        assert_eq!(encoder.encode(2).unwrap().0, TypeMarker::String);
    }

    #[rstest]
    #[case(0)]
    #[case(3)]
    #[case(u32::MAX)]
    fn encoder_out_of_range_ordinal_errors(#[case] ordinal: u32) {
        let a = 7i32;
        let params: [&(dyn ToSql + Sync); 1] = [&a];
        let encoder = TokioParamEncoder::new(&params);
        assert!(matches!(
            encoder.encode(ordinal),
            Err(EncryptionError::UnsupportedParameterType)
        ));
    }

    #[test]
    fn empty_encoder_is_empty() {
        let params: [&(dyn ToSql + Sync); 0] = [];
        let encoder = TokioParamEncoder::new(&params);
        assert_eq!(encoder.len(), 0);
        assert!(encoder.is_empty());
    }
}
