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

//! Driver-agnostic plan for replacing bound parameter values.
//!
//! A plugin (e.g. column encryption) records replacement bytes per `$N`
//! ordinal on the `PipelineContext`; the driver's terminal call binds those
//! bytes in place of the application's value at that position and passes
//! every other parameter through by reference. The application's own values
//! are never mutated, so a re-issued call starts from the original values.

use std::collections::HashMap;
use std::fmt;

/// Replacement values for bound parameters, keyed by 1-based `$N` ordinal.
///
/// Each replacement is bound as a raw byte string (`bytea` on PostgreSQL).
/// Ordinals without an entry keep the application's original value.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ParameterSubstitution {
    /// 1-based `$N` ordinal to the replacement bytes bound at that position.
    pub by_ordinal: HashMap<u32, Vec<u8>>,
}

impl ParameterSubstitution {
    /// Whether no ordinal is substituted.
    pub fn is_empty(&self) -> bool {
        self.by_ordinal.is_empty()
    }

    /// The replacement bytes for `ordinal`, if one was recorded.
    pub fn get(&self, ordinal: u32) -> Option<&[u8]> {
        self.by_ordinal.get(&ordinal).map(Vec::as_slice)
    }
}

/// Shows ordinals and byte lengths only; replacement bytes are never printed.
impl fmt::Debug for ParameterSubstitution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParameterSubstitution")
            .field("by_ordinal", &ByteLengths(&self.by_ordinal))
            .finish()
    }
}

/// Debug view of an ordinal map that prints each value's length, sorted by ordinal.
struct ByteLengths<'a>(&'a HashMap<u32, Vec<u8>>);

impl fmt::Debug for ByteLengths<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ordinals: Vec<_> = self.0.keys().copied().collect();
        ordinals.sort_unstable();
        f.debug_map()
            .entries(
                ordinals
                    .into_iter()
                    .map(|ordinal| (ordinal, ByteCount(self.0[&ordinal].len()))),
            )
            .finish()
    }
}

struct ByteCount(usize);

impl fmt::Debug for ByteCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[test]
    fn default_is_empty() {
        let plan = ParameterSubstitution::default();
        assert!(plan.is_empty());
        assert_eq!(plan.get(1), None);
    }

    #[test]
    fn get_returns_recorded_bytes() {
        let plan = ParameterSubstitution {
            by_ordinal: HashMap::from([(2, vec![1, 2, 3])]),
        };
        assert_eq!(plan.get(2), Some(&[1u8, 2, 3][..]));
        assert_eq!(plan.get(1), None);
    }

    #[rstest]
    #[case::single(vec![(1, vec![0xDE, 0xAD, 0xBE, 0xEF])], "{1: <4 bytes>}")]
    #[case::sorted_by_ordinal(
        vec![(3, vec![0xAB; 7]), (1, vec![0xCD; 2])],
        "{1: <2 bytes>, 3: <7 bytes>}"
    )]
    #[case::empty_value(vec![(5, vec![])], "{5: <0 bytes>}")]
    fn debug_elides_bytes(#[case] entries: Vec<(u32, Vec<u8>)>, #[case] expected_map: &str) {
        let plan = ParameterSubstitution {
            by_ordinal: entries.iter().cloned().collect(),
        };
        let out = format!("{plan:?}");
        assert_eq!(
            out,
            format!("ParameterSubstitution {{ by_ordinal: {expected_map} }}")
        );
        for (_, bytes) in &entries {
            for b in bytes {
                assert!(!out.contains(&format!("{b:#x}")));
                assert!(!out.contains(&format!("{b:#X}")));
            }
            if !bytes.is_empty() {
                assert!(!out.contains(&format!("{bytes:?}")));
            }
        }
    }
}
