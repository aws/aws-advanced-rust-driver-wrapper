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

//! Host selection strategies — enum-dispatched via an internal `Strategy` trait.

pub mod highest_weight;
pub mod random;
pub mod round_robin;
pub(crate) mod traits;
pub mod weighted_random;

use std::collections::HashMap;

use crate::PluginError;
use crate::host_info::{HostAvailability, HostRole, HostSpec};
use crate::properties::{Properties, WrapperProperty};

pub use highest_weight::HighestWeightSelector;
pub use random::RandomSelector;
pub use round_robin::RoundRobinSelector;
pub use weighted_random::WeightedRandomSelector;

use traits::Strategy;

pub const STRATEGY_RANDOM: &str = "random";
pub const STRATEGY_ROUND_ROBIN: &str = "roundRobin";
pub const STRATEGY_WEIGHTED_RANDOM: &str = "weightedRandom";
pub const STRATEGY_HIGHEST_WEIGHT: &str = "highestWeight";

pub const ROUND_ROBIN_HOST_WEIGHT_PAIRS: WrapperProperty = WrapperProperty::new(
    "roundRobinHostWeightPairs",
    None,
    "Comma separated list of host-weight pairs: <host_id>:<weight>,<host_id>:<weight>",
);

pub const ROUND_ROBIN_DEFAULT_WEIGHT: WrapperProperty = WrapperProperty::new(
    "roundRobinDefaultWeight",
    Some("1"),
    "Default weight for hosts not listed in roundRobinHostWeightPairs (must be >= 1)",
);

pub const WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS: WrapperProperty = WrapperProperty::new(
    "weightedRandomHostWeightPairs",
    None,
    "Comma separated list of host-weight pairs: <host>:<weight>,<host>:<weight>",
);

macro_rules! delegate {
    ($self:expr, $method:ident $(, $arg:expr)*) => {
        match $self {
            HostSelector::Random(s) => s.$method($($arg),*),
            HostSelector::RoundRobin(s) => s.$method($($arg),*),
            HostSelector::WeightedRandom(s) => s.$method($($arg),*),
            HostSelector::HighestWeight(s) => s.$method($($arg),*),
        }
    };
}

/// Host selection strategy enum. Each variant wraps a strategy struct
/// implementing the internal `Strategy` trait.
#[derive(Debug, Clone)]
pub enum HostSelector {
    Random(RandomSelector),
    RoundRobin(RoundRobinSelector),
    WeightedRandom(WeightedRandomSelector),
    HighestWeight(HighestWeightSelector),
}

impl HostSelector {
    /// Select a host from the provided list using this strategy.
    pub fn get_host(
        &self,
        hosts: &[HostSpec],
        role: Option<HostRole>,
        props: &Properties,
    ) -> Result<HostSpec, PluginError> {
        let eligible = filter_eligible_hosts(hosts, role)?;
        delegate!(self, select, &eligible, props)
    }

    /// Parse a strategy name string into a HostSelector variant.
    pub fn from_strategy_name(name: &str) -> Option<Self> {
        match name {
            STRATEGY_RANDOM => Some(HostSelector::Random(RandomSelector)),
            STRATEGY_ROUND_ROBIN => Some(HostSelector::RoundRobin(RoundRobinSelector)),
            STRATEGY_WEIGHTED_RANDOM => Some(HostSelector::WeightedRandom(WeightedRandomSelector)),
            STRATEGY_HIGHEST_WEIGHT => Some(HostSelector::HighestWeight(HighestWeightSelector)),
            _ => None,
        }
    }
}

fn filter_eligible_hosts(
    hosts: &[HostSpec],
    role: Option<HostRole>,
) -> Result<Vec<HostSpec>, PluginError> {
    let eligible: Vec<HostSpec> = hosts
        .iter()
        .filter(|h| {
            role.is_none_or(|r| h.role == r) && h.availability() == HostAvailability::Available
        })
        .cloned()
        .collect();

    if eligible.is_empty() {
        return Err(PluginError::HostSelection(format!(
            "No eligible hosts found for role {:?}",
            role
        )));
    }
    Ok(eligible)
}

fn parse_weight_pairs(input: &str) -> Result<HashMap<String, i64>, PluginError> {
    let mut map = HashMap::new();
    for pair in input.split(',') {
        let pair = pair.trim();
        if pair.is_empty() {
            continue;
        }
        // Split on the first colon: a host segment must not contain a colon. Using the
        // first colon means a pair with more than one colon (e.g. "instance-1:1:3")
        // yields a weight like "1:3" that fails integer parsing below, so the malformed
        // pair is rejected.
        let (host, weight_str) = pair.split_once(':').ok_or_else(|| {
            PluginError::HostSelection(format!(
                "Invalid host weight pair format: '{}'. Expected '<host>:<weight>'",
                pair
            ))
        })?;
        let host = host.trim();
        let weight_str = weight_str.trim();
        if host.is_empty() || weight_str.is_empty() {
            return Err(PluginError::HostSelection(format!(
                "Invalid host weight pair: '{}'. Host and weight must not be empty",
                pair
            )));
        }
        let weight: i64 = weight_str.parse().map_err(|_| {
            PluginError::HostSelection(format!(
                "Invalid weight '{}' in pair '{}': must be a valid integer",
                weight_str, pair
            ))
        })?;
        if weight < 1 {
            return Err(PluginError::HostSelection(format!(
                "Weight must be >= 1, got {} for host '{}'",
                weight, host
            )));
        }
        map.insert(host.to_string(), weight);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostSpec;
    use rstest::*;

    fn make_host(host_id: &str, host: &str, port: u16, role: HostRole, weight: i64) -> HostSpec {
        HostSpec::new(host_id.into(), host.into(), port, role, weight)
    }

    fn make_unavailable_host(
        host_id: &str,
        host: &str,
        port: u16,
        role: HostRole,
        weight: i64,
    ) -> HostSpec {
        let spec = HostSpec::new(host_id.into(), host.into(), port, role, weight);
        spec.set_availability(HostAvailability::NotAvailable);
        spec
    }

    #[rstest]
    #[case::random("random")]
    fn from_strategy_name_random(#[case] input: &str) {
        assert!(matches!(
            HostSelector::from_strategy_name(input),
            Some(HostSelector::Random(_))
        ));
    }

    #[rstest]
    #[case::round_robin("roundRobin")]
    fn from_strategy_name_round_robin(#[case] input: &str) {
        assert!(matches!(
            HostSelector::from_strategy_name(input),
            Some(HostSelector::RoundRobin(_))
        ));
    }

    #[rstest]
    #[case::weighted_random("weightedRandom")]
    fn from_strategy_name_weighted_random(#[case] input: &str) {
        assert!(matches!(
            HostSelector::from_strategy_name(input),
            Some(HostSelector::WeightedRandom(_))
        ));
    }

    #[rstest]
    #[case::highest_weight("highestWeight")]
    fn from_strategy_name_highest_weight(#[case] input: &str) {
        assert!(matches!(
            HostSelector::from_strategy_name(input),
            Some(HostSelector::HighestWeight(_))
        ));
    }

    #[rstest]
    #[case::unknown("unknown")]
    #[case::empty("")]
    #[case::random_caps("Random")]
    fn from_strategy_name_returns_none(#[case] input: &str) {
        assert!(HostSelector::from_strategy_name(input).is_none());
    }

    #[rstest]
    fn filter_by_writer_role() {
        let hosts = vec![
            make_host("w1", "writer.host", 5432, HostRole::Writer, 10),
            make_host("r1", "reader.host", 5432, HostRole::Reader, 10),
        ];
        let result = filter_eligible_hosts(&hosts, Some(HostRole::Writer)).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].host_id, "w1");
    }

    #[rstest]
    fn filter_by_none_role_includes_all_available() {
        let hosts = vec![
            make_host("w1", "writer.host", 5432, HostRole::Writer, 10),
            make_host("r1", "reader.host", 5432, HostRole::Reader, 10),
            make_unavailable_host("r2", "reader2.host", 5432, HostRole::Reader, 10),
        ];
        let result = filter_eligible_hosts(&hosts, None).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[rstest]
    fn filter_excludes_unavailable() {
        let hosts = vec![make_unavailable_host(
            "w1",
            "writer.host",
            5432,
            HostRole::Writer,
            10,
        )];
        let result = filter_eligible_hosts(&hosts, Some(HostRole::Writer));
        assert!(result.is_err());
    }

    #[rstest]
    fn filter_empty_returns_error() {
        let hosts: Vec<HostSpec> = vec![];
        let result = filter_eligible_hosts(&hosts, None);
        assert!(result.is_err());
    }

    #[rstest]
    fn parse_valid_weight_pairs() {
        let result = parse_weight_pairs("host-a:5,host-b:10").unwrap();
        assert_eq!(result.get("host-a"), Some(&5));
        assert_eq!(result.get("host-b"), Some(&10));
    }

    #[rstest]
    fn parse_weight_pairs_with_whitespace() {
        let result = parse_weight_pairs(" host-a : 5 , host-b : 10 ").unwrap();
        assert_eq!(result.get("host-a"), Some(&5));
        assert_eq!(result.get("host-b"), Some(&10));
    }

    #[rstest]
    fn parse_weight_pairs_missing_colon() {
        assert!(parse_weight_pairs("host-a-5").is_err());
    }

    // A pair with an extra colon (e.g. "instance-1:1:3") must be rejected. A host
    // segment must not contain a colon; splitting on the first colon makes the weight
    // "1:3", which fails to parse.
    #[rstest]
    fn parse_weight_pairs_extra_colon() {
        assert!(parse_weight_pairs("instance-0:1,instance-1:1:3").is_err());
    }

    // A float weight is rejected.
    #[rstest]
    fn parse_weight_pairs_float_weight() {
        assert!(parse_weight_pairs("instance-0:1,instance-1:1.123").is_err());
    }

    // A negative weight is rejected.
    #[rstest]
    fn parse_weight_pairs_negative_weight_pair() {
        assert!(parse_weight_pairs("instance-0:1,instance-1:-1").is_err());
    }

    // A weight with a trailing alpha character is rejected.
    #[rstest]
    fn parse_weight_pairs_trailing_alpha() {
        assert!(parse_weight_pairs("instance-0:1,instance-1:1a").is_err());
    }

    #[rstest]
    fn parse_weight_pairs_empty_host() {
        assert!(parse_weight_pairs(":5").is_err());
    }

    #[rstest]
    fn parse_weight_pairs_empty_weight() {
        assert!(parse_weight_pairs("host-a:").is_err());
    }

    #[rstest]
    fn parse_weight_pairs_non_integer_weight() {
        assert!(parse_weight_pairs("host-a:abc").is_err());
    }

    #[rstest]
    fn parse_weight_pairs_weight_zero() {
        assert!(parse_weight_pairs("host-a:0").is_err());
    }

    #[rstest]
    fn parse_weight_pairs_negative_weight() {
        assert!(parse_weight_pairs("host-a:-1").is_err());
    }

    #[rstest]
    fn wrapper_property_round_robin_host_weight_pairs() {
        assert_eq!(
            ROUND_ROBIN_HOST_WEIGHT_PAIRS.name,
            "roundRobinHostWeightPairs"
        );
        assert_eq!(ROUND_ROBIN_HOST_WEIGHT_PAIRS.default_value, None);
    }

    #[rstest]
    fn wrapper_property_round_robin_default_weight() {
        assert_eq!(ROUND_ROBIN_DEFAULT_WEIGHT.name, "roundRobinDefaultWeight");
        assert_eq!(ROUND_ROBIN_DEFAULT_WEIGHT.default_value, Some("1"));
    }

    #[rstest]
    fn wrapper_property_weighted_random_host_weight_pairs() {
        assert_eq!(
            WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS.name,
            "weightedRandomHostWeightPairs"
        );
        assert_eq!(WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS.default_value, None);
    }

    #[rstest]
    fn host_selector_clone() {
        let s = HostSelector::Random(RandomSelector);
        let c = s.clone();
        assert!(matches!(c, HostSelector::Random(_)));
    }

    #[rstest]
    fn host_selector_debug() {
        let s = HostSelector::RoundRobin(RoundRobinSelector);
        assert!(format!("{:?}", s).contains("RoundRobin"));
    }
}
