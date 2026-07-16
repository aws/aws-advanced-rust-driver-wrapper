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

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use rand::Rng;

use crate::PluginError;
use crate::host_info::HostSpec;
use crate::properties::Properties;

use super::traits::Strategy;
use super::{WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS, parse_weight_pairs};

static WEIGHTED_RANDOM_CACHE: LazyLock<Mutex<WeightedRandomCache>> =
    LazyLock::new(|| Mutex::new(WeightedRandomCache::default()));

#[derive(Default)]
struct WeightedRandomCache {
    cached_pairs_value: String,
    cached_weight_map: HashMap<String, i64>,
}

/// Selects a host using cumulative weight algorithm.
/// Weight priority: property value > HostSpec.weight > default 1.
#[derive(Debug, Clone, Copy)]
pub struct WeightedRandomSelector;

impl Strategy for WeightedRandomSelector {
    fn select(&self, eligible: &[HostSpec], props: &Properties) -> Result<HostSpec, PluginError> {
        let pairs_value = WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS
            .get_string(props)
            .unwrap_or("")
            .to_string();

        let weight_map = if pairs_value.is_empty() {
            None
        } else {
            let mut cache = WEIGHTED_RANDOM_CACHE.lock().unwrap();
            if cache.cached_pairs_value != pairs_value {
                cache.cached_weight_map = parse_weight_pairs(&pairs_value)?;
                cache.cached_pairs_value = pairs_value;
            }
            Some(cache.cached_weight_map.clone())
        };

        let weights = compute_weights(eligible, weight_map.as_ref());

        let total_weight: i64 = weights.iter().sum();
        if total_weight <= 0 {
            return Err(PluginError::HostSelection(
                "Total weight is zero; cannot select host".into(),
            ));
        }

        let roll = rand::rng().random_range(0..total_weight);
        Ok(select_by_roll(eligible, &weights, roll))
    }
}

/// Resolve the weight for a single host.
///
/// When the weight-pairs property is provided (`weight_map` is `Some`), the weight
/// comes solely from a matching map entry (>= 1) or the default of 1 — the host's
/// own weight is never consulted. When the property is absent (`weight_map` is
/// `None`), the weight comes from `HostSpec.weight`, defaulting to 1 when it is < 1.
///
/// The map lookup falls back from `host_id` to `host`, so a pair keyed by either
/// resolves correctly.
fn host_weight(host: &HostSpec, weight_map: Option<&HashMap<String, i64>>) -> i64 {
    match weight_map {
        Some(map) => match map.get(&host.host_id).or_else(|| map.get(&host.host)) {
            Some(&w) if w >= 1 => w,
            _ => 1,
        },
        None if host.weight >= 1 => host.weight,
        None => 1,
    }
}

/// Compute the per-host weights for the eligible set, in order.
fn compute_weights(eligible: &[HostSpec], weight_map: Option<&HashMap<String, i64>>) -> Vec<i64> {
    eligible
        .iter()
        .map(|h| host_weight(h, weight_map))
        .collect()
}

/// Deterministic cumulative-weight selection for a given roll in `[0, total_weight)`.
///
/// Extracted as a free function so selection can be tested against explicit rolls
/// without injecting randomness. The caller supplies `roll` as an integer in
/// `[0, total_weight)` (in production, derived from the RNG).
fn select_by_roll(eligible: &[HostSpec], weights: &[i64], mut roll: i64) -> HostSpec {
    for (i, host) in eligible.iter().enumerate() {
        if roll < weights[i] {
            return host.clone();
        }
        roll -= weights[i];
    }
    eligible.last().unwrap().clone()
}

#[cfg(test)]
mod tests {
    //! Weighted-random host selection tests.
    //!
    //! Rather than relying on statistical behavior, these test the deterministic core
    //! `select_by_roll` against explicit integer rolls in `[0, total_weight)`, so
    //! selection is verified branch-by-branch. Each roll below is the value the RNG
    //! path would produce for the noted fraction of the total weight.

    use super::*;
    use crate::host_info::HostRole;
    use rstest::*;

    fn make_host(host_id: &str, host: &str, port: u16, role: HostRole, weight: i64) -> HostSpec {
        HostSpec::new(host_id.into(), host.into(), port, role, weight)
    }

    fn reset_cache() {
        *WEIGHTED_RANDOM_CACHE.lock().unwrap() = WeightedRandomCache::default();
    }

    /// Build the weights the selector would compute for `hosts` under `props`,
    /// mirroring the map-parse + `compute_weights` path in `select`.
    fn weights_for(hosts: &[HostSpec], props: &Properties) -> Vec<i64> {
        reset_cache();
        let pairs_value = WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS
            .get_string(props)
            .unwrap_or("")
            .to_string();
        let map = if pairs_value.is_empty() {
            None
        } else {
            Some(parse_weight_pairs(&pairs_value).unwrap())
        };
        compute_weights(hosts, map.as_ref())
    }

    fn three_writers_with_props(pairs: &str) -> (Vec<HostSpec>, Properties) {
        let hosts = vec![
            make_host("instance-1", "instance-1", 5432, HostRole::Writer, 0),
            make_host("instance-2", "instance-2", 5432, HostRole::Writer, 0),
            make_host("instance-3", "instance-3", 5432, HostRole::Writer, 0),
        ];
        let mut props = Properties::new();
        if !pairs.is_empty() {
            props.set("weightedRandomHostWeightPairs", pairs);
        }
        (hosts, props)
    }

    // --- Invalid property handling ---

    // A zero weight in the pairs is rejected.
    #[rstest]
    fn invalid_weight_zero_in_pairs_errors() {
        reset_cache();
        let (hosts, props) = three_writers_with_props("instance-1:3,instance-2:2,instance-3:0");
        assert!(WeightedRandomSelector.select(&hosts, &props).is_err());
    }

    // An unparseable pairs string is rejected.
    #[rstest]
    fn invalid_props_string_errors() {
        reset_cache();
        let hosts = vec![make_host(
            "instance-1",
            "instance-1",
            5432,
            HostRole::Writer,
            0,
        )];
        let mut props = Properties::new();
        props.set("weightedRandomHostWeightPairs", "someInvalidString");
        assert!(WeightedRandomSelector.select(&hosts, &props).is_err());
    }

    // --- Selection with weight-pairs property (weights [3, 2, 1], total 6) ---

    // roll 0 (0% of total) selects the first host.
    #[rstest]
    fn selects_first_host_with_property() {
        let (hosts, props) = three_writers_with_props("instance-1:3,instance-2:2,instance-3:1");
        let weights = weights_for(&hosts, &props);
        assert_eq!(weights, vec![3, 2, 1]);
        assert_eq!(select_by_roll(&hosts, &weights, 0).host_id, "instance-1");
    }

    // roll 3 (50% of total 6) selects the second host.
    #[rstest]
    fn selects_second_host_with_property() {
        let (hosts, props) = three_writers_with_props("instance-1:3,instance-2:2,instance-3:1");
        let weights = weights_for(&hosts, &props);
        assert_eq!(select_by_roll(&hosts, &weights, 3).host_id, "instance-2");
    }

    // roll 5 (90% of total 6) selects the third host.
    #[rstest]
    fn selects_third_host_with_property() {
        let (hosts, props) = three_writers_with_props("instance-1:3,instance-2:2,instance-3:1");
        let weights = weights_for(&hosts, &props);
        assert_eq!(select_by_roll(&hosts, &weights, 5).host_id, "instance-3");
    }

    // A host with no map entry gets the default weight of 1 (NOT its own weight).
    // instance-2 is absent from the pairs -> weights [2, 1, 1], total 4; roll 3 -> instance-3.
    #[rstest]
    fn uses_default_weight_for_hosts_not_in_weight_map() {
        let (hosts, props) = three_writers_with_props("instance-1:2,instance-3:1");
        let weights = weights_for(&hosts, &props);
        assert_eq!(weights, vec![2, 1, 1]);
        assert_eq!(select_by_roll(&hosts, &weights, 3).host_id, "instance-3");
    }

    // --- Selection using HostSpec.weight (no property) ---

    fn three_writers_with_spec_weights(w1: i64, w2: i64, w3: i64) -> Vec<HostSpec> {
        vec![
            make_host("instance-1", "instance-1", 5432, HostRole::Writer, w1),
            make_host("instance-2", "instance-2", 5432, HostRole::Writer, w2),
            make_host("instance-3", "instance-3", 5432, HostRole::Writer, w3),
        ]
    }

    // With no property, weights come from HostSpec.weight: [3, 2, 1], total 6.
    #[rstest]
    #[case::first(0, "instance-1")]
    #[case::second(3, "instance-2")]
    #[case::third(5, "instance-3")]
    fn uses_host_spec_weight(#[case] roll: i64, #[case] expected: &str) {
        let hosts = three_writers_with_spec_weights(3, 2, 1);
        let props = Properties::new();
        let weights = weights_for(&hosts, &props);
        assert_eq!(weights, vec![3, 2, 1]);
        assert_eq!(select_by_roll(&hosts, &weights, roll).host_id, expected);
    }

    // A HostSpec.weight of 0 falls back to the default weight of 1.
    // Both spec weights 0 -> weight 1 each, total 2; roll 1 -> instance-2.
    #[rstest]
    fn uses_default_weight_when_host_spec_weight_is_zero() {
        let hosts = vec![
            make_host("instance-1", "instance-1", 5432, HostRole::Writer, 0),
            make_host("instance-2", "instance-2", 5432, HostRole::Writer, 0),
        ];
        let props = Properties::new();
        let weights = weights_for(&hosts, &props);
        assert_eq!(weights, vec![1, 1]);
        assert_eq!(select_by_roll(&hosts, &weights, 1).host_id, "instance-2");
    }

    // With no property set, weights come from HostSpec.weight.
    // Spec weights [5, 5], total 10; roll 0 -> instance-1.
    #[rstest]
    fn null_props_uses_host_spec_weight() {
        let hosts = vec![
            make_host("instance-1", "instance-1", 5432, HostRole::Writer, 5),
            make_host("instance-2", "instance-2", 5432, HostRole::Writer, 5),
        ];
        let props = Properties::new();
        let weights = weights_for(&hosts, &props);
        assert_eq!(weights, vec![5, 5]);
        assert_eq!(select_by_roll(&hosts, &weights, 0).host_id, "instance-1");
    }

    // Note: empty-host-list and role/availability filtering are handled upstream by
    // `filter_eligible_hosts` in host_selector.rs, which runs before any strategy's
    // `select`. They are not re-tested per-selector here.
}
