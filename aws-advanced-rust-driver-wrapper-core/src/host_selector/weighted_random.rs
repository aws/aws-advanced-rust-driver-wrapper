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
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WeightedRandomSelector;

impl Strategy for WeightedRandomSelector {
    fn select(&self, eligible: &[HostSpec], props: &Properties) -> Result<HostSpec, PluginError> {
        let pairs_value = WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS
            .get_string(props)
            .unwrap_or("")
            .to_string();

        let weight_map = {
            let mut cache = WEIGHTED_RANDOM_CACHE.lock().unwrap();
            if cache.cached_pairs_value != pairs_value {
                let parsed = if pairs_value.is_empty() {
                    HashMap::new()
                } else {
                    parse_weight_pairs(&pairs_value)?
                };
                cache.cached_pairs_value = pairs_value;
                cache.cached_weight_map = parsed;
            }
            cache.cached_weight_map.clone()
        };

        let weights: Vec<i64> = eligible
            .iter()
            .map(|h| {
                if let Some(&w) = weight_map
                    .get(&h.host_id)
                    .or_else(|| weight_map.get(&h.host))
                {
                    w
                } else if h.weight >= 1 {
                    h.weight
                } else {
                    1
                }
            })
            .collect();

        let total_weight: i64 = weights.iter().sum();
        if total_weight <= 0 {
            return Err(PluginError::HostSelection(
                "Total weight is zero; cannot select host".into(),
            ));
        }

        let mut rng = rand::rng();
        let mut random_value = rng.random_range(0..total_weight);

        for (i, host) in eligible.iter().enumerate() {
            random_value -= weights[i];
            if random_value < 0 {
                return Ok(host.clone());
            }
        }

        Ok(eligible.last().unwrap().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostRole;
    use rstest::*;

    fn make_host(host_id: &str, host: &str, port: u16, role: HostRole, weight: i64) -> HostSpec {
        HostSpec::new(host_id.into(), host.into(), port, role, weight)
    }

    #[rstest]
    fn weighted_random_with_property() {
        *WEIGHTED_RANDOM_CACHE.lock().unwrap() = WeightedRandomCache::default();

        let hosts = vec![
            make_host("h1", "host1.com", 5432, HostRole::Reader, 1),
            make_host("h2", "host2.com", 5432, HostRole::Reader, 1),
        ];
        let mut props = Properties::new();
        props.set("weightedRandomHostWeightPairs", "h1:100,h2:1");

        let mut h1_count = 0;
        for _ in 0..100 {
            let result = WeightedRandomSelector.select(&hosts, &props).unwrap();
            if result.host_id == "h1" {
                h1_count += 1;
            }
        }
        assert!(h1_count > 80);
    }

    #[rstest]
    fn weighted_random_uses_host_spec_weight() {
        *WEIGHTED_RANDOM_CACHE.lock().unwrap() = WeightedRandomCache::default();

        let hosts = vec![
            make_host("h1", "host1.com", 5432, HostRole::Reader, 100),
            make_host("h2", "host2.com", 5432, HostRole::Reader, 1),
        ];
        let props = Properties::new();

        let mut h1_count = 0;
        for _ in 0..100 {
            let result = WeightedRandomSelector.select(&hosts, &props).unwrap();
            if result.host_id == "h1" {
                h1_count += 1;
            }
        }
        assert!(h1_count > 80);
    }

    #[rstest]
    fn weighted_random_default_weight_for_low_weight_hosts() {
        *WEIGHTED_RANDOM_CACHE.lock().unwrap() = WeightedRandomCache::default();

        let hosts = vec![
            make_host("h1", "host1.com", 5432, HostRole::Reader, 0),
            make_host("h2", "host2.com", 5432, HostRole::Reader, -5),
        ];
        let props = Properties::new();

        let result = WeightedRandomSelector.select(&hosts, &props);
        assert!(result.is_ok());
    }
}
