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
use std::sync::{Arc, LazyLock, Mutex};

use dashmap::DashMap;
use jiff::{Span, Timestamp};

use crate::PluginError;
use crate::host_info::HostSpec;
use crate::properties::Properties;

use super::traits::Strategy;
use super::{ROUND_ROBIN_DEFAULT_WEIGHT, ROUND_ROBIN_HOST_WEIGHT_PAIRS, parse_weight_pairs};

struct RoundRobinClusterInfo {
    last_host: Option<String>,
    weight_counter: i64,
    cluster_weights: HashMap<String, i64>,
    default_weight: i64,
    last_weight_pairs_value: String,
    last_default_weight_value: String,
}

struct RoundRobinCacheEntry {
    info: RoundRobinClusterInfo,
    expires_at: Timestamp,
}

static ROUND_ROBIN_CACHE: LazyLock<DashMap<String, Arc<Mutex<RoundRobinCacheEntry>>>> =
    LazyLock::new(DashMap::new);

const ROUND_ROBIN_TTL_MINUTES: i64 = 10;

fn new_expiration() -> Timestamp {
    Timestamp::now()
        .checked_add(Span::new().minutes(ROUND_ROBIN_TTL_MINUTES))
        .unwrap_or_else(|_| Timestamp::now())
}

/// Round-robin host selection with per-host weight support.
/// State is managed via a global cache keyed by cluster.
#[derive(Debug, Clone, Copy)]
pub struct RoundRobinSelector;

impl Strategy for RoundRobinSelector {
    fn select(&self, eligible: &[HostSpec], props: &Properties) -> Result<HostSpec, PluginError> {
        let mut sorted = eligible.to_vec();
        sorted.sort_by(|a, b| a.host.cmp(&b.host));

        let first_host = sorted
            .first()
            .ok_or_else(|| PluginError::HostSelection("No eligible hosts".into()))?
            .host
            .clone();

        let weight_pairs_value = ROUND_ROBIN_HOST_WEIGHT_PAIRS
            .get_string(props)
            .unwrap_or("")
            .to_string();
        let default_weight_value = ROUND_ROBIN_DEFAULT_WEIGHT
            .get_string(props)
            .unwrap_or("1")
            .to_string();

        let default_weight: i64 = default_weight_value.parse().map_err(|_| {
            PluginError::HostSelection(format!(
                "Invalid roundRobinDefaultWeight: '{}'",
                default_weight_value
            ))
        })?;
        if default_weight < 1 {
            return Err(PluginError::HostSelection(format!(
                "Invalid roundRobinDefaultWeight: '{}'",
                default_weight_value
            )));
        }

        let cluster_weights = if weight_pairs_value.is_empty() {
            HashMap::new()
        } else {
            parse_weight_pairs(&weight_pairs_value)?
        };

        let entry = ROUND_ROBIN_CACHE
            .entry(first_host.clone())
            .or_insert_with(|| {
                Arc::new(Mutex::new(RoundRobinCacheEntry {
                    info: RoundRobinClusterInfo {
                        last_host: None,
                        weight_counter: 0,
                        cluster_weights: cluster_weights.clone(),
                        default_weight,
                        last_weight_pairs_value: weight_pairs_value.clone(),
                        last_default_weight_value: default_weight_value.clone(),
                    },
                    expires_at: new_expiration(),
                }))
            })
            .clone();

        let mut guard = entry.lock().unwrap();

        let now = Timestamp::now();
        if now > guard.expires_at {
            guard.info = RoundRobinClusterInfo {
                last_host: None,
                weight_counter: 0,
                cluster_weights: cluster_weights.clone(),
                default_weight,
                last_weight_pairs_value: weight_pairs_value.clone(),
                last_default_weight_value: default_weight_value.clone(),
            };
            guard.expires_at = new_expiration();
        }

        if guard.info.last_weight_pairs_value != weight_pairs_value
            || guard.info.last_default_weight_value != default_weight_value
        {
            guard.info = RoundRobinClusterInfo {
                last_host: None,
                weight_counter: 0,
                cluster_weights: cluster_weights.clone(),
                default_weight,
                last_weight_pairs_value: weight_pairs_value.clone(),
                last_default_weight_value: default_weight_value.clone(),
            };
            guard.expires_at = new_expiration();
        }

        guard.info.cluster_weights = cluster_weights;
        guard.info.default_weight = default_weight;

        let info = &mut guard.info;

        let get_weight = |host: &HostSpec| -> i64 {
            info.cluster_weights
                .get(&host.host_id)
                .copied()
                .unwrap_or(info.default_weight)
        };

        let last_host_idx = info
            .last_host
            .as_ref()
            .and_then(|lh| sorted.iter().position(|h| &h.host == lh));

        let selected = if let Some(idx) = last_host_idx {
            if info.weight_counter > 0 {
                info.weight_counter -= 1;
                sorted[idx].clone()
            } else {
                let next_idx = (idx + 1) % sorted.len();
                let next_host = &sorted[next_idx];
                let weight = get_weight(next_host);
                info.weight_counter = weight - 1;
                info.last_host = Some(next_host.host.clone());
                next_host.clone()
            }
        } else {
            let first = sorted
                .first()
                .ok_or_else(|| PluginError::HostSelection("No eligible hosts".into()))?;
            let weight = get_weight(first);
            info.weight_counter = weight - 1;
            info.last_host = Some(first.host.clone());
            first.clone()
        };

        guard.expires_at = new_expiration();

        let arc_ref = entry.clone();
        drop(guard);
        for host in &sorted {
            if host.host != first_host {
                ROUND_ROBIN_CACHE
                    .entry(host.host.clone())
                    .or_insert_with(|| arc_ref.clone());
            }
        }

        Ok(selected)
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
    fn round_robin_fresh_state_selects_first_sorted() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![
            make_host("h2", "bbb.host", 5432, HostRole::Reader, 10),
            make_host("h1", "aaa.host", 5432, HostRole::Reader, 10),
        ];
        let props = Properties::new();
        let result = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(result.host, "aaa.host");
    }

    #[rstest]
    fn round_robin_advances_after_weight_exhausted() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![
            make_host("h1", "ccc.host", 5432, HostRole::Reader, 10),
            make_host("h2", "ddd.host", 5432, HostRole::Reader, 10),
        ];
        let props = Properties::new();

        let r1 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r1.host, "ccc.host");

        let r2 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r2.host, "ddd.host");

        let r3 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r3.host, "ccc.host");
    }

    #[rstest]
    fn round_robin_weight_counter() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![
            make_host("h1", "eee.host", 5432, HostRole::Reader, 10),
            make_host("h2", "fff.host", 5432, HostRole::Reader, 10),
        ];
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "3");

        let r1 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r1.host, "eee.host");
        let r2 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r2.host, "eee.host");
        let r3 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r3.host, "eee.host");
        let r4 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r4.host, "fff.host");
    }

    #[rstest]
    fn round_robin_previous_host_removed() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![
            make_host("h1", "ggg.host", 5432, HostRole::Reader, 10),
            make_host("h2", "hhh.host", 5432, HostRole::Reader, 10),
        ];
        let props = Properties::new();

        let r1 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r1.host, "ggg.host");

        let hosts2 = vec![make_host("h2", "hhh.host", 5432, HostRole::Reader, 10)];
        let r2 = RoundRobinSelector.select(&hosts2, &props).unwrap();
        assert_eq!(r2.host, "hhh.host");
    }

    #[rstest]
    fn round_robin_invalid_default_weight() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![make_host("h1", "iii.host", 5432, HostRole::Reader, 10)];
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "0");

        let result = RoundRobinSelector.select(&hosts, &props);
        assert!(result.is_err());
    }

    #[rstest]
    fn round_robin_non_integer_default_weight() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![make_host("h1", "jjj.host", 5432, HostRole::Reader, 10)];
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "abc");

        let result = RoundRobinSelector.select(&hosts, &props);
        assert!(result.is_err());
    }

    #[rstest]
    fn round_robin_property_change_resets_state() {
        ROUND_ROBIN_CACHE.clear();

        let hosts = vec![
            make_host("h1", "kkk.host", 5432, HostRole::Reader, 10),
            make_host("h2", "lll.host", 5432, HostRole::Reader, 10),
        ];
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "2");

        let r1 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r1.host, "kkk.host");

        props.set("roundRobinDefaultWeight", "3");
        let r2 = RoundRobinSelector.select(&hosts, &props).unwrap();
        assert_eq!(r2.host, "kkk.host");
    }
}
