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

impl RoundRobinSelector {
    /// Build fresh cluster info for a brand-new cache entry. `last_*_value` are seeded
    /// to the current property values so a subsequent `apply_property_changes` on the
    /// same call is a no-op.
    fn fresh_info(
        parsed_pairs: Option<&HashMap<String, i64>>,
        default_weight: i64,
        weight_pairs_value: &str,
        default_weight_value: &str,
    ) -> RoundRobinClusterInfo {
        RoundRobinClusterInfo {
            last_host: None,
            weight_counter: 0,
            cluster_weights: parsed_pairs.cloned().unwrap_or_default(),
            default_weight,
            last_weight_pairs_value: weight_pairs_value.to_string(),
            last_default_weight_value: default_weight_value.to_string(),
        }
    }

    /// Apply property-change deltas to a (possibly reused) entry. For a freshly created
    /// entry these are no-ops, since its cached values already equal the current ones.
    ///
    /// A host-weight-pairs change resets the rotation (`last_host`, `weight_counter`); a
    /// default-weight change does not. An *absent* pairs property never triggers a reset
    /// — only a *present* value that differs does — so cached weights survive a switch
    /// back to a property-less connection.
    fn apply_property_changes(
        info: &mut RoundRobinClusterInfo,
        weight_pairs_opt: Option<&str>,
        parsed_pairs: Option<&HashMap<String, i64>>,
        default_weight_value: &str,
        default_weight: i64,
    ) {
        if let Some(v) = weight_pairs_opt
            && v != info.last_weight_pairs_value
        {
            info.last_host = None;
            info.weight_counter = 0;
            if v.is_empty() {
                info.cluster_weights.clear();
            } else if let Some(pairs) = parsed_pairs {
                // Merge parsed pairs into the existing map (do not clear).
                info.cluster_weights
                    .extend(pairs.iter().map(|(k, w)| (k.clone(), *w)));
            }
            info.last_weight_pairs_value = v.to_string();
        }

        if default_weight_value != info.last_default_weight_value {
            info.default_weight = default_weight;
            info.last_default_weight_value = default_weight_value.to_string();
        }
    }

    /// Resolve the rotation weight for `host`: its configured cluster weight, or the
    /// default weight when it has no entry. Keyed on `host_id`.
    fn weight(info: &RoundRobinClusterInfo, host: &HostSpec) -> i64 {
        info.cluster_weights
            .get(&host.host_id)
            .copied()
            .unwrap_or(info.default_weight)
    }
}

impl Strategy for RoundRobinSelector {
    fn select(&self, eligible: &[HostSpec], props: &Properties) -> Result<HostSpec, PluginError> {
        let mut sorted = eligible.to_vec();
        sorted.sort_by(|a, b| a.host.cmp(&b.host));

        if sorted.is_empty() {
            return Err(PluginError::HostSelection("No eligible hosts".into()));
        }

        // Distinguish an *absent* weight-pairs property (None) from an *empty* one
        // (Some("")): they reset cached state differently below. `get_string` returns
        // None only when absent, since this property has no default value.
        let weight_pairs_opt = ROUND_ROBIN_HOST_WEIGHT_PAIRS.get_string(props);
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

        // Parse pairs when present and non-empty so validation errors always surface.
        let parsed_pairs = match weight_pairs_opt {
            Some(v) if !v.is_empty() => Some(parse_weight_pairs(v)?),
            _ => None,
        };

        // Reuse the shared cluster info from the first sorted host that already has a
        // live cache entry; otherwise create a fresh entry. All eligible hosts are then
        // pointed at the same entry, which preserves round-robin state even when a new
        // host sorts ahead of already-cached hosts.
        let now = Timestamp::now();
        let entry = sorted
            .iter()
            .find_map(|h| {
                let arc = ROUND_ROBIN_CACHE.get(&h.host).map(|e| e.clone())?;
                let live = arc.lock().unwrap().expires_at >= now;
                live.then_some(arc)
            })
            .unwrap_or_else(|| {
                Arc::new(Mutex::new(RoundRobinCacheEntry {
                    info: Self::fresh_info(
                        parsed_pairs.as_ref(),
                        default_weight,
                        weight_pairs_opt.unwrap_or(""),
                        &default_weight_value,
                    ),
                    expires_at: new_expiration(),
                }))
            });

        // Point every eligible host at the same shared cluster info.
        for host in &sorted {
            ROUND_ROBIN_CACHE.insert(host.host.clone(), entry.clone());
        }

        let mut guard = entry.lock().unwrap();
        Self::apply_property_changes(
            &mut guard.info,
            weight_pairs_opt,
            parsed_pairs.as_ref(),
            &default_weight_value,
            default_weight,
        );

        let info = &mut guard.info;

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
                let weight = Self::weight(info, next_host);
                info.weight_counter = weight - 1;
                info.last_host = Some(next_host.host.clone());
                next_host.clone()
            }
        } else {
            let first = &sorted[0];
            let weight = Self::weight(info, first);
            info.weight_counter = weight - 1;
            info.last_host = Some(first.host.clone());
            first.clone()
        };

        guard.expires_at = new_expiration();

        Ok(selected)
    }
}

#[cfg(test)]
mod tests {
    //! Round-robin host selection tests.
    //!
    //! The round-robin selector is fully deterministic (no RNG), so each test drives
    //! a sequence of selections and asserts the exact host returned at each step.
    //!
    //! Fixture: host `host-N` with host_id `instance-N`. The writer (instance-0) is
    //! filtered out when selecting for the reader role. Weight pairs are keyed on
    //! host_id (instance-N), matching `get_weight`'s cluster_weights
    //! lookup.

    use super::*;
    use crate::host_info::HostRole;
    use crate::host_selector::HostSelector;
    use rstest::*;
    use std::sync::MutexGuard;

    const PORT: u16 = 5432;

    // These tests share the global ROUND_ROBIN_CACHE and reuse host names, so they
    // must not run concurrently. Acquire this guard (and clear the cache) at the
    // start of each test to serialize them. A poisoned lock from a panicking test
    // is recovered so one failure doesn't cascade into false failures elsewhere.
    static TEST_GUARD: Mutex<()> = Mutex::new(());

    fn isolate() -> MutexGuard<'static, ()> {
        let guard = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        ROUND_ROBIN_CACHE.clear();
        guard
    }

    fn writer() -> HostSpec {
        HostSpec::new(
            "instance-0".into(),
            "host-0".into(),
            PORT,
            HostRole::Writer,
            0,
        )
    }

    fn reader(n: u8) -> HostSpec {
        HostSpec::new(
            format!("instance-{n}"),
            format!("host-{n}"),
            PORT,
            HostRole::Reader,
            0,
        )
    }

    // Writer + readers 2, 3, 1 (unsorted on purpose).
    fn hosts_123() -> Vec<HostSpec> {
        vec![writer(), reader(2), reader(3), reader(1)]
    }

    // hostsList1234: writer + readers 4, 2, 3, 1.
    fn hosts_1234() -> Vec<HostSpec> {
        vec![writer(), reader(4), reader(2), reader(3), reader(1)]
    }

    // hostsList13: writer + readers 3, 1.
    fn hosts_13() -> Vec<HostSpec> {
        vec![writer(), reader(3), reader(1)]
    }

    // hostsList14: writer + readers 4, 1.
    fn hosts_14() -> Vec<HostSpec> {
        vec![writer(), reader(4), reader(1)]
    }

    // hostsList23: writer + readers 3, 2.
    fn hosts_23() -> Vec<HostSpec> {
        vec![writer(), reader(3), reader(2)]
    }

    fn default_props() -> Properties {
        Properties::new()
    }

    // Weight pairs: instance-0:1,instance-1:3,instance-2:2,instance-3:1
    fn weighted_props() -> Properties {
        let mut p = Properties::new();
        p.set(
            "roundRobinHostWeightPairs",
            "instance-0:1,instance-1:3,instance-2:2,instance-3:1",
        );
        p
    }

    /// Select for the reader role and return the chosen host name (`host-N`).
    fn pick(hosts: &[HostSpec], props: &Properties) -> String {
        HostSelector::RoundRobin(RoundRobinSelector)
            .get_host(hosts, Some(HostRole::Reader), props)
            .unwrap()
            .host
    }

    /// Assert a sequence of selections against the same host list and props.
    fn assert_sequence(hosts: &[HostSpec], props: &Properties, expected: &[&str]) {
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(pick(hosts, props), *exp, "selection #{i}");
        }
    }

    // A writer-only list has no eligible readers.
    #[rstest]
    fn no_readers_errors() {
        let _guard = isolate();
        let hosts = vec![writer()];
        let result = HostSelector::RoundRobin(RoundRobinSelector).get_host(
            &hosts,
            Some(HostRole::Reader),
            &default_props(),
        );
        assert!(result.is_err());
    }

    // Default weights: round-robins 1 -> 2 -> 3 -> 1.
    #[rstest]
    fn round_robin_default_weight_cycles() {
        let _guard = isolate();
        assert_sequence(
            &hosts_123(),
            &default_props(),
            &["host-1", "host-2", "host-3", "host-1"],
        );
    }

    // Weights i1:3, i2:2, i3:1 produce 1,1,1, 2,2, 3, then wrap to 1.
    #[rstest]
    fn round_robin_weighted_cycles() {
        let _guard = isolate();
        assert_sequence(
            &hosts_123(),
            &weighted_props(),
            &[
                "host-1", "host-1", "host-1", "host-2", "host-2", "host-3", "host-1",
            ],
        );
    }

    // After a full weighted cycle, changing the weight pairs resets state and
    // applies the new weights (i2:3, i3:2).
    #[rstest]
    fn round_robin_weight_change_resets() {
        let _guard = isolate();
        let hosts = hosts_123();
        assert_sequence(
            &hosts,
            &weighted_props(),
            &[
                "host-1", "host-1", "host-1", "host-2", "host-2", "host-3", "host-1",
            ],
        );

        let mut new_props = Properties::new();
        new_props.set(
            "roundRobinHostWeightPairs",
            "instance-0:1,instance-1:1,instance-2:3,instance-3:2",
        );
        assert_sequence(
            &hosts,
            &new_props,
            &[
                "host-1", "host-2", "host-2", "host-2", "host-3", "host-3", "host-1",
            ],
        );
    }

    // A new reader (4) added mid-rotation. After 1 -> 2 -> 3, adding reader-4
    // continues to it.
    #[rstest]
    fn round_robin_scale_up() {
        let _guard = isolate();
        let props = default_props();
        assert_sequence(&hosts_123(), &props, &["host-1", "host-2", "host-3"]);
        assert_eq!(pick(&hosts_1234(), &props), "host-4");
    }

    // After selecting reader-1, a scaled-down list {1,3} continues to reader-3,
    // then wraps to reader-1.
    #[rstest]
    fn round_robin_scale_down() {
        let _guard = isolate();
        let props = default_props();
        assert_eq!(pick(&hosts_123(), &props), "host-1");
        assert_sequence(&hosts_13(), &props, &["host-3", "host-1"]);
    }

    // The last selected host is absent from a later list; rotation resumes from
    // the appropriate point.
    #[rstest]
    fn round_robin_last_host_not_in_list() {
        let _guard = isolate();
        let props = default_props();
        assert_sequence(&hosts_123(), &props, &["host-1", "host-2"]);
        assert_sequence(&hosts_13(), &props, &["host-1", "host-3"]);
    }

    // Regression guard for the "scan all hosts for an existing cache entry" fix.
    // Selecting from {1,4} then
    // {2,3} (which shares the cluster via reader-3/reader-1 cache entries) then back
    // to {1,4} must preserve rotation: host-1, host-2, host-4.
    #[rstest]
    fn round_robin_all_hosts_changed() {
        let _guard = isolate();
        let props = default_props();
        assert_eq!(pick(&hosts_14(), &props), "host-1");
        assert_eq!(pick(&hosts_23(), &props), "host-2");
        assert_eq!(pick(&hosts_14(), &props), "host-4");
    }

    // Clearing the cache resets rotation to the first host.
    #[rstest]
    fn round_robin_cache_cleared_resets() {
        let _guard = isolate();
        let props = default_props();
        assert_sequence(&hosts_123(), &props, &["host-1", "host-2"]);
        ROUND_ROBIN_CACHE.clear();
        assert_sequence(&hosts_123(), &props, &["host-1", "host-2"]);
    }

    // Switching from a weighted property to one without the pairs keeps the cached
    // weights (absent = "not provided", so no reset).
    #[rstest]
    fn round_robin_weight_pairs_to_null_keeps_weights() {
        let _guard = isolate();
        // Initial weighted pick selects host-1 (weight 3) and sets counter to 2.
        pick(&hosts_123(), &weighted_props());
        // Property now absent -> weights retained (still i1:3). The two remaining
        // host-1 slots are consumed, then rotation advances to host-2.
        assert_sequence(
            &hosts_123(),
            &default_props(),
            &["host-1", "host-1", "host-2"],
        );
    }

    // An *empty* (present) pairs value clears the weights and resets state, unlike
    // the absent case above.
    // After a weighted pick, switching to "" resets rotation to host-1 with the
    // default weight (1), so the next picks cycle 1 -> 2 -> 3.
    #[rstest]
    fn round_robin_weight_pairs_to_empty_resets() {
        let _guard = isolate();
        let mut empty_props = Properties::new();
        empty_props.set("roundRobinHostWeightPairs", "");

        pick(&hosts_123(), &weighted_props());
        assert_sequence(
            &hosts_123(),
            &empty_props,
            &["host-1", "host-2", "host-3", "host-1"],
        );
    }

    // A zero default weight is rejected.
    #[rstest]
    fn zero_default_weight_errors() {
        let _guard = isolate();
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "0");
        let result = HostSelector::RoundRobin(RoundRobinSelector).get_host(
            &hosts_123(),
            Some(HostRole::Reader),
            &props,
        );
        assert!(result.is_err());
    }

    // A negative default weight is rejected.
    #[rstest]
    fn negative_default_weight_errors() {
        let _guard = isolate();
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", "-1");
        let result = HostSelector::RoundRobin(RoundRobinSelector).get_host(
            &hosts_123(),
            Some(HostRole::Reader),
            &props,
        );
        assert!(result.is_err());
    }

    // A non-integer default weight (alpha or float) is rejected.
    #[rstest]
    #[case::alpha("1a")]
    #[case::float("1.123")]
    fn non_integer_default_weight_errors(#[case] value: &str) {
        let _guard = isolate();
        let mut props = Properties::new();
        props.set("roundRobinDefaultWeight", value);
        let result = HostSelector::RoundRobin(RoundRobinSelector).get_host(
            &hosts_123(),
            Some(HostRole::Reader),
            &props,
        );
        assert!(result.is_err());
    }
}
