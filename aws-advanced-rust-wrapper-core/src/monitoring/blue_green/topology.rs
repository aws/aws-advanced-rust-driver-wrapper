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

use std::collections::HashSet;

pub fn establish_baseline_topology(
    existing_baseline: &HashSet<String>,
    current: &HashSet<String>,
    collecting: bool,
) -> Option<HashSet<String>> {
    if !current.is_empty() && (collecting || existing_baseline.is_empty()) {
        Some(current.clone())
    } else {
        None
    }
}

pub fn detect_topology_changes(baseline: &HashSet<String>, current: &HashSet<String>) -> bool {
    if baseline.is_empty() || current.is_empty() {
        return false;
    }
    baseline.is_disjoint(current)
}

#[cfg(test)]
pub fn merge_tracked_hostnames(tracked: &mut HashSet<String>, new_hostnames: &HashSet<String>) {
    tracked.extend(new_hostnames.iter().cloned());
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn establish_baseline_returns_some_when_baseline_empty_and_current_non_empty() {
        let existing = HashSet::new();
        let current: HashSet<String> = ["host-a.example.com", "host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let result = establish_baseline_topology(&existing, &current, false);
        assert_eq!(result, Some(current));
    }

    #[test]
    fn establish_baseline_returns_none_when_baseline_already_set() {
        let existing: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current: HashSet<String> = ["host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let result = establish_baseline_topology(&existing, &current, false);
        assert_eq!(result, None);
    }

    #[test]
    fn establish_baseline_returns_none_when_current_is_empty() {
        let existing = HashSet::new();
        let current = HashSet::new();

        let result = establish_baseline_topology(&existing, &current, false);
        assert_eq!(result, None);
    }

    #[test]
    fn establish_baseline_overwrites_when_collecting() {
        let existing: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current: HashSet<String> = ["host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let result = establish_baseline_topology(&existing, &current, true);
        assert_eq!(result, Some(current));
    }

    #[test]
    fn establish_baseline_returns_none_when_collecting_but_current_empty() {
        let existing: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current = HashSet::new();

        let result = establish_baseline_topology(&existing, &current, true);
        assert_eq!(result, None);
    }

    #[test]
    fn detect_topology_changes_returns_true_when_disjoint() {
        let baseline: HashSet<String> = ["host-a.example.com", "host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current: HashSet<String> = ["host-c.example.com", "host-d.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        assert!(detect_topology_changes(&baseline, &current));
    }

    #[test]
    fn detect_topology_changes_returns_false_when_overlap_exists() {
        let baseline: HashSet<String> = ["host-a.example.com", "host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current: HashSet<String> = ["host-b.example.com", "host-c.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        assert!(!detect_topology_changes(&baseline, &current));
    }

    #[test]
    fn detect_topology_changes_returns_false_when_baseline_empty() {
        let baseline = HashSet::new();
        let current: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        assert!(!detect_topology_changes(&baseline, &current));
    }

    #[test]
    fn detect_topology_changes_returns_false_when_current_empty_and_baseline_non_empty() {
        let baseline: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let current = HashSet::new();

        assert!(!detect_topology_changes(&baseline, &current));
    }

    #[test]
    fn merge_tracked_hostnames_adds_new_entries() {
        let mut tracked: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let new_hostnames: HashSet<String> = ["host-b.example.com", "host-c.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        merge_tracked_hostnames(&mut tracked, &new_hostnames);

        assert_eq!(tracked.len(), 3);
        assert!(tracked.contains("host-a.example.com"));
        assert!(tracked.contains("host-b.example.com"));
        assert!(tracked.contains("host-c.example.com"));
    }

    #[test]
    fn merge_tracked_hostnames_handles_duplicates() {
        let mut tracked: HashSet<String> = ["host-a.example.com", "host-b.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let new_hostnames: HashSet<String> = ["host-b.example.com", "host-c.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();

        merge_tracked_hostnames(&mut tracked, &new_hostnames);

        assert_eq!(tracked.len(), 3);
    }

    #[test]
    fn merge_tracked_hostnames_with_empty_new_set() {
        let mut tracked: HashSet<String> = ["host-a.example.com"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let new_hostnames = HashSet::new();

        merge_tracked_hostnames(&mut tracked, &new_hostnames);

        assert_eq!(tracked.len(), 1);
        assert!(tracked.contains("host-a.example.com"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_baseline_never_overwritten_once_set(
            num_baseline in 1usize..5,
            num_current in 1usize..5,
        ) {
            let existing: HashSet<String> = (0..num_baseline)
                .map(|i| format!("baseline-host{i}.example.com"))
                .collect();
            let current: HashSet<String> = (0..num_current)
                .map(|i| format!("new-host{i}.example.com"))
                .collect();

            let result = establish_baseline_topology(&existing, &current, false);
            prop_assert!(result.is_none(), "Baseline should never be overwritten when not collecting");
        }

        #[test]
        fn prop_baseline_overwritten_when_collecting(
            num_baseline in 1usize..5,
            num_current in 1usize..5,
        ) {
            let existing: HashSet<String> = (0..num_baseline)
                .map(|i| format!("baseline-host{i}.example.com"))
                .collect();
            let current: HashSet<String> = (0..num_current)
                .map(|i| format!("new-host{i}.example.com"))
                .collect();

            let result = establish_baseline_topology(&existing, &current, true);
            prop_assert!(result.is_some(), "Baseline should be overwritten when collecting");
            prop_assert_eq!(result.unwrap(), current);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_disjoint_sets_detected(
            num_baseline in 1usize..5,
            num_current in 1usize..5,
        ) {
            // Create completely disjoint sets using different prefixes
            let baseline: HashSet<String> = (0..num_baseline)
                .map(|i| format!("old-host{i}.example.com"))
                .collect();
            let current: HashSet<String> = (0..num_current)
                .map(|i| format!("new-host{i}.example.com"))
                .collect();

            let result = detect_topology_changes(&baseline, &current);
            prop_assert!(result, "Should detect change when sets are completely disjoint");
        }

        #[test]
        fn prop_overlapping_sets_not_detected_as_changed(
            num_shared in 1usize..4,
            num_extra_baseline in 0usize..3,
            num_extra_current in 0usize..3,
        ) {
            let shared: HashSet<String> = (0..num_shared)
                .map(|i| format!("shared-host{i}.example.com"))
                .collect();
            let mut baseline = shared.clone();
            baseline.extend((0..num_extra_baseline).map(|i| format!("old-extra{i}.example.com")));
            let mut current = shared;
            current.extend((0..num_extra_current).map(|i| format!("new-extra{i}.example.com")));

            let result = detect_topology_changes(&baseline, &current);
            prop_assert!(!result, "Should NOT detect change when sets overlap");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_baseline_not_established_on_empty_result(
            num_existing in 0usize..5,
        ) {
            let existing: HashSet<String> = (0..num_existing)
                .map(|i| format!("host{i}.example.com"))
                .collect();
            let empty_current = HashSet::new();

            let result = establish_baseline_topology(&existing, &empty_current, false);
            prop_assert!(result.is_none(), "Should not establish/overwrite baseline on empty result");

            let result_collecting = establish_baseline_topology(&existing, &empty_current, true);
            prop_assert!(result_collecting.is_none(), "Should not establish baseline on empty result even when collecting");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_all_hostnames_tracked_after_merge(
            num_existing in 0usize..5,
            num_new in 0usize..5,
        ) {
            let mut tracked: HashSet<String> = (0..num_existing)
                .map(|i| format!("existing{i}.example.com"))
                .collect();
            let new_hostnames: HashSet<String> = (0..num_new)
                .map(|i| format!("new{i}.example.com"))
                .collect();

            merge_tracked_hostnames(&mut tracked, &new_hostnames);

            // All new hostnames must be in tracked
            for hostname in &new_hostnames {
                prop_assert!(tracked.contains(hostname), "New hostname {hostname} should be in tracked set");
            }
            // Size should be at least existing + new (could be less due to overlap, but these are distinct)
            prop_assert!(tracked.len() >= num_new);
        }
    }
}
