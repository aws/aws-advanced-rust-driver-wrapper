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

use super::types::{BlueGreenPhase, BlueGreenRole, StatusInfo};
use crate::rds_utils;

const LATEST_KNOWN_VERSION: &str = "1.0";
const KNOWN_VERSIONS: &[&str] = &["1.0"];

pub struct StatusRowData {
    pub version: String,
    pub endpoint: String,
    pub port: u16,
    pub phase: String,
    pub role: String,
}

pub(crate) fn parse_status_row(row: StatusRowData) -> Result<StatusInfo, String> {
    let version = if KNOWN_VERSIONS.contains(&row.version.as_str()) {
        row.version
    } else {
        log::warn!(
            "Unknown blue/green status version '{}', falling back to '{}'",
            row.version,
            LATEST_KNOWN_VERSION
        );
        LATEST_KNOWN_VERSION.to_string()
    };

    // An absent status means the deployment has not been created yet. An unrecognized
    // one is a value this driver cannot interpret, and is reported rather than
    // collapsed into a phase, so it cannot be mistaken for a known state.
    let phase = if row.phase.is_empty() {
        BlueGreenPhase::NotCreated
    } else {
        match row.phase.to_uppercase().as_str() {
            "AVAILABLE" => BlueGreenPhase::Created,
            "SWITCHOVER_INITIATED" => BlueGreenPhase::Preparation,
            "SWITCHOVER_IN_PROGRESS" => BlueGreenPhase::Switchover,
            "SWITCHOVER_IN_POST_PROCESSING" => BlueGreenPhase::Post,
            "SWITCHOVER_COMPLETED" => BlueGreenPhase::Completed,
            "NOT_CREATED" => BlueGreenPhase::NotCreated,
            other => return Err(format!("unknown blue/green status: {other}")),
        }
    };

    let role = match row.role.to_uppercase().as_str() {
        "SOURCE" | "BLUE_GREEN_DEPLOYMENT_SOURCE" => BlueGreenRole::Source,
        "TARGET" | "BLUE_GREEN_DEPLOYMENT_TARGET" => BlueGreenRole::Target,
        other => return Err(format!("unknown blue/green role: {other}")),
    };

    Ok(StatusInfo {
        version,
        endpoint: row.endpoint,
        port: row.port,
        phase,
        role,
    })
}

/// Parse a whole status batch, failing the batch if any single row cannot be
/// interpreted. A partially-parsed batch is indistinguishable from a genuinely
/// smaller deployment, so the caller must be able to tell the two apart and leave
/// its existing state untouched.
pub(crate) fn parse_status_rows(rows: Vec<StatusRowData>) -> Result<Vec<StatusInfo>, String> {
    rows.into_iter().map(parse_status_row).collect()
}

#[cfg(test)]
pub(crate) fn filter_by_role(entries: &[StatusInfo], role: BlueGreenRole) -> Vec<&StatusInfo> {
    entries.iter().filter(|e| e.role == role).collect()
}

pub(crate) fn is_not_old_instance(host: &str) -> bool {
    !host.to_lowercase().contains("-old1.")
}

pub(crate) fn remove_green_instance_prefix(host: &str) -> String {
    let lower = host.to_lowercase();
    // Green instances have a `-green-XXXXXX` suffix/prefix where XXXXXX is 6 alphanumeric chars.
    // Two forms:
    //   1. "my-instance-green-abc123.cluster.rds.amazonaws.com" → "my-instance.cluster.rds.amazonaws.com"
    //   2. "my-instance-green-abc123" (host ID only, no dot) → "my-instance"
    // Matches pattern: `-green-[0-9a-z]{6}` (case-insensitive).
    // When multiple `-green-XXXXXX` segments exist, strip the last one (greedy prefix match).
    if let Some(idx) = lower.rfind("-green-") {
        let after = &lower[idx + 7..];
        // Exactly 6 alphanumeric chars followed by either a dot or end-of-string
        if after.len() >= 6 {
            let suffix_part = &after[..6];
            if suffix_part.chars().all(|c| c.is_ascii_alphanumeric()) {
                let remainder = &after[6..];
                if remainder.is_empty() || remainder.starts_with('.') {
                    let mut result = host[..idx].to_string();
                    result.push_str(&host[idx + 13..]); // skip "-green-XXXXXX"
                    return result;
                }
            }
        }
    }
    host.to_string()
}

pub(crate) fn extract_hostnames_from_status(entries: &[StatusInfo]) -> HashSet<String> {
    let mut result: HashSet<String> = entries
        .iter()
        .filter(|e| !e.endpoint.is_empty() && is_not_old_instance(&e.endpoint))
        .map(|e| e.endpoint.to_lowercase())
        .collect();

    // Derive cluster-reader endpoints from writer cluster endpoints
    let reader_endpoints: Vec<String> = result
        .iter()
        .filter(|ep| rds_utils::is_writer_cluster_dns(ep))
        .map(|ep| ep.replace(".cluster-", ".cluster-ro-"))
        .collect();
    result.extend(reader_endpoints);

    result
}

pub(crate) fn update_phase_from_status(
    entries: &[StatusInfo],
    role: BlueGreenRole,
) -> Option<(BlueGreenPhase, String, u16, String)> {
    let role_entries: Vec<&StatusInfo> = entries.iter().filter(|e| e.role == role).collect();

    // Priority 1: writer cluster DNS endpoint (not old)
    let result = role_entries.iter().find(|e| {
        rds_utils::is_writer_cluster_dns(&e.endpoint) && is_not_old_instance(&e.endpoint)
    });

    // Priority 2: instance endpoint (not old)
    let result = result.or_else(|| {
        role_entries
            .iter()
            .find(|e| rds_utils::is_rds_instance(&e.endpoint) && is_not_old_instance(&e.endpoint))
    });

    result.map(|e| (e.phase, e.version.clone(), e.port, e.endpoint.clone()))
}

#[cfg(test)]
mod tests {
    use super::super::types::{BlueGreenPhase, BlueGreenRole};
    use super::*;
    use proptest::prelude::*;

    fn arb_phase_string() -> impl Strategy<Value = (String, BlueGreenPhase)> {
        prop_oneof![
            Just(("AVAILABLE".to_string(), BlueGreenPhase::Created)),
            Just(("available".to_string(), BlueGreenPhase::Created)),
            Just((
                "SWITCHOVER_INITIATED".to_string(),
                BlueGreenPhase::Preparation
            )),
            Just((
                "switchover_initiated".to_string(),
                BlueGreenPhase::Preparation
            )),
            Just((
                "SWITCHOVER_IN_PROGRESS".to_string(),
                BlueGreenPhase::Switchover
            )),
            Just((
                "switchover_in_progress".to_string(),
                BlueGreenPhase::Switchover
            )),
            Just((
                "SWITCHOVER_IN_POST_PROCESSING".to_string(),
                BlueGreenPhase::Post
            )),
            Just((
                "switchover_in_post_processing".to_string(),
                BlueGreenPhase::Post
            )),
            Just((
                "SWITCHOVER_COMPLETED".to_string(),
                BlueGreenPhase::Completed
            )),
            Just((
                "switchover_completed".to_string(),
                BlueGreenPhase::Completed
            )),
            Just(("NOT_CREATED".to_string(), BlueGreenPhase::NotCreated)),
            Just(("not_created".to_string(), BlueGreenPhase::NotCreated)),
            Just((
                "Switchover_In_Progress".to_string(),
                BlueGreenPhase::Switchover
            )),
            Just(("".to_string(), BlueGreenPhase::NotCreated)),
        ]
    }

    fn arb_role_string() -> impl Strategy<Value = (String, BlueGreenRole)> {
        prop_oneof![
            Just(("SOURCE".to_string(), BlueGreenRole::Source)),
            Just(("source".to_string(), BlueGreenRole::Source)),
            Just((
                "BLUE_GREEN_DEPLOYMENT_SOURCE".to_string(),
                BlueGreenRole::Source
            )),
            Just((
                "blue_green_deployment_source".to_string(),
                BlueGreenRole::Source
            )),
            Just(("TARGET".to_string(), BlueGreenRole::Target)),
            Just(("target".to_string(), BlueGreenRole::Target)),
            Just((
                "BLUE_GREEN_DEPLOYMENT_TARGET".to_string(),
                BlueGreenRole::Target
            )),
            Just((
                "blue_green_deployment_target".to_string(),
                BlueGreenRole::Target
            )),
            Just((
                "Blue_Green_Deployment_Target".to_string(),
                BlueGreenRole::Target
            )),
        ]
    }

    fn row(phase: &str, role: &str) -> StatusRowData {
        StatusRowData {
            version: "1.0".to_string(),
            endpoint: "instance-1.cluster-xyz.us-east-1.rds.amazonaws.com".to_string(),
            port: 5432,
            phase: phase.to_string(),
            role: role.to_string(),
        }
    }

    #[test]
    fn parse_accepts_any_casing() {
        let parsed = parse_status_row(row("Switchover_In_Progress", "Source")).unwrap();
        assert_eq!(parsed.phase, BlueGreenPhase::Switchover);
        assert_eq!(parsed.role, BlueGreenRole::Source);
    }

    #[test]
    fn parse_maps_empty_status_to_not_created() {
        let parsed = parse_status_row(row("", "SOURCE")).unwrap();
        assert_eq!(parsed.phase, BlueGreenPhase::NotCreated);
    }

    #[test]
    fn parse_rejects_unknown_status() {
        let err = parse_status_row(row("SWITCHOVER_FAILED", "SOURCE")).unwrap_err();
        assert!(err.contains("unknown blue/green status"));
        assert!(err.contains("SWITCHOVER_FAILED"));
    }

    #[test]
    fn parse_rejects_unknown_role() {
        let err = parse_status_row(row("AVAILABLE", "SOMETHING_ELSE")).unwrap_err();
        assert!(err.contains("unknown blue/green role"));
    }

    #[test]
    fn parse_status_rows_returns_every_row_when_all_are_valid() {
        let rows = vec![
            row("AVAILABLE", "BLUE_GREEN_DEPLOYMENT_SOURCE"),
            row("AVAILABLE", "BLUE_GREEN_DEPLOYMENT_TARGET"),
        ];

        let parsed = parse_status_rows(rows).unwrap();

        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].role, BlueGreenRole::Source);
        assert_eq!(parsed[1].role, BlueGreenRole::Target);
    }

    #[test]
    fn parse_status_rows_fails_whole_batch_when_one_row_is_bad() {
        let rows = vec![
            row("AVAILABLE", "SOURCE"),
            row("SWITCHOVER_FAILED", "SOURCE"),
            row("AVAILABLE", "TARGET"),
        ];

        let err = parse_status_rows(rows).unwrap_err();

        assert!(err.contains("SWITCHOVER_FAILED"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_parse_produces_correct_fields(
            endpoint in "[a-z0-9.-]{1,30}",
            port in 1u16..=65535u16,
            (phase_str, expected_phase) in arb_phase_string(),
            (role_str, expected_role) in arb_role_string(),
        ) {
            // Use known version "1.0" so the version assertion holds
            let row = StatusRowData {
                version: "1.0".to_string(),
                endpoint: endpoint.clone(),
                port,
                phase: phase_str,
                role: role_str,
            };

            let result = parse_status_row(row).unwrap();
            prop_assert_eq!(&result.version, "1.0");
            prop_assert_eq!(&result.endpoint, &endpoint);
            prop_assert_eq!(result.port, port);
            prop_assert_eq!(result.phase, expected_phase);
            prop_assert_eq!(result.role, expected_role);
        }

        #[test]
        fn prop_unknown_version_falls_back(
            version in "[a-z]{2,10}",
            endpoint in "[a-z0-9.-]{1,30}",
            port in 1u16..=65535u16,
            (role_str, expected_role) in arb_role_string(),
        ) {
            let row = StatusRowData {
                version: version.clone(),
                endpoint: endpoint.clone(),
                port,
                phase: "AVAILABLE".to_string(),
                role: role_str,
            };

            let result = parse_status_row(row).unwrap();
            // Unknown versions fall back to LATEST_KNOWN_VERSION
            if version != "1.0" {
                prop_assert_eq!(&result.version, "1.0");
            }
            prop_assert_eq!(result.role, expected_role);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_filter_keeps_only_matching_role(
            num_source in 0usize..5,
            num_target in 0usize..5,
        ) {
            let mut entries = Vec::new();
            for i in 0..num_source {
                entries.push(StatusInfo {
                    version: format!("v{i}"),
                    endpoint: format!("source-ep{i}"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Source,
                });
            }
            for i in 0..num_target {
                entries.push(StatusInfo {
                    version: format!("v{i}"),
                    endpoint: format!("target-ep{i}"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Target,
                });
            }

            let filtered_source = filter_by_role(&entries, BlueGreenRole::Source);
            let filtered_target = filter_by_role(&entries, BlueGreenRole::Target);

            prop_assert_eq!(filtered_source.len(), num_source);
            prop_assert_eq!(filtered_target.len(), num_target);

            for entry in &filtered_source {
                prop_assert_eq!(entry.role, BlueGreenRole::Source);
            }
            for entry in &filtered_target {
                prop_assert_eq!(entry.role, BlueGreenRole::Target);
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_all_non_empty_endpoints_tracked(
            num_entries in 1usize..8,
        ) {
            let entries: Vec<StatusInfo> = (0..num_entries)
                .map(|i| StatusInfo {
                    version: format!("v{i}"),
                    endpoint: format!("endpoint{i}.example.com"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Source,
                })
                .collect();

            let tracked = extract_hostnames_from_status(&entries);

            for entry in &entries {
                prop_assert!(tracked.contains(&entry.endpoint.to_lowercase()), "Endpoint {} should be tracked", entry.endpoint);
            }
            prop_assert_eq!(tracked.len(), num_entries);
        }

        #[test]
        fn prop_empty_endpoints_excluded(
            num_non_empty in 0usize..5,
            num_empty in 0usize..5,
        ) {
            let mut entries = Vec::new();
            for i in 0..num_non_empty {
                entries.push(StatusInfo {
                    version: format!("v{i}"),
                    endpoint: format!("host{i}.example.com"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Source,
                });
            }
            for i in 0..num_empty {
                entries.push(StatusInfo {
                    version: format!("v{i}"),
                    endpoint: String::new(),
                    port: 3306,
                    phase: BlueGreenPhase::Unknown,
                    role: BlueGreenRole::Target,
                });
            }

            let tracked = extract_hostnames_from_status(&entries);
            prop_assert_eq!(tracked.len(), num_non_empty);
            prop_assert!(!tracked.contains(""));
        }

        #[test]
        fn prop_old_instance_endpoints_excluded(
            num_normal in 1usize..5,
            num_old in 1usize..5,
        ) {
            let mut entries = Vec::new();
            for i in 0..num_normal {
                entries.push(StatusInfo {
                    version: "1.0".to_string(),
                    endpoint: format!("instance{i}.cluster.us-east-1.rds.amazonaws.com"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Source,
                });
            }
            for i in 0..num_old {
                entries.push(StatusInfo {
                    version: "1.0".to_string(),
                    endpoint: format!("instance{i}-old1.cluster.us-east-1.rds.amazonaws.com"),
                    port: 3306,
                    phase: BlueGreenPhase::Created,
                    role: BlueGreenRole::Source,
                });
            }

            let tracked = extract_hostnames_from_status(&entries);
            prop_assert_eq!(tracked.len(), num_normal);
            for i in 0..num_old {
                let old_ep = format!("instance{i}-old1.cluster.us-east-1.rds.amazonaws.com");
                prop_assert!(!tracked.contains(&old_ep), "Old instance {} should be excluded", old_ep);
            }
        }
    }
}
