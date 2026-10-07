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

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::time::Duration;

use super::traits::DnsResolver;

pub async fn resolve_endpoints(
    resolver: &dyn DnsResolver,
    hostnames: &HashSet<String>,
    per_host_timeout: Duration,
) -> HashMap<String, Option<IpAddr>> {
    let mut result = HashMap::with_capacity(hostnames.len());
    for hostname in hostnames {
        let resolved = tokio::time::timeout(per_host_timeout, resolver.resolve(hostname)).await;
        let ip = match resolved {
            Ok(Ok(addrs)) => addrs.into_iter().next(),
            Ok(Err(_)) => None,
            Err(_) => {
                log::debug!("DNS resolution timed out for {hostname}");
                None
            }
        };
        result.insert(hostname.clone(), ip);
    }
    result
}

pub fn establish_baseline_ip_map(
    existing_baseline: &HashMap<String, IpAddr>,
    current_map: &HashMap<String, Option<IpAddr>>,
    collecting: bool,
) -> Option<HashMap<String, IpAddr>> {
    let baseline: HashMap<String, IpAddr> = current_map
        .iter()
        .filter_map(|(host, ip)| ip.map(|addr| (host.clone(), addr)))
        .collect();

    if baseline.is_empty() {
        return None;
    }

    if collecting || existing_baseline.is_empty() {
        Some(baseline)
    } else {
        None
    }
}

/// Returns `(all_ip_changed, all_endpoints_removed)` for the hosts in `domain`.
///
/// `domain` is the frozen instance-endpoint set rather than every resolved endpoint.
/// Cluster-level DNS keeps resolving throughout a switchover — the name survives and
/// merely points elsewhere — and only the first address of a multi-address record is
/// kept, so including cluster endpoints would hold both answers false for as long as
/// any of them still resolves to its original first address. Both answers gate the
/// move out of the post-switchover phase.
///
/// Both answers are `false` for an empty domain, and for any host in `domain` missing
/// from either map: a host with no baseline address cannot be shown to have changed,
/// and one absent from the current map was never re-resolved.
pub fn detect_ip_changes(
    domain: &HashSet<String>,
    baseline: &HashMap<String, IpAddr>,
    current: &HashMap<String, Option<IpAddr>>,
) -> (bool, bool) {
    if domain.is_empty() {
        return (false, false);
    }

    let mut all_ip_changed = true;
    let mut all_endpoints_removed = true;

    for host in domain {
        let Some(baseline_ip) = baseline.get(host) else {
            return (false, false);
        };

        match current.get(host) {
            Some(Some(current_ip)) => {
                all_endpoints_removed = false;
                if current_ip == baseline_ip {
                    all_ip_changed = false;
                }
            }
            Some(None) => {
                all_ip_changed = false;
            }
            None => {
                all_ip_changed = false;
                all_endpoints_removed = false;
            }
        }
    }

    (all_ip_changed, all_endpoints_removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::net::Ipv4Addr;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_baseline_never_overwritten_once_established(
            num_hosts in 1usize..5,
            num_new_hosts in 1usize..5,
        ) {
            // Establish a baseline
            let existing_baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}.example.com"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // Generate new resolution results (different IPs)
            let current_map: HashMap<String, Option<IpAddr>> = (0..num_new_hosts)
                .map(|i| (format!("host{i}.example.com"), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, i as u8)))))
                .collect();

            // Should return None since baseline already exists and not collecting
            let result = establish_baseline_ip_map(&existing_baseline, &current_map, false);
            prop_assert!(result.is_none(), "Baseline should never be overwritten when not collecting");
        }

        #[test]
        fn prop_baseline_overwritten_when_collecting(
            num_hosts in 1usize..5,
            num_new_hosts in 1usize..5,
        ) {
            let existing_baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}.example.com"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            let current_map: HashMap<String, Option<IpAddr>> = (0..num_new_hosts)
                .map(|i| (format!("host{i}.example.com"), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, i as u8)))))
                .collect();

            let result = establish_baseline_ip_map(&existing_baseline, &current_map, true);
            prop_assert!(result.is_some(), "Baseline should be overwritten when collecting");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_all_ip_changed_when_all_different(
            num_hosts in 1usize..5,
        ) {
            let baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // All resolve to different IPs
            let current: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, i as u8)))))
                .collect();

            let domain: HashSet<String> = baseline.keys().cloned().collect();
            let (all_changed, _) = detect_ip_changes(&domain, &baseline, &current);
            prop_assert!(all_changed, "all_ip_changed should be true when all IPs differ");
        }

        #[test]
        fn prop_not_all_ip_changed_when_one_same(
            num_hosts in 2usize..6,
        ) {
            let baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // All different except first one stays the same
            let mut current: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, i as u8)))))
                .collect();
            // Keep host0 the same as baseline
            current.insert("host0".to_string(), Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0))));

            let domain: HashSet<String> = baseline.keys().cloned().collect();
            let (all_changed, _) = detect_ip_changes(&domain, &baseline, &current);
            prop_assert!(!all_changed, "all_ip_changed should be false when at least one IP is unchanged");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_all_endpoints_removed_when_all_none(
            num_hosts in 1usize..5,
        ) {
            let baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // All fail to resolve
            let current: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), None))
                .collect();

            let domain: HashSet<String> = baseline.keys().cloned().collect();
            let (_, all_removed) = detect_ip_changes(&domain, &baseline, &current);
            prop_assert!(all_removed, "all_endpoints_removed should be true when all resolve to None");
        }

        #[test]
        fn prop_not_all_removed_when_one_resolves(
            num_hosts in 2usize..6,
        ) {
            let baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // All None except one succeeds
            let mut current: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), None))
                .collect();
            current.insert("host0".to_string(), Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 0))));

            let domain: HashSet<String> = baseline.keys().cloned().collect();
            let (_, all_removed) = detect_ip_changes(&domain, &baseline, &current);
            prop_assert!(!all_removed, "all_endpoints_removed should be false when at least one resolves");
        }
    }

    // ─── Flag domain ────────────────────────────────────────────────────────

    const INSTANCE_1: &str = "inst-1.cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const INSTANCE_2: &str = "inst-2.cx422ywmsto6.us-east-2.rds.amazonaws.com";
    const CLUSTER_DNS: &str = "cl-pg.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com";

    fn ipv4(last: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    /// Both flags are decided from the instance endpoints alone. A cluster endpoint
    /// resolves throughout a switchover, so including it in the domain would hold both
    /// answers false for as long as it kept its original address. This fails if the
    /// domain is ever widened back to the whole baseline keyset.
    #[test]
    fn cluster_endpoints_outside_the_domain_do_not_decide_the_flags() {
        let domain: HashSet<String> = [INSTANCE_1, INSTANCE_2]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let baseline: HashMap<String, IpAddr> = [
            (INSTANCE_1.to_string(), ipv4(1)),
            (INSTANCE_2.to_string(), ipv4(2)),
            (CLUSTER_DNS.to_string(), ipv4(3)),
        ]
        .into_iter()
        .collect();

        // Every instance moved; the cluster endpoint did not.
        let current: HashMap<String, Option<IpAddr>> = [
            (INSTANCE_1.to_string(), Some(ipv4(101))),
            (INSTANCE_2.to_string(), Some(ipv4(102))),
            (CLUSTER_DNS.to_string(), Some(ipv4(3))),
        ]
        .into_iter()
        .collect();

        let (all_ip_changed, _) = detect_ip_changes(&domain, &baseline, &current);
        assert!(
            all_ip_changed,
            "an unchanged cluster endpoint must not hold all_ip_changed false"
        );
    }

    /// The removal flag is likewise instance-only: a cluster endpoint that still
    /// resolves must not mask that every instance endpoint has gone.
    #[test]
    fn a_resolving_cluster_endpoint_does_not_mask_removed_instances() {
        let domain: HashSet<String> = [INSTANCE_1, INSTANCE_2]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let baseline: HashMap<String, IpAddr> = [
            (INSTANCE_1.to_string(), ipv4(1)),
            (INSTANCE_2.to_string(), ipv4(2)),
            (CLUSTER_DNS.to_string(), ipv4(3)),
        ]
        .into_iter()
        .collect();

        let current: HashMap<String, Option<IpAddr>> = [
            (INSTANCE_1.to_string(), None),
            (INSTANCE_2.to_string(), None),
            (CLUSTER_DNS.to_string(), Some(ipv4(3))),
        ]
        .into_iter()
        .collect();

        let (_, all_removed) = detect_ip_changes(&domain, &baseline, &current);
        assert!(
            all_removed,
            "a resolving cluster endpoint must not hold all_endpoints_removed false"
        );
    }

    #[test]
    fn an_empty_domain_decides_neither_flag() {
        let baseline: HashMap<String, IpAddr> =
            [(INSTANCE_1.to_string(), ipv4(1))].into_iter().collect();
        let current: HashMap<String, Option<IpAddr>> = [(INSTANCE_1.to_string(), Some(ipv4(101)))]
            .into_iter()
            .collect();

        let (changed, removed) = detect_ip_changes(&HashSet::new(), &baseline, &current);
        assert!(!changed);
        assert!(!removed);
    }

    /// A domain host with no baseline address cannot be shown to have changed, so
    /// neither flag may be claimed on the strength of its peers.
    #[test]
    fn a_domain_host_missing_from_the_baseline_decides_neither_flag() {
        let domain: HashSet<String> = [INSTANCE_1, INSTANCE_2]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let baseline: HashMap<String, IpAddr> =
            [(INSTANCE_1.to_string(), ipv4(1))].into_iter().collect();

        let current: HashMap<String, Option<IpAddr>> = [
            (INSTANCE_1.to_string(), Some(ipv4(101))),
            (INSTANCE_2.to_string(), Some(ipv4(102))),
        ]
        .into_iter()
        .collect();

        let (changed, removed) = detect_ip_changes(&domain, &baseline, &current);
        assert!(!changed);
        assert!(!removed);
    }

    /// A domain host never re-resolved leaves both answers unclaimed.
    #[test]
    fn a_domain_host_missing_from_the_current_map_decides_neither_flag() {
        let domain: HashSet<String> = [INSTANCE_1, INSTANCE_2]
            .iter()
            .map(|s| s.to_string())
            .collect();

        let baseline: HashMap<String, IpAddr> = [
            (INSTANCE_1.to_string(), ipv4(1)),
            (INSTANCE_2.to_string(), ipv4(2)),
        ]
        .into_iter()
        .collect();

        let current: HashMap<String, Option<IpAddr>> = [(INSTANCE_1.to_string(), Some(ipv4(101)))]
            .into_iter()
            .collect();

        let (changed, removed) = detect_ip_changes(&domain, &baseline, &current);
        assert!(!changed);
        assert!(!removed);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_baseline_preserved_on_transient_errors(
            num_hosts in 1usize..5,
        ) {
            let baseline: HashMap<String, IpAddr> = (0..num_hosts)
                .map(|i| (format!("host{i}"), IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))))
                .collect();

            // All transient errors (None values)
            let current_map: HashMap<String, Option<IpAddr>> = (0..num_hosts)
                .map(|i| (format!("host{i}"), None))
                .collect();

            // establish_baseline_ip_map should return None since all current are None
            let result = establish_baseline_ip_map(&baseline, &current_map, false);
            prop_assert!(result.is_none(), "Baseline should not be modified on DNS errors");

            let result_collecting = establish_baseline_ip_map(&baseline, &current_map, true);
            prop_assert!(result_collecting.is_none(), "Baseline should not be modified on DNS errors even when collecting");
        }
    }

    use super::super::traits::DnsResolver;
    use async_trait::async_trait;

    struct MultiIpResolver {
        ips: Vec<IpAddr>,
    }

    #[async_trait]
    impl DnsResolver for MultiIpResolver {
        async fn resolve(
            &self,
            _host: &str,
        ) -> Result<Vec<IpAddr>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(self.ips.clone())
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_first_ip_selected_from_multiple(
            a in 1u8..255u8,
            b in 1u8..255u8,
            c in 1u8..255u8,
        ) {
            let ips = vec![
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, a)),
                IpAddr::V4(Ipv4Addr::new(192, 168, b, c)),
            ];
            let expected_first = ips[0];
            let resolver = MultiIpResolver { ips };

            let hostnames: HashSet<String> = ["test-host.example.com".to_string()].into_iter().collect();

            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let result = rt.block_on(resolve_endpoints(
                &resolver,
                &hostnames,
                Duration::from_secs(1),
            ));

            let resolved = result.get("test-host.example.com").unwrap();
            prop_assert_eq!(*resolved, Some(expected_first));
        }
    }
}
