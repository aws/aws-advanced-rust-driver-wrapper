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

//! RDS URL utilities for classifying and parsing Amazon RDS endpoint hostnames.
//!
//! This module provides regex-based classification and metadata extraction for RDS
//! endpoint hostnames. It determines the type of RDS endpoint (writer cluster, reader
//! cluster, proxy, instance, etc.) and extracts metadata such as cluster IDs, instance
//! IDs, and AWS regions from hostnames.
//!
//! This is a foundational utility depended on by the host list provider, failover logic,
//! IAM plugin, and other core components.

use crate::host_info::HostRole;
use dashmap::DashMap;
use parking_lot::RwLock;
use regex::Regex;
use std::collections::HashSet;
use std::sync::LazyLock;

// ---------------------------------------------------------------------------
// Regex patterns — compiled once on first use via LazyLock<Regex>.
// ---------------------------------------------------------------------------

/// Matches IPv4 addresses (four dot-separated octets 0-255).
static IP_V4: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(([1-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\.){1}(([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\.){2}([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$"
    ).unwrap()
});

/// Matches full IPv6 addresses (8 colon-separated hex groups).
static IP_V6: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9a-fA-F]{1,4}(:[0-9a-fA-F]{1,4}){7}$").unwrap());

/// Matches compressed IPv6 addresses (with `::` notation).
static IP_V6_COMPRESSED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(([0-9A-Fa-f]{1,4}(:[0-9A-Fa-f]{1,4}){0,5})?)::((([0-9A-Fa-f]{1,4}(:[0-9A-Fa-f]{1,4}){0,5})?))$").unwrap()
});

/// Matches standard RDS endpoints (commercial regions).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static AURORA_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?(?P<domain>[a-zA-Z0-9]+\.(?P<region>[a-zA-Z0-9\-]+)\.(rds|rds-fips)\.amazonaws\.(com|au|eu|uk)\.?)$"
    ).unwrap()
});

static AURORA_CLUSTER_GROUP_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>rw-|ro-)(?P<domain>[a-zA-Z0-9]+\.db-cluster-group\.(?P<region>[a-zA-Z0-9\-]+)\.(rds|rds-fips)\.amazonaws\.(com|au|eu|uk)\.?)$"
    ).unwrap()
});

static AURORA_DATA_GROUP_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>ro-)?(?P<domain>[a-zA-Z0-9]+\.data-group\.(?P<region>[a-zA-Z0-9\-]+)\.(rds|rds-fips)\.amazonaws\.(com|au|eu|uk)\.?)$"
    ).unwrap()
});

/// Matches China region RDS endpoints.
/// Named groups: `instance`, `dns`, `domain`, `region`.
static AURORA_CHINA_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?(?P<domain>[a-zA-Z0-9]+\.(rds|rds-fips)\.(?P<region>[a-zA-Z0-9\-]+)\.amazonaws\.com\.cn\.?)$"
    ).unwrap()
});

/// Matches legacy China format RDS endpoints (region after rds).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static AURORA_OLD_CHINA_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?(?P<domain>[a-zA-Z0-9]+\.(?P<region>[a-zA-Z0-9\-]+)\.(rds|rds-fips)\.amazonaws\.com\.cn\.?)$"
    ).unwrap()
});

/// Matches GovCloud RDS endpoints (amazonaws.com, c2s.ic.gov, sc2s.sgov.gov).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static AURORA_GOV_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?(?P<domain>[a-zA-Z0-9]+\.(rds|rds-fips)\.(?P<region>[a-zA-Z0-9\-]+)\.(amazonaws\.com\.?|c2s\.ic\.gov\.?|sc2s\.sgov\.gov\.?))$"
    ).unwrap()
});

/// Matches custom RDS Proxy endpoints (standard regions).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static RDS_PROXY_ENDPOINT_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.endpoint\.(?P<dns>proxy-)?(?P<domain>[a-zA-Z0-9]+\.(?P<region>[a-zA-Z0-9\-]+)\.rds\.amazonaws\.com\.?)$"
    ).unwrap()
});

/// Matches custom RDS Proxy endpoints (China regions).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static RDS_PROXY_ENDPOINT_CHINA_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.endpoint\.(?P<dns>proxy-)+(?P<domain>[a-zA-Z0-9]+\.rds\.(?P<region>[a-zA-Z0-9\-]+)\.amazonaws\.com\.cn\.?)$"
    ).unwrap()
});

/// Matches custom RDS Proxy endpoints (old China format).
/// Named groups: `instance`, `dns`, `domain`, `region`.
static RDS_PROXY_ENDPOINT_OLD_CHINA_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.endpoint\.(?P<dns>proxy-)?(?P<domain>[a-zA-Z0-9]+\.(?P<region>[a-zA-Z0-9\-]+)\.rds\.amazonaws\.com\.cn\.?)$"
    ).unwrap()
});

/// Matches Aurora Global Database writer cluster endpoints.
/// Example: global-cluster-test-name.global-XYZ.global.rds.amazonaws.com
/// Named groups: `instance`, `dns`, `domain`.
/// Note: No `region` group — global endpoints don't contain a region.
static AURORA_GLOBAL_WRITER_DNS_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.(?P<dns>global-)?(?P<domain>[a-zA-Z0-9]+\.global\.rds\.amazonaws\.com\.?)$"
    ).unwrap()
});

/// Matches ELB endpoints for region extraction fallback.
/// Named groups: `instance`, `region`.
static ELB_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<instance>.+)\.elb\.((?P<region>[a-zA-Z0-9\-]+)\.amazonaws\.(com|au|eu|uk)\.?)$",
    )
    .unwrap()
});

/// Type alias for the host preparation function.
type PrepareHostFn = dyn Fn(&str) -> Option<String> + Send + Sync;

/// Optional host transformation applied before any classification.
static PREPARE_HOST_FUNC: LazyLock<RwLock<Option<Box<PrepareHostFn>>>> =
    LazyLock::new(|| RwLock::new(None));

/// Cache mapping host -> dns_group string for repeated lookups.
static DNS_PATTERN_CACHE: LazyLock<DashMap<String, Option<String>>> = LazyLock::new(DashMap::new);

/// Classification of an RDS endpoint hostname.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RdsUrlType {
    /// The host is an IP address (IPv4 or IPv6).
    IpAddress,
    /// The host is an RDS Aurora writer cluster endpoint.
    RdsWriterCluster,
    /// The host is an RDS Aurora reader cluster endpoint.
    RdsReaderCluster,
    /// The host is an RDS Aurora custom cluster endpoint.
    RdsCustomCluster,
    /// The host is an RDS Proxy endpoint.
    RdsProxy,
    /// The host is a custom RDS Proxy endpoint.
    RdsProxyEndpoint,
    /// The host is an RDS instance endpoint.
    RdsInstance,
    /// The host is an Aurora Limitless Database shard group endpoint.
    RdsAuroraLimitlessDbShardGroup,
    /// The host is an Aurora Global Database writer cluster endpoint.
    RdsGlobalWriterCluster,
    /// The host is an RDS cluster group writer endpoint (`rw-` under `db-cluster-group`).
    RdsClusterGroupWriter,
    /// The host is an RDS cluster group reader endpoint (`ro-` under `db-cluster-group`).
    RdsClusterGroupReader,
    /// The host is an RDS data group writer endpoint (no prefix under `data-group`).
    RdsDataGroupWriter,
    /// The host is an RDS data group reader endpoint (`ro-` under `data-group`).
    RdsDataGroupReader,
    /// The host does not match any known RDS endpoint pattern.
    Other,
}

impl RdsUrlType {
    /// Returns true for all RDS endpoint types (excludes `IpAddress` and `Other`).
    pub fn is_rds(&self) -> bool {
        !matches!(self, RdsUrlType::IpAddress | RdsUrlType::Other)
    }

    /// Returns true for cluster endpoint types (Writer, Reader, Custom, Global Writer).
    pub fn is_rds_cluster(&self) -> bool {
        matches!(
            self,
            RdsUrlType::RdsWriterCluster
                | RdsUrlType::RdsReaderCluster
                | RdsUrlType::RdsCustomCluster
                | RdsUrlType::RdsGlobalWriterCluster
        )
    }

    /// Returns true for types that contain a region in the hostname.
    /// Note: Global writer cluster endpoints do NOT contain a region.
    pub fn has_region(&self) -> bool {
        self.is_rds() && !matches!(self, RdsUrlType::RdsGlobalWriterCluster)
    }
}

// ---------------------------------------------------------------------------
// Public free functions — classification, extraction, and query methods.
// ---------------------------------------------------------------------------

/// Strips the port suffix from a `host:port` string.
/// Returns the input unchanged if no port is present or input is empty.
pub fn remove_port(host_and_port: &str) -> &str {
    if host_and_port.is_empty() {
        return host_and_port;
    }
    match host_and_port.find(':') {
        Some(index) => &host_and_port[..index],
        None => host_and_port,
    }
}

/// Applies the prepare_host_func (if set), strips brackets from IPv6 literals,
/// and removes port suffix. Returns the normalized host string.
fn prepare_host(host: &str) -> String {
    let mut prepared = host.to_string();

    // Apply prepare_host_func if registered
    let func = PREPARE_HOST_FUNC.read();
    if let Some(ref f) = *func
        && let Some(result) = f(&prepared)
        && !result.is_empty()
    {
        prepared = result;
    }

    // Strip IPv6 brackets — if brackets are present, the content is an IPv6 literal
    // and colons inside are NOT port separators.
    if prepared.starts_with('[') {
        // Handle [ipv6]:port or [ipv6] format
        if let Some(bracket_end) = prepared.find(']') {
            prepared = prepared[1..bracket_end].to_string();
        }
    } else {
        // Only remove port for non-IPv6 addresses.
        // An IPv6 address contains multiple colons; a host:port has exactly one.
        let colon_count = prepared.chars().filter(|&c| c == ':').count();
        if colon_count == 1
            && let Some(index) = prepared.find(':')
        {
            prepared.truncate(index);
        }
    }

    prepared
}

/// Returns the dns-group prefix for a host (e.g., "cluster-", "proxy-", "global-", "shardgrp-").
/// Returns None if the host doesn't match any RDS DNS pattern or has no dns-group.
/// Results are cached in dns_pattern_cache.
fn get_dns_group(host: &str) -> Option<String> {
    if host.is_empty() {
        return None;
    }

    // Check cache first
    if let Some(cached) = DNS_PATTERN_CACHE.get(host) {
        return cached.value().clone();
    }

    // Try each DNS pattern in order (including global writer pattern)
    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_CLUSTER_GROUP_DNS_PATTERN,
        &AURORA_DATA_GROUP_DNS_PATTERN,
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
        &AURORA_GLOBAL_WRITER_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(host) {
            let dns_group = captures.name("dns").map(|m| m.as_str().to_string());
            DNS_PATTERN_CACHE.insert(host.to_string(), dns_group.clone());
            return dns_group;
        }
    }

    // No match
    DNS_PATTERN_CACHE.insert(host.to_string(), None);
    None
}

/// Classifies a host string into an RDS endpoint type.
///
/// Applies the prepare_host_func (if set), strips port suffixes, and matches
/// against all known RDS endpoint patterns.
pub fn identify_rds_type(host: &str) -> RdsUrlType {
    if host.is_empty() || host.trim().is_empty() {
        return RdsUrlType::Other;
    }

    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return RdsUrlType::Other;
    }

    // Check IP addresses first
    if IP_V4.is_match(&prepared)
        || IP_V6.is_match(&prepared)
        || IP_V6_COMPRESSED.is_match(&prepared)
    {
        return RdsUrlType::IpAddress;
    }

    // Check proxy endpoint patterns (before general DNS patterns since they have .endpoint. in them)
    let proxy_endpoint_patterns: &[&LazyLock<Regex>] = &[
        &RDS_PROXY_ENDPOINT_PATTERN,
        &RDS_PROXY_ENDPOINT_CHINA_PATTERN,
        &RDS_PROXY_ENDPOINT_OLD_CHINA_PATTERN,
    ];
    for pattern in proxy_endpoint_patterns {
        if let Some(captures) = pattern.captures(&prepared)
            && captures.name("dns").is_some()
            && captures.name("instance").is_some()
        {
            return RdsUrlType::RdsProxyEndpoint;
        }
    }

    if let Some(captures) = AURORA_DATA_GROUP_DNS_PATTERN.captures(&prepared) {
        return if captures.name("dns").is_some() {
            RdsUrlType::RdsDataGroupReader
        } else {
            RdsUrlType::RdsDataGroupWriter
        };
    }

    // Use get_dns_group for classification
    match get_dns_group(&prepared) {
        Some(ref dns) if dns.eq_ignore_ascii_case("global-") => RdsUrlType::RdsGlobalWriterCluster,
        Some(ref dns) if dns.eq_ignore_ascii_case("cluster-") => RdsUrlType::RdsWriterCluster,
        Some(ref dns) if dns.eq_ignore_ascii_case("cluster-ro-") => RdsUrlType::RdsReaderCluster,
        Some(ref dns) if dns.starts_with("cluster-custom-") => RdsUrlType::RdsCustomCluster,
        Some(ref dns) if dns.eq_ignore_ascii_case("shardgrp-") => {
            RdsUrlType::RdsAuroraLimitlessDbShardGroup
        }
        Some(ref dns) if dns.starts_with("proxy-") => RdsUrlType::RdsProxy,
        Some(ref dns) if dns.eq_ignore_ascii_case("rw-") => RdsUrlType::RdsClusterGroupWriter,
        Some(ref dns) if dns.eq_ignore_ascii_case("ro-") => RdsUrlType::RdsClusterGroupReader,
        Some(_) => RdsUrlType::Other,
        None => {
            // Check if it matches any RDS DNS pattern (instance endpoint has no dns-group)
            let patterns: &[&LazyLock<Regex>] = &[
                &AURORA_DNS_PATTERN,
                &AURORA_CHINA_DNS_PATTERN,
                &AURORA_OLD_CHINA_DNS_PATTERN,
                &AURORA_GOV_DNS_PATTERN,
            ];
            for pattern in patterns {
                if pattern.is_match(&prepared) {
                    return RdsUrlType::RdsInstance;
                }
            }
            RdsUrlType::Other
        }
    }
}

/// The role a host carries based on its endpoint type alone, before any topology is known.
///
/// Only a reader cluster endpoint is known to front a reader; every other endpoint type is
/// assumed to be a writer until the topology or a role query says otherwise.
pub fn default_role_for_endpoint(host: &str) -> HostRole {
    if identify_rds_type(host) == RdsUrlType::RdsReaderCluster {
        HostRole::Reader
    } else {
        HostRole::Writer
    }
}

// --- Extraction methods ---

/// Derives the instance host DNS pattern from any RDS endpoint.
/// Returns "?." + domain_group if the host matches an RDS pattern, or "?" otherwise.
///
/// Cluster group and data group endpoints also return "?": they do not front a
/// cluster topology, so there are no instance hosts to build from their domain.
pub fn get_rds_instance_host_pattern(host: &str) -> String {
    if host.is_empty() {
        return "?".to_string();
    }
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return "?".to_string();
    }

    if AURORA_CLUSTER_GROUP_DNS_PATTERN.is_match(&prepared) || is_data_group_dns(&prepared) {
        return "?".to_string();
    }

    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(&prepared)
            && let Some(domain) = captures.name("domain")
        {
            return format!("?.{}", domain.as_str());
        }
    }

    "?".to_string()
}

/// Extracts the cluster identifier from an RDS hostname.
/// Returns Some(id) for hosts with a dns-group prefix, None otherwise.
pub fn get_rds_cluster_id(host: &str) -> Option<String> {
    if host.is_empty() {
        return None;
    }
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return None;
    }

    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_CLUSTER_GROUP_DNS_PATTERN,
        &AURORA_DATA_GROUP_DNS_PATTERN,
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
        // The global endpoint names the global cluster, which is the only identifier its
        // members share. Listed last so a regional endpoint is still read regionally.
        &AURORA_GLOBAL_WRITER_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(&prepared) {
            // Only return cluster ID if there IS a dns-group prefix
            if captures.name("dns").is_some() || is_data_group_dns(&prepared) {
                // A host pattern such as `?.XYZ.data-group...` names no cluster. Its
                // placeholder would otherwise become an id every such cluster shares.
                return captures
                    .name("instance")
                    .map(|m| m.as_str())
                    .filter(|id| *id != "?")
                    .map(str::to_string);
            }
        }
    }

    None
}

/// Extracts the instance identifier from an RDS instance endpoint.
/// Returns Some(id) only for plain instance endpoints (no dns-group prefix).
pub fn get_rds_instance_id(host: &str) -> Option<String> {
    if host.is_empty() {
        return None;
    }
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return None;
    }

    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_CLUSTER_GROUP_DNS_PATTERN,
        &AURORA_DATA_GROUP_DNS_PATTERN,
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(&prepared) {
            // Only return instance ID if there is NO dns-group prefix
            if captures.name("dns").is_none() && !is_data_group_dns(&prepared) {
                return captures.name("instance").map(|m| m.as_str().to_string());
            }
        }
    }

    None
}

/// Extracts the AWS region from an RDS or ELB hostname.
/// Returns None for IP addresses and unrecognized formats.
pub fn get_rds_region(host: &str) -> Option<String> {
    if host.is_empty() {
        return None;
    }
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return None;
    }

    // Try RDS DNS patterns first
    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_CLUSTER_GROUP_DNS_PATTERN,
        &AURORA_DATA_GROUP_DNS_PATTERN,
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(&prepared)
            && let Some(region) = captures.name("region")
        {
            return Some(region.as_str().to_string());
        }
    }

    // Fallback: try ELB pattern
    if let Some(captures) = ELB_PATTERN.captures(&prepared)
        && let Some(region) = captures.name("region")
    {
        return Some(region.as_str().to_string());
    }

    None
}

/// AWS regions that can host an RDS or Aurora endpoint.
///
/// An allow-list is the only way to catch a misspelled region: the AWS SDKs accept
/// any string as a region name, so a typo would otherwise be reported as a region
/// that simply never matches anything.
///
/// Add new regions here as AWS launches them. A region missing from this list is
/// rejected by [`is_valid_region`], so an out-of-date list shows up as a
/// configuration error naming the region, not as silently wrong routing.
const KNOWN_REGIONS: &[&str] = &[
    "af-south-1",
    "ap-east-1",
    "ap-east-2",
    "ap-northeast-1",
    "ap-northeast-2",
    "ap-northeast-3",
    "ap-south-1",
    "ap-south-2",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-southeast-3",
    "ap-southeast-4",
    "ap-southeast-5",
    "ap-southeast-6",
    "ap-southeast-7",
    "ca-central-1",
    "ca-west-1",
    "cn-north-1",
    "cn-northwest-1",
    "eu-central-1",
    "eu-central-2",
    "eu-isoe-west-1",
    "eu-north-1",
    "eu-south-1",
    "eu-south-2",
    "eu-west-1",
    "eu-west-2",
    "eu-west-3",
    "eusc-de-east-1",
    "il-central-1",
    "me-central-1",
    "me-south-1",
    "mx-central-1",
    "sa-east-1",
    "us-east-1",
    "us-east-2",
    "us-gov-east-1",
    "us-gov-west-1",
    "us-iso-east-1",
    "us-iso-west-1",
    "us-isob-east-1",
    "us-isob-west-1",
    "us-isof-east-1",
    "us-isof-south-1",
    "us-west-1",
    "us-west-2",
];

/// Whether `region` names a real AWS region, case-insensitively.
///
/// False for an empty value and for typos such as `us-esat-1`. Use when a region
/// comes from user configuration, where a misspelling would otherwise be taken at
/// face value and match no host.
pub fn is_valid_region(region: &str) -> bool {
    let region = region.trim();
    !region.is_empty()
        && KNOWN_REGIONS
            .iter()
            .any(|known| known.eq_ignore_ascii_case(region))
}

/// Parses a comma-separated region list into a set of lowercased region names.
/// Returns `None` when the value is absent or names no region, which
/// callers read as "no restriction" rather than "no region is reachable".
pub fn parse_accessible_regions(value: Option<&str>) -> Option<HashSet<String>> {
    let regions: HashSet<String> = value?
        .split(',')
        .map(str::trim)
        .filter(|region| !region.is_empty())
        .map(str::to_lowercase)
        .collect();

    (!regions.is_empty()).then_some(regions)
}

/// Whether `host` is known to be in one of `accessible_regions`. `None` means no restriction.
///
/// An unreadable region counts as inaccessible. Use where a wrong "yes" only costs a
/// connection attempt; [`is_region_known_inaccessible`] is the lenient counterpart.
pub fn is_region_accessible(host: &str, accessible_regions: Option<&HashSet<String>>) -> bool {
    let Some(regions) = accessible_regions else {
        return true;
    };

    get_rds_region(host).is_some_and(|region| regions.contains(&region.to_lowercase()))
}

/// Whether `host` is known to be outside `accessible_regions`. `None` means no restriction.
///
/// Not the negation of [`is_region_accessible`]: an unreadable region counts as "cannot
/// tell", so a region-less global endpoint is never dropped.
pub fn is_region_known_inaccessible(
    host: &str,
    accessible_regions: Option<&HashSet<String>>,
) -> bool {
    let Some(regions) = accessible_regions else {
        return false;
    };

    get_rds_region(host).is_some_and(|region| !regions.contains(&region.to_lowercase()))
}

// --- Convenience boolean methods ---

pub fn is_writer_cluster_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-"))
}

pub fn is_reader_cluster_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-ro-"))
}

pub fn is_rds_cluster_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-") || dns.eq_ignore_ascii_case("cluster-ro-"))
}

pub fn is_rds_custom_cluster_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.starts_with("cluster-custom-"))
}

pub fn is_rds_proxy_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.starts_with("proxy-"))
}

pub fn is_rds_proxy_endpoint_dns(host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    let prepared = prepare_host(host);
    let proxy_endpoint_patterns: &[&LazyLock<Regex>] = &[
        &RDS_PROXY_ENDPOINT_PATTERN,
        &RDS_PROXY_ENDPOINT_CHINA_PATTERN,
        &RDS_PROXY_ENDPOINT_OLD_CHINA_PATTERN,
    ];
    for pattern in proxy_endpoint_patterns {
        if let Some(captures) = pattern.captures(&prepared)
            && captures.name("dns").is_some()
            && captures.name("instance").is_some()
        {
            return true;
        }
    }
    false
}

pub fn is_rds_instance(host: &str) -> bool {
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return false;
    }
    // An instance endpoint is RDS DNS that carries no cluster or proxy DNS group.
    get_dns_group(&prepared).is_none()
        && is_rds_dns_internal(&prepared)
        && !is_data_group_dns(&prepared)
}

pub fn is_rds_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    if prepared.is_empty() {
        return false;
    }
    is_rds_dns_internal(&prepared)
}

/// Internal helper that checks if a prepared host matches any RDS DNS pattern,
/// populating the dns_pattern_cache as a side effect.
fn is_rds_dns_internal(prepared: &str) -> bool {
    if prepared.is_empty() {
        return false;
    }

    let patterns: &[&LazyLock<Regex>] = &[
        &AURORA_CLUSTER_GROUP_DNS_PATTERN,
        &AURORA_DATA_GROUP_DNS_PATTERN,
        &AURORA_DNS_PATTERN,
        &AURORA_CHINA_DNS_PATTERN,
        &AURORA_OLD_CHINA_DNS_PATTERN,
        &AURORA_GOV_DNS_PATTERN,
        &AURORA_GLOBAL_WRITER_DNS_PATTERN,
    ];

    for pattern in patterns {
        if let Some(captures) = pattern.captures(prepared) {
            // Cache the dns group as a side effect
            let dns_group = captures.name("dns").map(|m| m.as_str().to_string());
            DNS_PATTERN_CACHE.insert(prepared.to_string(), dns_group);
            return true;
        }
    }
    false
}

pub fn is_limitless_db_shard_group_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("shardgrp-"))
}

pub fn is_global_db_writer_cluster_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("global-"))
}

pub fn is_cluster_group_writer_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("rw-"))
}

pub fn is_cluster_group_reader_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    !is_data_group_dns(&prepared)
        && matches!(get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("ro-"))
}

fn is_data_group_dns(prepared: &str) -> bool {
    AURORA_DATA_GROUP_DNS_PATTERN.is_match(prepared)
}

pub fn is_data_group_writer_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    AURORA_DATA_GROUP_DNS_PATTERN
        .captures(&prepared)
        .is_some_and(|captures| captures.name("dns").is_none())
}

pub fn is_data_group_reader_dns(host: &str) -> bool {
    let prepared = prepare_host(host);
    AURORA_DATA_GROUP_DNS_PATTERN
        .captures(&prepared)
        .is_some_and(|captures| captures.name("dns").is_some())
}

/// Returns true if `host` is a literal IP address rather than a hostname.
///
/// The whole string is tried first, so a bare IPv6 literal is recognised, then again
/// with a trailing `:port` stripped. A bracketed form (`[::1]`, `[::1]:5432`) returns
/// false, because [`remove_port`] splits on the first colon; substitution targets come
/// from DNS resolution and are always bare addresses, so that form does not arise here.
pub fn is_ip(host: &str) -> bool {
    host.parse::<std::net::IpAddr>().is_ok()
        || remove_port(host).parse::<std::net::IpAddr>().is_ok()
}

// --- Utility and comparison methods ---

/// Returns true if the pattern contains at least one `?` character.
pub fn is_dns_pattern_valid(pattern: &str) -> bool {
    pattern.contains('?')
}

/// Whether `pattern` carries no domain — what [`get_rds_instance_host_pattern`] returns
/// when the host matches no RDS endpoint shape.
pub fn is_bare_instance_pattern(pattern: &str) -> bool {
    pattern == "?"
}

/// Returns true if both hosts are in the same AWS region (case-insensitive).
/// Returns false if either host has no extractable region.
pub fn is_same_region(host1: &str, host2: &str) -> bool {
    if host1.is_empty() || host2.is_empty() {
        return false;
    }
    match (get_rds_region(host1), get_rds_region(host2)) {
        (Some(r1), Some(r2)) => r1.eq_ignore_ascii_case(&r2),
        _ => false,
    }
}

// --- Cache management and prepare host hook ---

/// Clears all internal caches.
pub fn clear_cache() {
    DNS_PATTERN_CACHE.clear();
}

/// Registers a host transformation function applied before any classification.
pub fn set_prepare_host_func(func: impl Fn(&str) -> Option<String> + Send + Sync + 'static) {
    let mut lock = PREPARE_HOST_FUNC.write();
    *lock = Some(Box::new(func));
}

/// Removes the registered host transformation function.
pub fn reset_prepare_host_func() {
    let mut lock = PREPARE_HOST_FUNC.write();
    *lock = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;

    #[rstest]
    #[case::empty("", "")]
    #[case::no_port("host", "host")]
    #[case::with_port("host:5432", "host")]
    #[case::rds_with_port(
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:3306",
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com"
    )]
    fn test_remove_port(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(remove_port(input), expected);
    }

    #[rstest]
    #[case::reader_cluster(
        "my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com",
        HostRole::Reader
    )]
    #[case::writer_cluster(
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com",
        HostRole::Writer
    )]
    #[case::custom_cluster(
        "my-cluster.cluster-custom-abc123.us-east-1.rds.amazonaws.com",
        HostRole::Writer
    )]
    #[case::instance("instance-1.abc123.us-east-1.rds.amazonaws.com", HostRole::Writer)]
    #[case::plain_host("localhost", HostRole::Writer)]
    fn test_default_role_for_endpoint(#[case] host: &str, #[case] expected: HostRole) {
        assert_eq!(default_role_for_endpoint(host), expected);
    }

    #[rstest]
    #[case::ipv4("10.0.0.1", true)]
    #[case::ipv4_with_port("10.0.0.1:5432", true)]
    #[case::ipv6_loopback("::1", true)]
    #[case::ipv6_full("2001:0db8:85a3:0000:0000:8a2e:0370:7334", true)]
    #[case::hostname("db.example.com", false)]
    #[case::hostname_with_port("db.example.com:5432", false)]
    #[case::empty("", false)]
    #[case::rds_endpoint("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com", false)]
    // The bracketed form is not recognised. Documented on `is_ip`: substitution
    // targets arrive as bare addresses from DNS resolution.
    #[case::ipv6_bracketed("[::1]", false)]
    fn test_is_ip(#[case] host: &str, #[case] expected: bool) {
        assert_eq!(is_ip(host), expected);
    }

    #[rstest]
    // Empty / whitespace
    #[case::empty("", RdsUrlType::Other)]
    #[case::whitespace("   ", RdsUrlType::Other)]
    // IPv4
    #[case::ipv4_private("192.168.1.1", RdsUrlType::IpAddress)]
    #[case::ipv4_10("10.0.0.1", RdsUrlType::IpAddress)]
    #[case::ipv4_broadcast("255.255.255.255", RdsUrlType::IpAddress)]
    #[case::ipv4_with_port("192.168.1.1:3306", RdsUrlType::IpAddress)]
    // IPv6
    #[case::ipv6_full("2001:0db8:85a3:0000:0000:8a2e:0370:7334", RdsUrlType::IpAddress)]
    #[case::ipv6_loopback("::1", RdsUrlType::IpAddress)]
    #[case::ipv6_bracketed("[::1]", RdsUrlType::IpAddress)]
    // Writer cluster
    #[case::writer_standard(
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_china(
        "my-cluster.cluster-abc123.rds.cn-north-1.amazonaws.com.cn",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_old_china(
        "my-cluster.cluster-abc123.cn-north-1.rds.amazonaws.com.cn",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_govcloud(
        "my-cluster.cluster-abc123.rds.us-gov-west-1.amazonaws.com",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_with_port(
        "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:5432",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_fips(
        "my-cluster.cluster-abc123.us-east-1.rds-fips.amazonaws.com",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_real(
        "test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsWriterCluster
    )]
    #[case::writer_china_real(
        "test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        RdsUrlType::RdsWriterCluster
    )]
    // Reader cluster
    #[case::reader_standard(
        "my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsReaderCluster
    )]
    #[case::reader_china(
        "my-cluster.cluster-ro-abc123.rds.cn-north-1.amazonaws.com.cn",
        RdsUrlType::RdsReaderCluster
    )]
    #[case::reader_real(
        "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsReaderCluster
    )]
    #[case::reader_china_real(
        "test-postgres.cluster-ro-123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        RdsUrlType::RdsReaderCluster
    )]
    // Custom cluster
    #[case::custom(
        "my-alias.cluster-custom-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsCustomCluster
    )]
    #[case::custom_real(
        "test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsCustomCluster
    )]
    // Proxy
    #[case::proxy(
        "my-proxy.proxy-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsProxy
    )]
    #[case::proxy_real(
        "test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsProxy
    )]
    // Proxy endpoint
    #[case::proxy_ep(
        "my-endpoint.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsProxyEndpoint
    )]
    #[case::proxy_ep_real(
        "test-custom-endpoint-name.endpoint.proxy-123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsProxyEndpoint
    )]
    // Instance
    #[case::instance(
        "my-instance.abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsInstance
    )]
    #[case::instance_real(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsInstance
    )]
    #[case::instance_china_real(
        "test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        RdsUrlType::RdsInstance
    )]
    // Limitless shard group
    #[case::shard_group(
        "my-cluster.shardgrp-abc123.us-east-1.rds.amazonaws.com",
        RdsUrlType::RdsAuroraLimitlessDbShardGroup
    )]
    #[case::cluster_group_writer(
        "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsClusterGroupWriter
    )]
    #[case::cluster_group_reader(
        "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsClusterGroupReader
    )]
    #[case::cluster_group_writer_upper(
        "GROUP-TEST-NAME.RW-XYZ.DB-CLUSTER-GROUP.US-EAST-2.RDS.AMAZONAWS.COM",
        RdsUrlType::RdsClusterGroupWriter
    )]
    #[case::data_group_writer(
        "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsDataGroupWriter
    )]
    #[case::data_group_reader(
        "database-test-name.ro-XYZ.data-group.us-east-2.rds.amazonaws.com",
        RdsUrlType::RdsDataGroupReader
    )]
    #[case::data_group_writer_upper(
        "DATABASE-TEST-NAME.XYZ.DATA-GROUP.US-EAST-2.RDS.AMAZONAWS.COM",
        RdsUrlType::RdsDataGroupWriter
    )]
    #[case::data_group_reader_upper(
        "DATABASE-TEST-NAME.RO-XYZ.DATA-GROUP.US-EAST-2.RDS.AMAZONAWS.COM",
        RdsUrlType::RdsDataGroupReader
    )]
    // Other
    #[case::other_plain("example.com", RdsUrlType::Other)]
    #[case::other_elb("my-lb.elb.us-east-1.amazonaws.com", RdsUrlType::Other)]
    fn test_identify_rds_type(#[case] host: &str, #[case] expected: RdsUrlType) {
        assert_eq!(identify_rds_type(host), expected);
    }

    #[rstest]
    #[case::writer(
        "test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com",
        Some("us-east-2")
    )]
    #[case::reader(
        "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com",
        Some("us-east-2")
    )]
    #[case::instance(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        Some("us-east-2")
    )]
    #[case::proxy(
        "test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com",
        Some("us-east-2")
    )]
    #[case::china(
        "test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        Some("cn-northwest-1")
    )]
    #[case::china_instance(
        "test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        Some("cn-northwest-1")
    )]
    #[case::non_rds("example.com", None)]
    fn test_get_rds_region(#[case] host: &str, #[case] expected: Option<&str>) {
        assert_eq!(get_rds_region(host), expected.map(|s| s.to_string()));
    }

    // --- Region name validation ---

    #[rstest]
    #[case::commercial("us-east-1", true)]
    #[case::commercial_other("eu-central-1", true)]
    #[case::gov_cloud("us-gov-west-1", true)]
    #[case::china("cn-north-1", true)]
    #[case::iso("us-iso-east-1", true)]
    #[case::uppercase("US-EAST-1", true)]
    #[case::mixed_case("Us-East-1", true)]
    #[case::surrounding_space(" us-east-1 ", true)]
    #[case::transposed_typo("us-esat-1", false)]
    #[case::wrong_ordinal("us-east-9", false)]
    #[case::not_a_region("global", false)]
    #[case::empty("", false)]
    #[case::blank("   ", false)]
    fn test_is_valid_region(#[case] region: &str, #[case] expected: bool) {
        assert_eq!(is_valid_region(region), expected);
    }

    #[test]
    fn test_every_region_parsed_from_an_endpoint_is_a_valid_region() {
        // The two must agree: a region the DNS patterns can produce has to be one
        // the validator accepts, or a correctly-spelled endpoint would be rejected.
        for host in [
            "db.cluster-xyz.us-east-1.rds.amazonaws.com",
            "db.cluster-xyz.eu-west-2.rds.amazonaws.com",
            "db.cluster-xyz.cn-north-1.rds.amazonaws.com.cn",
            "db.cluster-xyz.us-gov-west-1.rds.amazonaws.com",
        ] {
            let region = get_rds_region(host).expect("endpoint carries a region");
            assert!(is_valid_region(&region), "{host} -> {region}");
        }
    }

    // --- Accessible regions ---

    #[test]
    fn test_parse_accessible_regions_splits_and_lowercases() {
        let regions = parse_accessible_regions(Some("us-east-1, US-WEST-2 ,eu-west-1")).unwrap();

        assert_eq!(regions.len(), 3);
        assert!(regions.contains("us-east-1"));
        assert!(regions.contains("us-west-2"));
        assert!(regions.contains("eu-west-1"));
    }

    #[test]
    fn test_parse_accessible_regions_collapses_duplicates() {
        let regions = parse_accessible_regions(Some("us-east-1,US-East-1")).unwrap();

        assert_eq!(regions.len(), 1);
        assert!(regions.contains("us-east-1"));
    }

    /// An absent or contentless value means "no restriction", which is distinct from an
    /// empty set — the latter would make every host unreachable.
    #[rstest]
    #[case::absent(None)]
    #[case::empty(Some(""))]
    #[case::whitespace(Some("   "))]
    #[case::separators_only(Some(",,"))]
    #[case::whitespace_between_separators(Some(" , , "))]
    fn test_parse_accessible_regions_treats_no_value_as_no_restriction(
        #[case] value: Option<&str>,
    ) {
        assert!(parse_accessible_regions(value).is_none());
    }

    #[test]
    fn test_is_region_accessible_without_a_restriction_accepts_any_host() {
        assert!(is_region_accessible("example.com", None));
        assert!(is_region_accessible(
            "instance-1.123456789012.us-east-2.rds.amazonaws.com",
            None
        ));
    }

    #[rstest]
    #[case::listed("instance-1.123456789012.us-east-2.rds.amazonaws.com", true)]
    #[case::not_listed("instance-1.123456789012.ap-south-1.rds.amazonaws.com", false)]
    // A host whose region cannot be read off the hostname is not shown to be reachable.
    #[case::region_unreadable("instance-1.custom-domain.example.com", false)]
    fn test_is_region_accessible(#[case] host: &str, #[case] expected: bool) {
        let regions = parse_accessible_regions(Some("us-east-2,eu-west-1")).unwrap();

        assert_eq!(is_region_accessible(host, Some(&regions)), expected);
    }

    /// The region read off a hostname is compared case-insensitively against the configured
    /// set, which is stored lowercased.
    #[test]
    fn test_is_region_accessible_ignores_case_in_the_configured_region() {
        let regions = parse_accessible_regions(Some("US-EAST-2")).unwrap();

        assert!(is_region_accessible(
            "instance-1.123456789012.us-east-2.rds.amazonaws.com",
            Some(&regions)
        ));
    }

    /// An Aurora Global Database is reached through its global endpoint, and that hostname
    /// carries no region — `get_rds_region` returns `None` for it. Rejecting it would make
    /// the property unusable on the very deployment it exists for, so only a region that can
    /// be read and is absent from the list counts as inaccessible.
    #[test]
    fn test_a_global_endpoint_is_not_known_inaccessible() {
        let global = "my-global-db.global-abc123.global.rds.amazonaws.com";
        let regions = parse_accessible_regions(Some("us-east-1,eu-west-1")).unwrap();

        assert_eq!(get_rds_region(global), None);
        assert!(!is_region_known_inaccessible(global, Some(&regions)));
        // The two predicates deliberately disagree here.
        assert!(!is_region_accessible(global, Some(&regions)));
    }

    #[rstest]
    #[case::listed("instance-1.123456789012.us-east-2.rds.amazonaws.com", false)]
    #[case::not_listed("instance-1.123456789012.ap-south-1.rds.amazonaws.com", true)]
    #[case::region_unreadable("instance-1.custom-domain.example.com", false)]
    fn test_is_region_known_inaccessible(#[case] host: &str, #[case] expected: bool) {
        let regions = parse_accessible_regions(Some("us-east-2,eu-west-1")).unwrap();

        assert_eq!(is_region_known_inaccessible(host, Some(&regions)), expected);
    }

    #[test]
    fn test_cluster_group_dns() {
        let writer = "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com";
        let reader = "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com";
        let cluster = "database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com";
        let cluster_ro = "database-test-name.cluster-ro-XYZ.us-east-2.rds.amazonaws.com";
        let instance = "instance-test-name.XYZ.us-east-2.rds.amazonaws.com";

        assert!(is_cluster_group_writer_dns(writer));
        assert!(!is_cluster_group_writer_dns(reader));
        assert!(!is_cluster_group_writer_dns(cluster));
        assert!(!is_cluster_group_writer_dns(instance));

        assert!(is_cluster_group_reader_dns(reader));
        assert!(!is_cluster_group_reader_dns(writer));
        assert!(!is_cluster_group_reader_dns(cluster_ro));
        assert!(!is_cluster_group_reader_dns(instance));

        assert!(is_rds_dns(writer));
        assert!(is_rds_dns(reader));
        assert!(!is_rds_instance(writer));
        assert!(!is_rds_instance(reader));
        assert!(!is_rds_cluster_dns(writer));
        assert!(!is_rds_cluster_dns(reader));
        assert!(!is_writer_cluster_dns(writer));
        assert!(!is_reader_cluster_dns(reader));

        assert_eq!(get_rds_region(writer).as_deref(), Some("us-east-2"));
        assert_eq!(get_rds_region(reader).as_deref(), Some("us-east-2"));
        assert_eq!(
            get_rds_cluster_id(writer).as_deref(),
            Some("group-test-name")
        );
        assert_eq!(
            get_rds_cluster_id(reader).as_deref(),
            Some("group-test-name")
        );
        assert_eq!(get_rds_instance_id(writer), None);
        assert_eq!(get_rds_instance_host_pattern(writer), "?");
        assert_eq!(get_rds_instance_host_pattern(reader), "?");
    }

    #[test]
    fn test_data_group_dns() {
        let writer = "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com";
        let reader = "database-test-name.ro-XYZ.data-group.us-east-2.rds.amazonaws.com";
        let cluster_group_writer =
            "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com";
        let cluster_group_reader =
            "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com";
        let cluster = "database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com";
        let cluster_ro = "database-test-name.cluster-ro-XYZ.us-east-2.rds.amazonaws.com";
        let instance = "test-instance.XYZ.us-east-2.rds.amazonaws.com";

        assert!(is_data_group_writer_dns(writer));
        assert!(!is_data_group_writer_dns(reader));
        assert!(!is_data_group_writer_dns(cluster_group_writer));
        assert!(!is_data_group_writer_dns(cluster));
        assert!(!is_data_group_writer_dns(instance));

        assert!(is_data_group_reader_dns(reader));
        assert!(!is_data_group_reader_dns(writer));
        assert!(!is_data_group_reader_dns(cluster_group_reader));
        assert!(!is_data_group_reader_dns(cluster_ro));
        assert!(!is_data_group_reader_dns(instance));

        assert!(!is_cluster_group_writer_dns(writer));
        assert!(!is_cluster_group_reader_dns(reader));
        assert!(is_cluster_group_writer_dns(cluster_group_writer));
        assert!(is_cluster_group_reader_dns(cluster_group_reader));
        assert_eq!(
            identify_rds_type(cluster_group_writer),
            RdsUrlType::RdsClusterGroupWriter
        );
        assert_eq!(
            identify_rds_type(cluster_group_reader),
            RdsUrlType::RdsClusterGroupReader
        );
        assert_eq!(identify_rds_type(instance), RdsUrlType::RdsInstance);

        assert!(is_rds_dns(writer));
        assert!(is_rds_dns(reader));
        assert!(!is_rds_instance(writer));
        assert!(!is_rds_instance(reader));
        assert!(is_rds_instance(instance));
        assert!(!is_rds_cluster_dns(writer));
        assert!(!is_rds_cluster_dns(reader));
        assert!(!is_writer_cluster_dns(writer));
        assert!(!is_reader_cluster_dns(reader));

        assert_eq!(get_rds_region(writer).as_deref(), Some("us-east-2"));
        assert_eq!(get_rds_region(reader).as_deref(), Some("us-east-2"));
        assert_eq!(
            get_rds_cluster_id(writer).as_deref(),
            Some("database-test-name")
        );
        assert_eq!(
            get_rds_cluster_id(reader).as_deref(),
            Some("database-test-name")
        );
        assert_eq!(get_rds_instance_id(writer), None);
        assert_eq!(get_rds_instance_id(reader), None);
        assert_eq!(get_rds_instance_host_pattern(writer), "?");
        assert_eq!(get_rds_instance_host_pattern(reader), "?");
    }

    #[test]
    fn test_nothing_is_known_inaccessible_without_a_restriction() {
        assert!(!is_region_known_inaccessible(
            "instance-1.123456789012.ap-south-1.rds.amazonaws.com",
            None
        ));
    }

    #[rstest]
    #[case::writer(
        "test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com",
        Some("test-postgres")
    )]
    #[case::reader(
        "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com",
        Some("test-postgres")
    )]
    #[case::custom(
        "test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com",
        Some("test-postgres-alias")
    )]
    #[case::proxy(
        "test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com",
        Some("test-rds-proxy-name")
    )]
    #[case::instance(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        None
    )]
    #[case::china(
        "test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        Some("test-postgres")
    )]
    // A global endpoint names the global cluster, which is the only identifier its members
    // share across regions.
    #[case::global(
        "my-global-db.global-abc123.global.rds.amazonaws.com",
        Some("my-global-db")
    )]
    // A host pattern names no cluster, so its `?` placeholder is not an id.
    #[case::data_group_pattern("?.XYZ.data-group.us-east-2.rds.amazonaws.com", None)]
    #[case::data_group_reader_pattern("?.ro-XYZ.data-group.us-east-2.rds.amazonaws.com", None)]
    #[case::cluster_pattern("?.cluster-XYZ.us-east-2.rds.amazonaws.com", None)]
    #[case::cluster_group_pattern("?.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com", None)]
    fn test_get_rds_cluster_id(#[case] host: &str, #[case] expected: Option<&str>) {
        assert_eq!(get_rds_cluster_id(host), expected.map(|s| s.to_string()));
    }

    #[rstest]
    #[case::instance(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        Some("test-postgres-instance-1")
    )]
    #[case::china_instance(
        "test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        Some("test-postgres-instance-1")
    )]
    #[case::writer("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", None)]
    #[case::reader(
        "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com",
        None
    )]
    fn test_get_rds_instance_id(#[case] host: &str, #[case] expected: Option<&str>) {
        assert_eq!(get_rds_instance_id(host), expected.map(|s| s.to_string()));
    }

    #[rstest]
    #[case::writer(
        "test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com",
        "?.123456789012.us-east-2.rds.amazonaws.com"
    )]
    #[case::reader(
        "test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com",
        "?.123456789012.us-east-2.rds.amazonaws.com"
    )]
    #[case::instance(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        "?.123456789012.us-east-2.rds.amazonaws.com"
    )]
    #[case::china(
        "test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn",
        "?.123456789012.rds.cn-northwest-1.amazonaws.com.cn"
    )]
    #[case::non_rds("example.com", "?")]
    fn test_get_rds_instance_host_pattern(#[case] host: &str, #[case] expected: &str) {
        assert_eq!(get_rds_instance_host_pattern(host), expected);
    }

    /// A pattern with a domain is not bare, however little of it there is. Callers read
    /// "bare" as "derivation failed", so only the placeholder on its own qualifies.
    #[rstest]
    #[case::bare("?", true)]
    #[case::global_endpoint("my-global-db.global-abc123.global.rds.amazonaws.com", false)]
    #[case::with_domain("?.123456789012.us-east-2.rds.amazonaws.com", false)]
    #[case::short_domain("?.a", false)]
    #[case::empty("", false)]
    #[case::no_placeholder("example.com", false)]
    fn test_is_bare_instance_pattern(#[case] pattern: &str, #[case] expected: bool) {
        assert_eq!(is_bare_instance_pattern(pattern), expected);
    }

    /// The predicate must agree with what the derivation actually returns, which is the
    /// coupling that makes it safe to read as "no pattern could be derived".
    #[rstest]
    #[case::non_rds("example.com", true)]
    #[case::global_endpoint("my-global-db.global-abc123.global.rds.amazonaws.com", true)]
    #[case::rds_instance(
        "test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com",
        false
    )]
    fn test_is_bare_instance_pattern_matches_derivation(
        #[case] host: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(
            is_bare_instance_pattern(&get_rds_instance_host_pattern(host)),
            expected
        );
    }

    // Property-based tests

    /// Generates a random alphanumeric+hyphen string suitable for cluster/instance IDs.
    fn arb_identifier() -> impl Strategy<Value = String> {
        "[a-z][a-z0-9\\-]{2,20}".prop_filter("no trailing hyphen", |s| !s.ends_with('-'))
    }

    /// Generates a random alphanumeric dns suffix (like the random ID in cluster endpoints).
    fn arb_dns_suffix() -> impl Strategy<Value = String> {
        "[a-z0-9]{8,12}"
    }

    /// Generates a region from a realistic set.
    fn arb_region() -> impl Strategy<Value = String> {
        prop_oneof![
            Just("us-east-1".to_string()),
            Just("us-west-2".to_string()),
            Just("eu-west-1".to_string()),
            Just("ap-southeast-1".to_string()),
            Just("cn-north-1".to_string()),
            Just("cn-northwest-1".to_string()),
            Just("us-gov-west-1".to_string()),
            Just("us-gov-east-1".to_string()),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_classification_correctness(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&writer), RdsUrlType::RdsWriterCluster);

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&reader), RdsUrlType::RdsReaderCluster);

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&custom), RdsUrlType::RdsCustomCluster);

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&proxy), RdsUrlType::RdsProxy);

            let proxy_ep = format!("{}.endpoint.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&proxy_ep), RdsUrlType::RdsProxyEndpoint);

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&instance), RdsUrlType::RdsInstance);

            let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&shard), RdsUrlType::RdsAuroraLimitlessDbShardGroup);
        }

        #[test]
        fn prop_boolean_query_consistency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&writer), RdsUrlType::RdsWriterCluster);
            prop_assert!(is_writer_cluster_dns(&writer));
            prop_assert!(is_rds_cluster_dns(&writer));
            prop_assert!(is_rds_dns(&writer));
            prop_assert!(!is_reader_cluster_dns(&writer));
            prop_assert!(!is_rds_custom_cluster_dns(&writer));
            prop_assert!(!is_rds_proxy_dns(&writer));
            prop_assert!(!is_rds_instance(&writer));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&reader), RdsUrlType::RdsReaderCluster);
            prop_assert!(is_reader_cluster_dns(&reader));
            prop_assert!(is_rds_cluster_dns(&reader));
            prop_assert!(is_rds_dns(&reader));
            prop_assert!(!is_writer_cluster_dns(&reader));
            prop_assert!(!is_rds_instance(&reader));

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&custom), RdsUrlType::RdsCustomCluster);
            prop_assert!(is_rds_custom_cluster_dns(&custom));
            prop_assert!(is_rds_dns(&custom));
            prop_assert!(!is_writer_cluster_dns(&custom));
            prop_assert!(!is_reader_cluster_dns(&custom));
            prop_assert!(!is_rds_instance(&custom));

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&proxy), RdsUrlType::RdsProxy);
            prop_assert!(is_rds_proxy_dns(&proxy));
            prop_assert!(is_rds_dns(&proxy));
            prop_assert!(!is_writer_cluster_dns(&proxy));
            prop_assert!(!is_rds_instance(&proxy));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&instance), RdsUrlType::RdsInstance);
            prop_assert!(is_rds_instance(&instance));
            prop_assert!(is_rds_dns(&instance));
            prop_assert!(!is_writer_cluster_dns(&instance));
            prop_assert!(!is_reader_cluster_dns(&instance));
            prop_assert!(!is_rds_proxy_dns(&instance));

            let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(identify_rds_type(&shard), RdsUrlType::RdsAuroraLimitlessDbShardGroup);
            prop_assert!(is_limitless_db_shard_group_dns(&shard));
            prop_assert!(is_rds_dns(&shard));
            prop_assert!(!is_rds_instance(&shard));
        }

        #[test]
        fn prop_port_stripping_transparency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
            port in 1u16..=65535u16,
        ) {
            let host = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let host_with_port = format!("{}:{}", host, port);

            prop_assert_eq!(
                identify_rds_type(&host_with_port),
                identify_rds_type(&host)
            );

            let instance_host = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            let instance_with_port = format!("{}:{}", instance_host, port);
            prop_assert_eq!(
                identify_rds_type(&instance_with_port),
                identify_rds_type(&instance_host)
            );
        }

        #[test]
        fn prop_cluster_id_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_cluster_id(&writer), Some(id.clone()));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_cluster_id(&reader), Some(id.clone()));

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_cluster_id(&custom), Some(id.clone()));

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_cluster_id(&proxy), Some(id.clone()));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_cluster_id(&instance), None);
        }

        #[test]
        fn prop_instance_id_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_instance_id(&instance), Some(id.clone()));

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_instance_id(&writer), None);

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_instance_id(&reader), None);
        }

        #[test]
        fn prop_region_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_region(&writer), Some(region.clone()));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_region(&reader), Some(region.clone()));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(get_rds_region(&instance), Some(region.clone()));

            prop_assert_eq!(get_rds_region("example.com"), None);
        }

        #[test]
        fn prop_instance_host_pattern_derivation(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let pattern = get_rds_instance_host_pattern(&writer);
            prop_assert!(pattern.starts_with("?."), "Pattern should start with '?.' but got: {}", pattern);

            let expected_domain = format!("{}.{}.rds.amazonaws.com", suffix, region);
            prop_assert_eq!(pattern, format!("?.{}", expected_domain));

            prop_assert_eq!(get_rds_instance_host_pattern("example.com"), "?".to_string());
        }

        #[test]
        fn prop_dns_pattern_validity(s in ".*") {
            let result = is_dns_pattern_valid(&s);
            prop_assert_eq!(result, s.contains('?'));
        }

        #[test]
        fn prop_same_region_comparison(
            id1 in arb_identifier(),
            id2 in arb_identifier(),
            suffix1 in arb_dns_suffix(),
            suffix2 in arb_dns_suffix(),
            region1 in arb_region(),
            region2 in arb_region(),
        ) {
            let host1 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id1, suffix1, region1);
            let host2 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id2, suffix2, region2);

            if region1.eq_ignore_ascii_case(&region2) {
                prop_assert!(is_same_region(&host1, &host2));
            } else {
                prop_assert!(!is_same_region(&host1, &host2));
            }

            prop_assert!(!is_same_region(&host1, "example.com"));
            prop_assert!(!is_same_region("example.com", &host2));
        }

        #[test]
        fn prop_prepare_host_function_transparency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            // The hook is process-wide and other tests run in parallel, so it rewrites
            // only hosts carrying this test's prefix. A hook that lowercased every host
            // would change the results of those tests while it is installed.
            const PREFIX: &str = "prepare-hook-test-";
            set_prepare_host_func(|host: &str| {
                host.get(..PREFIX.len())
                    .filter(|head| head.eq_ignore_ascii_case(PREFIX))
                    .map(|_| host.to_lowercase())
            });

            let host_mixed =
                format!("{PREFIX}{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let host_lower = host_mixed.to_lowercase();

            prop_assert_eq!(
                identify_rds_type(&host_mixed),
                identify_rds_type(&host_lower)
            );

            reset_prepare_host_func();
            clear_cache();
        }
    }
}
