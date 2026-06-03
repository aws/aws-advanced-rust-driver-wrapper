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

use dashmap::DashMap;
use parking_lot::RwLock;
use regex::Regex;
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
static IP_V6: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9a-fA-F]{1,4}(:[0-9a-fA-F]{1,4}){7}$").unwrap()
});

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
        r"(?i)^(?P<instance>.+)\.elb\.((?P<region>[a-zA-Z0-9\-]+)\.amazonaws\.(com|au|eu|uk)\.?)$"
    ).unwrap()
});

/// Optional host transformation applied before any classification.
static PREPARE_HOST_FUNC: LazyLock<RwLock<Option<Box<dyn Fn(&str) -> Option<String> + Send + Sync>>>> =
    LazyLock::new(|| RwLock::new(None));

/// Cache mapping host -> dns_group string for repeated lookups.
static DNS_PATTERN_CACHE: LazyLock<DashMap<String, Option<String>>> =
    LazyLock::new(|| DashMap::new());

/// Classification of an RDS endpoint hostname.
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
// RdsUtils struct — classification, extraction, and query methods.
// ---------------------------------------------------------------------------

/// Utility for classifying and parsing RDS endpoint hostnames.
///
/// Thread-safe (`Send + Sync`). All state is stored in module-level statics,
/// matching the JDBC implementation where caches and the prepare-host function
/// are shared globally across all usages.
pub struct RdsUtils;

impl RdsUtils {
    pub fn new() -> Self {
        Self
    }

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
    fn prepare_host(&self, host: &str) -> String {
        let mut prepared = host.to_string();

        // Apply prepare_host_func if registered
        let func = PREPARE_HOST_FUNC.read();
        if let Some(ref f) = *func {
            if let Some(result) = f(&prepared) {
                if !result.is_empty() {
                    prepared = result;
                }
            }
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
            if colon_count == 1 {
                if let Some(index) = prepared.find(':') {
                    prepared.truncate(index);
                }
            }
        }

        prepared
    }

    /// Returns the dns-group prefix for a host (e.g., "cluster-", "proxy-", "global-", "shardgrp-").
    /// Returns None if the host doesn't match any RDS DNS pattern or has no dns-group.
    /// Results are cached in dns_pattern_cache.
    fn get_dns_group(&self, host: &str) -> Option<String> {
        if host.is_empty() {
            return None;
        }

        // Check cache first
        if let Some(cached) = DNS_PATTERN_CACHE.get(host) {
            return cached.value().clone();
        }

        // Try each DNS pattern in order (including global writer pattern)
        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
            &AURORA_GLOBAL_WRITER_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(host) {
                let dns_group = captures.name("dns").map(|m| m.as_str().to_string());
                DNS_PATTERN_CACHE
                    .insert(host.to_string(), dns_group.clone());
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
    pub fn identify_rds_type(&self, host: &str) -> RdsUrlType {
        if host.is_empty() || host.trim().is_empty() {
            return RdsUrlType::Other;
        }

        let prepared = self.prepare_host(host);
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
            if let Some(captures) = pattern.captures(&prepared) {
                if captures.name("dns").is_some() && captures.name("instance").is_some() {
                    return RdsUrlType::RdsProxyEndpoint;
                }
            }
        }

        // Use get_dns_group for classification
        match self.get_dns_group(&prepared) {
            Some(ref dns) if dns.eq_ignore_ascii_case("global-") => RdsUrlType::RdsGlobalWriterCluster,
            Some(ref dns) if dns.eq_ignore_ascii_case("cluster-") => RdsUrlType::RdsWriterCluster,
            Some(ref dns) if dns.eq_ignore_ascii_case("cluster-ro-") => RdsUrlType::RdsReaderCluster,
            Some(ref dns) if dns.starts_with("cluster-custom-") => RdsUrlType::RdsCustomCluster,
            Some(ref dns) if dns.eq_ignore_ascii_case("shardgrp-") => {
                RdsUrlType::RdsAuroraLimitlessDbShardGroup
            }
            Some(ref dns) if dns.starts_with("proxy-") => RdsUrlType::RdsProxy,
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

    // --- Extraction methods (Task 7) ---

    /// Derives the instance host DNS pattern from any RDS endpoint.
    /// Returns "?." + domain_group if the host matches an RDS pattern, or "?" otherwise.
    pub fn get_rds_instance_host_pattern(&self, host: &str) -> String {
        if host.is_empty() {
            return "?".to_string();
        }
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return "?".to_string();
        }

        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(&prepared) {
                if let Some(domain) = captures.name("domain") {
                    return format!("?.{}", domain.as_str());
                }
            }
        }

        "?".to_string()
    }

    /// Extracts the cluster identifier from an RDS hostname.
    /// Returns Some(id) for hosts with a dns-group prefix, None otherwise.
    pub fn get_rds_cluster_id(&self, host: &str) -> Option<String> {
        if host.is_empty() {
            return None;
        }
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return None;
        }

        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(&prepared) {
                // Only return cluster ID if there IS a dns-group prefix
                if captures.name("dns").is_some() {
                    return captures.name("instance").map(|m| m.as_str().to_string());
                }
            }
        }

        None
    }

    /// Extracts the instance identifier from an RDS instance endpoint.
    /// Returns Some(id) only for plain instance endpoints (no dns-group prefix).
    pub fn get_rds_instance_id(&self, host: &str) -> Option<String> {
        if host.is_empty() {
            return None;
        }
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return None;
        }

        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(&prepared) {
                // Only return instance ID if there is NO dns-group prefix
                if captures.name("dns").is_none() {
                    return captures.name("instance").map(|m| m.as_str().to_string());
                }
            }
        }

        None
    }

    /// Extracts the AWS region from an RDS or ELB hostname.
    /// Returns None for IP addresses and unrecognized formats.
    pub fn get_rds_region(&self, host: &str) -> Option<String> {
        if host.is_empty() {
            return None;
        }
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return None;
        }

        // Try RDS DNS patterns first
        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(&prepared) {
                if let Some(region) = captures.name("region") {
                    return Some(region.as_str().to_string());
                }
            }
        }

        // Fallback: try ELB pattern
        if let Some(captures) = ELB_PATTERN.captures(&prepared) {
            if let Some(region) = captures.name("region") {
                return Some(region.as_str().to_string());
            }
        }

        None
    }

    // --- Convenience boolean methods (Task 8) ---

    pub fn is_writer_cluster_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-"))
    }

    pub fn is_reader_cluster_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-ro-"))
    }

    pub fn is_rds_cluster_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("cluster-") || dns.eq_ignore_ascii_case("cluster-ro-"))
    }

    pub fn is_rds_custom_cluster_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.starts_with("cluster-custom-"))
    }

    pub fn is_rds_proxy_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.starts_with("proxy-"))
    }

    pub fn is_rds_proxy_endpoint_dns(&self, host: &str) -> bool {
        if host.is_empty() {
            return false;
        }
        let prepared = self.prepare_host(host);
        let proxy_endpoint_patterns: &[&LazyLock<Regex>] = &[
            &RDS_PROXY_ENDPOINT_PATTERN,
            &RDS_PROXY_ENDPOINT_CHINA_PATTERN,
            &RDS_PROXY_ENDPOINT_OLD_CHINA_PATTERN,
        ];
        for pattern in proxy_endpoint_patterns {
            if let Some(captures) = pattern.captures(&prepared) {
                if captures.name("dns").is_some() && captures.name("instance").is_some() {
                    return true;
                }
            }
        }
        false
    }

    pub fn is_rds_instance(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return false;
        }
        // JDBC: getDnsGroup(host) == null && isRdsDns(host)
        self.get_dns_group(&prepared).is_none() && self.is_rds_dns_internal(&prepared)
    }

    pub fn is_rds_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        if prepared.is_empty() {
            return false;
        }
        self.is_rds_dns_internal(&prepared)
    }

    /// Internal helper that checks if a prepared host matches any RDS DNS pattern,
    /// populating the dns_pattern_cache as a side effect (matching JDBC behavior).
    fn is_rds_dns_internal(&self, prepared: &str) -> bool {
        if prepared.is_empty() {
            return false;
        }

        let patterns: &[&LazyLock<Regex>] = &[
            &AURORA_DNS_PATTERN,
            &AURORA_CHINA_DNS_PATTERN,
            &AURORA_OLD_CHINA_DNS_PATTERN,
            &AURORA_GOV_DNS_PATTERN,
            &AURORA_GLOBAL_WRITER_DNS_PATTERN,
        ];

        for pattern in patterns {
            if let Some(captures) = pattern.captures(prepared) {
                // Cache the dns group as a side effect (matches JDBC's isRdsDns behavior)
                let dns_group = captures.name("dns").map(|m| m.as_str().to_string());
                DNS_PATTERN_CACHE
                    .insert(prepared.to_string(), dns_group);
                return true;
            }
        }
        false
    }

    pub fn is_limitless_db_shard_group_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("shardgrp-"))
    }

    pub fn is_global_db_writer_cluster_dns(&self, host: &str) -> bool {
        let prepared = self.prepare_host(host);
        matches!(self.get_dns_group(&prepared).as_deref(), Some(dns) if dns.eq_ignore_ascii_case("global-"))
    }

    // --- Utility and comparison methods (Task 9) ---

    /// Returns true if the pattern contains at least one `?` character.
    pub fn is_dns_pattern_valid(pattern: &str) -> bool {
        pattern.contains('?')
    }

    /// Returns true if both hosts are in the same AWS region (case-insensitive).
    /// Returns false if either host has no extractable region.
    pub fn is_same_region(&self, host1: &str, host2: &str) -> bool {
        if host1.is_empty() || host2.is_empty() {
            return false;
        }
        match (self.get_rds_region(host1), self.get_rds_region(host2)) {
            (Some(r1), Some(r2)) => r1.eq_ignore_ascii_case(&r2),
            _ => false,
        }
    }

    // --- Cache management and prepare host hook (Task 10) ---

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
}

impl Default for RdsUtils {
    fn default() -> Self {
        Self::new()
    }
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
    #[case::rds_with_port("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:3306", "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com")]
    fn test_remove_port(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(RdsUtils::remove_port(input), expected);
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
    #[case::writer_standard("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsWriterCluster)]
    #[case::writer_china("my-cluster.cluster-abc123.rds.cn-north-1.amazonaws.com.cn", RdsUrlType::RdsWriterCluster)]
    #[case::writer_old_china("my-cluster.cluster-abc123.cn-north-1.rds.amazonaws.com.cn", RdsUrlType::RdsWriterCluster)]
    #[case::writer_govcloud("my-cluster.cluster-abc123.rds.us-gov-west-1.amazonaws.com", RdsUrlType::RdsWriterCluster)]
    #[case::writer_with_port("my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com:5432", RdsUrlType::RdsWriterCluster)]
    #[case::writer_fips("my-cluster.cluster-abc123.us-east-1.rds-fips.amazonaws.com", RdsUrlType::RdsWriterCluster)]
    #[case::writer_real("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsWriterCluster)]
    #[case::writer_china_real("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn", RdsUrlType::RdsWriterCluster)]
    // Reader cluster
    #[case::reader_standard("my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsReaderCluster)]
    #[case::reader_china("my-cluster.cluster-ro-abc123.rds.cn-north-1.amazonaws.com.cn", RdsUrlType::RdsReaderCluster)]
    #[case::reader_real("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsReaderCluster)]
    #[case::reader_china_real("test-postgres.cluster-ro-123456789012.rds.cn-northwest-1.amazonaws.com.cn", RdsUrlType::RdsReaderCluster)]
    // Custom cluster
    #[case::custom("my-alias.cluster-custom-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsCustomCluster)]
    #[case::custom_real("test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsCustomCluster)]
    // Proxy
    #[case::proxy("my-proxy.proxy-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsProxy)]
    #[case::proxy_real("test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsProxy)]
    // Proxy endpoint
    #[case::proxy_ep("my-endpoint.endpoint.proxy-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsProxyEndpoint)]
    #[case::proxy_ep_real("test-custom-endpoint-name.endpoint.proxy-123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsProxyEndpoint)]
    // Instance
    #[case::instance("my-instance.abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsInstance)]
    #[case::instance_real("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com", RdsUrlType::RdsInstance)]
    #[case::instance_china_real("test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn", RdsUrlType::RdsInstance)]
    // Limitless shard group
    #[case::shard_group("my-cluster.shardgrp-abc123.us-east-1.rds.amazonaws.com", RdsUrlType::RdsAuroraLimitlessDbShardGroup)]
    // Other
    #[case::other_plain("example.com", RdsUrlType::Other)]
    #[case::other_elb("my-lb.elb.us-east-1.amazonaws.com", RdsUrlType::Other)]
    fn test_identify_rds_type(#[case] host: &str, #[case] expected: RdsUrlType) {
        let utils = RdsUtils::new();
        assert_eq!(utils.identify_rds_type(host), expected);
    }

    #[rstest]
    #[case::writer("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", Some("us-east-2"))]
    #[case::reader("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com", Some("us-east-2"))]
    #[case::instance("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com", Some("us-east-2"))]
    #[case::proxy("test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com", Some("us-east-2"))]
    #[case::china("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn", Some("cn-northwest-1"))]
    #[case::china_instance("test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn", Some("cn-northwest-1"))]
    #[case::non_rds("example.com", None)]
    fn test_get_rds_region(#[case] host: &str, #[case] expected: Option<&str>) {
        let utils = RdsUtils::new();
        assert_eq!(utils.get_rds_region(host), expected.map(|s| s.to_string()));
    }

    #[rstest]
    #[case::writer("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", Some("test-postgres"))]
    #[case::reader("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com", Some("test-postgres"))]
    #[case::custom("test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com", Some("test-postgres-alias"))]
    #[case::proxy("test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com", Some("test-rds-proxy-name"))]
    #[case::instance("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com", None)]
    #[case::china("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn", Some("test-postgres"))]
    fn test_get_rds_cluster_id(#[case] host: &str, #[case] expected: Option<&str>) {
        let utils = RdsUtils::new();
        assert_eq!(utils.get_rds_cluster_id(host), expected.map(|s| s.to_string()));
    }

    #[rstest]
    #[case::instance("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com", Some("test-postgres-instance-1"))]
    #[case::china_instance("test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn", Some("test-postgres-instance-1"))]
    #[case::writer("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", None)]
    #[case::reader("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com", None)]
    fn test_get_rds_instance_id(#[case] host: &str, #[case] expected: Option<&str>) {
        let utils = RdsUtils::new();
        assert_eq!(utils.get_rds_instance_id(host), expected.map(|s| s.to_string()));
    }

    #[rstest]
    #[case::writer("test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com", "?.123456789012.us-east-2.rds.amazonaws.com")]
    #[case::reader("test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com", "?.123456789012.us-east-2.rds.amazonaws.com")]
    #[case::instance("test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com", "?.123456789012.us-east-2.rds.amazonaws.com")]
    #[case::china("test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn", "?.123456789012.rds.cn-northwest-1.amazonaws.com.cn")]
    #[case::non_rds("example.com", "?")]
    fn test_get_rds_instance_host_pattern(#[case] host: &str, #[case] expected: &str) {
        let utils = RdsUtils::new();
        assert_eq!(utils.get_rds_instance_host_pattern(host), expected);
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
        #[test]
        fn prop_classification_correctness(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&writer), RdsUrlType::RdsWriterCluster);

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&reader), RdsUrlType::RdsReaderCluster);

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&custom), RdsUrlType::RdsCustomCluster);

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&proxy), RdsUrlType::RdsProxy);

            let proxy_ep = format!("{}.endpoint.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&proxy_ep), RdsUrlType::RdsProxyEndpoint);

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&instance), RdsUrlType::RdsInstance);

            let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.identify_rds_type(&shard), RdsUrlType::RdsAuroraLimitlessDbShardGroup);
        }

        #[test]
        fn prop_boolean_query_consistency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&writer);
            prop_assert_eq!(rds_type, RdsUrlType::RdsWriterCluster);
            prop_assert!(utils.is_writer_cluster_dns(&writer));
            prop_assert!(utils.is_rds_cluster_dns(&writer));
            prop_assert!(utils.is_rds_dns(&writer));
            prop_assert!(!utils.is_reader_cluster_dns(&writer));
            prop_assert!(!utils.is_rds_custom_cluster_dns(&writer));
            prop_assert!(!utils.is_rds_proxy_dns(&writer));
            prop_assert!(!utils.is_rds_instance(&writer));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&reader);
            prop_assert_eq!(rds_type, RdsUrlType::RdsReaderCluster);
            prop_assert!(utils.is_reader_cluster_dns(&reader));
            prop_assert!(utils.is_rds_cluster_dns(&reader));
            prop_assert!(utils.is_rds_dns(&reader));
            prop_assert!(!utils.is_writer_cluster_dns(&reader));
            prop_assert!(!utils.is_rds_instance(&reader));

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&custom);
            prop_assert_eq!(rds_type, RdsUrlType::RdsCustomCluster);
            prop_assert!(utils.is_rds_custom_cluster_dns(&custom));
            prop_assert!(utils.is_rds_dns(&custom));
            prop_assert!(!utils.is_writer_cluster_dns(&custom));
            prop_assert!(!utils.is_reader_cluster_dns(&custom));
            prop_assert!(!utils.is_rds_instance(&custom));

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&proxy);
            prop_assert_eq!(rds_type, RdsUrlType::RdsProxy);
            prop_assert!(utils.is_rds_proxy_dns(&proxy));
            prop_assert!(utils.is_rds_dns(&proxy));
            prop_assert!(!utils.is_writer_cluster_dns(&proxy));
            prop_assert!(!utils.is_rds_instance(&proxy));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&instance);
            prop_assert_eq!(rds_type, RdsUrlType::RdsInstance);
            prop_assert!(utils.is_rds_instance(&instance));
            prop_assert!(utils.is_rds_dns(&instance));
            prop_assert!(!utils.is_writer_cluster_dns(&instance));
            prop_assert!(!utils.is_reader_cluster_dns(&instance));
            prop_assert!(!utils.is_rds_proxy_dns(&instance));

            let shard = format!("{}.shardgrp-{}.{}.rds.amazonaws.com", id, suffix, region);
            let rds_type = utils.identify_rds_type(&shard);
            prop_assert_eq!(rds_type, RdsUrlType::RdsAuroraLimitlessDbShardGroup);
            prop_assert!(utils.is_limitless_db_shard_group_dns(&shard));
            prop_assert!(utils.is_rds_dns(&shard));
            prop_assert!(!utils.is_rds_instance(&shard));
        }

        #[test]
        fn prop_port_stripping_transparency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
            port in 1u16..=65535u16,
        ) {
            let utils = RdsUtils::new();

            let host = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let host_with_port = format!("{}:{}", host, port);

            prop_assert_eq!(
                utils.identify_rds_type(&host_with_port),
                utils.identify_rds_type(&host)
            );

            let instance_host = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            let instance_with_port = format!("{}:{}", instance_host, port);
            prop_assert_eq!(
                utils.identify_rds_type(&instance_with_port),
                utils.identify_rds_type(&instance_host)
            );
        }

        #[test]
        fn prop_cluster_id_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_cluster_id(&writer), Some(id.clone()));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_cluster_id(&reader), Some(id.clone()));

            let custom = format!("{}.cluster-custom-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_cluster_id(&custom), Some(id.clone()));

            let proxy = format!("{}.proxy-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_cluster_id(&proxy), Some(id.clone()));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_cluster_id(&instance), None);
        }

        #[test]
        fn prop_instance_id_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_instance_id(&instance), Some(id.clone()));

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_instance_id(&writer), None);

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_instance_id(&reader), None);
        }

        #[test]
        fn prop_region_round_trip(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_region(&writer), Some(region.clone()));

            let reader = format!("{}.cluster-ro-{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_region(&reader), Some(region.clone()));

            let instance = format!("{}.{}.{}.rds.amazonaws.com", id, suffix, region);
            prop_assert_eq!(utils.get_rds_region(&instance), Some(region.clone()));

            prop_assert_eq!(utils.get_rds_region("example.com"), None);
        }

        #[test]
        fn prop_instance_host_pattern_derivation(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils = RdsUtils::new();

            let writer = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let pattern = utils.get_rds_instance_host_pattern(&writer);
            prop_assert!(pattern.starts_with("?."), "Pattern should start with '?.' but got: {}", pattern);

            let expected_domain = format!("{}.{}.rds.amazonaws.com", suffix, region);
            prop_assert_eq!(pattern, format!("?.{}", expected_domain));

            prop_assert_eq!(utils.get_rds_instance_host_pattern("example.com"), "?".to_string());
        }

        #[test]
        fn prop_dns_pattern_validity(s in ".*") {
            let result = RdsUtils::is_dns_pattern_valid(&s);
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
            let utils = RdsUtils::new();

            let host1 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id1, suffix1, region1);
            let host2 = format!("{}.cluster-{}.{}.rds.amazonaws.com", id2, suffix2, region2);

            if region1.eq_ignore_ascii_case(&region2) {
                prop_assert!(utils.is_same_region(&host1, &host2));
            } else {
                prop_assert!(!utils.is_same_region(&host1, &host2));
            }

            prop_assert!(!utils.is_same_region(&host1, "example.com"));
            prop_assert!(!utils.is_same_region("example.com", &host2));
        }

        #[test]
        fn prop_prepare_host_function_transparency(
            id in arb_identifier(),
            suffix in arb_dns_suffix(),
            region in arb_region(),
        ) {
            let utils_with_func = RdsUtils::new();
            RdsUtils::set_prepare_host_func(|host: &str| Some(host.to_lowercase()));

            let utils_plain = RdsUtils::new();

            let host_mixed = format!("{}.cluster-{}.{}.rds.amazonaws.com", id, suffix, region);
            let host_lower = host_mixed.to_lowercase();

            prop_assert_eq!(
                utils_with_func.identify_rds_type(&host_mixed),
                utils_plain.identify_rds_type(&host_lower)
            );

            RdsUtils::reset_prepare_host_func();
            RdsUtils::clear_cache();
        }
    }
}
