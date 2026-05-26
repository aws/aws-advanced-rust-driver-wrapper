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

