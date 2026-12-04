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

//! Connection URL parser — core multi-host URL parsing.
//!
//! Parses connection URLs into [`HostSpec`] lists, extracts database names and
//! query parameters. Handles multi-host URLs (comma-separated), region-prefixed
//! URLs (for Aurora Global DB), and standard single-host URLs.
//!
//! This is a driver-agnostic utility used by host list providers to derive the
//! initial host list from the connection URL.
//!
//! # URL Format
//!
//! ```text
//! protocol://host1:port1,host2:port2/database?key=value&key2=value2
//! ```
//!
//! # Region-Prefixed Format (Aurora Global DB)
//!
//! ```text
//! [us-east-2]instance-1.xyz.rds.amazonaws.com:5432
//! ```

use regex::Regex;
use std::sync::LazyLock;

use crate::host_info::{HostRole, HostSpec, HostSpecBuilder, NO_PORT};
use crate::properties::Properties;
use crate::rds_utils::{self, RdsUrlType};

// ---------------------------------------------------------------------------
// Regex patterns
// ---------------------------------------------------------------------------

/// Matches a connection string with protocol, hosts, and optional path/query/fragment.
///
/// Named groups: `protocol`, `hosts`.
static CONNECTION_STRING_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?P<protocol>[\w(\-)?+:%]+)\s*(?://(?P<hosts>[^/?#]*))?\s*(?:[/?#].*)?").unwrap()
});

/// Matches a host with optional region prefix and port.
///
/// Format: `[region]domain:port`
/// Named groups: `region`, `domain`, `port`.
static URL_WITH_REGION_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(\[(?P<region>.+)\])?(?P<domain>[a-zA-Z0-9?\.\-]+)(:(?P<port>[0-9]+))?$")
        .unwrap()
});

const HOSTS_SEPARATOR: &str = ",";
const HOST_PORT_SEPARATOR: char = ':';

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Errors that can occur when parsing connection URLs.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConnectionUrlParseError {
    /// The URL string could not be parsed.
    #[error("cannot parse URL: {0}")]
    InvalidUrl(String),
    /// A host could not be extracted from the URL segment.
    #[error("cannot extract host from: {0}")]
    MissingHost(String),
    /// An AWS region could not be determined from the URL segment.
    #[error("cannot determine AWS region from: {0}")]
    MissingRegion(String),
    /// No protocol prefix (e.g., `postgresql://`) was found.
    #[error("protocol not found in URL: {0}")]
    MissingProtocol(String),
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Parse a connection URL into a list of [`HostSpec`] instances.
///
/// Handles multi-host URLs with comma-separated hosts. If `single_writer` is true,
/// the first host is assigned [`HostRole::Writer`] and all subsequent hosts are
/// assigned [`HostRole::Reader`]. Otherwise, roles are inferred from the RDS URL
/// type (reader cluster URLs → Reader, everything else → Writer).
///
/// Returns an empty list if the URL does not match the expected format or contains
/// no hosts.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "URL-level parsing with no caller yet")
)]
pub fn get_hosts_from_connection_url(url: &str, single_writer: bool) -> Vec<HostSpec> {
    let Some(caps) = CONNECTION_STRING_PATTERN.captures(url) else {
        return Vec::new();
    };

    let Some(hosts_match) = caps.name("hosts") else {
        return Vec::new();
    };

    let hosts_str = hosts_match.as_str().trim();
    // Strip userinfo (user:pass@) if present
    let hosts_str = match hosts_str.rfind('@') {
        Some(idx) => &hosts_str[idx + 1..],
        None => hosts_str,
    };
    if hosts_str.is_empty() {
        return Vec::new();
    }

    let host_array: Vec<&str> = hosts_str.split(HOSTS_SEPARATOR).collect();
    let mut host_list = Vec::with_capacity(host_array.len());

    for (i, raw_host) in host_array.iter().enumerate() {
        let host = if single_writer {
            let role = if i == 0 {
                HostRole::Writer
            } else {
                HostRole::Reader
            };
            parse_host_port_pair_with_role(raw_host, role)
        } else {
            parse_host_port_pair(raw_host)
        };

        if !host.host.is_empty() {
            host_list.push(host);
        }
    }

    host_list
}

/// Parse a single `host:port` pair, inferring the role from the RDS URL type.
///
/// Reader cluster URLs produce [`HostRole::Reader`]; all others produce
/// [`HostRole::Writer`].
pub fn parse_host_port_pair(url: &str) -> HostSpec {
    let (host_part, port_part) = split_host_port(url);
    let url_type = rds_utils::identify_rds_type(host_part);
    let role = if url_type == RdsUrlType::RdsReaderCluster {
        HostRole::Reader
    } else {
        HostRole::Writer
    };
    build_host_spec(host_part, port_part, role)
}

/// Parse a single `host:port` pair with an explicit role.
pub fn parse_host_port_pair_with_role(url: &str, role: HostRole) -> HostSpec {
    let (host_part, port_part) = split_host_port(url);
    build_host_spec(host_part, port_part, role)
}

/// Parse a region-prefixed URL in the format `[region]host:port`.
///
/// Used by Aurora Global DB for multi-region endpoints. If no explicit `[region]`
/// prefix is present, attempts to extract the region from the RDS hostname.
///
/// # Errors
///
/// Returns an error if:
/// - The URL doesn't match the expected pattern
/// - No host can be extracted
/// - No region can be determined (neither from prefix nor from the hostname)
pub fn parse_host_port_pair_with_region_prefix(
    url: &str,
) -> Result<(String, HostSpec), ConnectionUrlParseError> {
    let Some(caps) = URL_WITH_REGION_PATTERN.captures(url) else {
        return Err(ConnectionUrlParseError::InvalidUrl(url.to_string()));
    };

    let host = caps.name("domain").map(|m| m.as_str()).unwrap_or("");

    if host.is_empty() {
        return Err(ConnectionUrlParseError::MissingHost(url.to_string()));
    }

    let region = match caps.name("region").map(|m| m.as_str().to_string()) {
        Some(r) if !r.is_empty() => r,
        _ => {
            // Fall back to extracting region from the hostname
            match rds_utils::get_rds_region(host) {
                Some(r) if !r.is_empty() => r,
                _ => return Err(ConnectionUrlParseError::MissingRegion(url.to_string())),
            }
        }
    };

    let port_str = caps.name("port").map(|m| m.as_str());
    let port = port_str
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(NO_PORT);

    let url_type = rds_utils::identify_rds_type(host);
    let role = if url_type == RdsUrlType::RdsReaderCluster {
        HostRole::Reader
    } else {
        HostRole::Writer
    };

    let host_id = rds_utils::get_rds_instance_id(host).unwrap_or_default();

    let spec = HostSpecBuilder::new()
        .host(host)
        .port(port)
        .host_id(host_id)
        .role(role)
        .build()
        .expect("host is always set");

    Ok((region, spec))
}

/// Extract the database name from a URL.
///
/// Expects the format: `protocol//hosts/database?params`
/// Returns `None` if no database is present in the URL.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "URL-level parsing with no caller yet")
)]
pub fn parse_database_from_url(url: &str) -> Option<String> {
    // Split on "//" to get past the protocol, then take the path portion
    let after_protocol = url.split("//").nth(1)?;
    // Remove query string
    let path_part = after_protocol.split('?').next()?;
    // Split on "/" — first part is hosts, second is database
    let mut segments = path_part.splitn(3, '/');
    // Skip the hosts segment
    segments.next();
    let db = segments.next().filter(|s| !s.is_empty())?;
    Some(db.to_string())
}

/// Extract query parameters from the URL into a [`Properties`] bag.
///
/// Parses the query string portion (after `?`) of the URL. Parameters are
/// split by `&` and values are URL-decoded. Empty values are supported
/// (e.g., `key=` produces an empty string value).
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "URL-level parsing with no caller yet")
)]
pub fn parse_properties_from_url(url: &str, props: &mut Properties) {
    let Some(query_start) = url.find('?') else {
        return;
    };
    let query = &url[query_start + 1..];
    if query.is_empty() {
        return;
    }

    for param in query.split('&') {
        let Some(eq_pos) = param.find('=') else {
            // Parameter with no value: store with empty string
            if !param.is_empty() {
                props.set(param, "");
            }
            continue;
        };

        let key = &param[..eq_pos];
        let raw_value = &param[eq_pos + 1..];

        // URL-decode the value
        let value = url_decode(raw_value);

        // Handle empty quoted strings: "  " → ""
        let value = if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
            let inner = &value[1..value.len() - 1];
            if inner.trim().is_empty() {
                String::new()
            } else {
                value
            }
        } else {
            value
        };

        if !key.is_empty() {
            props.set(key, value);
        }
    }
}

/// Extract the protocol prefix from a URL (everything up to and including `//`).
///
/// # Errors
///
/// Returns [`ConnectionUrlParseError::MissingProtocol`] if `//` is not found.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "URL-level parsing with no caller yet")
)]
pub fn get_protocol(url: &str) -> Result<&str, ConnectionUrlParseError> {
    let index = url.find("//");
    match index {
        Some(i) => Ok(&url[..i + 2]),
        None => Err(ConnectionUrlParseError::MissingProtocol(url.to_string())),
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Split a `host:port` or `host:port/db` string into (host, optional port string).
/// Splits on the first `:` only (limit 2).
fn split_host_port(url: &str) -> (&str, Option<&str>) {
    let trimmed = url.trim();
    match trimmed.find(HOST_PORT_SEPARATOR) {
        Some(idx) => {
            let host = &trimmed[..idx];
            let port_and_rest = &trimmed[idx + 1..];
            if port_and_rest.is_empty() {
                (host, None)
            } else {
                (host, Some(port_and_rest))
            }
        }
        None => (trimmed, None),
    }
}

/// Build a [`HostSpec`] from parsed components.
fn build_host_spec(host: &str, port_str: Option<&str>, role: HostRole) -> HostSpec {
    let host_id = rds_utils::get_rds_instance_id(host).unwrap_or_default();
    let port = parse_port(port_str);

    HostSpecBuilder::new()
        .host(host)
        .port(port)
        .host_id(host_id)
        .role(role)
        .build()
        .expect("host is always set")
}

/// Parse a port string to u16. Handles `port/database` format by taking only
/// the numeric part before any `/`.
fn parse_port(port_str: Option<&str>) -> u16 {
    let Some(raw) = port_str else {
        return NO_PORT;
    };
    // Handle "5432/dbname" — take only the part before "/"
    let numeric = raw.split('/').next().unwrap_or("");
    numeric.parse::<u16>().unwrap_or(NO_PORT)
}

/// URL-decode a string. On failure, returns the original string.
fn url_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8()
        .map(|cow| cow.into_owned())
        .unwrap_or_else(|_| s.to_string())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    // -- get_hosts_from_connection_url --

    #[test]
    fn single_host_url() {
        let url = "postgresql://instance-1.abc123.us-east-1.rds.amazonaws.com:5432/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(
            hosts[0].host,
            "instance-1.abc123.us-east-1.rds.amazonaws.com"
        );
        assert_eq!(hosts[0].port, 5432);
        assert_eq!(hosts[0].role, HostRole::Writer);
        assert_eq!(hosts[0].host_id, "instance-1");
    }

    #[test]
    fn multi_host_url_inferred_roles() {
        let url = "postgresql://writer.cluster-abc.us-east-1.rds.amazonaws.com:5432,reader.cluster-ro-abc.us-east-1.rds.amazonaws.com:5432/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 2);
        assert_eq!(hosts[0].role, HostRole::Writer);
        assert_eq!(hosts[1].role, HostRole::Reader);
    }

    #[test]
    fn multi_host_url_single_writer_mode() {
        let url = "postgresql://instance-1:5432,instance-2:5432,instance-3:5432/mydb";
        let hosts = get_hosts_from_connection_url(url, true);
        assert_eq!(hosts.len(), 3);
        assert_eq!(hosts[0].role, HostRole::Writer);
        assert_eq!(hosts[1].role, HostRole::Reader);
        assert_eq!(hosts[2].role, HostRole::Reader);
    }

    #[test]
    fn url_without_port() {
        let url = "postgresql://my-host.abc123.us-east-1.rds.amazonaws.com/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].port, NO_PORT);
    }

    #[rstest]
    #[case("postgresql:///mydb")]
    #[case("not a url at all")]
    fn url_returns_empty_hosts(#[case] url: &str) {
        let hosts = get_hosts_from_connection_url(url, false);
        assert!(hosts.is_empty());
    }

    #[test]
    fn reader_cluster_url_gets_reader_role() {
        let url = "postgresql://my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com:5432/db";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].role, HostRole::Reader);
    }

    #[test]
    fn url_with_userinfo_strips_credentials() {
        let url = "postgres://user:pass@atlas-pg-cl.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com:5432/postgres";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(
            hosts[0].host,
            "atlas-pg-cl.cluster-cx422ywmsto6.us-east-2.rds.amazonaws.com"
        );
        assert_eq!(hosts[0].port, 5432);
        assert_eq!(hosts[0].role, HostRole::Writer);
    }

    #[test]
    fn url_with_userinfo_no_port() {
        let url = "postgres://user:pass@my-host.abc123.us-east-1.rds.amazonaws.com/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].host, "my-host.abc123.us-east-1.rds.amazonaws.com");
        assert_eq!(hosts[0].port, NO_PORT);
    }

    // -- parse_host_port_pair --

    #[rstest]
    #[case(
        "instance-1.abc123.us-east-1.rds.amazonaws.com:5432",
        "instance-1.abc123.us-east-1.rds.amazonaws.com",
        5432,
        "instance-1",
        HostRole::Writer
    )]
    #[case(
        "instance-1.abc123.us-east-1.rds.amazonaws.com",
        "instance-1.abc123.us-east-1.rds.amazonaws.com",
        NO_PORT,
        "instance-1",
        HostRole::Writer
    )]
    #[case(
        "my-cluster.cluster-ro-abc.us-east-1.rds.amazonaws.com",
        "my-cluster.cluster-ro-abc.us-east-1.rds.amazonaws.com",
        NO_PORT,
        "",
        HostRole::Reader
    )]
    fn parse_host_port_pair_cases(
        #[case] input: &str,
        #[case] expected_host: &str,
        #[case] expected_port: u16,
        #[case] expected_host_id: &str,
        #[case] expected_role: HostRole,
    ) {
        let spec = parse_host_port_pair(input);
        assert_eq!(spec.host, expected_host);
        assert_eq!(spec.port, expected_port);
        assert_eq!(spec.host_id, expected_host_id);
        assert_eq!(spec.role, expected_role);
    }

    // -- parse_host_port_pair_with_role --

    #[test]
    fn parse_with_explicit_role() {
        let spec = parse_host_port_pair_with_role("some-host:3306", HostRole::Reader);
        assert_eq!(spec.host, "some-host");
        assert_eq!(spec.port, 3306);
        assert_eq!(spec.role, HostRole::Reader);
    }

    // -- parse_host_port_pair_with_region_prefix --

    #[rstest]
    #[case(
        "[us-east-2]instance-1.abc123.us-east-2.rds.amazonaws.com:5432",
        "us-east-2",
        "instance-1.abc123.us-east-2.rds.amazonaws.com",
        5432
    )]
    #[case(
        "instance-1.abc123.us-east-2.rds.amazonaws.com:5432",
        "us-east-2",
        "instance-1.abc123.us-east-2.rds.amazonaws.com",
        5432
    )]
    #[case(
        "[test-region]?.xyz.us-east-2.rds.amazonaws.com",
        "test-region",
        "?.xyz.us-east-2.rds.amazonaws.com",
        NO_PORT
    )]
    #[case(
        "[us-west-2]?.custom-domain.com:9999",
        "us-west-2",
        "?.custom-domain.com",
        9999
    )]
    fn region_prefix_valid_cases(
        #[case] input: &str,
        #[case] expected_region: &str,
        #[case] expected_host: &str,
        #[case] expected_port: u16,
    ) {
        let (region, spec) = parse_host_port_pair_with_region_prefix(input).unwrap();
        assert_eq!(region, expected_region);
        assert_eq!(spec.host, expected_host);
        assert_eq!(spec.port, expected_port);
    }

    #[test]
    fn region_prefix_missing_region_non_rds() {
        let result = parse_host_port_pair_with_region_prefix("?.custom-domain.com");
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            ConnectionUrlParseError::MissingRegion(_)
        ));
    }

    // -- parse_database_from_url --

    #[rstest]
    #[case("postgresql://host:5432/mydb?param=val", Some("mydb".to_string()))]
    #[case("postgresql://host:5432?param=val", None)]
    #[case("postgresql://host:5432/", None)]
    #[case("proto://host", None)]
    #[case("proto://host/", None)]
    #[case("proto:///db", Some("db".to_string()))]
    #[case("proto://", None)]
    #[case("proto://host:5432/db/extra", Some("db".to_string()))]
    fn parse_database_cases(#[case] url: &str, #[case] expected: Option<String>) {
        assert_eq!(parse_database_from_url(url), expected);
    }

    // -- parse_properties_from_url --

    #[rstest]
    #[case("proto://host/db?user=admin&port=5432", "user", Some("admin"))]
    #[case("proto://host/db?user=admin&port=5432", "port", Some("5432"))]
    #[case(
        "proto://host/db?password=hello%20world",
        "password",
        Some("hello world")
    )]
    #[case("proto://host/db?key=", "key", Some(""))]
    #[case("proto://host/db?flagonly", "flagonly", Some(""))]
    #[case("proto://host/db?param=%22%20%22", "param", Some(""))]
    #[case("proto://host/db?a=b=c", "a", Some("b=c"))]
    #[case("proto://host/db?key=%22", "key", Some("\""))]
    #[case("proto://host/db?key=%22%22", "key", Some(""))]
    fn parse_properties_cases(
        #[case] url: &str,
        #[case] key: &str,
        #[case] expected: Option<&str>,
    ) {
        let mut props = Properties::new();
        parse_properties_from_url(url, &mut props);
        assert_eq!(props.get(key), expected);
    }

    #[test]
    fn parse_properties_no_query_string() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db", &mut props);
        assert!(props.is_empty());
    }

    #[test]
    fn parse_properties_empty_query_string() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?", &mut props);
        assert!(props.is_empty());
    }

    // -- get_protocol --

    #[rstest]
    #[case("postgresql://host:5432/db", "postgresql://")]
    #[case("//", "//")]
    fn get_protocol_valid(#[case] url: &str, #[case] expected: &str) {
        assert_eq!(get_protocol(url).unwrap(), expected);
    }

    #[test]
    fn get_protocol_missing() {
        let proto = get_protocol("no-protocol-here");
        assert!(matches!(
            proto.unwrap_err(),
            ConnectionUrlParseError::MissingProtocol(_)
        ));
    }

    // -- split_host_port --

    #[rstest]
    #[case("myhost:5432", "myhost", Some("5432"))]
    #[case("myhost:5432/db", "myhost", Some("5432/db"))]
    #[case("myhost", "myhost", None)]
    #[case(":5432", "", Some("5432"))] // colon at start, empty host
    #[case("host:", "host", None)] // colon at end, empty port
    #[case(":", "", None)] // only a colon
    fn split_host_port_cases(
        #[case] input: &str,
        #[case] expected_host: &str,
        #[case] expected_port: Option<&str>,
    ) {
        let (host, port) = split_host_port(input);
        assert_eq!(host, expected_host);
        assert_eq!(port, expected_port);
    }

    // -- parse_port --

    #[rstest]
    #[case(Some("5432"), 5432)]
    #[case(Some("5432/mydb"), 5432)]
    #[case(Some("notanumber"), NO_PORT)]
    #[case(None, NO_PORT)]
    fn parse_port_cases(#[case] input: Option<&str>, #[case] expected: u16) {
        assert_eq!(parse_port(input), expected);
    }
}
