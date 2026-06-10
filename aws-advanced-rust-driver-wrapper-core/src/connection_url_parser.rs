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
    Regex::new(
        r"(?P<protocol>[\w(\-)?+:%]+)\s*(?://(?P<hosts>[^/?#]*))?\s*(?:[/?#].*)?",
    )
    .unwrap()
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionUrlParseError {
    /// The URL string could not be parsed.
    InvalidUrl(String),
    /// A host could not be extracted from the URL segment.
    MissingHost(String),
    /// An AWS region could not be determined from the URL segment.
    MissingRegion(String),
    /// No protocol prefix (e.g., `jdbc:postgresql://`) was found.
    MissingProtocol(String),
}

impl std::fmt::Display for ConnectionUrlParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidUrl(url) => write!(f, "cannot parse URL: {}", url),
            Self::MissingHost(url) => write!(f, "cannot extract host from: {}", url),
            Self::MissingRegion(url) => write!(f, "cannot determine AWS region from: {}", url),
            Self::MissingProtocol(url) => write!(f, "protocol not found in URL: {}", url),
        }
    }
}

impl std::error::Error for ConnectionUrlParseError {}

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
pub fn get_hosts_from_connection_url(url: &str, single_writer: bool) -> Vec<HostSpec> {
    let Some(caps) = CONNECTION_STRING_PATTERN.captures(url) else {
        return Vec::new();
    };

    let Some(hosts_match) = caps.name("hosts") else {
        return Vec::new();
    };

    let hosts_str = hosts_match.as_str().trim();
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

    let host = caps
        .name("domain")
        .map(|m| m.as_str())
        .unwrap_or("");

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
    let port = port_str.and_then(|p| p.parse::<u16>().ok()).unwrap_or(NO_PORT);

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
pub fn parse_database_from_url(url: &str) -> Option<String> {
    // Split on "//" to get past the protocol, then take the path portion
    let after_protocol = url.split("//").nth(1)?;
    // Remove query string
    let path_part = after_protocol.split('?').next()?;
    // Split on "/" — first part is hosts, second is database
    let segments: Vec<&str> = path_part.split('/').collect();
    if segments.len() <= 1 {
        return None;
    }
    let db = segments[1];
    if db.is_empty() {
        return None;
    }
    Some(db.to_string())
}

/// Extract query parameters from the URL into a [`Properties`] bag.
///
/// Parses the query string portion (after `?`) of the URL. Parameters are
/// split by `&` and values are URL-decoded. Empty values are supported
/// (e.g., `key=` produces an empty string value).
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
        let value = if value.starts_with('"') && value.ends_with('"') {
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
                Some((host, Some(port_and_rest)))
                    .unwrap_or((trimmed, None))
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

    // -- get_hosts_from_connection_url --

    #[test]
    fn single_host_url() {
        let url = "jdbc:postgresql://instance-1.abc123.us-east-1.rds.amazonaws.com:5432/mydb";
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
        let url = "jdbc:postgresql://writer.cluster-abc.us-east-1.rds.amazonaws.com:5432,reader.cluster-ro-abc.us-east-1.rds.amazonaws.com:5432/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 2);
        assert_eq!(hosts[0].role, HostRole::Writer);
        assert_eq!(hosts[1].role, HostRole::Reader);
    }

    #[test]
    fn multi_host_url_single_writer_mode() {
        let url = "jdbc:postgresql://instance-1:5432,instance-2:5432,instance-3:5432/mydb";
        let hosts = get_hosts_from_connection_url(url, true);
        assert_eq!(hosts.len(), 3);
        assert_eq!(hosts[0].role, HostRole::Writer);
        assert_eq!(hosts[1].role, HostRole::Reader);
        assert_eq!(hosts[2].role, HostRole::Reader);
    }

    #[test]
    fn url_without_port() {
        let url = "jdbc:postgresql://my-host.abc123.us-east-1.rds.amazonaws.com/mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].port, NO_PORT);
    }

    #[test]
    fn url_no_hosts() {
        let url = "jdbc:postgresql:///mydb";
        let hosts = get_hosts_from_connection_url(url, false);
        assert!(hosts.is_empty());
    }

    #[test]
    fn invalid_url_returns_empty() {
        let hosts = get_hosts_from_connection_url("not a url at all", false);
        // The regex is quite permissive, but with no // there are no hosts
        assert!(hosts.is_empty());
    }

    #[test]
    fn reader_cluster_url_gets_reader_role() {
        let url = "jdbc:postgresql://my-cluster.cluster-ro-abc123.us-east-1.rds.amazonaws.com:5432/db";
        let hosts = get_hosts_from_connection_url(url, false);
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].role, HostRole::Reader);
    }

    // -- parse_host_port_pair --

    #[test]
    fn parse_host_port_pair_with_port() {
        let spec = parse_host_port_pair("instance-1.abc123.us-east-1.rds.amazonaws.com:5432");
        assert_eq!(spec.host, "instance-1.abc123.us-east-1.rds.amazonaws.com");
        assert_eq!(spec.port, 5432);
        assert_eq!(spec.host_id, "instance-1");
        assert_eq!(spec.role, HostRole::Writer);
    }

    #[test]
    fn parse_host_port_pair_without_port() {
        let spec = parse_host_port_pair("instance-1.abc123.us-east-1.rds.amazonaws.com");
        assert_eq!(spec.host, "instance-1.abc123.us-east-1.rds.amazonaws.com");
        assert_eq!(spec.port, NO_PORT);
    }

    #[test]
    fn parse_host_port_pair_reader_cluster() {
        let spec = parse_host_port_pair("my-cluster.cluster-ro-abc.us-east-1.rds.amazonaws.com");
        assert_eq!(spec.role, HostRole::Reader);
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

    #[test]
    fn region_prefix_explicit() {
        let result = parse_host_port_pair_with_region_prefix(
            "[us-east-2]instance-1.abc123.us-east-2.rds.amazonaws.com:5432",
        );
        let (region, spec) = result.unwrap();
        assert_eq!(region, "us-east-2");
        assert_eq!(spec.host, "instance-1.abc123.us-east-2.rds.amazonaws.com");
        assert_eq!(spec.port, 5432);
    }

    #[test]
    fn region_prefix_inferred_from_hostname() {
        let result = parse_host_port_pair_with_region_prefix(
            "instance-1.abc123.us-east-2.rds.amazonaws.com:5432",
        );
        let (region, spec) = result.unwrap();
        assert_eq!(region, "us-east-2");
        assert_eq!(spec.host, "instance-1.abc123.us-east-2.rds.amazonaws.com");
        assert_eq!(spec.port, 5432);
    }

    #[test]
    fn region_prefix_no_port() {
        let result = parse_host_port_pair_with_region_prefix(
            "[test-region]?.xyz.us-east-2.rds.amazonaws.com",
        );
        let (region, spec) = result.unwrap();
        assert_eq!(region, "test-region");
        assert_eq!(spec.port, NO_PORT);
    }

    #[test]
    fn region_prefix_custom_domain_with_region() {
        let result = parse_host_port_pair_with_region_prefix("[us-west-2]?.custom-domain.com:9999");
        let (region, spec) = result.unwrap();
        assert_eq!(region, "us-west-2");
        assert_eq!(spec.host, "?.custom-domain.com");
        assert_eq!(spec.port, 9999);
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

    #[test]
    fn parse_database_present() {
        let db = parse_database_from_url("jdbc:postgresql://host:5432/mydb?param=val");
        assert_eq!(db, Some("mydb".to_string()));
    }

    #[test]
    fn parse_database_absent() {
        let db = parse_database_from_url("jdbc:postgresql://host:5432?param=val");
        assert_eq!(db, None);
    }

    #[test]
    fn parse_database_trailing_slash() {
        let db = parse_database_from_url("jdbc:postgresql://host:5432/");
        assert_eq!(db, None);
    }

    // -- parse_properties_from_url --

    #[test]
    fn parse_properties_basic() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?user=admin&port=5432", &mut props);
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("port"), Some("5432"));
    }

    #[test]
    fn parse_properties_url_encoded() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?password=hello%20world", &mut props);
        assert_eq!(props.get("password"), Some("hello world"));
    }

    #[test]
    fn parse_properties_empty_value() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?key=", &mut props);
        assert_eq!(props.get("key"), Some(""));
    }

    #[test]
    fn parse_properties_no_query_string() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db", &mut props);
        assert!(props.is_empty());
    }

    #[test]
    fn parse_properties_key_without_value() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?flagonly", &mut props);
        assert_eq!(props.get("flagonly"), Some(""));
    }

    #[test]
    fn parse_properties_quoted_empty_string() {
        let mut props = Properties::new();
        parse_properties_from_url("proto://host/db?param=%22%20%22", &mut props);
        // URL-decoded: "param" = "\" \""  which is " " in quotes → empty
        assert_eq!(props.get("param"), Some(""));
    }

    // -- get_protocol --

    #[test]
    fn get_protocol_valid() {
        let proto = get_protocol("jdbc:postgresql://host:5432/db");
        assert_eq!(proto.unwrap(), "jdbc:postgresql://");
    }

    #[test]
    fn get_protocol_missing() {
        let proto = get_protocol("no-protocol-here");
        assert!(proto.is_err());
        assert!(matches!(
            proto.unwrap_err(),
            ConnectionUrlParseError::MissingProtocol(_)
        ));
    }

    // -- split_host_port --

    #[test]
    fn split_host_port_with_port() {
        let (host, port) = split_host_port("myhost:5432");
        assert_eq!(host, "myhost");
        assert_eq!(port, Some("5432"));
    }

    #[test]
    fn split_host_port_with_port_and_db() {
        let (host, port) = split_host_port("myhost:5432/db");
        assert_eq!(host, "myhost");
        assert_eq!(port, Some("5432/db"));
    }

    #[test]
    fn split_host_port_no_port() {
        let (host, port) = split_host_port("myhost");
        assert_eq!(host, "myhost");
        assert_eq!(port, None);
    }

    // -- parse_port --

    #[test]
    fn parse_port_valid() {
        assert_eq!(parse_port(Some("5432")), 5432);
    }

    #[test]
    fn parse_port_with_database() {
        assert_eq!(parse_port(Some("5432/mydb")), 5432);
    }

    #[test]
    fn parse_port_invalid() {
        assert_eq!(parse_port(Some("notanumber")), NO_PORT);
    }

    #[test]
    fn parse_port_none() {
        assert_eq!(parse_port(None), NO_PORT);
    }
}
