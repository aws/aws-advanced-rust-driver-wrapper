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

//! Host, port and region resolution, and the cache key hashes, shared by the plugins that
//! generate RDS IAM tokens.

use std::sync::LazyLock;

use aws_credential_types::Credentials;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::plugins::iam::properties::IAM_REGION;
use crate::properties::Properties;
use crate::rds_utils;

/// Resolve the host used to generate the token.
/// Priority: the `iamHost` override, then the target host.
pub(crate) fn get_iam_host(iam_host: Option<&str>, host_spec: &HostSpec) -> String {
    match iam_host {
        Some(host) if !host.is_empty() => host.to_string(),
        _ => host_spec.host.clone(),
    }
}

/// Resolve the port used to generate the token.
/// Priority: the `iamDefaultPort` override, then the target port, then the dialect default.
pub(crate) fn get_iam_port(
    iam_default_port: Option<i64>,
    host_spec: &HostSpec,
    dialect_default_port: u16,
) -> u16 {
    if let Some(port) = iam_default_port
        && port > 0
        && port <= u16::MAX as i64
    {
        return port as u16;
    }

    if host_spec.is_port_specified() {
        return host_spec.port;
    }

    dialect_default_port
}

/// The `iamRegion` property, when set to a non-empty value.
///
/// An explicit region always wins: callers check this before reading a region
/// from the hostname or looking one up for a global writer endpoint.
pub(crate) fn get_iam_region_property(props: &Properties) -> Option<&str> {
    IAM_REGION
        .get_string(props)
        .filter(|region| !region.is_empty())
}

/// The region in an RDS hostname.
///
/// A global writer endpoint carries none; see [`super::gdb_region`].
pub(crate) fn get_region_from_host(host: &str) -> Result<String, PluginError> {
    rds_utils::get_rds_region(host).ok_or_else(|| region_not_found(host))
}

/// The error for a host whose signing region cannot be determined.
pub(crate) fn region_not_found(host: &str) -> PluginError {
    PluginError::configuration(format!(
        "Unable to determine the connection region for '{host}'. If you are using a \
         non-standard RDS URL, please set the '{}' property.",
        IAM_REGION.name
    ))
}

// Per process: cache keys are only compared in memory, so they need not be stable across runs.
static CACHE_KEY_HMAC_SECRET: LazyLock<[u8; 32]> = LazyLock::new(rand::random);

fn cache_key_hmac(parts: &[&str]) -> String {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&*CACHE_KEY_HMAC_SECRET)
        .expect("HMAC accepts any key length");
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            mac.update(&[0]);
        }
        mac.update(part.as_bytes());
    }
    mac.finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A keyed hash of a secret, so it can be part of a cache key without being kept in it.
pub(crate) fn hash_cache_key_secret(secret: &str) -> String {
    cache_key_hmac(&[secret])
}

/// A keyed hash of the access key ID, secret and session token. The secret is included so
/// a connection with the right access key ID and a wrong secret misses the cache.
pub(crate) fn credentials_identity(credentials: &Credentials) -> String {
    let mut parts = vec![credentials.access_key_id(), credentials.secret_access_key()];
    parts.extend(credentials.session_token());
    cache_key_hmac(&parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::{HostRole, NO_PORT};
    use rstest::*;

    const DIALECT_DEFAULT_PORT: u16 = 5432;

    #[rstest]
    #[case::separator(("ab", "c", None), ("a", "bc", None))]
    #[case::session_token(("a", "b", None), ("a", "b", Some("t")))]
    #[case::secret(("a", "b", None), ("a", "c", None))]
    fn credentials_identity_separates(
        #[case] left: (&str, &str, Option<&str>),
        #[case] right: (&str, &str, Option<&str>),
    ) {
        let identity = |(akid, secret, token): (&str, &str, Option<&str>)| {
            credentials_identity(&Credentials::new(
                akid,
                secret,
                token.map(str::to_string),
                None,
                "t",
            ))
        };
        assert_ne!(identity(left), identity(right));
    }

    #[rstest]
    fn credentials_identity_does_not_contain_the_credentials() {
        let identity = credentials_identity(&Credentials::new(
            "AKIAEXAMPLE",
            "secret-value",
            None,
            None,
            "t",
        ));
        assert!(!identity.contains("AKIAEXAMPLE") && !identity.contains("secret-value"));
    }

    fn host_spec(host: &str, port: u16) -> HostSpec {
        HostSpec::new(
            "instance-1".to_string(),
            host.to_string(),
            port,
            HostRole::Writer,
            100,
        )
    }

    #[rstest]
    fn get_iam_host_prefers_the_override() {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", 5432);
        assert_eq!(
            get_iam_host(Some("override.example.com"), &spec),
            "override.example.com"
        );
    }

    #[rstest]
    #[case::none(None)]
    #[case::empty(Some(""))]
    fn get_iam_host_falls_back_to_the_target_host(#[case] iam_host: Option<&str>) {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", 5432);
        assert_eq!(
            get_iam_host(iam_host, &spec),
            "db.us-east-1.rds.amazonaws.com"
        );
    }

    #[rstest]
    #[case::override_wins(Some(5432), 3306, 5432)]
    #[case::target_port(None, 3306, 3306)]
    #[case::dialect_default(None, NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::negative_override(Some(-1), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::zero_override(Some(0), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::above_u16_max(Some(70000), NO_PORT, DIALECT_DEFAULT_PORT)]
    #[case::u16_max_plus_two(Some(65537), NO_PORT, DIALECT_DEFAULT_PORT)]
    fn get_iam_port_resolution(
        #[case] iam_default_port: Option<i64>,
        #[case] target_port: u16,
        #[case] expected: u16,
    ) {
        let spec = host_spec("db.us-east-1.rds.amazonaws.com", target_port);
        assert_eq!(
            get_iam_port(iam_default_port, &spec, DIALECT_DEFAULT_PORT),
            expected
        );
    }

    // ─── get_iam_region_property ────────────────────────────────────────────

    fn props_with_region(region: &str) -> Properties {
        let mut props = Properties::new();
        props.set("iamRegion", region);
        props
    }

    #[rstest]
    #[case::set(props_with_region("us-west-2"), Some("us-west-2"))]
    #[case::unset(Properties::new(), None)]
    #[case::empty(props_with_region(""), None)]
    fn only_a_non_empty_iam_region_counts(
        #[case] props: Properties,
        #[case] expected: Option<&str>,
    ) {
        assert_eq!(get_iam_region_property(&props), expected);
    }

    // ─── get_region_from_host ───────────────────────────────────────────────

    #[rstest]
    fn the_region_is_read_from_the_hostname() {
        assert_eq!(
            get_region_from_host("mydb.cluster-abc123.ap-southeast-2.rds.amazonaws.com").unwrap(),
            "ap-southeast-2"
        );
    }

    #[rstest]
    #[case::non_rds("localhost")]
    #[case::global_writer("my-global-db.global-abc123.global.rds.amazonaws.com")]
    fn a_host_without_a_region_is_an_error(#[case] host: &str) {
        let message = get_region_from_host(host).unwrap_err().to_string();
        assert!(message.contains("Unable to determine the connection region"));
        assert!(message.contains(host));
        assert!(message.contains("iamRegion"));
    }
}
