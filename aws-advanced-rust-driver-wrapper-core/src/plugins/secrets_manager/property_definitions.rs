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

//! Configuration for the AWS Secrets Manager plugins.
//!
//! Defines the wrapper property constants (shared by every Secrets Manager
//! plugin variant) and [`SecretsManagerConfig`], which is parsed from the
//! connection `Properties` at open time. This mirrors the field resolution done
//! in the Java `AwsSecretsManagerConnectionPlugin` constructor.

use std::sync::LazyLock;
use std::time::Duration;

use regex::Regex;

use crate::PluginError;
use crate::properties::{Properties, WrapperProperty};

/// Default Secrets Manager credentials' expiration time, in seconds (15m - 30s).
pub const DEFAULT_CREDENTIALS_EXPIRATION_SEC: &str = "870";

/// How long a cached secret is retained before the cache disposes of it,
/// independent of the credential expiration. Mirrors Java's
/// `CACHE_DISPOSAL_TIME_NANO` of 30 minutes.
pub const CACHE_DISPOSAL_TIME: Duration = Duration::from_secs(30 * 60);

/// The name or the ARN of the secret to retrieve.
pub const SECRET_ID: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretId",
    None,
    "The name or the ARN of the secret to retrieve.",
);

/// The region of the secret to retrieve.
pub const REGION: WrapperProperty = WrapperProperty::new(
    "secretsManagerRegion",
    Some("us-east-1"),
    "The region of the secret to retrieve.",
);

/// The endpoint of the secret to retrieve.
pub const ENDPOINT: WrapperProperty = WrapperProperty::new(
    "secretsManagerEndpoint",
    None,
    "The endpoint of the secret to retrieve.",
);

/// The key in the JSON secret that contains the username for database connection.
pub const SECRET_USERNAME: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretUsernameProperty",
    Some("username"),
    "Set this value to be the key in the JSON secret that contains the username for database connection.",
);

/// The key in the JSON secret that contains the password for database connection.
pub const SECRET_PASSWORD: WrapperProperty = WrapperProperty::new(
    "secretsManagerSecretPasswordProperty",
    Some("password"),
    "Set this value to be the key in the JSON secret that contains the password for database connection.",
);

/// Secrets Manager credentials' expiration time in seconds.
pub const EXPIRATION_SEC: WrapperProperty = WrapperProperty::new(
    "secretsManagerExpirationTimeSec",
    Some(DEFAULT_CREDENTIALS_EXPIRATION_SEC),
    "Secrets Manager credentials' expiration time in seconds.",
);

/// Pattern used to extract the region from a Secrets Manager ARN. Mirrors the
/// Java `SECRETS_ARN_PATTERN`.
static SECRETS_ARN_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^arn:aws:secretsmanager:(?<region>[^:\n]*):[^:\n]*:([^:/\n]*[:/])?(.*)$")
        .expect("Secrets Manager ARN pattern is a valid regex")
});

/// The cache key for a secret: the secret id paired with the resolved region.
///
/// Mirrors Java's `Pair<secretId, region>` cache key. Two plugin instances that
/// resolve to the same `(secret_id, region)` share the same cached credentials.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SecretKey {
    secret_id: String,
    region: String,
}

impl SecretKey {
    pub fn new(secret_id: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            secret_id: secret_id.into(),
            region: region.into(),
        }
    }

    pub fn secret_id(&self) -> &str {
        &self.secret_id
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    /// The string used as the shared `StorageService` cache key.
    ///
    /// The Java cache keys on the `(secretId, region)` pair; here we render that
    /// pair to a single string since the cache is keyed by `String`.
    pub fn cache_key(&self) -> String {
        format!("{}/{}", self.region, self.secret_id)
    }
}

/// Resolved configuration for a Secrets Manager plugin, parsed from the
/// connection `Properties`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretsManagerConfig {
    /// The `(secret_id, region)` cache key.
    pub key: SecretKey,
    /// Optional custom Secrets Manager endpoint override.
    pub endpoint: Option<String>,
    /// The JSON key that holds the username in the secret payload.
    pub secret_username_key: String,
    /// The JSON key that holds the password in the secret payload.
    pub secret_password_key: String,
    /// How long fetched credentials remain valid before they are considered
    /// stale. Already clamped by the plugin's [`RefreshStrategy`].
    pub expiration: Duration,
}

impl SecretsManagerConfig {
    /// Parse and validate the Secrets Manager configuration from `props`.
    ///
    /// The `resolve_expiration` closure lets each plugin variant clamp the
    /// configured expiration (e.g. the SWR variant enforces a minimum). It
    /// receives the configured value in seconds and returns the effective value
    /// in seconds. Mirrors Java's `resolveSecretExpirationTime`.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Configuration`] if `secretsManagerSecretId` is
    /// missing, if the region cannot be resolved from the property or the ARN,
    /// or if either JSON key is configured to an empty string.
    pub fn from_props(
        props: &Properties,
        resolve_expiration: impl FnOnce(i64) -> i64,
    ) -> Result<Self, PluginError> {
        let secret_id = SECRET_ID
            .get_string(props)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                PluginError::configuration(format!(
                    "Missing required configuration parameter: {}",
                    SECRET_ID.name
                ))
            })?
            .to_string();

        let region = resolve_region(props, &secret_id)?;

        let secret_username_key = SECRET_USERNAME
            .get_string(props)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                PluginError::configuration(format!("{} shouldn't be empty", SECRET_USERNAME.name))
            })?
            .to_string();

        let secret_password_key = SECRET_PASSWORD
            .get_string(props)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                PluginError::configuration(format!("{} shouldn't be empty", SECRET_PASSWORD.name))
            })?
            .to_string();

        let configured_expiration = EXPIRATION_SEC
            .get_i64(props)
            .unwrap_or_else(|| DEFAULT_CREDENTIALS_EXPIRATION_SEC.parse().unwrap());
        let effective_expiration = resolve_expiration(configured_expiration).max(0);

        let endpoint = ENDPOINT
            .get_string(props)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());

        Ok(Self {
            key: SecretKey::new(secret_id, region),
            endpoint,
            secret_username_key,
            secret_password_key,
            expiration: Duration::from_secs(effective_expiration as u64),
        })
    }
}

/// Resolve the region from the `secretsManagerRegion` property, falling back to
/// the region embedded in the secret ARN. Mirrors the Java constructor's region
/// resolution.
fn resolve_region(props: &Properties, secret_id: &str) -> Result<String, PluginError> {
    // The property has a non-empty default ("us-east-1"), so an explicitly-set
    // empty value is treated as "not set" and we fall back to the ARN.
    if let Some(region) = REGION.get_string(props).filter(|s| !s.is_empty())
        && props.contains_key(REGION.name)
    {
        return Ok(region.to_string());
    }

    if let Some(region) = region_from_arn(secret_id) {
        return Ok(region);
    }

    // Fall back to the property default when neither an explicit region nor an
    // ARN region is available.
    if let Some(region) = REGION.get_string(props).filter(|s| !s.is_empty()) {
        return Ok(region.to_string());
    }

    Err(PluginError::configuration(format!(
        "Missing required configuration parameter: {}",
        REGION.name
    )))
}

/// Extract the region component from a Secrets Manager ARN, if `secret_id` is an ARN.
fn region_from_arn(secret_id: &str) -> Option<String> {
    let caps = SECRETS_ARN_PATTERN.captures(secret_id)?;
    let region = caps.name("region")?.as_str();
    if region.is_empty() {
        None
    } else {
        Some(region.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props_with(pairs: &[(&str, &str)]) -> Properties {
        let mut props = Properties::new();
        for (k, v) in pairs {
            props.set(*k, *v);
        }
        props
    }

    /// The identity expiration resolver used by the (future) base plugin.
    fn identity(secs: i64) -> i64 {
        secs
    }

    #[test]
    fn from_props_parses_minimal_config() {
        let props = props_with(&[(SECRET_ID.name, "my-secret")]);
        let config = SecretsManagerConfig::from_props(&props, identity).unwrap();

        assert_eq!(config.key.secret_id(), "my-secret");
        assert_eq!(config.key.region(), "us-east-1"); // default
        assert_eq!(config.secret_username_key, "username");
        assert_eq!(config.secret_password_key, "password");
        assert_eq!(config.expiration, Duration::from_secs(870));
        assert!(config.endpoint.is_none());
    }

    #[test]
    fn from_props_missing_secret_id_errors() {
        let props = props_with(&[(REGION.name, "us-west-2")]);
        let err = SecretsManagerConfig::from_props(&props, identity).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn from_props_uses_explicit_region() {
        let props = props_with(&[(SECRET_ID.name, "my-secret"), (REGION.name, "eu-west-1")]);
        let config = SecretsManagerConfig::from_props(&props, identity).unwrap();
        assert_eq!(config.key.region(), "eu-west-1");
    }

    #[test]
    fn from_props_resolves_region_from_arn() {
        let arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:MySecret-a1b2c3";
        // No explicit region property set → region must come from the ARN.
        let props = props_with(&[(SECRET_ID.name, arn)]);
        let config = SecretsManagerConfig::from_props(&props, identity).unwrap();
        assert_eq!(config.key.region(), "us-west-2");
    }

    #[test]
    fn from_props_reads_custom_json_keys() {
        let props = props_with(&[
            (SECRET_ID.name, "my-secret"),
            (SECRET_USERNAME.name, "user_name"),
            (SECRET_PASSWORD.name, "pass_word"),
        ]);
        let config = SecretsManagerConfig::from_props(&props, identity).unwrap();
        assert_eq!(config.secret_username_key, "user_name");
        assert_eq!(config.secret_password_key, "pass_word");
    }

    #[test]
    fn from_props_reads_endpoint() {
        let props = props_with(&[
            (SECRET_ID.name, "my-secret"),
            (ENDPOINT.name, "https://secrets.example.com"),
        ]);
        let config = SecretsManagerConfig::from_props(&props, identity).unwrap();
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://secrets.example.com")
        );
    }

    #[test]
    fn from_props_applies_expiration_resolver() {
        let props = props_with(&[(SECRET_ID.name, "my-secret"), (EXPIRATION_SEC.name, "10")]);
        // Simulate the SWR clamp to a minimum of 300s.
        let config = SecretsManagerConfig::from_props(&props, |secs| secs.max(300)).unwrap();
        assert_eq!(config.expiration, Duration::from_secs(300));
    }

    #[test]
    fn cache_key_combines_region_and_secret_id() {
        let key = SecretKey::new("my-secret", "us-east-1");
        assert_eq!(key.cache_key(), "us-east-1/my-secret");
    }

    #[test]
    fn region_from_arn_returns_none_for_plain_name() {
        assert_eq!(region_from_arn("just-a-name"), None);
    }
}
