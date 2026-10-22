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

//! Resolved configuration for client-side column encryption, parsed from the
//! connection `Properties`.
//!
//! Every setting has a wrapper property with a fixed default. Durations are read
//! as whole milliseconds and held as [`jiff::Span`]. Construction is fail-fast:
//! a value out of range (a zero cache size, a non-positive expiration, a
//! non-positive backoff base) or a region that cannot be resolved returns a
//! [`PluginError::Configuration`] whose message names the property but carries no
//! secret.

use jiff::Span;

use crate::PluginError;
use crate::encryption::schema_name::SchemaName;
use crate::encryption::span_to_duration;
use crate::parser::write_mapping::WriteMappingMode;
use crate::properties::{Properties, WrapperProperty};

/// Environment variable consulted first when the region property is unset.
const AWS_REGION_ENV: &str = "AWS_REGION";
/// Environment variable consulted after `AWS_REGION` when the property is unset.
const AWS_DEFAULT_REGION_ENV: &str = "AWS_DEFAULT_REGION";

// Default durations, expressed in whole milliseconds to match the millisecond
// unit every duration property carries.
const DEFAULT_METADATA_CACHE_EXPIRATION_MS: &str = "3600000"; // 60 minutes
const DEFAULT_METADATA_CACHE_REFRESH_INTERVAL_MS: &str = "300000"; // 5 minutes
const DEFAULT_DATA_KEY_CACHE_EXPIRATION_MS: &str = "300000"; // 5 minutes
const DEFAULT_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS: &str = "100";

/// The AWS region hosting the KMS key. Required; falls back to the environment.
pub const KMS_REGION: WrapperProperty = WrapperProperty::new(
    "encryptionKmsRegion",
    None,
    "The AWS region of the KMS key used for client-side column encryption.",
);

/// An optional custom KMS endpoint override.
pub const KMS_ENDPOINT: WrapperProperty = WrapperProperty::new(
    "encryptionKmsEndpoint",
    None,
    "An optional custom KMS endpoint URL.",
);

/// The schema holding the encryption metadata tables.
pub const METADATA_SCHEMA: WrapperProperty = WrapperProperty::new(
    "encryptionMetadataSchema",
    Some("encrypt"),
    "The schema holding the encryption key_storage and encryption_metadata tables.",
);

/// Whether the column metadata cache is enabled. When disabled, the metadata is
/// reloaded before every statement and no background refresh runs; this is
/// intended for debugging and development only.
pub const METADATA_CACHE_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryptionMetadataCacheEnabled",
    Some("true"),
    "Cache column encryption metadata. When false, the metadata is reloaded from the database \
     before every statement. Intended for debugging only; leave enabled in production and lower \
     encryption_metadata_cache_refresh_interval if fresher metadata is needed.",
    &["true", "false"],
);

/// Set once the disabled-cache warning has been logged, so it appears once per
/// process rather than once per connection.
static METADATA_CACHE_DISABLED_WARNED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Logs, once per process, that the metadata cache is disabled.
fn warn_metadata_cache_disabled() {
    use std::sync::atomic::Ordering;
    if !METADATA_CACHE_DISABLED_WARNED.swap(true, Ordering::Relaxed) {
        log::warn!(
            "{} is false: the encryption metadata is reloaded from the database before every \
             statement. Use this for debugging only; enable it in production and lower {} if \
             fresher metadata is needed.",
            METADATA_CACHE_ENABLED.name,
            METADATA_CACHE_REFRESH_INTERVAL.name,
        );
    }
}

/// The maximum age of the metadata index, in milliseconds. A statement that
/// finds the index older than this reloads it before running.
pub const METADATA_CACHE_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "encryptionMetadataCacheExpiration",
    Some(DEFAULT_METADATA_CACHE_EXPIRATION_MS),
    "Maximum age of the metadata cache, in milliseconds. A statement that finds it older reloads it first.",
);

/// How often the metadata cache refreshes in the background, in milliseconds.
pub const METADATA_CACHE_REFRESH_INTERVAL: WrapperProperty = WrapperProperty::new(
    "encryptionMetadataCacheRefreshInterval",
    Some(DEFAULT_METADATA_CACHE_REFRESH_INTERVAL_MS),
    "Metadata cache background refresh interval, in milliseconds. Zero disables background refresh; the cache then reloads on demand once it expires.",
);

/// Whether the plaintext data key cache is enabled.
pub const DATA_KEY_CACHE_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryptionDataKeyCacheEnabled",
    Some("true"),
    "Enable the in-memory cache of plaintext data keys.",
    &["true", "false"],
);

/// The maximum number of data keys held in the cache.
pub const DATA_KEY_CACHE_MAX_SIZE: WrapperProperty = WrapperProperty::new(
    "encryptionDataKeyCacheMaxSize",
    Some("1000"),
    "Maximum number of plaintext data keys held in the cache.",
);

/// How long a cached data key is retained, in milliseconds.
pub const DATA_KEY_CACHE_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "encryptionDataKeyCacheExpiration",
    Some(DEFAULT_DATA_KEY_CACHE_EXPIRATION_MS),
    "Data key cache entry lifetime, in milliseconds.",
);

/// The maximum number of KMS call retries.
pub const KEY_MANAGEMENT_MAX_RETRIES: WrapperProperty = WrapperProperty::new(
    "encryptionKeyManagementMaxRetries",
    Some("3"),
    "Maximum number of retries for a failed KMS call.",
);

/// The base backoff delay between KMS retries, in milliseconds.
pub const KEY_MANAGEMENT_RETRY_BACKOFF_BASE: WrapperProperty = WrapperProperty::new(
    "encryptionKeyManagementRetryBackoffBase",
    Some(DEFAULT_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS),
    "Base backoff delay between KMS retries, in milliseconds.",
);

/// Whether per-column encrypt/decrypt operations are audit-logged.
pub const AUDIT_LOGGING_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryptionAuditLoggingEnabled",
    Some("false"),
    "Emit a structured audit log line for each encrypt and decrypt operation.",
    &["true", "false"],
);

/// Which producers fill a write statement's parameter-to-column mapping.
pub const WRITE_MAPPING: WrapperProperty = WrapperProperty::with_choices(
    "encryptionWriteMapping",
    Some("AstWithAnnotationOverride"),
    "How a write statement's parameter-to-column mapping is produced.",
    &["AstWithAnnotationOverride", "AstOnly", "AnnotationsOnly"],
);

/// Whether a value that fails integrity verification is returned undecrypted.
pub const RETURN_UNVERIFIED_DATA: WrapperProperty = WrapperProperty::with_choices(
    "encryptionReturnUnverifiedData",
    Some("false"),
    "Return stored bytes undecrypted when integrity verification fails. Unsafe for production.",
    &["true", "false"],
);

/// Resolved configuration for client-side column encryption.
#[derive(Debug, Clone)]
pub struct EncryptionConfig {
    /// The AWS region of the KMS key.
    pub kms_region: String,
    /// An optional custom KMS endpoint override.
    pub kms_endpoint: Option<String>,
    /// The schema holding the metadata tables.
    pub encryption_metadata_schema: SchemaName,
    /// Whether the column metadata cache is enabled.
    pub metadata_cache_enabled: bool,
    /// Maximum age of the metadata index before a statement reloads it.
    pub metadata_cache_expiration: Span,
    /// Metadata cache background refresh interval.
    pub metadata_cache_refresh_interval: Span,
    /// Whether the plaintext data key cache is enabled.
    pub data_key_cache_enabled: bool,
    /// Maximum number of data keys held in the cache.
    pub data_key_cache_max_size: usize,
    /// Data key cache entry lifetime.
    pub data_key_cache_expiration: Span,
    /// Maximum number of KMS call retries.
    pub key_management_max_retries: u32,
    /// Base backoff delay between KMS retries.
    pub key_management_retry_backoff_base: Span,
    /// Whether encrypt/decrypt operations are audit-logged.
    pub audit_logging_enabled: bool,
    /// How a write statement's parameter-to-column mapping is produced.
    pub write_mapping: WriteMappingMode,
    /// Whether a value that fails integrity verification is returned undecrypted.
    pub return_unverified_data: bool,
}

impl EncryptionConfig {
    /// Parse and validate the encryption configuration from `props`.
    ///
    /// `env` resolves environment variables for the region fallback; passing it
    /// as a parameter keeps the resolution testable without mutating process
    /// state. The region is taken from the property first, then `AWS_REGION`,
    /// then `AWS_DEFAULT_REGION`; if none resolves, construction fails.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Configuration`] when the region cannot be resolved,
    /// the schema name is invalid, a duration or size is out of range, or the
    /// write-mapping mode is unknown.
    pub fn from_properties(
        props: &Properties,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, PluginError> {
        let kms_region = resolve_region(props, &env)?;

        let kms_endpoint = KMS_ENDPOINT
            .get_string(props)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let schema_value = METADATA_SCHEMA
            .get_string(props)
            .filter(|s| !s.is_empty())
            .unwrap_or("encrypt");
        let encryption_metadata_schema = SchemaName::new(schema_value)?;

        let metadata_cache_enabled = METADATA_CACHE_ENABLED.get_bool(props);
        let data_key_cache_enabled = DATA_KEY_CACHE_ENABLED.get_bool(props);
        let audit_logging_enabled = AUDIT_LOGGING_ENABLED.get_bool(props);
        let return_unverified_data = RETURN_UNVERIFIED_DATA.get_bool(props);

        let metadata_cache_expiration = positive_duration_ms(props, &METADATA_CACHE_EXPIRATION)?;
        let metadata_cache_refresh_interval =
            non_negative_duration_ms(props, &METADATA_CACHE_REFRESH_INTERVAL)?;
        let data_key_cache_expiration = positive_duration_ms(props, &DATA_KEY_CACHE_EXPIRATION)?;
        let key_management_retry_backoff_base =
            positive_duration_ms(props, &KEY_MANAGEMENT_RETRY_BACKOFF_BASE)?;

        let data_key_cache_max_size = parse_usize(props, &DATA_KEY_CACHE_MAX_SIZE)?;
        if data_key_cache_max_size < 1 {
            return Err(invalid(&DATA_KEY_CACHE_MAX_SIZE, "must be at least 1"));
        }

        let key_management_max_retries = parse_u32(props, &KEY_MANAGEMENT_MAX_RETRIES)?;

        let write_mapping = parse_write_mapping(props)?;

        if !metadata_cache_enabled {
            warn_metadata_cache_disabled();
        }

        if metadata_cache_enabled
            && expiration_undercuts_refresh(
                metadata_cache_expiration,
                metadata_cache_refresh_interval,
            )
        {
            log::warn!(
                "{} is shorter than {}; statements will reload the encryption metadata \
                 between background refreshes",
                METADATA_CACHE_EXPIRATION.name,
                METADATA_CACHE_REFRESH_INTERVAL.name,
            );
        }

        Ok(Self {
            kms_region,
            kms_endpoint,
            encryption_metadata_schema,
            metadata_cache_enabled,
            metadata_cache_expiration,
            metadata_cache_refresh_interval,
            data_key_cache_enabled,
            data_key_cache_max_size,
            data_key_cache_expiration,
            key_management_max_retries,
            key_management_retry_backoff_base,
            audit_logging_enabled,
            write_mapping,
            return_unverified_data,
        })
    }

    /// Whether the metadata cache should refresh in the background: it is enabled
    /// and the refresh interval is greater than zero. With the cache disabled,
    /// every statement reloads, so a background refresh would add nothing.
    pub fn background_refresh_enabled(&self) -> bool {
        self.metadata_cache_enabled
            && !span_to_duration(self.metadata_cache_refresh_interval).is_zero()
    }
}

/// Whether the metadata expiration is shorter than a non-zero background
/// refresh interval, so the index expires before the next refresh replaces it.
fn expiration_undercuts_refresh(expiration: Span, refresh_interval: Span) -> bool {
    let refresh = span_to_duration(refresh_interval);
    !refresh.is_zero() && span_to_duration(expiration) < refresh
}

/// Resolve the region from the property, then `AWS_REGION`, then
/// `AWS_DEFAULT_REGION`. The property's empty value is treated as unset.
fn resolve_region(
    props: &Properties,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<String, PluginError> {
    if let Some(region) = KMS_REGION.get_string(props).filter(|s| !s.is_empty()) {
        return Ok(region.to_string());
    }
    if let Some(region) = env(AWS_REGION_ENV).filter(|s| !s.is_empty()) {
        return Ok(region);
    }
    if let Some(region) = env(AWS_DEFAULT_REGION_ENV).filter(|s| !s.is_empty()) {
        return Ok(region);
    }
    Err(PluginError::configuration(format!(
        "{} is required: set the property or the {AWS_REGION_ENV}/{AWS_DEFAULT_REGION_ENV} environment variable",
        KMS_REGION.name
    )))
}

/// Parse the three write-mapping mode names exactly (case-sensitive).
fn parse_write_mapping(props: &Properties) -> Result<WriteMappingMode, PluginError> {
    let value = WRITE_MAPPING
        .get_string(props)
        .unwrap_or("AstWithAnnotationOverride");
    match value {
        "AstWithAnnotationOverride" => Ok(WriteMappingMode::AstWithAnnotationOverride),
        "AstOnly" => Ok(WriteMappingMode::AstOnly),
        "AnnotationsOnly" => Ok(WriteMappingMode::AnnotationsOnly),
        _ => Err(invalid(
            &WRITE_MAPPING,
            "must be one of AstWithAnnotationOverride, AstOnly, AnnotationsOnly",
        )),
    }
}

/// Read a millisecond property that must be strictly positive, returning a span.
fn positive_duration_ms(props: &Properties, prop: &WrapperProperty) -> Result<Span, PluginError> {
    let ms = parse_i64(props, prop)?;
    if ms <= 0 {
        return Err(invalid(prop, "must be a positive number of milliseconds"));
    }
    Ok(Span::new().milliseconds(ms))
}

/// Read a millisecond property that must be non-negative, returning a span.
fn non_negative_duration_ms(
    props: &Properties,
    prop: &WrapperProperty,
) -> Result<Span, PluginError> {
    let ms = parse_i64(props, prop)?;
    if ms < 0 {
        return Err(invalid(prop, "must not be negative"));
    }
    Ok(Span::new().milliseconds(ms))
}

/// Parse a property value as `i64`, erroring on absence or a non-numeric value.
fn parse_i64(props: &Properties, prop: &WrapperProperty) -> Result<i64, PluginError> {
    prop.get_string(props)
        .and_then(|v| v.parse::<i64>().ok())
        .ok_or_else(|| invalid(prop, "must be an integer"))
}

/// Parse a property value as `usize`, erroring on absence or a non-numeric value.
fn parse_usize(props: &Properties, prop: &WrapperProperty) -> Result<usize, PluginError> {
    prop.get_string(props)
        .and_then(|v| v.parse::<usize>().ok())
        .ok_or_else(|| invalid(prop, "must be a non-negative integer"))
}

/// Parse a property value as `u32`, erroring on absence or a non-numeric value.
fn parse_u32(props: &Properties, prop: &WrapperProperty) -> Result<u32, PluginError> {
    prop.get_string(props)
        .and_then(|v| v.parse::<u32>().ok())
        .ok_or_else(|| invalid(prop, "must be a non-negative integer"))
}

/// Build a configuration error naming the property. The message carries only the
/// property name and a fixed reason, never a value.
fn invalid(prop: &WrapperProperty, reason: &str) -> PluginError {
    PluginError::configuration(format!("{} {reason}", prop.name))
}

#[cfg(all(test, feature = "kms"))]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// Builds an env closure from a fixed map, so no test touches `std::env`.
    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    /// The empty env closure: no variables resolve.
    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn props_with(pairs: &[(&str, &str)]) -> Properties {
        let mut props = Properties::new();
        for (k, v) in pairs {
            props.set(*k, *v);
        }
        props
    }

    #[test]
    fn defaults_resolve_when_only_region_is_supplied_via_env() {
        let props = Properties::new();
        let config =
            EncryptionConfig::from_properties(&props, env_from(&[(AWS_REGION_ENV, "us-east-1")]))
                .unwrap();

        assert_eq!(config.kms_region, "us-east-1");
        assert!(config.kms_endpoint.is_none());
        assert_eq!(config.encryption_metadata_schema.as_str(), "encrypt");
        assert!(config.metadata_cache_enabled);
        assert_eq!(
            span_to_duration(config.metadata_cache_expiration).as_millis(),
            3_600_000
        );
        assert_eq!(
            span_to_duration(config.metadata_cache_refresh_interval).as_millis(),
            300_000
        );
        assert!(config.data_key_cache_enabled);
        assert_eq!(config.data_key_cache_max_size, 1000);
        assert_eq!(
            span_to_duration(config.data_key_cache_expiration).as_millis(),
            300_000
        );
        assert_eq!(config.key_management_max_retries, 3);
        assert_eq!(
            span_to_duration(config.key_management_retry_backoff_base).as_millis(),
            100
        );
        assert!(!config.audit_logging_enabled);
        assert_eq!(
            config.write_mapping,
            WriteMappingMode::AstWithAnnotationOverride
        );
        assert!(!config.return_unverified_data);
        assert!(config.background_refresh_enabled());
    }

    #[test]
    fn region_property_takes_precedence_over_env() {
        let props = props_with(&[(KMS_REGION.name, "eu-west-1")]);
        let config = EncryptionConfig::from_properties(
            &props,
            env_from(&[
                (AWS_REGION_ENV, "us-east-1"),
                (AWS_DEFAULT_REGION_ENV, "us-west-2"),
            ]),
        )
        .unwrap();
        assert_eq!(config.kms_region, "eu-west-1");
    }

    #[test]
    fn region_falls_back_to_aws_region_then_default_region() {
        let props = Properties::new();

        let from_aws_region = EncryptionConfig::from_properties(
            &props,
            env_from(&[
                (AWS_REGION_ENV, "us-east-2"),
                (AWS_DEFAULT_REGION_ENV, "us-west-1"),
            ]),
        )
        .unwrap();
        assert_eq!(from_aws_region.kms_region, "us-east-2");

        let from_default_region = EncryptionConfig::from_properties(
            &props,
            env_from(&[(AWS_DEFAULT_REGION_ENV, "us-west-1")]),
        )
        .unwrap();
        assert_eq!(from_default_region.kms_region, "us-west-1");
    }

    #[test]
    fn missing_region_errors() {
        let props = Properties::new();
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn empty_region_property_is_treated_as_unset() {
        let props = props_with(&[(KMS_REGION.name, "")]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn endpoint_is_optional_and_read_when_present() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (KMS_ENDPOINT.name, "https://kms.example.com"),
        ]);
        let config = EncryptionConfig::from_properties(&props, no_env).unwrap();
        assert_eq!(
            config.kms_endpoint.as_deref(),
            Some("https://kms.example.com")
        );
    }

    #[test]
    fn zero_data_key_cache_max_size_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (DATA_KEY_CACHE_MAX_SIZE.name, "0"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn zero_expiration_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (DATA_KEY_CACHE_EXPIRATION.name, "0"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn negative_expiration_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (METADATA_CACHE_EXPIRATION.name, "-1"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn zero_backoff_base_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (KEY_MANAGEMENT_RETRY_BACKOFF_BASE.name, "0"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn negative_refresh_interval_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (METADATA_CACHE_REFRESH_INTERVAL.name, "-5"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn zero_refresh_interval_is_accepted_and_disables_background_refresh() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (METADATA_CACHE_REFRESH_INTERVAL.name, "0"),
        ]);
        let config = EncryptionConfig::from_properties(&props, no_env).unwrap();
        assert_eq!(
            span_to_duration(config.metadata_cache_refresh_interval).as_millis(),
            0
        );
        assert!(!config.background_refresh_enabled());
    }

    #[test]
    fn disabled_metadata_cache_disables_background_refresh() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (METADATA_CACHE_ENABLED.name, "false"),
        ]);
        let config = EncryptionConfig::from_properties(&props, no_env).unwrap();
        assert!(!config.metadata_cache_enabled);
        assert!(!config.background_refresh_enabled());
    }

    #[rstest::rstest]
    // Defaults: one hour expiry, five minute refresh.
    #[case::defaults(3_600_000, 300_000, false)]
    #[case::expiry_shorter_than_refresh(60_000, 300_000, true)]
    #[case::equal(300_000, 300_000, false)]
    // No background refresh: on-demand reload is the intended mode.
    #[case::refresh_disabled(60_000, 0, false)]
    fn expiration_undercuts_refresh_cases(
        #[case] expiration_ms: i64,
        #[case] refresh_ms: i64,
        #[case] expected: bool,
    ) {
        assert_eq!(
            expiration_undercuts_refresh(
                Span::new().milliseconds(expiration_ms),
                Span::new().milliseconds(refresh_ms),
            ),
            expected
        );
    }

    #[test]
    fn invalid_schema_name_is_rejected() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (METADATA_SCHEMA.name, "bad schema"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[rstest::rstest]
    #[case(
        "AstWithAnnotationOverride",
        WriteMappingMode::AstWithAnnotationOverride
    )]
    #[case("AstOnly", WriteMappingMode::AstOnly)]
    #[case("AnnotationsOnly", WriteMappingMode::AnnotationsOnly)]
    fn write_mapping_parses_each_mode(#[case] value: &str, #[case] expected: WriteMappingMode) {
        let props = props_with(&[(KMS_REGION.name, "us-east-1"), (WRITE_MAPPING.name, value)]);
        let config = EncryptionConfig::from_properties(&props, no_env).unwrap();
        assert_eq!(config.write_mapping, expected);
    }

    #[test]
    fn unknown_write_mapping_errors() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (WRITE_MAPPING.name, "SomethingElse"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }

    #[test]
    fn non_numeric_max_retries_errors() {
        let props = props_with(&[
            (KMS_REGION.name, "us-east-1"),
            (KEY_MANAGEMENT_MAX_RETRIES.name, "lots"),
        ]);
        let err = EncryptionConfig::from_properties(&props, no_env).unwrap_err();
        assert!(matches!(err, PluginError::Configuration(_)));
    }
}
