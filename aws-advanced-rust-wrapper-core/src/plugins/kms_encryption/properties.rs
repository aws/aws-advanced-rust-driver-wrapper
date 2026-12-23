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

//! Property definitions for client-side column encryption.
//!
//! Compiled with or without the `kms` feature: a build without it can still be
//! handed these names and must strip them from the driver's connection string
//! rather than forward them. The configuration that reads them lives in
//! `crate::plugins::kms_encryption::config` and is only built with `kms`.

use crate::properties::WrapperProperty;

// Default durations, expressed in whole milliseconds to match the millisecond
// unit every duration property carries.
const DEFAULT_METADATA_CACHE_EXPIRATION_MS: &str = "3600000"; // 60 minutes
const DEFAULT_METADATA_CACHE_REFRESH_INTERVAL_MS: &str = "300000"; // 5 minutes
const DEFAULT_DATA_KEY_CACHE_EXPIRATION_MS: &str = "300000"; // 5 minutes
const DEFAULT_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS: &str = "100";

/// The AWS region hosting the KMS key. Required; falls back to the environment.
pub const KMS_REGION: WrapperProperty = WrapperProperty::new(
    "encryption_kms_region",
    None,
    "The AWS region of the KMS key used for client-side column encryption.",
);

/// An optional custom KMS endpoint override.
pub const KMS_ENDPOINT: WrapperProperty = WrapperProperty::new(
    "encryption_kms_endpoint",
    None,
    "An optional custom KMS endpoint URL.",
);

/// The schema holding the encryption metadata tables.
pub const METADATA_SCHEMA: WrapperProperty = WrapperProperty::new(
    "encryption_metadata_schema",
    Some("encrypt"),
    "The schema holding the encryption key_storage and encryption_metadata tables.",
);

/// Whether the column metadata cache is enabled. When disabled, the metadata is
/// reloaded before every statement and no background refresh runs; this is
/// intended for debugging and development only.
pub const METADATA_CACHE_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryption_metadata_cache_enabled",
    Some("true"),
    "Cache column encryption metadata. When false, the metadata is reloaded from the database \
     before every statement. Intended for debugging only; leave enabled in production and lower \
     encryption_metadata_cache_refresh_interval if fresher metadata is needed.",
    &["true", "false"],
);

/// The maximum age of the metadata index, in milliseconds. A statement that
/// finds the index older than this reloads it before running.
pub const METADATA_CACHE_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "encryption_metadata_cache_expiration",
    Some(DEFAULT_METADATA_CACHE_EXPIRATION_MS),
    "Maximum age of the metadata cache, in milliseconds. A statement that finds it older reloads it first.",
);

/// How often the metadata cache refreshes in the background, in milliseconds.
pub const METADATA_CACHE_REFRESH_INTERVAL: WrapperProperty = WrapperProperty::new(
    "encryption_metadata_cache_refresh_interval",
    Some(DEFAULT_METADATA_CACHE_REFRESH_INTERVAL_MS),
    "Metadata cache background refresh interval, in milliseconds. Zero disables background refresh; the cache then reloads on demand once it expires.",
);

/// Whether the plaintext data key cache is enabled.
pub const DATA_KEY_CACHE_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryption_data_key_cache_enabled",
    Some("true"),
    "Enable the in-memory cache of plaintext data keys.",
    &["true", "false"],
);

/// The maximum number of data keys held in the cache.
pub const DATA_KEY_CACHE_MAX_SIZE: WrapperProperty = WrapperProperty::new(
    "encryption_data_key_cache_max_size",
    Some("1000"),
    "Maximum number of plaintext data keys held in the cache.",
);

/// How long a cached data key is retained, in milliseconds.
pub const DATA_KEY_CACHE_EXPIRATION: WrapperProperty = WrapperProperty::new(
    "encryption_data_key_cache_expiration",
    Some(DEFAULT_DATA_KEY_CACHE_EXPIRATION_MS),
    "Data key cache entry lifetime, in milliseconds.",
);

/// The maximum number of KMS call retries.
pub const KEY_MANAGEMENT_MAX_RETRIES: WrapperProperty = WrapperProperty::new(
    "encryption_key_management_max_retries",
    Some("3"),
    "Maximum number of retries for a failed KMS call.",
);

/// The base backoff delay between KMS retries, in milliseconds.
pub const KEY_MANAGEMENT_RETRY_BACKOFF_BASE: WrapperProperty = WrapperProperty::new(
    "encryption_key_management_retry_backoff_base",
    Some(DEFAULT_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_MS),
    "Base backoff delay between KMS retries, in milliseconds.",
);

/// Whether per-column encrypt/decrypt operations are audit-logged.
pub const AUDIT_LOGGING_ENABLED: WrapperProperty = WrapperProperty::with_choices(
    "encryption_audit_logging_enabled",
    Some("false"),
    "Emit a structured audit log line for each encrypt and decrypt operation.",
    &["true", "false"],
);

/// Which producers fill a write statement's parameter-to-column mapping.
pub const WRITE_MAPPING: WrapperProperty = WrapperProperty::with_choices(
    "encryption_write_mapping",
    Some("ast_with_annotation_override"),
    "How a write statement's parameter-to-column mapping is produced.",
    &[
        "ast_with_annotation_override",
        "ast_only",
        "annotations_only",
    ],
);

/// Whether a value that fails integrity verification is returned undecrypted.
pub const RETURN_UNVERIFIED_DATA: WrapperProperty = WrapperProperty::with_choices(
    "encryption_return_unverified_data",
    Some("false"),
    "Return stored bytes undecrypted when integrity verification fails. Unsafe for production.",
    &["true", "false"],
);
