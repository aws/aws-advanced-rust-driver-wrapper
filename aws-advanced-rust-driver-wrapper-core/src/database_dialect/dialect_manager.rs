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

//! Dialect confirmation — probes a live connection to confirm or upgrade the guessed dialect.
//! Also manages the endpoint dialect cache and user dialect overrides.

use std::sync::LazyLock;
use std::time::Duration;

use dashmap::DashMap;
use jiff::Timestamp;

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;

/// Cache expiration: 24 hours.
const ENDPOINT_CACHE_EXPIRATION: Duration = Duration::from_secs(24 * 60 * 60);

/// Global endpoint-to-dialect cache. Shared across all PluginService instances.
/// Keys are connection URLs or host URLs, values are (dialect, insertion_timestamp).
static ENDPOINT_DIALECT_CACHE: LazyLock<DashMap<String, (DatabaseDialect, Timestamp)>> =
    LazyLock::new(DashMap::new);

/// Clear the endpoint dialect cache. Exposed for testing and operational use.
pub fn reset_endpoint_cache() {
    ENDPOINT_DIALECT_CACHE.clear();
}

/// Look up a previously confirmed dialect for the given URL.
/// Returns `None` if not cached or if the entry has expired.
pub fn get_cached_dialect(url: &str) -> Option<DatabaseDialect> {
    let entry = ENDPOINT_DIALECT_CACHE.get(url)?;
    let (dialect, inserted_at) = entry.value();
    let now = Timestamp::now();
    let elapsed = now.duration_since(*inserted_at);
    if elapsed.unsigned_abs() > ENDPOINT_CACHE_EXPIRATION {
        drop(entry);
        ENDPOINT_DIALECT_CACHE.remove(url);
        return None;
    }
    Some(*dialect)
}

/// Store a confirmed dialect in the cache for both the original URL and host URL.
pub fn cache_dialect(original_url: &str, host_url: &str, dialect: DatabaseDialect) {
    let now = Timestamp::now();
    ENDPOINT_DIALECT_CACHE.insert(original_url.to_string(), (dialect, now));
    if original_url != host_url {
        ENDPOINT_DIALECT_CACHE.insert(host_url.to_string(), (dialect, now));
    }
}

/// Parse a user-specified dialect string into a `DatabaseDialect` variant.
/// Returns `Err(PluginError::Configuration)` if the string is not recognized.
pub fn parse_user_dialect(dialect_code: &str) -> Result<DatabaseDialect, PluginError> {
    DatabaseDialect::from_code(dialect_code).ok_or_else(|| {
        PluginError::Configuration(format!(
            "Unknown dialect code '{}'. Valid codes: {}",
            dialect_code,
            DatabaseDialect::valid_codes().join(", ")
        ))
    })
}

/// Confirm or upgrade the guessed dialect by probing the live connection.
///
/// If `can_update` is `false`, returns `dialect` immediately (already confirmed by URL pattern).
/// If `can_update` is `true`, delegates to `DatabaseDialect::try_upgrade()` which iterates
/// candidates and calls `is_dialect()` on each until one matches.
///
/// If the confirmed dialect is still `Unknown` (no candidate matched), returns
/// `Err(PluginError::Configuration)` — the database engine could not be identified.
pub async fn confirm_dialect(
    dialect: DatabaseDialect,
    can_update: bool,
    executor: &mut impl QueryExecutor,
) -> Result<DatabaseDialect, PluginError> {
    if !can_update {
        return Ok(dialect);
    }

    let confirmed = dialect.try_upgrade(executor).await?;

    if matches!(confirmed, DatabaseDialect::Unknown(_)) {
        return Err(PluginError::Configuration(
            "Unable to determine the database dialect. \
             No candidate dialect matched the live connection. \
             Set the 'wrapper_dialect' property to specify the dialect explicitly."
                .to_string(),
        ));
    }

    Ok(confirmed)
}
