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

//! Two-phase dialect resolution:
//!
//! 1. `get_dialect` — called at init to guess the dialect from URL/props/cache.
//! 2. `get_dialect_on_connect` — called after a live connection to confirm or upgrade.

use std::sync::LazyLock;
use std::time::Duration;

use dashmap::DashMap;
use jiff::Timestamp;

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DatabaseFamily;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::properties::Properties;
use crate::property_definition;

/// Cache expiration: 24 hours.
const ENDPOINT_CACHE_EXPIRATION: Duration = Duration::from_secs(24 * 60 * 60);

/// Global endpoint-to-dialect cache shared across all connections.
static ENDPOINT_DIALECT_CACHE: LazyLock<DashMap<String, (DatabaseDialect, Timestamp)>> =
    LazyLock::new(DashMap::new);

/// Clear the endpoint dialect cache. Exposed for testing.
pub fn reset_endpoint_cache() {
    ENDPOINT_DIALECT_CACHE.clear();
}

/// Result of Phase 1 dialect resolution.
pub struct DialectInfo {
    pub dialect: DatabaseDialect,
    pub can_update: bool,
    pub confirmed: bool,
}

/// Phase 1: Resolve the initial dialect without a live connection.
///
/// Priority order:
/// 1. User-specified dialect override via `wrapper_dialect` property
/// 2. Endpoint cache lookup
/// 3. Guess from host URL pattern
pub fn get_dialect(
    url: &str,
    props: &Properties,
    family: DatabaseFamily,
) -> Result<DialectInfo, Error> {
    // An explicitly empty value should fallthrough to detection instead of erroring.
    if let Some(user_dialect) = property_definition::DIALECT
        .get_string(props)
        .filter(|code| !code.is_empty())
    {
        let dialect = DatabaseDialect::from_code(user_dialect).ok_or_else(|| {
            Error::Configuration(format!(
                "Unknown dialect code '{}'. Valid codes: {}",
                user_dialect,
                DatabaseDialect::valid_codes().join(", ")
            ))
        })?;
        log_resolved(dialect, "the wrapper_dialect property", false);
        return Ok(DialectInfo {
            dialect,
            can_update: false,
            confirmed: true,
        });
    }

    if let Some(cached) = get_cached_dialect(url) {
        log_resolved(cached, "the endpoint dialect cache", false);
        return Ok(DialectInfo {
            dialect: cached,
            can_update: false,
            confirmed: true,
        });
    }

    let host = props.get("host").unwrap_or("localhost");
    let is_postgres = family == DatabaseFamily::Postgres;
    let (dialect, can_update) = DatabaseDialect::guess_from_host(host, is_postgres);
    log_resolved(dialect, "the host name", can_update);
    Ok(DialectInfo {
        dialect,
        can_update,
        confirmed: !can_update,
    })
}

/// Phase 2: Confirm or upgrade the dialect by probing a live connection.
///
/// If `can_update` is false, returns the dialect as-is (already confirmed).
/// Otherwise probes candidates via `try_upgrade`, caches the result, and returns it.
pub async fn get_dialect_on_connect(
    dialect: DatabaseDialect,
    can_update: bool,
    original_url: &str,
    host_url: &str,
    executor: &mut impl QueryExecutor,
) -> Result<DatabaseDialect, Error> {
    if !can_update {
        return Ok(dialect);
    }

    let confirmed = dialect.try_upgrade(executor).await?;

    if matches!(confirmed, DatabaseDialect::Unknown) {
        return Err(Error::Configuration(format!(
            "Unable to determine the database dialect. \
             No candidate matched the live connection. \
             Set the '{}' property to specify it explicitly.",
            property_definition::DIALECT.name
        )));
    }

    cache_dialect(original_url, host_url, confirmed);
    Ok(confirmed)
}

/// Records which dialect a connection resolved to and where the answer came from.
///
/// Every resolution path logs here, because a dialect that is confirmed without a probe
/// otherwise reaches no log line at all and an operator cannot tell which one was chosen.
fn log_resolved(dialect: DatabaseDialect, source: &'static str, can_update: bool) {
    log::debug!(
        "[DialectManager] get_dialect() - resolved '{}' from {source}, upgradable: {can_update}",
        dialect.code()
    );
}

fn get_cached_dialect(url: &str) -> Option<DatabaseDialect> {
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

fn cache_dialect(original_url: &str, host_url: &str, dialect: DatabaseDialect) {
    let now = Timestamp::now();
    ENDPOINT_DIALECT_CACHE.insert(original_url.to_string(), (dialect, now));
    if original_url != host_url {
        ENDPOINT_DIALECT_CACHE.insert(host_url.to_string(), (dialect, now));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database_dialect::aurora_pg_dialect::AuroraPgDialect;
    use crate::database_dialect::pg_dialect::PgDialect;
    use rstest::rstest;

    #[rstest]
    #[case::pg("pg", DatabaseDialect::Pg(PgDialect))]
    #[case::aurora_pg("aurora_pg", DatabaseDialect::AuroraPg(AuroraPgDialect))]
    fn test_user_specified_dialect_is_confirmed(
        #[case] code: &str,
        #[case] expected: DatabaseDialect,
    ) {
        let mut props = Properties::new();
        property_definition::DIALECT.set(&mut props, code);
        let info = get_dialect("localhost", &props, DatabaseFamily::Postgres).unwrap();
        assert_eq!(info.dialect, expected);
        assert!(!info.can_update);
        assert!(info.confirmed);
    }

    #[test]
    fn test_user_specified_unknown_dialect_is_rejected() {
        let mut props = Properties::new();
        property_definition::DIALECT.set(&mut props, "unknown");
        let result = get_dialect("localhost", &props, DatabaseFamily::Postgres);
        assert!(matches!(result, Err(Error::Configuration(_))));
    }

    /// An explicitly empty `wrapper_dialect=` falls through to detection instead of
    /// erroring.
    #[test]
    fn test_explicitly_empty_dialect_falls_through_to_detection() {
        let mut props = Properties::new();
        property_definition::DIALECT.set(&mut props, "");
        let info = get_dialect("localhost", &props, DatabaseFamily::Postgres)
            .expect("an empty dialect must not fail the connection");
        assert!(
            info.can_update,
            "detection should still be free to upgrade the guessed dialect"
        );
    }

    #[test]
    fn test_user_specified_invalid_dialect_is_rejected() {
        let mut props = Properties::new();
        property_definition::DIALECT.set(&mut props, "not-a-real-code");
        let result = get_dialect("localhost", &props, DatabaseFamily::Postgres);
        assert!(matches!(result, Err(Error::Configuration(_))));
    }
}
