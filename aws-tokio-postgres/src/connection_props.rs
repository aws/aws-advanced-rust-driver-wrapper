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

//! Connection string parser for tokio-postgres.
//!
//! Supports parsing from both formats:
//! - URL: `postgres://user:pass@host:5432/db`
//! - Key-value: `host=localhost user=postgres dbname=mydb`
//!
//! `build_url` produces a key=value string for tokio_postgres::connect.

use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::properties::Properties;
use aws_advanced_rust_driver_wrapper_core::property_definition;
use tokio_postgres::config::Config;

/// Connection string parser for tokio-postgres.
/// Auto-detects URL vs libpq key=value format in `parse()`.
#[derive(Debug, Clone, Default)]
pub struct TokioPgConnectionStringParser;

impl ConnectionStringParser for TokioPgConnectionStringParser {
    fn parse(&self, input: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        let mut props = Properties::new();

        // Wrapper-owned keys (e.g. wrapperPlugins, clusterId) are not valid libpq /
        // URL parameters, so `tokio_postgres::Config` rejects the whole string if
        // they are present. Pre-extract them ourselves — and preserve
        // explicitly-supplied driver options — then hand a driver-only string to
        // `Config` for validation and core-field normalization. This mirrors what
        // `build_url` does on the way out.
        let driver_only = if is_postgres_url(input) {
            extract_wrapper_props_from_url(input, &mut props)?
        } else {
            extract_wrapper_props_from_kv(input, &mut props)?
        };

        let config = driver_only.parse::<Config>()?;

        if let Some(h) = config.get_hosts().first() {
            let host_str = host_to_string(h);
            if !host_str.is_empty() {
                property_definition::HOST.set(&mut props, host_str);
            }
        }
        if let Some(&port) = config.get_ports().first() {
            property_definition::PORT.set(&mut props, port.to_string());
        }
        if let Some(user) = config.get_user() {
            property_definition::USER.set(&mut props, user);
        }
        if let Some(password) = config.get_password() {
            property_definition::PASSWORD
                .set(&mut props, String::from_utf8_lossy(password).into_owned());
        }
        if let Some(dbname) = config.get_dbname() {
            property_definition::DATABASE.set(&mut props, dbname);
        }

        Ok(props)
    }

    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String {
        let user = property_definition::USER
            .get_string(props)
            .unwrap_or("postgres");
        let mut parts = vec![
            format!("host={}", encode_libpq_value(host)),
            format!("port={}", port),
            format!("user={}", encode_libpq_value(user)),
        ];
        if let Some(db) = property_definition::DATABASE.get_string(props) {
            parts.push(format!("dbname={}", encode_libpq_value(db)));
        }
        if let Some(p) = property_definition::PASSWORD.get_string(props) {
            parts.push(format!("password={}", encode_libpq_value(p)));
        }
        for (k, v) in props.iter() {
            // Skip the driver keys handled explicitly above, and skip
            // wrapper-owned props (e.g. wrapperPlugins, clusterId) so they never
            // reach tokio_postgres::connect.
            match k {
                "host" | "port" | "user" | "password" | "database" => {}
                // `hostaddr` names the address tokio-postgres actually dials, leaving
                // `host` as no more than the TLS name. Forwarding it would pin every
                // rebuild to the original address and silently defeat the `host`
                // argument this function exists to honour.
                "hostaddr" => {}
                _ if property_definition::is_wrapper_only(k) => {}
                _ => parts.push(format!("{}={}", k, encode_libpq_value(v))),
            }
        }
        if host.contains("rds.amazonaws.com") && !props.contains_key("sslmode") {
            parts.push("sslmode=require".to_string());
        }
        parts.join(" ")
    }
}

/// Encode a value for a libpq `key=value` connection string.
///
/// tokio-postgres's `Config` parser reads a value as either a bare token
/// (terminated by whitespace) or a single-quoted string. A value must be quoted
/// when it is empty or contains whitespace, `'`, or `\`; otherwise it can be
/// emitted bare. Inside quotes, `\` and `'` are backslash-escaped (`\\`, `\'`).
///
/// Note: libpq escapes `'` as `\'`, NOT by SQL-style doubling (`''`). Emitting
/// `''` produces an "invalid connection string" error from `Config`.
fn encode_libpq_value(value: &str) -> String {
    let needs_quotes = value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || c == '\'' || c == '\\');
    if !needs_quotes {
        return value.to_string();
    }
    let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
    format!("'{escaped}'")
}

/// Whether `input` is a postgres connection URL (vs. libpq `key=value` form).
fn is_postgres_url(input: &str) -> bool {
    let lower = input.trim_start().to_ascii_lowercase();
    lower.starts_with("postgres://") || lower.starts_with("postgresql://")
}

/// Keys that `Config` extracts and normalizes into canonical `props` fields
/// (host/port/user/password/database) after parsing. The scanner must NOT record
/// these under their libpq spelling, or `build_url` would emit them twice (e.g.
/// both `dbname=` explicitly and `dbname=` again via the extra-params loop).
fn is_config_normalized_key(key: &str) -> bool {
    matches!(
        key,
        "host" | "hostaddr" | "port" | "user" | "password" | "dbname"
    )
}

/// Extract wrapper-only query parameters from a postgres URL into `props`,
/// returning a URL with those parameters removed for `Config` to validate.
///
/// Non-wrapper query pairs are preserved into `props` (so driver options like
/// `sslmode` survive) AND kept in the returned URL so `Config` still validates
/// them. Keys are percent-decoded before classification.
fn extract_wrapper_props_from_url(
    input: &str,
    props: &mut Properties,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut parsed = url::Url::parse(input)?;

    // Collect (decoded_key, decoded_value) for every query pair, splitting into
    // wrapper-only (removed from the URL, kept in props) and driver (kept in both).
    let pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();

    let mut driver_pairs: Vec<(String, String)> = Vec::new();
    for (k, v) in pairs {
        if property_definition::is_wrapper_only(&k) {
            props.set(k, v);
        } else {
            // Keep in the URL for Config to validate. Also record explicitly-
            // supplied driver options into props (so KV and URL paths behave
            // consistently), EXCEPT core fields Config normalizes, which are set
            // from Config getters afterward to avoid duplicates.
            if !is_config_normalized_key(&k) {
                props.set(k.clone(), v.clone());
            }
            driver_pairs.push((k, v));
        }
    }

    // Rebuild the query with only the driver pairs (or clear it entirely).
    if driver_pairs.is_empty() {
        parsed.set_query(None);
    } else {
        let mut qs = parsed.query_pairs_mut();
        qs.clear();
        for (k, v) in &driver_pairs {
            qs.append_pair(k, v);
        }
        drop(qs);
    }

    Ok(parsed.to_string())
}

/// Extract wrapper-only parameters from a libpq `key=value` string into `props`,
/// returning a string containing only the driver tokens for `Config` to validate.
///
/// Uses a libpq-compatible scanner: values may be bare (terminated by
/// whitespace) or single-quoted (`'...'` with `\'`/`\\` escapes). Because
/// whitespace after `=` is skipped and the value runs to the next unquoted
/// whitespace, we must identify each parameter's boundaries semantically before
/// classifying — a naive whitespace split would mis-handle e.g.
/// `password= wrapperPlugins=x`, where `wrapperPlugins=x` is the password value.
///
/// Driver tokens are copied to the output verbatim (original spans); only
/// extracted wrapper values are decoded into `props`.
fn extract_wrapper_props_from_kv(
    input: &str,
    props: &mut Properties,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut driver_tokens: Vec<String> = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;
    let n = chars.len();

    while i < n {
        // Skip inter-parameter whitespace.
        if chars[i].is_whitespace() {
            i += 1;
            continue;
        }

        let param_start = i;

        // --- key: up to '=' (keys are unquoted, no whitespace) ---
        let key_start = i;
        while i < n && chars[i] != '=' && !chars[i].is_whitespace() {
            i += 1;
        }
        let key: String = chars[key_start..i].iter().collect();

        // A token with no '=' is malformed for libpq; let Config surface the error
        // by keeping it verbatim.
        if i >= n || chars[i].is_whitespace() {
            driver_tokens.push(chars[param_start..i].iter().collect());
            continue;
        }

        // consume '='
        i += 1;
        // libpq skips whitespace between '=' and the value.
        while i < n && chars[i].is_whitespace() {
            i += 1;
        }

        // --- value: quoted or bare ---
        let mut value = String::new();
        if i < n && chars[i] == '\'' {
            // Quoted value: read until the matching unescaped quote.
            let value_start = i;
            i += 1; // opening quote
            let mut closed = false;
            while i < n {
                let c = chars[i];
                if c == '\\' && i + 1 < n {
                    value.push(chars[i + 1]);
                    i += 2;
                } else if c == '\'' {
                    i += 1; // closing quote
                    closed = true;
                    break;
                } else {
                    value.push(c);
                    i += 1;
                }
            }
            if !closed {
                // Report the position of the offending quote, NOT the connection
                // string itself — it contains the password and would leak into
                // logs / error reports.
                return Err(format!(
                    "unterminated quoted value in connection string (starting at position {value_start})"
                )
                .into());
            }
        } else {
            // Bare value: read until the next unescaped whitespace.
            while i < n {
                let c = chars[i];
                if c == '\\' && i + 1 < n {
                    value.push(chars[i + 1]);
                    i += 2;
                } else if c.is_whitespace() {
                    break;
                } else {
                    value.push(c);
                    i += 1;
                }
            }
        }

        if property_definition::is_wrapper_only(&key) {
            // Extracted wrapper value is decoded; do NOT emit to the driver string.
            props.set(key, value);
        } else {
            // Preserve driver token verbatim (original span) for Config.
            let raw: String = chars[param_start..i].iter().collect();
            driver_tokens.push(raw);
            // Also record explicitly-supplied driver options in props, EXCEPT the
            // core fields Config normalizes (host/port/user/password/dbname) —
            // those are set from Config getters after parsing to avoid duplicates.
            if !is_config_normalized_key(&key) {
                props.set(key, value);
            }
        }
    }

    Ok(driver_tokens.join(" "))
}

fn host_to_string(h: &tokio_postgres::config::Host) -> String {
    use tokio_postgres::config::Host;
    match h {
        Host::Tcp(s) => s.to_string(),
        #[cfg(unix)]
        Host::Unix(p) => p.display().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_driver_wrapper_core::ConnectionStringParser;
    use rstest::*;

    fn base_props() -> Properties {
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "test_user");
        property_definition::PASSWORD.set(&mut props, "secret");
        property_definition::DATABASE.set(&mut props, "test_db");
        props
    }

    /// A bare `key=` followed by whitespace reads the value as the NEXT token,
    /// per libpq value rules: whitespace after `=` is skipped and a bare value
    /// runs to the following whitespace. So `wrapperPlugins= foo=bar` makes
    /// `foo=bar` the value of `wrapperPlugins`. Callers that want an empty value
    /// must quote it (`key=''`); this documents the hazard.
    #[test]
    fn bare_empty_value_before_whitespace_swallows_next_token() {
        let props = TokioPgConnectionStringParser
            .parse("host=h wrapperPlugins= clusterInstanceHostPattern=?.example.com")
            .unwrap();
        assert_eq!(
            props.get("wrapperPlugins"),
            Some("clusterInstanceHostPattern=?.example.com"),
            "a bare empty value swallows the following token, matching libpq"
        );
    }

    /// The quoted-empty form `key=''` is unambiguous: the value is empty and the
    /// following token parses as its own parameter.
    #[test]
    fn quoted_empty_value_keeps_following_token_separate() {
        let props = TokioPgConnectionStringParser
            .parse("host=h wrapperPlugins='' clusterInstanceHostPattern=?.example.com")
            .unwrap();
        assert_eq!(props.get("wrapperPlugins"), Some(""));
        assert_eq!(
            props.get("clusterInstanceHostPattern"),
            Some("?.example.com")
        );
    }

    #[test]
    fn build_url_strips_wrapper_only_props() {
        let mut props = base_props();
        property_definition::PLUGINS.set(&mut props, "");
        property_definition::CLUSTER_ID.set(&mut props, "my-cluster");

        let url = TokioPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

        assert!(
            !url.contains("wrapperPlugins"),
            "url leaked wrapperPlugins: {url}"
        );
        assert!(!url.contains("clusterId"), "url leaked clusterId: {url}");
    }

    #[test]
    fn build_url_preserves_real_driver_params() {
        let mut props = base_props();
        props.set("application_name", "my_app");

        let url = TokioPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

        assert!(
            url.contains("application_name=my_app"),
            "url dropped a real driver param: {url}"
        );
    }

    // =========================================================================
    // parse() — wrapper-property extraction (the core fix)
    // =========================================================================

    #[rstest]
    fn parse_url_extracts_wrapper_plugins() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("postgres://u:p@h:5432/db?wrapperPlugins=&sslmode=require")
            .expect("wrapper key in URL must not fail parsing");
        // Wrapper key captured...
        assert_eq!(props.get("wrapperPlugins"), Some(""));
        // ...core fields intact...
        assert_eq!(props.get("host"), Some("h"));
        assert_eq!(props.get("database"), Some("db"));
        // ...and the driver option preserved.
        assert_eq!(props.get("sslmode"), Some("require"));
    }

    #[rstest]
    fn parse_kv_extracts_wrapper_plugins() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=h port=5432 user=u dbname=db wrapperPlugins=failover clusterId=my-cluster")
            .expect("wrapper keys in KV must not fail parsing");
        assert_eq!(props.get("wrapperPlugins"), Some("failover"));
        assert_eq!(props.get("clusterId"), Some("my-cluster"));
        assert_eq!(props.get("host"), Some("h"));
        assert_eq!(props.get("database"), Some("db"));
    }

    /// KV driver options (sslmode, application_name) must be preserved in props —
    /// previously the KV path dropped everything except the Config core fields.
    #[rstest]
    fn parse_kv_preserves_driver_options() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=h user=u dbname=db sslmode=require application_name=myapp")
            .unwrap();
        assert_eq!(props.get("sslmode"), Some("require"));
        assert_eq!(props.get("application_name"), Some("myapp"));
    }

    /// Regression: `password= wrapperPlugins=x` — libpq treats `wrapperPlugins=x`
    /// as the PASSWORD value (whitespace after `=` is skipped, value runs to next
    /// whitespace). The scanner must NOT extract `wrapperPlugins` as a wrapper key.
    #[rstest]
    fn parse_kv_password_swallows_next_token_not_extracted() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=h user=u password= wrapperPlugins=failover")
            .unwrap();
        assert_eq!(props.get("password"), Some("wrapperPlugins=failover"));
        // wrapperPlugins must NOT have been extracted — it was the password value.
        assert_eq!(props.get("wrapperPlugins"), None);
    }

    /// Regression: quoted value must not be mis-split. A wrapper key adjacent to a
    /// quoted password with spaces is extracted correctly, password preserved.
    #[rstest]
    fn parse_kv_quoted_password_adjacent_to_wrapper_key() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=h user=u password='a b c' wrapperPlugins=failover")
            .unwrap();
        assert_eq!(props.get("password"), Some("a b c"));
        assert_eq!(props.get("wrapperPlugins"), Some("failover"));
    }

    /// Unknown NON-wrapper keys must still fail (Config rejects them) — we only
    /// pre-extract wrapper-owned keys, we don't silently swallow arbitrary junk.
    #[rstest]
    fn parse_unknown_non_wrapper_key_still_fails() {
        let parser = TokioPgConnectionStringParser;
        assert!(parser.parse("host=h user=u totallyBogusKey=x").is_err());
    }

    /// An unterminated quoted value must error WITHOUT echoing the connection
    /// string, which contains credentials. The error should be diagnostic (a
    /// position) but must not leak the password.
    #[rstest]
    fn parse_unterminated_quote_error_does_not_leak_connection_string() {
        let parser = TokioPgConnectionStringParser;
        let err = parser
            .parse("host=h user=u password='sup3r-s3cret")
            .expect_err("unterminated quote should fail");
        let msg = err.to_string();
        assert!(
            !msg.contains("sup3r-s3cret"),
            "error leaked the password: {msg}"
        );
        assert!(
            msg.contains("unterminated quoted value"),
            "error should describe the failure: {msg}"
        );
    }

    /// The six previously-missing wrapper props are now extractable, not rejected.
    #[rstest]
    fn parse_kv_extracts_newly_classified_wrapper_props() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=h user=u roundRobinDefaultWeight=3 hostAvailabilityStrategyMaxRetries=7")
            .unwrap();
        assert_eq!(props.get("roundRobinDefaultWeight"), Some("3"));
        assert_eq!(props.get("hostAvailabilityStrategyMaxRetries"), Some("7"));
    }

    /// `build_url` takes `host` separately so the wrapper can redirect a connection —
    /// failover, and blue/green substitution. tokio-postgres dials `hostaddr` when it is
    /// present and demotes `host` to the TLS name, so a props-resident `hostaddr` would
    /// send every rebuilt connection back to the original address.
    #[rstest]
    fn build_url_does_not_forward_hostaddr_over_the_redirect_host() {
        let mut props = Properties::new();
        property_definition::HOST.set(&mut props, "original-host.example.com");
        property_definition::USER.set(&mut props, "u");
        props.set("hostaddr", "10.0.0.1");

        let url =
            TokioPgConnectionStringParser.build_url(&props, "redirect-target.example.com", 5432);

        assert!(
            !url.contains("hostaddr"),
            "hostaddr would override the redirect host: {url}"
        );
        assert!(url.contains("host=redirect-target.example.com"), "{url}");
    }

    /// A URL-supplied `hostaddr` must not reach `props` at all: `is_config_normalized_key`
    /// excludes it on both the URL and key-value paths, and nothing re-adds it afterward.
    #[rstest]
    #[case("postgres://u:pw@original-host.example.com:5432/mydb?hostaddr=10.0.0.1")]
    #[case("host=original-host.example.com port=5432 user=u dbname=mydb hostaddr=10.0.0.1")]
    fn hostaddr_is_never_recorded_in_props(#[case] input: &str) {
        let props = TokioPgConnectionStringParser
            .parse(input)
            .expect("parse should succeed");

        assert!(
            !props.contains_key("hostaddr"),
            "hostaddr leaked into props from {input:?}"
        );
    }

    /// `dbname` is `Config`'s spelling of the database; the canonical prop is `database`.
    /// Recording both made `build_url` emit `dbname=` twice.
    #[rstest]
    fn build_url_emits_dbname_once() {
        let props = TokioPgConnectionStringParser
            .parse("postgres://u:pw@h.example.com:5432/pathdb?dbname=querydb")
            .expect("parse should succeed");

        assert!(!props.contains_key("dbname"), "props: {props:?}");

        let url = TokioPgConnectionStringParser.build_url(&props, "h.example.com", 5432);
        assert_eq!(url.matches("dbname=").count(), 1, "{url}");
    }

    /// Drift guard for `is_config_normalized_key`.
    ///
    /// That function hard-codes the libpq keys `tokio_postgres::Config` extracts
    /// into canonical fields. If a future `tokio-postgres` release renames or
    /// removes one of those keys, our list would silently go stale and those
    /// options would leak back into the extra-params loop. This test pins each
    /// entry to the `Config` getter that recovers it, so upstream drift fails the
    /// build here rather than manifesting as a subtle duplicate-parameter bug.
    ///
    /// Note: this can only detect changes to keys we already track — it cannot
    /// discover a *newly* normalized key upstream. Keep it in sync with
    /// `is_config_normalized_key` when adding entries.
    #[rstest]
    fn config_normalized_keys_are_still_recognized_by_config() {
        let config = "host=h hostaddr=127.0.0.1 port=5433 user=u password=p dbname=db"
            .parse::<Config>()
            .expect("Config should parse all normalized keys");

        // Every key that is_config_normalized_key() claims Config owns must still
        // be recoverable through a Config getter.
        assert!(is_config_normalized_key("host"));
        assert_eq!(host_to_string(&config.get_hosts()[0]), "h");

        assert!(is_config_normalized_key("hostaddr"));
        assert!(
            !config.get_hostaddrs().is_empty(),
            "hostaddr no longer recognized by Config"
        );

        assert!(is_config_normalized_key("port"));
        assert_eq!(config.get_ports(), [5433]);

        assert!(is_config_normalized_key("user"));
        assert_eq!(config.get_user(), Some("u"));

        assert!(is_config_normalized_key("password"));
        assert_eq!(
            config
                .get_password()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .as_deref(),
            Some("p")
        );

        assert!(is_config_normalized_key("dbname"));
        assert_eq!(config.get_dbname(), Some("db"));
    }

    // =========================================================================
    // encode_libpq_value() — libpq value quoting/escaping
    // =========================================================================

    #[rstest]
    #[case::plain("secret", "secret")]
    #[case::empty("", "''")]
    #[case::spaces("a b c", "'a b c'")]
    #[case::apostrophe("a'b", "'a\\'b'")]
    #[case::backslash("a\\b", "'a\\\\b'")]
    #[case::mixed("it's a \\test", "'it\\'s a \\\\test'")]
    fn encode_libpq_value_quotes_and_escapes(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(encode_libpq_value(input), expected);
    }

    /// A value encoded by `encode_libpq_value` must parse back to the original
    /// through tokio-postgres's own `Config` parser. This guards against the
    /// prior `''`-doubling bug, which produced an "invalid connection string".
    #[rstest]
    #[case("secret")]
    #[case("a b c")]
    #[case("a'b")]
    #[case("a\\b")]
    #[case("it's a \\test")]
    #[case("")]
    fn encoded_password_roundtrips_through_config(#[case] password: &str) {
        let kv = format!(
            "host=h user=u password={} dbname=db",
            encode_libpq_value(password)
        );
        let config = kv
            .parse::<Config>()
            .unwrap_or_else(|e| panic!("Config rejected encoded password value: {e}"));
        let got = config
            .get_password()
            .map(|b| String::from_utf8_lossy(b).into_owned());
        assert_eq!(got.as_deref(), Some(password));
    }

    // =========================================================================
    // parse() — URL format
    // =========================================================================

    #[rstest]
    fn parse_full_url() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("postgres://admin:secret@myhost.com:5433/mydb?sslmode=require")
            .unwrap();
        assert_eq!(props.get("host"), Some("myhost.com"));
        assert_eq!(props.get("port"), Some("5433"));
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("password"), Some("secret"));
        assert_eq!(props.get("database"), Some("mydb"));
        assert_eq!(props.get("sslmode"), Some("require"));
    }

    #[rstest]
    fn parse_url_minimal() {
        let parser = TokioPgConnectionStringParser;
        let props = parser.parse("postgres://localhost/testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("database"), Some("testdb"));
    }

    #[rstest]
    fn parse_url_with_port_no_user() {
        let parser = TokioPgConnectionStringParser;
        let props = parser.parse("postgres://localhost:5433/testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("port"), Some("5433"));
        assert_eq!(props.get("database"), Some("testdb"));
    }

    // =========================================================================
    // parse() — key=value format
    // =========================================================================

    #[rstest]
    fn parse_keyvalue_full() {
        let parser = TokioPgConnectionStringParser;
        let props = parser
            .parse("host=myhost.com port=5433 user=admin password=secret dbname=mydb")
            .unwrap();
        assert_eq!(props.get("host"), Some("myhost.com"));
        assert_eq!(props.get("port"), Some("5433"));
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("password"), Some("secret"));
        assert_eq!(props.get("database"), Some("mydb"));
    }

    #[rstest]
    fn parse_keyvalue_minimal() {
        let parser = TokioPgConnectionStringParser;
        let props = parser.parse("host=localhost dbname=testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("database"), Some("testdb"));
    }

    // =========================================================================
    // parse() — error cases
    // =========================================================================

    #[rstest]
    fn parse_invalid_input_returns_error() {
        let parser = TokioPgConnectionStringParser;
        let result = parser.parse("not a valid connection string at all ===");
        assert!(result.is_err());
    }

    // =========================================================================
    // build_url() — key=value output
    // =========================================================================

    #[rstest]
    fn build_url_basic() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "secret");
        props.set("database", "mydb");

        let url = parser.build_url(&props, "newhost.com", 5433);
        assert!(url.contains("host=newhost.com"));
        assert!(url.contains("port=5433"));
        assert!(url.contains("user=admin"));
        assert!(url.contains("password=secret"));
        assert!(url.contains("dbname=mydb"));
    }

    #[rstest]
    fn build_url_defaults_user_to_postgres() {
        let parser = TokioPgConnectionStringParser;
        let props = Properties::new();

        let url = parser.build_url(&props, "host.com", 5432);
        assert!(url.contains("user=postgres"));
    }

    #[rstest]
    fn build_url_no_password_omits_field() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");

        let url = parser.build_url(&props, "host.com", 5432);
        assert!(!url.contains("password"));
    }

    #[rstest]
    fn build_url_quotes_password_with_spaces() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "my secret");

        let url = parser.build_url(&props, "host.com", 5432);
        assert!(url.contains("password='my secret'"));
    }

    #[rstest]
    fn build_url_escapes_password_with_quotes() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "it's a \\test");

        let url = parser.build_url(&props, "host.com", 5432);
        // libpq escaping: `'` -> `\'` and `\` -> `\\` (NOT SQL-style `''` doubling,
        // which tokio-postgres's Config would reject as an invalid connection string).
        assert!(
            url.contains("password='it\\'s a \\\\test'"),
            "unexpected password encoding: {url}"
        );
        // And the generated string must actually parse back through Config with the
        // original password intact.
        let config = url
            .parse::<Config>()
            .expect("Config should accept build_url output");
        assert_eq!(
            config
                .get_password()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .as_deref(),
            Some("it's a \\test")
        );
    }

    /// An RDS IAM authentication token must reach the server byte-for-byte.
    ///
    /// This adapter's format is libpq `key=value`, which tokio-postgres does **not**
    /// percent-decode — only its URL form is decoded. So the token is stored raw in
    /// the property bag and only libpq-quoted here. A plugin that percent-encoded it
    /// instead would send the escaped text as the password, and the server would
    /// answer `28P01` with nothing to indicate the wrapper had mangled it.
    #[rstest]
    fn build_url_passes_an_rds_token_through_unaltered() {
        const RDS_TOKEN: &str = "db.cluster-abc.us-east-1.rds.amazonaws.com:5432/?Action=connect\
             &DBUser=dbadmin&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=9f8e%2F7d6";

        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "dbadmin");
        props.set("password", RDS_TOKEN);

        let url = parser.build_url(&props, "db.example.com", 5432);
        let config = url
            .parse::<Config>()
            .unwrap_or_else(|e| panic!("Config rejected build_url output: {url}: {e}"));

        assert_eq!(
            config
                .get_password()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .as_deref(),
            Some(RDS_TOKEN),
            "token did not survive the round trip: {url}"
        );
    }

    #[rstest]
    fn build_url_includes_extra_params() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");
        props.set("sslmode", "require");

        let url = parser.build_url(&props, "host.com", 5432);
        assert!(url.contains("sslmode=require"));
    }

    #[rstest]
    fn build_url_adds_sslmode_for_rds_host() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");

        let url = parser.build_url(
            &props,
            "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
            5432,
        );
        assert!(url.contains("sslmode=require"));
    }

    #[rstest]
    fn build_url_does_not_add_sslmode_for_non_rds_host() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");

        let url = parser.build_url(&props, "localhost", 5432);
        assert!(!url.contains("sslmode"));
    }

    #[rstest]
    fn build_url_does_not_duplicate_sslmode_for_rds() {
        let parser = TokioPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");
        props.set("sslmode", "verify-full");

        let url = parser.build_url(
            &props,
            "mydb.cluster-abc123.us-east-1.rds.amazonaws.com",
            5432,
        );
        // Should use the explicitly set sslmode, not add a second one
        assert!(url.contains("sslmode=verify-full"));
        assert!(!url.contains("sslmode=require"));
    }

    // =========================================================================
    // roundtrip — parse then build_url
    // =========================================================================

    #[rstest]
    fn roundtrip_preserves_properties() {
        let parser = TokioPgConnectionStringParser;
        let original = "postgres://admin:pass@host.example.com:5433/production";
        let props = parser.parse(original).unwrap();

        let rebuilt = parser.build_url(&props, "host.example.com", 5433);
        assert!(rebuilt.contains("user=admin"));
        assert!(rebuilt.contains("password=pass"));
        assert!(rebuilt.contains("host=host.example.com"));
        assert!(rebuilt.contains("port=5433"));
        assert!(rebuilt.contains("dbname=production"));
    }
}
