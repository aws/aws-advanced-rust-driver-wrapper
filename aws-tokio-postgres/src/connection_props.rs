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
        // tokio_postgres::Config handles both URL and key=value formats
        let config = input.parse::<Config>()?;
        let mut props = Properties::new();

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

        // For URL format, also parse query parameters as extra properties
        if let Ok(parsed) = url::Url::parse(input) {
            for (k, v) in parsed.query_pairs() {
                if !props.contains_key(&k) {
                    props.set(k.to_string(), v.to_string());
                }
            }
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
            .unwrap_or_else(|e| panic!("Config rejected encoded value `{kv}`: {e}"));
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
