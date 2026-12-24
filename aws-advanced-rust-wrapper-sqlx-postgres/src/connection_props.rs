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

//! PostgreSQL-specific connection string parser for sqlx.

use aws_advanced_rust_wrapper_core::connection_props::{
    ConnectionStringParser, decode_userinfo, encode_userinfo,
};
use aws_advanced_rust_wrapper_core::properties::Properties;
use aws_advanced_rust_wrapper_core::property_definition;

/// Connection string parser for sqlx-postgres (postgres:// URL format).
#[derive(Debug, Clone, Default)]
pub struct SqlxPgConnectionStringParser;

impl ConnectionStringParser for SqlxPgConnectionStringParser {
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        let parsed = url::Url::parse(url)?;
        let mut props = Properties::new();

        // Rejected rather than defaulted: every rebuilt URL carries a concrete host, so
        // an absent one would silently become localhost, which is never a cluster.
        let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or(
            "connection string names no host, for example postgres://user@db.example.com:5432/mydb",
        )?;
        property_definition::HOST.set(&mut props, host);
        if let Some(port) = parsed.port() {
            property_definition::PORT.set(&mut props, port.to_string());
        }
        // `Url` hands back userinfo percent-encoded. The bag holds decoded values,
        // so an authentication plugin can write a token straight into `password`.
        let user = parsed.username();
        if !user.is_empty() {
            property_definition::USER.set(&mut props, decode_userinfo(user));
        }
        if let Some(password) = parsed.password() {
            property_definition::PASSWORD.set(&mut props, decode_userinfo(password));
        }
        if let Some(db) = parsed
            .path_segments()
            .and_then(|mut s| s.find(|p| !p.is_empty()))
        {
            property_definition::DATABASE.set(&mut props, db);
        }
        for (k, v) in parsed.query_pairs() {
            props.set(k.to_string(), v.to_string());
        }

        Ok(props)
    }

    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String {
        // Escaped here, not by the caller: the bag holds the raw value, and an RDS
        // authentication token is a presigned URL full of characters that would
        // otherwise terminate the userinfo component.
        let user = encode_userinfo(
            property_definition::USER
                .get_string(props)
                .unwrap_or("postgres"),
        );
        let pass = property_definition::PASSWORD
            .get_string(props)
            .map(|p| format!(":{}", encode_userinfo(p)))
            .unwrap_or_default();
        let db = property_definition::DATABASE
            .get_string(props)
            .unwrap_or("postgres");
        // Forward only real driver parameters. Drop the driver keys handled
        // explicitly above, and drop wrapper-owned props (e.g. wrapper_plugins,
        // cluster_id) so they never reach PgConnection::connect.
        let extra: String = props
            .iter()
            // `hostaddr` is dropped alongside `host`: sqlx applies it by overwriting the
            // host outright, so forwarding it would pin every rebuild to the original
            // address and silently defeat the `host` argument this function honours.
            .filter(|(k, _)| {
                !matches!(
                    *k,
                    "host" | "hostaddr" | "port" | "user" | "password" | "database"
                )
            })
            .filter(|(k, _)| !property_definition::is_wrapper_only(k))
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");
        let query = if extra.is_empty() {
            String::new()
        } else {
            format!("?{}", extra)
        };
        format!("postgres://{user}{pass}@{host}:{port}/{db}{query}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_wrapper_core::ConnectionStringParser;
    use rstest::*;

    fn base_props() -> Properties {
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "test_user");
        property_definition::PASSWORD.set(&mut props, "secret");
        property_definition::DATABASE.set(&mut props, "test_db");
        props
    }

    /// `build_url` takes `host` separately so the wrapper can redirect a connection —
    /// failover, and blue/green substitution. sqlx applies a `hostaddr` query parameter
    /// by overwriting the host, so forwarding it would send every rebuilt connection
    /// back to the original address.
    #[test]
    fn build_url_does_not_forward_hostaddr_over_the_redirect_host() {
        let mut props = base_props();
        property_definition::HOST.set(&mut props, "original-host.example.com");
        props.set("hostaddr", "10.0.0.1");

        let url =
            SqlxPgConnectionStringParser.build_url(&props, "redirect-target.example.com", 5432);

        assert!(
            !url.contains("hostaddr"),
            "hostaddr would override the redirect host: {url}"
        );
        assert!(url.contains("@redirect-target.example.com:5432"), "{url}");
    }

    #[test]
    fn build_url_strips_wrapper_only_props() {
        let mut props = base_props();
        property_definition::PLUGINS.set(&mut props, "");
        property_definition::CLUSTER_ID.set(&mut props, "my-cluster");

        let url = SqlxPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

        assert!(
            !url.contains("wrapper_plugins"),
            "url leaked wrapper_plugins: {url}"
        );
        assert!(!url.contains("cluster_id"), "url leaked cluster_id: {url}");
    }

    #[test]
    fn build_url_preserves_real_driver_params() {
        let mut props = base_props();
        props.set("application_name", "my_app");

        let url = SqlxPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

        assert!(
            url.contains("application_name=my_app"),
            "url dropped a real driver param: {url}"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn parser_parse_full_url() {
        let parser = SqlxPgConnectionStringParser;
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
    fn parser_parse_minimal_url() {
        let parser = SqlxPgConnectionStringParser;
        let props = parser.parse("postgres://localhost/testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("database"), Some("testdb"));
        // No user, password, or port specified
        assert_eq!(props.get("user"), None);
        assert_eq!(props.get("password"), None);
        assert_eq!(props.get("port"), None);
    }

    #[rstest]
    fn parser_parse_invalid_url_returns_error() {
        let parser = SqlxPgConnectionStringParser;
        let result = parser.parse("not a valid url");
        assert!(result.is_err());
    }

    /// A rebuilt URL always carries a concrete host, so a connection string that names
    /// none must fail here instead of reaching a default that is never a cluster.
    #[rstest]
    #[case::no_authority("postgres:///mydb")]
    #[case::user_but_no_host("postgres://admin@/mydb")]
    #[case::empty_authority("postgres://")]
    fn parse_rejects_a_connection_string_with_no_host(#[case] input: &str) {
        assert!(
            SqlxPgConnectionStringParser.parse(input).is_err(),
            "{input}"
        );
    }

    #[rstest]
    fn parser_build_url_basic() {
        let parser = SqlxPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "secret");
        props.set("database", "mydb");

        let url = parser.build_url(&props, "newhost.com", 5433);
        assert!(url.starts_with("postgres://admin:secret@newhost.com:5433/mydb"));
    }

    #[rstest]
    fn parser_build_url_defaults_without_user_or_db() {
        let parser = SqlxPgConnectionStringParser;
        let props = Properties::new();

        let url = parser.build_url(&props, "host.com", 5432);
        // Should default to user=postgres, db=postgres
        assert!(url.contains("postgres://postgres@host.com:5432/postgres"));
    }

    #[rstest]
    fn parser_build_url_includes_extra_params() {
        let parser = SqlxPgConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");
        props.set("sslmode", "require");

        let url = parser.build_url(&props, "host.com", 5432);
        assert!(url.contains("sslmode=require"));
    }

    // ─── userinfo escaping ──────────────────────────────────────────────────

    /// The shape of an RDS IAM authentication token: a presigned URL. Unescaped,
    /// its `/` ends the authority and its `?` starts a query, so the password the
    /// server receives is a truncated fragment of the token.
    const RDS_TOKEN: &str = "db.cluster-abc.us-east-1.rds.amazonaws.com:5432/?Action=connect\
         &DBUser=dbadmin&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=9f8e%2F7d6";

    /// The regression this guards: the token is stored raw in the bag, so the
    /// parser must escape it. Asserting `parse(build_url(x)) == x` rather than
    /// matching the escaped text, so it holds for any correct escape set.
    #[rstest]
    #[case::token(RDS_TOKEN)]
    #[case::at_sign("p@ssword")]
    #[case::slash("pass/word")]
    #[case::colon("pass:word")]
    #[case::question("pass?word")]
    #[case::hash("pass#word")]
    #[case::percent("pass%41word")]
    #[case::ampersand("pass&word")]
    #[case::space("pass word")]
    #[case::plain("simple")]
    fn build_url_escapes_the_password_so_it_round_trips(#[case] password: &str) {
        let parser = SqlxPgConnectionStringParser;
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "dbadmin");
        property_definition::PASSWORD.set(&mut props, password);
        property_definition::DATABASE.set(&mut props, "mydb");

        let url = parser.build_url(&props, "db.example.com", 5432);
        let parsed = parser
            .parse(&url)
            .unwrap_or_else(|e| panic!("build_url produced an unparseable URL: {url}: {e}"));

        assert_eq!(parsed.get("password"), Some(password), "url: {url}");
        assert_eq!(parsed.get("user"), Some("dbadmin"), "url: {url}");
        assert_eq!(parsed.get("host"), Some("db.example.com"));
        assert_eq!(parsed.get("database"), Some("mydb"));
    }

    /// A `/` in the token would otherwise end the authority, so the assertion is
    /// that the raw form does not appear — not merely that the URL parses.
    #[rstest]
    fn build_url_does_not_emit_the_token_verbatim() {
        let parser = SqlxPgConnectionStringParser;
        let mut props = Properties::new();
        property_definition::PASSWORD.set(&mut props, RDS_TOKEN);

        let url = parser.build_url(&props, "db.example.com", 5432);
        assert!(!url.contains(RDS_TOKEN), "token emitted unescaped: {url}");
        assert!(url.contains("%2F"), "token was not escaped: {url}");
    }

    /// The real consumer. `build_url`'s output goes to sqlx, so sqlx's own parser
    /// must accept it — a test that only round-trips through our parser would pass
    /// on an escape set sqlx rejects.
    #[rstest]
    #[case::token(RDS_TOKEN)]
    #[case::at_sign("p@ssword")]
    #[case::percent("pass%41word")]
    fn sqlx_accepts_the_built_url(#[case] password: &str) {
        use std::str::FromStr;

        let parser = SqlxPgConnectionStringParser;
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "dbadmin");
        property_definition::PASSWORD.set(&mut props, password);
        property_definition::DATABASE.set(&mut props, "mydb");

        let url = parser.build_url(&props, "db.example.com", 5432);
        let options = sqlx::postgres::PgConnectOptions::from_str(&url)
            .unwrap_or_else(|e| panic!("sqlx rejected build_url output: {url}: {e}"));

        assert_eq!(options.get_username(), "dbadmin");
        assert_eq!(options.get_database(), Some("mydb"));
    }

    /// A password that arrives already escaped in the input URL is stored decoded,
    /// so it is not escaped twice on the way out.
    #[rstest]
    fn parse_decodes_the_password_once() {
        let parser = SqlxPgConnectionStringParser;
        let props = parser
            .parse("postgres://admin:p%40ss%2Fword@myhost.com:5432/mydb")
            .unwrap();
        assert_eq!(props.get("password"), Some("p@ss/word"));

        let rebuilt = parser.build_url(&props, "myhost.com", 5432);
        assert_eq!(
            parser.parse(&rebuilt).unwrap().get("password"),
            Some("p@ss/word"),
            "rebuilt: {rebuilt}"
        );
    }

    #[rstest]
    fn parse_decodes_the_username() {
        let parser = SqlxPgConnectionStringParser;
        let props = parser
            .parse("postgres://us%40er@myhost.com:5432/mydb")
            .unwrap();
        assert_eq!(props.get("user"), Some("us@er"));
    }

    #[rstest]
    fn parser_roundtrip_preserves_properties() {
        let parser = SqlxPgConnectionStringParser;
        let original_url = "postgres://admin:pass@host.example.com:5433/production";
        let props = parser.parse(original_url).unwrap();

        let rebuilt = parser.build_url(&props, "host.example.com", 5433);
        assert!(rebuilt.contains("admin"));
        assert!(rebuilt.contains("pass"));
        assert!(rebuilt.contains("host.example.com:5433"));
        assert!(rebuilt.contains("production"));
    }
}
