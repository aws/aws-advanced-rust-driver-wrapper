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

//! MySQL-specific connection string parser for sqlx.

use aws_advanced_rust_wrapper_core::connection_props::{
    ConnectionStringParser, decode_userinfo, encode_userinfo,
};
use aws_advanced_rust_wrapper_core::properties::Properties;
use aws_advanced_rust_wrapper_core::property_definition;

/// Connection string parser for sqlx-mysql (mysql:// URL format).
#[derive(Debug, Clone, Default)]
pub struct SqlxMySqlConnectionStringParser;

impl ConnectionStringParser for SqlxMySqlConnectionStringParser {
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        let parsed = url::Url::parse(url)?;
        let mut props = Properties::new();

        // Rejected rather than defaulted: every rebuilt URL carries a concrete host, so
        // an absent one would silently become localhost, which is never a cluster.
        let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or(
            "connection string names no host, for example mysql://user@db.example.com:3306/mydb",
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
                .unwrap_or("mysql"),
        );
        let pass = property_definition::PASSWORD
            .get_string(props)
            .map(|p| format!(":{}", encode_userinfo(p)))
            .unwrap_or_default();
        let db = property_definition::DATABASE
            .get_string(props)
            .unwrap_or("mysql");
        // Forward only real driver parameters. Drop the driver keys handled
        // explicitly above, and drop wrapper-owned props (e.g. wrapper_plugins,
        // cluster_id) so they never reach the underlying MySQL connection.
        //
        // `allows_cleartext_password` is wrapper owned, but we need to pass it to driver dialect's
        // `create_client_wrapper` method so we could call the correct target driver connect method.
        // sqlx's own MySQL parser ignores query keys it does not know
        // (`sqlx-mysql/src/options/parse.rs`), so passing it to through is fine.
        let extra: String = props
            .iter()
            .filter(|(k, _)| !matches!(*k, "host" | "port" | "user" | "password" | "database"))
            .filter(|(k, _)| {
                !property_definition::is_wrapper_only(k)
                    || *k == property_definition::ALLOWS_CLEARTEXT_PASSWORD.name
            })
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");
        let query = if extra.is_empty() {
            String::new()
        } else {
            format!("?{}", extra)
        };
        format!("mysql://{user}{pass}@{host}:{port}/{db}{query}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_advanced_rust_wrapper_core::ConnectionStringParser;
    use aws_advanced_rust_wrapper_core::driver_dialect::DatabaseFamily;
    use rstest::*;

    fn base_props() -> Properties {
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "test_user");
        property_definition::PASSWORD.set(&mut props, "secret");
        property_definition::DATABASE.set(&mut props, "test_db");
        props
    }

    /// A rebuilt URL always carries a concrete host, so a connection string that names
    /// none must fail here instead of reaching a default that is never a cluster.
    #[rstest]
    #[case::no_authority("mysql:///mydb")]
    #[case::user_but_no_host("mysql://admin@/mydb")]
    #[case::empty_authority("mysql://")]
    fn parse_rejects_a_connection_string_with_no_host(#[case] input: &str) {
        assert!(
            SqlxMySqlConnectionStringParser.parse(input).is_err(),
            "{input}"
        );
    }

    #[rstest]
    fn build_url_from_props_uses_the_target_the_bag_names() {
        let mut props = base_props();
        property_definition::HOST.set(&mut props, "db.example.com");
        property_definition::PORT.set(&mut props, "3307");

        let url =
            SqlxMySqlConnectionStringParser.build_url_from_props(&props, DatabaseFamily::Mysql);

        assert!(url.contains("@db.example.com:3307/"), "{url}");
    }

    #[rstest]
    #[case::absent(None)]
    #[case::out_of_range(Some("70000"))]
    #[case::negative(Some("-1"))]
    fn build_url_from_props_falls_back_to_the_default_port(#[case] port: Option<&str>) {
        let mut props = base_props();
        property_definition::HOST.set(&mut props, "db.example.com");
        if let Some(port) = port {
            property_definition::PORT.set(&mut props, port);
        }

        let url =
            SqlxMySqlConnectionStringParser.build_url_from_props(&props, DatabaseFamily::Mysql);

        assert!(url.contains("@db.example.com:3306/"), "{url}");
    }

    #[test]
    fn build_url_strips_wrapper_only_props() {
        let mut props = base_props();
        property_definition::PLUGINS.set(&mut props, "");
        property_definition::CLUSTER_ID.set(&mut props, "my-cluster");

        let url = SqlxMySqlConnectionStringParser.build_url(&props, "db.example.com", 3306);

        assert!(
            !url.contains("wrapper_plugins"),
            "url leaked wrapper_plugins: {url}"
        );
        assert!(!url.contains("cluster_id"), "url leaked cluster_id: {url}");
    }

    /// The MySQL + IAM path end to end at the parser level, including the
    /// build-then-re-parse hop the connection pipeline performs before the dialect
    /// reads the bag. The earlier version of this test asserted only that the flag
    /// was in the parse output and absent from the URL — both true while MySQL IAM
    /// was nonetheless broken, because the round trip in between dropped it.
    #[test]
    fn cleartext_flag_survives_the_build_and_reparse_round_trip() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser
            .parse("mysql://dbadmin@db.example.com:3306/mydb?allows_cleartext_password=true")
            .unwrap();
        assert!(property_definition::ALLOWS_CLEARTEXT_PASSWORD.get_bool(&props));

        // What `DefaultConnectionPlugin::open` does: build a URL, re-parse it, and
        // hand that bag to `create_client_wrapper`.
        let url = parser.build_url(&props, "db.example.com", 3306);
        let reparsed = parser.parse(&url).unwrap();

        assert!(
            property_definition::ALLOWS_CLEARTEXT_PASSWORD.get_bool(&reparsed),
            "the dialect would not enable the cleartext plugin, so MySQL IAM \
             authentication cannot work: {url}"
        );
    }

    /// The flag reaches sqlx in the URL, so sqlx must tolerate it. It ignores query
    /// keys it does not recognise, but that is its behaviour and not ours, so it is
    /// worth pinning.
    #[test]
    fn sqlx_accepts_a_url_carrying_the_cleartext_flag() {
        use std::str::FromStr;

        let mut props = base_props();
        property_definition::ALLOWS_CLEARTEXT_PASSWORD.set(&mut props, "true");

        let url = SqlxMySqlConnectionStringParser.build_url(&props, "db.example.com", 3306);
        assert!(url.contains("allows_cleartext_password=true"), "url: {url}");

        let options = sqlx::mysql::MySqlConnectOptions::from_str(&url)
            .unwrap_or_else(|e| panic!("sqlx rejected build_url output: {url}: {e}"));
        assert_eq!(options.get_database(), Some("test_db"));
    }

    #[test]
    fn build_url_preserves_real_driver_params() {
        let mut props = base_props();
        props.set("charset", "utf8mb4");

        let url = SqlxMySqlConnectionStringParser.build_url(&props, "db.example.com", 3306);

        assert!(
            url.contains("charset=utf8mb4"),
            "url dropped a real driver param: {url}"
        );
    }

    // =========================================================================
    // parse() — valid URLs
    // =========================================================================

    #[rstest]
    fn parse_full_url() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser
            .parse("mysql://admin:secret@myhost.com:3307/mydb?ssl-mode=required")
            .unwrap();
        assert_eq!(props.get("host"), Some("myhost.com"));
        assert_eq!(props.get("port"), Some("3307"));
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("password"), Some("secret"));
        assert_eq!(props.get("database"), Some("mydb"));
        assert_eq!(props.get("ssl-mode"), Some("required"));
    }

    #[rstest]
    fn parse_minimal_url() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser.parse("mysql://localhost/testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("database"), Some("testdb"));
        assert_eq!(props.get("user"), None);
        assert_eq!(props.get("password"), None);
        assert_eq!(props.get("port"), None);
    }

    #[rstest]
    fn parse_url_with_port_no_user() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser.parse("mysql://localhost:3307/testdb").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("port"), Some("3307"));
        assert_eq!(props.get("database"), Some("testdb"));
        assert_eq!(props.get("user"), None);
    }

    #[rstest]
    fn parse_url_with_user_no_password() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser.parse("mysql://admin@localhost:3306/mydb").unwrap();
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("password"), None);
        assert_eq!(props.get("host"), Some("localhost"));
    }

    #[rstest]
    fn parse_url_with_multiple_query_params() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser
            .parse("mysql://admin:pass@host.com:3306/db?ssl-mode=required&charset=utf8mb4")
            .unwrap();
        assert_eq!(props.get("ssl-mode"), Some("required"));
        assert_eq!(props.get("charset"), Some("utf8mb4"));
    }

    #[rstest]
    fn parse_url_no_database() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser.parse("mysql://admin:pass@localhost:3306").unwrap();
        assert_eq!(props.get("host"), Some("localhost"));
        assert_eq!(props.get("user"), Some("admin"));
        assert_eq!(props.get("database"), None);
    }

    // =========================================================================
    // parse() — error cases
    // =========================================================================

    #[rstest]
    fn parse_invalid_url_returns_error() {
        let parser = SqlxMySqlConnectionStringParser;
        let result = parser.parse("not a valid url");
        assert!(result.is_err());
    }

    #[rstest]
    fn parse_empty_string_returns_error() {
        let parser = SqlxMySqlConnectionStringParser;
        let result = parser.parse("");
        assert!(result.is_err());
    }

    // =========================================================================
    // build_url() — basic output
    // =========================================================================

    #[rstest]
    fn build_url_basic() {
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("password", "secret");
        props.set("database", "mydb");

        let url = parser.build_url(&props, "newhost.com", 3307);
        assert!(url.starts_with("mysql://admin:secret@newhost.com:3307/mydb"));
    }

    #[rstest]
    fn build_url_defaults_user_to_mysql() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = Properties::new();

        let url = parser.build_url(&props, "host.com", 3306);
        assert!(url.contains("mysql://mysql@host.com:3306/mysql"));
    }

    #[rstest]
    fn build_url_defaults_database_to_mysql() {
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");

        let url = parser.build_url(&props, "host.com", 3306);
        assert!(url.contains("/mysql"));
        assert!(!url.contains("/mydb"));
    }

    #[rstest]
    fn build_url_no_password_omits_colon() {
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");

        let url = parser.build_url(&props, "host.com", 3306);
        assert!(url.starts_with("mysql://admin@host.com:3306/mydb"));
        assert!(!url.contains(":@")); // no `:` before `@` when no password
    }

    #[rstest]
    fn build_url_includes_extra_params() {
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");
        props.set("ssl-mode", "required");

        let url = parser.build_url(&props, "host.com", 3306);
        assert!(url.contains("?ssl-mode=required"));
    }

    #[rstest]
    fn build_url_multiple_extra_params() {
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        props.set("user", "admin");
        props.set("database", "mydb");
        props.set("ssl-mode", "required");
        props.set("charset", "utf8mb4");

        let url = parser.build_url(&props, "host.com", 3306);
        assert!(url.contains("ssl-mode=required"));
        assert!(url.contains("charset=utf8mb4"));
        assert!(url.contains('?'));
        assert!(url.contains('&'));
    }

    // =========================================================================
    // userinfo escaping
    // =========================================================================

    /// The shape of an RDS IAM authentication token: a presigned URL. Unescaped,
    /// its `/` ends the authority and its `?` starts a query, so the password the
    /// server receives is a truncated fragment of the token.
    const RDS_TOKEN: &str = "db.cluster-abc.us-east-1.rds.amazonaws.com:3306/?Action=connect\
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
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "dbadmin");
        property_definition::PASSWORD.set(&mut props, password);
        property_definition::DATABASE.set(&mut props, "mydb");

        let url = parser.build_url(&props, "db.example.com", 3306);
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
        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        property_definition::PASSWORD.set(&mut props, RDS_TOKEN);

        let url = parser.build_url(&props, "db.example.com", 3306);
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

        let parser = SqlxMySqlConnectionStringParser;
        let mut props = Properties::new();
        property_definition::USER.set(&mut props, "dbadmin");
        property_definition::PASSWORD.set(&mut props, password);
        property_definition::DATABASE.set(&mut props, "mydb");

        let url = parser.build_url(&props, "db.example.com", 3306);
        let options = sqlx::mysql::MySqlConnectOptions::from_str(&url)
            .unwrap_or_else(|e| panic!("sqlx rejected build_url output: {url}: {e}"));

        assert_eq!(options.get_database(), Some("mydb"));
    }

    /// A password that arrives already escaped in the input URL is stored decoded,
    /// so it is not escaped twice on the way out.
    #[rstest]
    fn parse_decodes_the_password_once() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser
            .parse("mysql://admin:p%40ss%2Fword@myhost.com:3306/mydb")
            .unwrap();
        assert_eq!(props.get("password"), Some("p@ss/word"));

        let rebuilt = parser.build_url(&props, "myhost.com", 3306);
        assert_eq!(
            parser.parse(&rebuilt).unwrap().get("password"),
            Some("p@ss/word"),
            "rebuilt: {rebuilt}"
        );
    }

    #[rstest]
    fn parse_decodes_the_username() {
        let parser = SqlxMySqlConnectionStringParser;
        let props = parser
            .parse("mysql://us%40er@myhost.com:3306/mydb")
            .unwrap();
        assert_eq!(props.get("user"), Some("us@er"));
    }

    // =========================================================================
    // roundtrip — parse then build_url
    // =========================================================================

    #[rstest]
    fn roundtrip_preserves_properties() {
        let parser = SqlxMySqlConnectionStringParser;
        let original_url = "mysql://admin:pass@host.example.com:3307/production";
        let props = parser.parse(original_url).unwrap();

        let rebuilt = parser.build_url(&props, "host.example.com", 3307);
        assert!(rebuilt.contains("admin"));
        assert!(rebuilt.contains("pass"));
        assert!(rebuilt.contains("host.example.com:3307"));
        assert!(rebuilt.contains("production"));
    }

    #[rstest]
    fn roundtrip_preserves_query_params() {
        let parser = SqlxMySqlConnectionStringParser;
        let original_url = "mysql://admin:pass@host.com:3306/db?ssl-mode=required";
        let props = parser.parse(original_url).unwrap();

        let rebuilt = parser.build_url(&props, "host.com", 3306);
        assert!(rebuilt.contains("ssl-mode=required"));
    }
}
