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

use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::properties::Properties;
use aws_advanced_rust_driver_wrapper_core::property_definition;

/// Connection string parser for sqlx-mysql (mysql:// URL format).
#[derive(Debug, Clone, Default)]
pub struct SqlxMySqlConnectionStringParser;

impl ConnectionStringParser for SqlxMySqlConnectionStringParser {
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>> {
        let parsed = url::Url::parse(url)?;
        let mut props = Properties::new();

        if let Some(host) = parsed.host_str() {
            property_definition::HOST.set(&mut props, host);
        }
        if let Some(port) = parsed.port() {
            property_definition::PORT.set(&mut props, port.to_string());
        }
        let user = parsed.username();
        if !user.is_empty() {
            property_definition::USER.set(&mut props, user);
        }
        if let Some(password) = parsed.password() {
            property_definition::PASSWORD.set(&mut props, password);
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
        let user = property_definition::USER
            .get_string(props)
            .unwrap_or("mysql");
        let pass = property_definition::PASSWORD
            .get_string(props)
            .map(|p| format!(":{}", p))
            .unwrap_or_default();
        let db = property_definition::DATABASE
            .get_string(props)
            .unwrap_or("mysql");
        // Forward only real driver parameters. Drop the driver keys handled
        // explicitly above, and drop wrapper-owned props (e.g. wrapperPlugins,
        // clusterId) so they never reach the underlying MySQL connection.
        let extra: String = props
            .iter()
            .filter(|(k, _)| !matches!(*k, "host" | "port" | "user" | "password" | "database"))
            .filter(|(k, _)| !property_definition::is_wrapper_only(k))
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

        let url = SqlxMySqlConnectionStringParser.build_url(&props, "db.example.com", 3306);

        assert!(
            !url.contains("wrapperPlugins"),
            "url leaked wrapperPlugins: {url}"
        );
        assert!(!url.contains("clusterId"), "url leaked clusterId: {url}");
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
