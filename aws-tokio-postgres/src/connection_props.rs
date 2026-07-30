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
            format!("host={}", host),
            format!("port={}", port),
            format!("user={}", user),
        ];
        if let Some(db) = property_definition::DATABASE.get_string(props) {
            parts.push(format!("dbname={}", db));
        }
        if let Some(p) = property_definition::PASSWORD.get_string(props) {
            let need_quotes = p.contains(' ') || p.contains('\'') || p.contains('\\');
            if need_quotes {
                parts.push(format!(
                    "password='{}'",
                    p.replace('\\', "\\\\").replace('\'', "''")
                ));
            } else {
                parts.push(format!("password={}", p));
            }
        }
        for (k, v) in props.iter() {
            // Skip the driver keys handled explicitly above, and skip
            // wrapper-owned props (e.g. wrapperPlugins, clusterId) so they never
            // reach tokio_postgres::connect.
            match k {
                "host" | "port" | "user" | "password" | "database" => {}
                _ if property_definition::is_wrapper_only(k) => {}
                _ => parts.push(format!("{}={}", k, v)),
            }
        }
        if host.contains("rds.amazonaws.com") && !props.contains_key("sslmode") {
            parts.push("sslmode=require".to_string());
        }
        parts.join(" ")
    }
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
}
