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

use aws_advanced_rust_driver_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_driver_wrapper_core::properties::Properties;
use aws_advanced_rust_driver_wrapper_core::property_definition;

/// Connection string parser for sqlx-postgres (postgres:// URL format).
#[derive(Debug, Clone, Default)]
pub struct SqlxPgConnectionStringParser;

impl ConnectionStringParser for SqlxPgConnectionStringParser {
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
            .unwrap_or("postgres");
        let pass = property_definition::PASSWORD
            .get_string(props)
            .map(|p| format!(":{}", p))
            .unwrap_or_default();
        let db = property_definition::DATABASE
            .get_string(props)
            .unwrap_or("postgres");
        // Forward only real driver parameters. Drop the driver keys handled
        // explicitly above, and drop wrapper-owned props (e.g. wrapperPlugins,
        // clusterId) so they never reach PgConnection::connect.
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
        format!("postgres://{user}{pass}@{host}:{port}/{db}{query}")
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

        let url = SqlxPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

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

        let url = SqlxPgConnectionStringParser.build_url(&props, "db.example.com", 5432);

        assert!(
            url.contains("application_name=my_app"),
            "url dropped a real driver param: {url}"
        );
    }
}
