//! PostgreSQL-specific connection string parser for sqlx.

use aws_advanced_rust_wrapper_core::connection_props::ConnectionStringParser;
use aws_advanced_rust_wrapper_core::properties::Properties;
use aws_advanced_rust_wrapper_core::property_definition;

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
        if let Some(db) = parsed.path_segments().and_then(|s| s.filter(|p| !p.is_empty()).next()) {
            property_definition::DATABASE.set(&mut props, db);
        }
        for (k, v) in parsed.query_pairs() {
            props.set(k.to_string(), v.to_string());
        }

        Ok(props)
    }

    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String {
        let user = property_definition::USER.get_string(props).unwrap_or("postgres");
        let pass = property_definition::PASSWORD
            .get_string(props)
            .map(|p| format!(":{}", p))
            .unwrap_or_default();
        let db = property_definition::DATABASE.get_string(props).unwrap_or("postgres");
        let extra: String = props
            .iter()
            .filter(|(k, _)| !matches!(*k, "host" | "port" | "user" | "password" | "database"))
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
