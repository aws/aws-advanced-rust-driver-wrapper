//! PostgreSQL-specific connection properties.

use aws_advanced_rust_wrapper_core::ConnectionProps;
use std::collections::HashMap;

/// PostgreSQL connection properties (postgres:// URL format).
#[derive(Debug, Clone, Default)]
pub struct PgConnectionProps {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub database: Option<String>,
    /// Aurora instance host pattern, e.g. "?.cluster-xxx.region.rds.amazonaws.com".
    pub instance_host_pattern: Option<String>,
    pub extra: HashMap<String, String>,
}

impl ConnectionProps for PgConnectionProps {
    fn from_url(url: &str) -> Result<Self, url::ParseError> {
        let parsed = url::Url::parse(url)?;
        let mut extra = HashMap::new();
        let mut instance_host_pattern = None;
        for (k, v) in parsed.query_pairs() {
            if k == "clusterInstanceHostPattern" {
                instance_host_pattern = Some(v.to_string());
            } else {
                extra.insert(k.to_string(), v.to_string());
            }
        }
        let user = parsed.username();
        Ok(Self {
            host: parsed.host_str().map(String::from),
            port: parsed.port(),
            user: if user.is_empty() {
                None
            } else {
                Some(user.to_string())
            },
            password: parsed.password().map(String::from),
            database: parsed
                .path_segments()
                .and_then(|s| s.filter(|p| !p.is_empty()).next())
                .map(String::from),
            instance_host_pattern,
            extra,
        })
    }

    fn to_url_for_host(&self, host: &str, port: u16) -> String {
        let user = self.user.as_deref().unwrap_or("postgres");
        let pass = self
            .password
            .as_ref()
            .map(|p| format!(":{}", p))
            .unwrap_or_default();
        let db = self.database.as_deref().unwrap_or("postgres");
        let extra: String = self
            .extra
            .iter()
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

    fn host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    fn port(&self) -> Option<u16> {
        self.port
    }
}
