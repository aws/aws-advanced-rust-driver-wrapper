//! Connection properties for tokio-postgres (libpq-style key=value and postgres:// URL).
//!
//! Supports parsing from:
//! - Key-value: `host=localhost user=postgres dbname=mydb`
//! - URL: `postgres://user:pass@host:5432/db` (via ConnectionProps::from_url)
//!
//! `to_url_for_host` produces a key=value string for tokio_postgres::connect.

use aws_advanced_rust_wrapper_core::ConnectionProps;
use std::collections::HashMap;
use tokio_postgres::config::Config;

/// Connection properties for tokio-postgres (key=value or URL).
#[derive(Debug, Clone, Default)]
pub struct TokioPgConnectionProps {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub dbname: Option<String>,
    /// Extra key=value pairs to append to connection string.
    pub extra: HashMap<String, String>,
}

impl TokioPgConnectionProps {
    /// Parse from tokio-postgres / libpq connection string (key=value format).
    /// Use this in `connect(conn_str, tls)` when the user passes e.g. "host=localhost user=postgres".
    pub fn from_connection_string(s: &str) -> Result<Self, tokio_postgres::Error> {
        let config = s.parse::<Config>()?;
        Self::from_config(&config)
    }

    /// Build from a parsed tokio_postgres::Config (e.g. after Config::from_str).
    pub fn from_config(config: &Config) -> Result<Self, tokio_postgres::Error> {
        let host = config
            .get_hosts()
            .first()
            .map(|h| host_to_string(h))
            .filter(|s| !s.is_empty());
        let port = config.get_ports().first().copied();
        let user = config.get_user().map(String::from);
        let password = config
            .get_password()
            .map(|b| String::from_utf8_lossy(b).into_owned());
        let dbname = config.get_dbname().map(String::from);
        Ok(Self {
            host,
            port,
            user,
            password,
            dbname,
            extra: HashMap::new(),
        })
    }

    /// Build the connection string for tokio_postgres::connect (key=value format).
    /// For RDS/Aurora hosts we ensure sslmode=require so the instance connection matches the cluster.
    pub fn to_connection_string_for_host(&self, host: &str, port: u16) -> String {
        let mut parts = vec![
            format!("host={}", host),
            format!("port={}", port),
            format!(
                "user={}",
                self.user.as_deref().unwrap_or("postgres")
            ),
        ];
        if let Some(ref db) = self.dbname {
            parts.push(format!("dbname={}", db));
        }
        if let Some(ref p) = self.password {
            // Values with special chars should be single-quoted; for simplicity we escape if needed
            let need_quotes = p.contains(' ') || p.contains('\'') || p.contains('\\');
            if need_quotes {
                parts.push(format!("password='{}'", p.replace('\\', "\\\\").replace('\'', "''")));
            } else {
                parts.push(format!("password={}", p));
            }
        }
        for (k, v) in &self.extra {
            parts.push(format!("{}={}", k, v));
        }
        // RDS/Aurora require TLS; ensure sslmode=require when not already set.
        if host.contains("rds.amazonaws.com") && !self.extra.contains_key("sslmode") {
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

impl ConnectionProps for TokioPgConnectionProps {
    fn from_url(url: &str) -> Result<Self, url::ParseError> {
        let parsed = url::Url::parse(url)?;
        let mut extra = HashMap::new();
        for (k, v) in parsed.query_pairs() {
            extra.insert(k.to_string(), v.to_string());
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
            dbname: parsed
                .path_segments()
                .and_then(|s| s.filter(|p| !p.is_empty()).next())
                .map(String::from),
            extra,
        })
    }

    fn to_url_for_host(&self, host: &str, port: u16) -> String {
        // Plugin manager parses this with from_url(), so we must produce a valid postgres:// URL.
        let mut u = url::Url::parse("postgres://localhost/").expect("base URL");
        let _ = u.set_host(Some(host));
        let _ = u.set_port(Some(port));
        let _ = u.set_username(self.user.as_deref().unwrap_or("postgres"));
        if let Some(p) = self.password.as_deref() {
            let _ = u.set_password(Some(p));
        }
        let path = self.dbname.as_deref().filter(|s| !s.is_empty()).unwrap_or("postgres");
        u.set_path(&format!("/{path}"));
        // Preserve sslmode for RDS so the instance connection uses TLS.
        if host.contains("rds.amazonaws.com") && !self.extra.contains_key("sslmode") {
            u.set_query(Some("sslmode=require"));
        }
        u.to_string()
    }

    fn host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    fn port(&self) -> Option<u16> {
        self.port
    }
}
