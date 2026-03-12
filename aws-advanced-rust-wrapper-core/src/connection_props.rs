//! Connection properties trait — driver-specific parsing and URL building.
//!
//! Each driver (postgres, mysql, etc.) implements this for its connection string format.

/// Derive Aurora instance host pattern from a cluster host.
pub fn instance_host_pattern_from_cluster_host(host: Option<&str>) -> Option<String> {
    let host = host?;
    let suffix = host.split(".cluster-").nth(1)?;
    Some(format!("?.{suffix}"))
}

/// Connection properties parsed from a connection string.
/// Each driver implements this for its URL format (postgres://, mysql://, etc.).
pub trait ConnectionProps: Clone + Send + Sync + std::fmt::Debug {
    /// Parse connection properties from a URL/connection string.
    fn from_url(url: &str) -> Result<Self, url::ParseError>
    where
        Self: Sized;

    /// Build a connection URL for a specific host and port (e.g. when switching instances).
    fn to_url_for_host(&self, host: &str, port: u16) -> String;

    /// Host from the parsed URL (for initial connection).
    fn host(&self) -> Option<&str>;

    /// Port from the parsed URL (for initial connection).
    fn port(&self) -> Option<u16>;
}
