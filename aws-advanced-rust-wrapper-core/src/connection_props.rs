//! Connection string parser trait — driver-specific URL parsing and building.
//!
//! Each driver (postgres, mysql, etc.) implements this to convert between
//! its connection string format and the driver-agnostic `Properties` bag.

use crate::properties::Properties;

/// Derive Aurora instance host pattern from a cluster host.
pub fn instance_host_pattern_from_cluster_host(host: Option<&str>) -> Option<String> {
    let host = host?;
    let suffix = host.split(".cluster-").nth(1)?;
    Some(format!("?.{suffix}"))
}

/// Driver-specific connection string parsing and URL building.
///
/// Each driver crate implements this for its URL format (postgres://, mysql://, etc.).
/// The parser converts between driver-specific connection strings and the shared
/// `Properties` key-value bag.
pub trait ConnectionStringParser: Send + Sync + std::fmt::Debug {
    /// Parse a driver-specific connection string into Properties.
    fn parse(&self, url: &str) -> Result<Properties, Box<dyn std::error::Error + Send + Sync>>;

    /// Build a driver-specific connection string for a given host/port,
    /// preserving all other properties from the bag.
    fn build_url(&self, props: &Properties, host: &str, port: u16) -> String;
}
