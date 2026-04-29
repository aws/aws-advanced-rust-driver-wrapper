//! Host information for cluster topology.

use chrono::{DateTime, Utc};
use std::fmt;

/// Role of a host in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostRole {
    Writer,
    Reader,
}

/// Specification for a cluster host (instance).
#[derive(Debug, Clone, PartialEq)]
pub struct HostSpec {
    pub host_id: String,
    pub host: String,
    pub port: u16,
    pub role: HostRole,
    pub weight: i64,
    pub last_update_time: DateTime<Utc>,
}

impl HostSpec {
    pub fn new(host_id: String, host: String, port: u16, role: HostRole, weight: i64) -> Self {
        Self {
            host_id,
            host,
            port,
            role,
            weight,
            last_update_time: Utc::now(),
        }
    }
}

impl fmt::Display for HostSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{} ({:?})", self.host, self.port, self.role)
    }
}
