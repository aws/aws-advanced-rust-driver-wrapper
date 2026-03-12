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
#[derive(Debug, Clone)]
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

    pub fn with_last_update(mut self, t: DateTime<Utc>) -> Self {
        self.last_update_time = t;
        self
    }

    pub fn writer(host_id: String, host: String, port: u16) -> Self {
        Self::new(host_id, host, port, HostRole::Writer, 100)
    }

    pub fn reader(host_id: String, host: String, port: u16, weight: i64) -> Self {
        Self::new(host_id, host, port, HostRole::Reader, weight)
    }

    pub fn is_writer(&self) -> bool {
        self.role == HostRole::Writer
    }

    pub fn is_reader(&self) -> bool {
        self.role == HostRole::Reader
    }
}

impl fmt::Display for HostSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{} ({:?})", self.host, self.port, self.role)
    }
}
