//! ConnectionStringHostListProvider — static host list from the connection URL.
//!
//! Mirrors Java's ConnectionStringHostListProvider / C#'s ConnectionStringHostListProvider.
//! Parses hosts from the initial connection string and returns them unchanged on every refresh.

use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::host_list_provider::{
    HostListProvider, HostListProviderError, StaticHostListProvider,
};
use async_trait::async_trait;

pub struct ConnectionStringHostListProvider {
    hosts: Vec<HostSpec>,
    cluster_id: String,
}

impl ConnectionStringHostListProvider {
    /// Create a new provider from a pre-parsed list of hosts.
    pub fn new(hosts: Vec<HostSpec>) -> Self {
        Self {
            hosts,
            cluster_id: "<none>".to_string(),
        }
    }

    /// Create a provider from a single host/port (common case for simple connection strings).
    pub fn from_host_port(host: String, port: u16) -> Self {
        let host_spec = HostSpec::new(
            String::new(),
            host,
            port,
            HostRole::Writer,
            0,
        );
        Self::new(vec![host_spec])
    }
}

impl StaticHostListProvider for ConnectionStringHostListProvider {}

#[async_trait]
impl HostListProvider for ConnectionStringHostListProvider {
    async fn refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh_with_timeout(
        &self,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, HostListProviderError> {
        Ok(self.hosts.clone())
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    async fn identify_connection(
        &self,
        _host: &HostSpec,
    ) -> Result<Option<HostSpec>, HostListProviderError> {
        Ok(None)
    }
}
