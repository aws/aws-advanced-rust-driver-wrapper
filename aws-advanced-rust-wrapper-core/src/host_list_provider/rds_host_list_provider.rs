//! RdsHostListProvider — dynamic topology discovery for Aurora clusters.
//!
//! Mirrors Java's RdsHostListProvider / C#'s MonitoringRdsHostListProvider.
//! Queries the Aurora topology table to discover cluster members.
//! This is a skeleton — full implementation requires topology monitoring.

use crate::host_info::HostSpec;
use crate::host_list_provider::host_list_provider::{
    DynamicHostListProvider, HostListProvider, HostListProviderError,
};
use async_trait::async_trait;
use std::time::Duration;

/// Default topology refresh rate.
const DEFAULT_REFRESH_RATE: Duration = Duration::from_secs(30);

/// Default topology query timeout.
const DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS: u64 = 5000;

pub struct RdsHostListProvider {
    cluster_id: String,
    initial_hosts: Vec<HostSpec>,
    refresh_rate: Duration,
    // TODO: add topology monitor, cached topology, instance template, etc.
}

impl RdsHostListProvider {
    pub fn new(
        cluster_id: String,
        initial_hosts: Vec<HostSpec>,
    ) -> Self {
        Self {
            cluster_id,
            initial_hosts,
            refresh_rate: DEFAULT_REFRESH_RATE,
        }
    }

    pub fn with_refresh_rate(mut self, refresh_rate: Duration) -> Self {
        self.refresh_rate = refresh_rate;
        self
    }
}

impl DynamicHostListProvider for RdsHostListProvider {}

#[async_trait]
impl HostListProvider for RdsHostListProvider {
    async fn refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        // TODO: check cached topology age, return cached if fresh, else query.
        // For now, return initial hosts as placeholder.
        Ok(self.initial_hosts.clone())
    }

    async fn force_refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        self.force_refresh_with_timeout(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS)
            .await
    }

    async fn force_refresh_with_timeout(
        &self,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, HostListProviderError> {
        // TODO: query topology via monitor, verify writer if requested.
        // For now, return initial hosts as placeholder.
        Ok(self.initial_hosts.clone())
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    async fn identify_connection(
        &self,
        _host: &HostSpec,
    ) -> Result<Option<HostSpec>, HostListProviderError> {
        // TODO: query the database to identify which instance we're connected to.
        Ok(None)
    }
}
