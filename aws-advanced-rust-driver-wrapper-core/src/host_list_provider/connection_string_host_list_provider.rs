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

//! ConnectionStringHostListProvider — static host list from the connection URL.
//!
//! Parses hosts from the initial connection string and returns them unchanged
//! on every refresh.

use crate::connection_url_parser;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::host_list_provider::traits::{HostListProvider, StaticHostListProvider};
use crate::properties::Properties;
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

    /// Create a provider by parsing the initial connection URL.
    /// Returns an error when the URL parses to an empty host list.
    pub fn from_url(url: &str, single_writer: bool) -> Result<Self, PluginError> {
        let hosts = connection_url_parser::get_hosts_from_connection_url(url, single_writer);
        if hosts.is_empty() {
            return Err(PluginError::configuration(format!(
                "The host list parsed from '{url}' is empty"
            )));
        }
        Ok(Self::new(hosts))
    }

    /// Create a provider from a single host/port (common case for simple connection strings).
    pub fn from_host_port(host: String, port: u16) -> Self {
        let host_spec = HostSpec::new(String::new(), host, port, HostRole::Writer, 0);
        Self::new(vec![host_spec])
    }
}

impl StaticHostListProvider for ConnectionStringHostListProvider {}

#[async_trait]
impl HostListProvider for ConnectionStringHostListProvider {
    async fn refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh_with_timeout(
        &self,
        _props: &Properties,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    fn initial_host_spec(&self) -> &HostSpec {
        &self.hosts[0]
    }

    async fn get_current_topology(
        &self,
        _executor: &mut dyn QueryExecutor,
        _topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_url_single_host() {
        let provider = ConnectionStringHostListProvider::from_url(
            "postgresql://instance-1.abc123.us-east-1.rds.amazonaws.com:5432/db",
            false,
        )
        .unwrap();
        assert_eq!(provider.hosts.len(), 1);
        assert_eq!(provider.hosts[0].port, 5432);
        assert_eq!(provider.cluster_id(), "<none>");
    }

    #[test]
    fn from_url_multi_host_single_writer_roles() {
        let provider = ConnectionStringHostListProvider::from_url(
            "postgresql://instance-1:5432,instance-2:5432,instance-3:5432/db",
            true,
        )
        .unwrap();
        assert_eq!(provider.hosts.len(), 3);
        assert_eq!(provider.hosts[0].role, HostRole::Writer);
        assert_eq!(provider.hosts[1].role, HostRole::Reader);
        assert_eq!(provider.hosts[2].role, HostRole::Reader);
    }

    #[test]
    fn from_url_empty_returns_error() {
        let result = ConnectionStringHostListProvider::from_url("not-a-valid-url", false);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn refresh_returns_parsed_hosts() {
        let provider = ConnectionStringHostListProvider::from_url(
            "postgresql://host-a:5432,host-b:5432/db",
            false,
        )
        .unwrap();
        let hosts = provider.refresh(&Properties::new()).await.unwrap();
        assert_eq!(hosts.len(), 2);
    }
}
