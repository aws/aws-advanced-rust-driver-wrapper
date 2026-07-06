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
//! Mirrors Java's ConnectionStringHostListProvider / C#'s ConnectionStringHostListProvider.
//! Parses hosts from the initial connection string and returns them unchanged on every refresh.

use crate::driver_dialect::DriverDialect;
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

    /// Create a provider from a single host/port (common case for simple connection strings).
    pub fn from_host_port(host: String, port: u16) -> Self {
        let host_spec = HostSpec::new(String::new(), host, port, HostRole::Writer, 0);
        Self::new(vec![host_spec])
    }
}

impl<D: DriverDialect + 'static> StaticHostListProvider<D> for ConnectionStringHostListProvider {}

#[async_trait]
impl<D: DriverDialect + 'static> HostListProvider<D> for ConnectionStringHostListProvider {
    async fn refresh(
        &self,
        _dialect: &D,
        _props: &Properties,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh(
        &self,
        _dialect: &D,
        _props: &Properties,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    async fn force_refresh_with_timeout(
        &self,
        _dialect: &D,
        _props: &Properties,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    async fn get_current_topology(
        &self,
        _executor: &mut dyn QueryExecutor,
        _topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, PluginError> {
        Ok(self.hosts.clone())
    }
}
