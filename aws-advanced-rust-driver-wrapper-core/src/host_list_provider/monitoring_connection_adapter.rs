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

//! Adapter bridging a concrete `D::Wrapper` to the type-erased
//! [`MonitoringConnection`] trait.
//!
//! This is the type-erasure boundary between the generic driver layer
//! (`DriverDialect<Wrapper, Executor>`) and the non-generic monitoring
//! infrastructure (`ClusterTopologyMonitorImpl`, `RdsHostListProvider`).

use std::sync::Arc;

use async_trait::async_trait;

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::topology_utils::TopologyUtils;

use super::cluster_topology_monitor_impl::MonitoringConnection;

/// Bridges a concrete `D::Wrapper` to the type-erased `MonitoringConnection` trait.
///
/// Holds both the wrapper and an `Arc<D>` so it can create a `QueryExecutor`
/// on demand for each method call. The `Arc<D>` is shared with the
/// `MonitoringConnectFn` closure that created this adapter.
pub struct MonitoringConnectionAdapter<D: DriverDialect + 'static> {
    wrapper: D::Wrapper,
    driver_dialect: Arc<D>,
}

impl<D: DriverDialect + 'static> MonitoringConnectionAdapter<D> {
    pub fn new(wrapper: D::Wrapper, driver_dialect: Arc<D>) -> Self {
        Self {
            wrapper,
            driver_dialect,
        }
    }
}

#[async_trait]
impl<D: DriverDialect + 'static> MonitoringConnection for MonitoringConnectionAdapter<D> {
    async fn query_for_topology(
        &mut self,
        topology_utils: &dyn TopologyUtils,
        initial_host_spec: &HostSpec,
        instance_template: &HostSpec,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        topology_utils
            .query_for_topology(&mut executor, initial_host_spec, instance_template)
            .await
    }

    async fn is_writer_instance(
        &mut self,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<bool, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        topology_utils.is_writer_instance(&mut executor).await
    }

    async fn host_role(&mut self, dialect: DatabaseDialect) -> Result<HostRole, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        dialect.host_role(&mut executor).await
    }

    async fn host_id(
        &mut self,
        dialect: DatabaseDialect,
    ) -> Result<Option<(String, String)>, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        dialect.host_id(&mut executor).await
    }
}
