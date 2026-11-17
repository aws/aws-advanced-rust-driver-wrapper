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
use std::time::Duration;

use async_trait::async_trait;

use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::timeouts::with_socket_timeout;

use super::cluster_topology_monitor_impl::MonitoringConnection;

/// Bridges a concrete `D::Wrapper` to the type-erased `MonitoringConnection` trait.
///
/// Holds both the wrapper and an `Arc<D>` so it can create a `QueryExecutor`
/// on demand for each method call. The `Arc<D>` is shared with the
/// `MonitoringConnectFn` closure that created this adapter.
///
/// Every query runs under `socket_timeout`, so a dead connection fails the
/// query instead of stalling the monitor.
pub struct MonitoringConnectionAdapter<D: DriverDialect + 'static> {
    wrapper: D::Wrapper,
    driver_dialect: Arc<D>,
    socket_timeout: Option<Duration>,
}

impl<D: DriverDialect + 'static> MonitoringConnectionAdapter<D> {
    pub fn new(
        wrapper: D::Wrapper,
        driver_dialect: Arc<D>,
        socket_timeout: Option<Duration>,
    ) -> Self {
        Self {
            wrapper,
            driver_dialect,
            socket_timeout,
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
        with_socket_timeout(
            self.socket_timeout,
            topology_utils.query_for_topology(&mut executor, initial_host_spec, instance_template),
        )
        .await
    }

    async fn is_writer_instance(
        &mut self,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<bool, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        with_socket_timeout(
            self.socket_timeout,
            topology_utils.is_writer_instance(&mut executor),
        )
        .await
    }

    async fn host_role(&mut self, dialect: DatabaseDialect) -> Result<HostRole, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        with_socket_timeout(self.socket_timeout, dialect.host_role(&mut executor)).await
    }

    async fn host_id(
        &mut self,
        dialect: DatabaseDialect,
    ) -> Result<Option<(String, String)>, PluginError> {
        let mut executor = self.driver_dialect.query_executor(&mut self.wrapper);
        with_socket_timeout(self.socket_timeout, dialect.host_id(&mut executor)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver_dialect::QueryExecutor;
    use crate::errors::sql_state;
    use crate::tests::mock::{MockDialect, MockWrapper};
    use rstest::rstest;

    /// Topology queries that never return, standing in for a dead socket.
    struct HangingTopologyUtils;

    #[async_trait]
    impl TopologyUtils for HangingTopologyUtils {
        async fn query_for_topology(
            &self,
            _executor: &mut dyn QueryExecutor,
            _initial_host_spec: &HostSpec,
            _instance_template: &HostSpec,
        ) -> Result<Option<Vec<HostSpec>>, PluginError> {
            std::future::pending().await
        }

        async fn is_writer_instance(
            &self,
            _executor: &mut dyn QueryExecutor,
        ) -> Result<bool, PluginError> {
            std::future::pending().await
        }
    }

    fn host() -> HostSpec {
        HostSpec::new("host".into(), "host".into(), 5432, HostRole::Writer, 0)
    }

    fn adapter(socket_timeout: Option<Duration>) -> MonitoringConnectionAdapter<MockDialect> {
        MonitoringConnectionAdapter::new(MockWrapper::new(), Arc::new(MockDialect), socket_timeout)
    }

    #[rstest]
    #[tokio::test]
    async fn test_query_for_topology_hanging_query_fails_with_connection_failure() {
        let mut conn = adapter(Some(Duration::from_millis(20)));
        let host = host();
        let err = conn
            .query_for_topology(&HangingTopologyUtils, &host, &host)
            .await
            .expect_err("the socket timeout should fire");
        assert_eq!(
            err.error_info().sql_state.as_deref(),
            Some(sql_state::CONNECTION_FAILURE)
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_is_writer_instance_hanging_query_fails_with_connection_failure() {
        let mut conn = adapter(Some(Duration::from_millis(20)));
        let err = conn
            .is_writer_instance(&HangingTopologyUtils)
            .await
            .expect_err("the socket timeout should fire");
        assert_eq!(
            err.error_info().sql_state.as_deref(),
            Some(sql_state::CONNECTION_FAILURE)
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_query_without_socket_timeout_is_not_bounded() {
        let mut conn = adapter(None);
        let host = host();
        let waited = tokio::time::timeout(
            Duration::from_millis(50),
            conn.query_for_topology(&HangingTopologyUtils, &host, &host),
        )
        .await;
        assert!(
            waited.is_err(),
            "an unset socketTimeout must not bound the query"
        );
    }
}
