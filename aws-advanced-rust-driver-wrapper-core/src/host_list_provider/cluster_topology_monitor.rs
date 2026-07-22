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

use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::monitoring::monitor::Monitor;
use async_trait::async_trait;

/// A background monitor that periodically queries and caches cluster topology.
///
/// Created per cluster ID via `MonitorService::run_if_absent`. The monitor owns
/// its own database connection and writes topology updates to the `StorageService`.
///
/// Extends [`Monitor`] for lifecycle management (start/stop/dispose) and adds
/// `force_refresh` for on-demand topology queries.
#[async_trait]
pub trait ClusterTopologyMonitor: Monitor {
    /// Request an immediate topology refresh, blocking until the topology is
    /// updated or the timeout expires.
    ///
    /// If `verify_writer` is true, the monitor enters "panic mode" — it drops
    /// its current connection and re-verifies which instance is the writer.
    /// This is used during failover to confirm the new writer.
    ///
    /// Returns the updated topology, or an error if the timeout is exceeded
    /// or the query fails.
    async fn force_refresh(
        &self,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, PluginError>;
}

#[cfg(test)]
mockall::mock! {
    pub ClusterTopologyMonitor {}

    impl Monitor for ClusterTopologyMonitor {
        fn start(&self);
        fn stop(&self);
        fn close(&self);
        fn last_activity(&self) -> std::time::Instant;
        fn state(&self) -> crate::monitoring::monitor::MonitorState;
        fn can_dispose(&self) -> bool;
        fn process_event(&self, event: &crate::events::EventEnvelope);
        fn as_any_arc(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn std::any::Any + Send + Sync>;
    }

    #[async_trait]
    impl ClusterTopologyMonitor for ClusterTopologyMonitor {
        async fn force_refresh(
            &self,
            verify_writer: bool,
            timeout_ms: u64,
        ) -> Result<Option<Vec<HostSpec>>, PluginError>;
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClusterTopology {
    pub hosts: Vec<HostSpec>,
}
