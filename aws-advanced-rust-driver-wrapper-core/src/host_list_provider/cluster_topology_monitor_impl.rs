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

//! Concrete implementation of [`ClusterTopologyMonitor`] and [`Monitor`].
//!
//! Owns a background connection, periodically queries cluster topology,
//! and writes results to the [`StorageService`]. Managed by [`MonitorService`]
//! for lifecycle (expiration, stuck detection, cleanup).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use async_trait::async_trait;

use crate::core_services_container::CoreServicesContainer;
use crate::errors::plugin_error::PluginError;
use crate::events::EventEnvelope;
use crate::host_info::HostSpec;
use crate::monitoring::monitor::{Monitor, MonitorState};
use crate::properties::Properties;

use super::cluster_topology_monitor::ClusterTopologyMonitor;

#[allow(dead_code)]
pub struct ClusterTopologyMonitorImpl {
    core_services: &'static CoreServicesContainer,
    cluster_id: String,
    initial_host_spec: HostSpec,
    instance_template: HostSpec,
    props: Properties,
    topology_query: String,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    stopped: AtomicBool,
    last_activity: std::sync::Mutex<Instant>,
}

impl ClusterTopologyMonitorImpl {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        core_services: &'static CoreServicesContainer,
        cluster_id: String,
        initial_host_spec: HostSpec,
        instance_template: HostSpec,
        props: Properties,
        topology_query: String,
        refresh_rate_ns: u64,
        high_refresh_rate_ns: u64,
    ) -> Self {
        Self {
            core_services,
            cluster_id,
            initial_host_spec,
            instance_template,
            props,
            topology_query,
            refresh_rate_ns,
            high_refresh_rate_ns,
            stopped: AtomicBool::new(false),
            last_activity: std::sync::Mutex::new(Instant::now()),
        }
    }
}

#[async_trait]
impl ClusterTopologyMonitor for ClusterTopologyMonitorImpl {
    async fn force_refresh(
        &self,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, PluginError> {
        // TODO: query topology, store in StorageService, return hosts.
        Ok(None)
    }
}

impl Monitor for ClusterTopologyMonitorImpl {
    fn start(&self) {
        // TODO: spawn background polling task.
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }

    fn close(&self) {
        self.stop();
    }

    fn last_activity(&self) -> Instant {
        *self.last_activity.lock().unwrap()
    }

    fn state(&self) -> MonitorState {
        if self.stopped.load(Ordering::Relaxed) {
            MonitorState::Stopped
        } else {
            MonitorState::Running
        }
    }

    fn can_dispose(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    fn process_event(&self, _event: &EventEnvelope) {}

    fn as_any_arc(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}
