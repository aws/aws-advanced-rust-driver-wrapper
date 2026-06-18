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

//! Monitor service — manages background monitors keyed by type and key.
//!
//! Currently a no-op stub. Will be replaced with a real background monitor
//! manager in TICKET-019.

use std::sync::Arc;
use std::time::Duration;

use crate::storage::StateSnapshot;

use super::monitor::{Monitor, MonitorErrorResponse};

/// Configuration for a registered monitor type.
pub struct MonitorTypeConfig {
    /// How long a monitor can be unused before being eligible for removal.
    pub expiration_timeout: Duration,

    /// Maximum time between heartbeats before a monitor is considered stuck.
    pub heartbeat_timeout: Duration,

    /// Actions to take if the monitor is stuck or in an error state.
    pub error_responses: Vec<MonitorErrorResponse>,

    /// Optional item class key for data this monitor produces in the StorageService.
    pub produced_data_class: Option<String>,
}

/// Factory function that creates a new monitor instance.
pub type MonitorInitializer =
    Box<dyn FnOnce(&MonitorInitContext) -> Result<Box<dyn Monitor>, MonitorServiceError> + Send>;

/// Context provided to a `MonitorInitializer` when creating a new monitor.
pub struct MonitorInitContext {
    pub core_services: Option<&'static crate::core_services_container::CoreServicesContainer>,
    pub original_url: Option<String>,
    pub properties: Option<crate::properties::Properties>,
}

/// Error type for monitor service operations.
#[derive(Debug, thiserror::Error)]
pub enum MonitorServiceError {
    #[error("monitor initialization failed: {0}")]
    InitializationFailed(String),

    #[error("monitor type not registered: {0}")]
    TypeNotRegistered(String),

    #[error("internal error: {0}")]
    Internal(String),
}

/// Manages background monitors keyed by (monitor_type, key).
///
/// Handles registration, lazy creation (run-if-absent), stuck detection via
/// heartbeat timeouts, error recovery, and periodic cleanup of expired monitors.
///
/// Currently a no-op stub — monitor creation always returns an error.
/// Will be replaced with a real implementation in TICKET-019.
#[derive(Default)]
pub struct MonitorService;

impl MonitorService {
    pub fn new() -> Self {
        Self
    }

    /// Register a new monitor type. Must be called before `run_if_absent` for that type.
    /// No-op if already registered.
    pub fn register_monitor_type_if_absent(&self, _monitor_type: &str, _config: MonitorTypeConfig) {
    }

    /// Get or create a monitor. If one exists at (type, key), renew its expiration
    /// and return it. Otherwise call `initializer` to create, start, and store it.
    pub fn run_if_absent(
        &self,
        _monitor_type: &str,
        _key: &str,
        _init_context: MonitorInitContext,
        _initializer: MonitorInitializer,
    ) -> Result<Arc<dyn Monitor>, MonitorServiceError> {
        Err(MonitorServiceError::Internal(
            "stub: MonitorService not yet implemented (TICKET-019)".to_string(),
        ))
    }

    /// Get the monitor at (type, key), if it exists.
    pub fn get(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    /// Remove the monitor at (type, key) without stopping it.
    pub fn remove(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    /// Stop and remove the monitor at (type, key).
    pub fn stop_and_remove(&self, _monitor_type: &str, _key: &str) {}

    /// Stop and remove all monitors of the given type.
    pub fn stop_and_remove_monitors(&self, _monitor_type: &str) {}

    /// Stop and remove all monitors.
    pub fn stop_and_remove_all(&self) {}

    /// Release all resources and shut down the service.
    pub fn release_resources(&self) {}

    /// Return a diagnostic snapshot of current state.
    pub fn snapshot_state(&self) -> Option<StateSnapshot> {
        None
    }
}
