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

//! Monitor service trait — manages background monitors keyed by type and key.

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
pub type MonitorInitializer = Box<
    dyn FnOnce(&MonitorInitContext) -> Result<Box<dyn Monitor>, MonitorServiceError> + Send,
>;

/// Context provided to a `MonitorInitializer` when creating a new monitor.
pub struct MonitorInitContext {
    pub storage_service: Option<Arc<dyn crate::storage::StorageService>>,
    pub event_publisher: Option<Arc<dyn crate::events::EventPublisher>>,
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
pub trait MonitorService: Send + Sync {
    /// Register a new monitor type. Must be called before `run_if_absent` for that type.
    /// No-op if already registered.
    fn register_monitor_type_if_absent(&self, monitor_type: &str, config: MonitorTypeConfig);

    /// Get or create a monitor. If one exists at (type, key), renew its expiration
    /// and return it. Otherwise call `initializer` to create, start, and store it.
    fn run_if_absent(
        &self,
        monitor_type: &str,
        key: &str,
        init_context: MonitorInitContext,
        initializer: MonitorInitializer,
    ) -> Result<Arc<dyn Monitor>, MonitorServiceError>;

    /// Get the monitor at (type, key), if it exists.
    fn get(&self, monitor_type: &str, key: &str) -> Option<Arc<dyn Monitor>>;

    /// Remove the monitor at (type, key) without stopping it.
    fn remove(&self, monitor_type: &str, key: &str) -> Option<Arc<dyn Monitor>>;

    /// Stop and remove the monitor at (type, key).
    fn stop_and_remove(&self, monitor_type: &str, key: &str);

    /// Stop and remove all monitors of the given type.
    fn stop_and_remove_monitors(&self, monitor_type: &str);

    /// Stop and remove all monitors.
    fn stop_and_remove_all(&self);

    /// Release all resources and shut down the service.
    fn release_resources(&self);

    /// Return a diagnostic snapshot of current state.
    fn snapshot_state(&self) -> Option<StateSnapshot>;
}
