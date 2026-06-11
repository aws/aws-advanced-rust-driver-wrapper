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

//! Concrete monitor service implementation.
//!
//! Currently a no-op stub. Will be replaced with a real background monitor
//! manager in TICKET-019.

use std::sync::Arc;

use crate::storage::StateSnapshot;

use super::monitor::Monitor;
use super::monitor_service::{
    MonitorInitContext, MonitorInitializer, MonitorService, MonitorServiceError, MonitorTypeConfig,
};

/// Concrete monitor service implementation.
///
/// Currently a no-op stub — monitor creation always returns an error.
/// Will be replaced with a real implementation in TICKET-019.
pub struct MonitorServiceImpl;

impl MonitorServiceImpl {
    pub fn new() -> Self {
        Self
    }
}

impl Default for MonitorServiceImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl MonitorService for MonitorServiceImpl {
    fn register_monitor_type_if_absent(&self, _monitor_type: &str, _config: MonitorTypeConfig) {}

    fn run_if_absent(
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

    fn get(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    fn remove(&self, _monitor_type: &str, _key: &str) -> Option<Arc<dyn Monitor>> {
        None
    }

    fn stop_and_remove(&self, _monitor_type: &str, _key: &str) {}

    fn stop_and_remove_monitors(&self, _monitor_type: &str) {}

    fn stop_and_remove_all(&self) {}

    fn release_resources(&self) {}

    fn snapshot_state(&self) -> Option<StateSnapshot> {
        None
    }
}
