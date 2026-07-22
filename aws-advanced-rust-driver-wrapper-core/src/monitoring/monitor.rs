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

//! Monitor trait — interface for all background monitors.

use std::any::Any;
use std::sync::Arc;
use std::time::Instant;

use crate::events::EventEnvelope;

/// The state of a monitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MonitorState {
    Running,
    Stopped,
    Error,
}

/// Action to take if a monitor enters an error state or is detected as stuck.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MonitorErrorResponse {
    NoAction,
    Recreate,
}

/// Trait that all monitors must implement.
pub trait Monitor: Send + Sync {
    /// Start this monitor's background task.
    fn start(&self);

    /// Stop this monitor and release resources.
    fn stop(&self);

    /// Close all resources used by this monitor.
    fn close(&self);

    /// When this monitor last performed an action.
    /// Used to detect stuck monitors via elapsed time comparison.
    fn last_activity(&self) -> Instant;

    /// Current state of this monitor.
    fn state(&self) -> MonitorState;

    /// Whether this monitor can be disposed by the service.
    fn can_dispose(&self) -> bool;

    /// Process an event propagated from the MonitorService.
    /// Default implementation does nothing. Override in monitors
    /// that need to react to events (e.g., MonitorResetEvent).
    fn process_event(&self, _event: &EventEnvelope) {}

    /// Downcast support. Enables recovering the concrete type from `Arc<dyn Monitor>`.
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}
