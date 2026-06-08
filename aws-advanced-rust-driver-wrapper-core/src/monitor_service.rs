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

//! Monitor service trait — manages background monitors keyed by cluster_id.
//!
//! Shared across all connections. Responsible for lazily creating and managing
//! background topology monitors, EFM monitors, and response time monitors.
//!
//! Full implementation in TICKET-019.

/// Manages background monitors keyed by cluster_id.
///
/// In Java this is `MonitorService` — a global registry of active monitors.
/// Monitors run background tasks (topology refresh, enhanced failure monitoring)
/// and are shared across connections to the same cluster.
pub trait MonitorService: Send + Sync {
    /// Stop all monitors and release resources.
    fn shutdown(&self);
}
