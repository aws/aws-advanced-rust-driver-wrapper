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

//! Topology refresher seam — refreshes the cached topology before a switch.
//!
//! The `auto` variant uses [`TopologyRefresherImpl`] (a real refresh against the host
//! list provider). The future `simple` variant uses a no-op refresher, since it routes
//! between fixed endpoints and never consults cluster topology.

/// Refreshes the topology the engine selects hosts from.
pub trait TopologyRefresher: Send + Sync {
    /// Whether this refresher actually consults a topology source. `false` for the
    /// endpoint-based (no-op) refresher; lets the engine skip topology-only work.
    fn refreshes_topology(&self) -> bool;
}

/// Topology-backed refresher used by the `auto` variant. Stage 1 only reports that it
/// is topology-aware; the actual refresh call is wired in a later stage.
#[derive(Debug, Default)]
pub struct TopologyRefresherImpl;

impl TopologyRefresher for TopologyRefresherImpl {
    fn refreshes_topology(&self) -> bool {
        true
    }
}

/// No-op refresher for endpoint-based (non-topology) variants.
#[derive(Debug, Default)]
pub struct NoOpTopologyRefresher;

impl TopologyRefresher for NoOpTopologyRefresher {
    fn refreshes_topology(&self) -> bool {
        false
    }
}
