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

/// Internal contract every topology-refresher variant implements. Not part of the
/// public API: the enum [`TopologyRefresherSeam`] is the dispatch surface (mirrors the
/// private `Strategy` trait behind `HostSelector`).
pub(crate) trait TopologyRefresher {
    // TODO(Stage 5): add the JDBC `refresh` member — an async, fallible method taking
    // the call-time context that refreshes the host list (and records the writer host)
    // via the host list provider, e.g. `PluginService::force_refresh_host_list`. It is
    // called from the engine's `perform_switch` before a routing decision. The
    // endpoint-based (Simple) refresher implements it as a no-op.

    /// Whether this refresher actually consults a topology source. `false` for the
    /// endpoint-based (no-op) refresher; lets the engine skip topology-only work.
    fn refreshes_topology(&self) -> bool;
}

/// Enum-dispatched topology refresher.
///
/// Enum dispatch (rather than `Box<dyn TopologyRefresher>`) matches the house pattern
/// used by `HostSelector` and `ConnectionPlugin`. Dispatch is via inherent methods; the
/// trait is only an internal contract the variants satisfy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopologyRefresherSeam {
    Topology(TopologyRefresherImpl),
    NoOp(NoOpTopologyRefresher),
}

impl TopologyRefresherSeam {
    /// Whether this refresher actually consults a topology source.
    pub fn refreshes_topology(&self) -> bool {
        match self {
            Self::Topology(s) => s.refreshes_topology(),
            Self::NoOp(s) => s.refreshes_topology(),
        }
    }
}

/// Topology-backed refresher used by the `auto` variant. Reports that it is
/// topology-aware; the actual `refresh` call is added in Stage 5 (see the trait TODO).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyRefresherImpl;

impl TopologyRefresher for TopologyRefresherImpl {
    fn refreshes_topology(&self) -> bool {
        true
    }
}

/// No-op refresher for endpoint-based (non-topology) variants.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NoOpTopologyRefresher;

impl TopologyRefresher for NoOpTopologyRefresher {
    fn refreshes_topology(&self) -> bool {
        false
    }
}
