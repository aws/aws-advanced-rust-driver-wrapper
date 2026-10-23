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

//! Seams — the decision points that vary between read/write splitting variants.
//!
//! Each seam is a trait with one topology-based implementation today (used by the
//! `auto` variant). The future `simple` and GDB variants supply different
//! implementations of the same traits without touching the engine. The seam set
//! mirrors the JDBC `RwSplitHelpers`:
//!
//! | Seam                      | Decides                                             |
//! |---------------------------|-----------------------------------------------------|
//! | [`RoleClassifier`]        | whether a host is the writer or a reader            |
//! | [`RoutingSignal`]         | which role a call should run against                |
//! | [`SwitchGate`]            | whether a switch is currently allowed               |
//! | [`TopologyRefresher`]     | refreshing the cached topology before a switch      |
//! | [`WriterResolver`]        | locating/opening the writer                         |
//! | [`ReaderResolver`]        | selecting/opening a reader                           |
//! | [`ConnectionCachePolicy`] | how long a cached reader connection is kept         |
//! | [`InitialConnectionHandler`] | verifying the initial connection's role          |
//! | [`ConnectionUpdatePolicy`]   | which cached slot a connection switch updates     |
//!
//! Stage 1 defines the trait surface and the topology implementations as stubs; the
//! behavior is filled in by later stages. The signatures take `&RwSplitContext` (and
//! `&mut` where they mutate engine state) so each seam is unit-testable in isolation.

pub mod cache_policy;
pub mod connection_update_policy;
pub mod initial_connection_handler;
pub mod reader_resolver;
pub mod role_classifier;
pub mod routing_signal;
pub mod switch_gate;
pub mod topology_refresher;
pub mod writer_resolver;

// Public surface: the enum seams (the dispatch types) and the concrete variant structs.
// The per-seam traits (e.g. `RoleClassifier`) are internal contracts used only within
// their defining module, so they are intentionally not re-exported here — mirroring the
// private `Strategy` trait behind `HostSelector`, which is likewise never re-exported.
pub use cache_policy::{ConnectionCachePolicySeam, DefaultCachePolicy};
pub use connection_update_policy::{
    ConnectionUpdatePolicySeam, RoleBasedUpdatePolicy, UpdateTarget,
};
pub use initial_connection_handler::{InitialConnectionHandlerSeam, VerifyRoleOnConnect};
pub use reader_resolver::{ReaderResolution, ReaderResolverSeam, TopologyReaderResolver};
pub use role_classifier::{RoleClassifierSeam, TopologyRoleClassifier};
pub use routing_signal::{
    CompositeSignal, ReadOnlyFlagSignal, RoutingSignalSeam, SqlRoutingSignal, TargetRole,
};
pub use switch_gate::{SwitchContext, SwitchGateSeam, TransactionAwareGate};
pub use topology_refresher::{
    NoOpTopologyRefresher, RefreshOutcome, TopologyRefresherImpl, TopologyRefresherSeam,
};
pub use writer_resolver::{TopologyWriterResolver, WriterResolverSeam};
