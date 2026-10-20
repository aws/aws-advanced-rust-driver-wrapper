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

//! `RwSplitHelpers` — the bundle of seams that defines a read/write splitting variant.
//!
//! Rust analog of the JDBC `RwSplitHelpers`. A variant's factory builds one of these;
//! the engine holds it and delegates every varying decision to it.
//!
//! The seams are stored as enum-dispatched values (not `Box<dyn Trait>`), matching the
//! house pattern used by `HostSelector` and `ConnectionPlugin`. This keeps the bundle
//! `Debug`/`Clone`/`PartialEq`/`Eq`, avoids per-seam heap allocation and virtual calls,
//! and lets the compiler inline through the dispatch. A variant is just a different
//! assembly of enum variants, with no change to the engine.

use super::seams::{
    ConnectionCachePolicySeam, ConnectionUpdatePolicySeam, InitialConnectionHandlerSeam,
    ReaderResolverSeam, RoleClassifierSeam, RoutingSignalSeam, SwitchGateSeam,
    TopologyRefresherSeam, WriterResolverSeam,
};

/// Immutable bundle of the nine seams for a read/write splitting assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RwSplitHelpers {
    pub role_classifier: RoleClassifierSeam,
    pub routing_signal: RoutingSignalSeam,
    pub switch_gate: SwitchGateSeam,
    pub topology_refresher: TopologyRefresherSeam,
    pub writer_resolver: WriterResolverSeam,
    pub reader_resolver: ReaderResolverSeam,
    pub cache_policy: ConnectionCachePolicySeam,
    pub initial_connection_handler: InitialConnectionHandlerSeam,
    pub connection_update_policy: ConnectionUpdatePolicySeam,
}

impl RwSplitHelpers {
    /// Start a builder. All nine seams must be supplied before [`Builder::build`].
    pub fn builder() -> Builder {
        Builder::default()
    }
}

/// Builder for [`RwSplitHelpers`]. Each setter takes an enum seam; [`build`](Builder::build)
/// panics if any seam is missing, which can only happen through a programming error in a
/// variant's factory (never from user input).
#[derive(Default)]
pub struct Builder {
    role_classifier: Option<RoleClassifierSeam>,
    routing_signal: Option<RoutingSignalSeam>,
    switch_gate: Option<SwitchGateSeam>,
    topology_refresher: Option<TopologyRefresherSeam>,
    writer_resolver: Option<WriterResolverSeam>,
    reader_resolver: Option<ReaderResolverSeam>,
    cache_policy: Option<ConnectionCachePolicySeam>,
    initial_connection_handler: Option<InitialConnectionHandlerSeam>,
    connection_update_policy: Option<ConnectionUpdatePolicySeam>,
}

impl Builder {
    pub fn role_classifier(mut self, v: RoleClassifierSeam) -> Self {
        self.role_classifier = Some(v);
        self
    }

    pub fn routing_signal(mut self, v: RoutingSignalSeam) -> Self {
        self.routing_signal = Some(v);
        self
    }

    pub fn switch_gate(mut self, v: SwitchGateSeam) -> Self {
        self.switch_gate = Some(v);
        self
    }

    pub fn topology_refresher(mut self, v: TopologyRefresherSeam) -> Self {
        self.topology_refresher = Some(v);
        self
    }

    pub fn writer_resolver(mut self, v: WriterResolverSeam) -> Self {
        self.writer_resolver = Some(v);
        self
    }

    pub fn reader_resolver(mut self, v: ReaderResolverSeam) -> Self {
        self.reader_resolver = Some(v);
        self
    }

    pub fn cache_policy(mut self, v: ConnectionCachePolicySeam) -> Self {
        self.cache_policy = Some(v);
        self
    }

    pub fn initial_connection_handler(mut self, v: InitialConnectionHandlerSeam) -> Self {
        self.initial_connection_handler = Some(v);
        self
    }

    pub fn connection_update_policy(mut self, v: ConnectionUpdatePolicySeam) -> Self {
        self.connection_update_policy = Some(v);
        self
    }

    /// Finalize the bundle.
    ///
    /// # Panics
    /// Panics if any of the nine seams was not supplied. This is a build-time wiring
    /// invariant owned by variant factories, not reachable from user configuration.
    pub fn build(self) -> RwSplitHelpers {
        RwSplitHelpers {
            role_classifier: self
                .role_classifier
                .expect("role_classifier seam is required"),
            routing_signal: self
                .routing_signal
                .expect("routing_signal seam is required"),
            switch_gate: self.switch_gate.expect("switch_gate seam is required"),
            topology_refresher: self
                .topology_refresher
                .expect("topology_refresher seam is required"),
            writer_resolver: self
                .writer_resolver
                .expect("writer_resolver seam is required"),
            reader_resolver: self
                .reader_resolver
                .expect("reader_resolver seam is required"),
            cache_policy: self.cache_policy.expect("cache_policy seam is required"),
            initial_connection_handler: self
                .initial_connection_handler
                .expect("initial_connection_handler seam is required"),
            connection_update_policy: self
                .connection_update_policy
                .expect("connection_update_policy seam is required"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::read_write_splitting::seams::{
        ConnectionCachePolicySeam, ConnectionUpdatePolicySeam, DefaultCachePolicy,
        InitialConnectionHandlerSeam, ReadOnlyFlagSignal, ReaderResolverSeam,
        RoleBasedUpdatePolicy, RoleClassifierSeam, RoutingSignalSeam, SwitchGateSeam,
        TopologyReaderResolver, TopologyRefresherImpl, TopologyRefresherSeam,
        TopologyRoleClassifier, TopologyWriterResolver, TransactionAwareGate, VerifyRoleOnConnect,
        WriterResolverSeam,
    };

    fn full_builder() -> Builder {
        RwSplitHelpers::builder()
            .role_classifier(RoleClassifierSeam::Topology(TopologyRoleClassifier))
            .routing_signal(RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal))
            .switch_gate(SwitchGateSeam::TransactionAware(TransactionAwareGate::new(
                false, false,
            )))
            .topology_refresher(TopologyRefresherSeam::Topology(TopologyRefresherImpl))
            .writer_resolver(WriterResolverSeam::Topology(TopologyWriterResolver))
            .reader_resolver(ReaderResolverSeam::Topology(TopologyReaderResolver::new(
                "random",
            )))
            .cache_policy(ConnectionCachePolicySeam::Default(
                DefaultCachePolicy::from_millis(0),
            ))
            .initial_connection_handler(InitialConnectionHandlerSeam::VerifyRole(
                VerifyRoleOnConnect::new("random", true),
            ))
            .connection_update_policy(ConnectionUpdatePolicySeam::RoleBased(RoleBasedUpdatePolicy))
    }

    #[test]
    fn build_succeeds_when_all_seams_present() {
        let helpers = full_builder().build();
        assert_eq!(helpers.reader_resolver.name(), "TopologyReaderResolver");
    }

    #[test]
    fn built_bundle_is_equatable_and_cloneable() {
        // Enum dispatch (vs Box<dyn>) gives the bundle Clone/PartialEq/Eq for free.
        let helpers = full_builder().build();
        assert_eq!(helpers.clone(), helpers);
    }

    #[test]
    #[should_panic(expected = "reader_resolver seam is required")]
    fn build_panics_when_a_seam_is_missing() {
        // Same as full_builder but without the reader resolver.
        RwSplitHelpers::builder()
            .role_classifier(RoleClassifierSeam::Topology(TopologyRoleClassifier))
            .routing_signal(RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal))
            .switch_gate(SwitchGateSeam::TransactionAware(TransactionAwareGate::new(
                false, false,
            )))
            .topology_refresher(TopologyRefresherSeam::Topology(TopologyRefresherImpl))
            .writer_resolver(WriterResolverSeam::Topology(TopologyWriterResolver))
            .cache_policy(ConnectionCachePolicySeam::Default(
                DefaultCachePolicy::from_millis(0),
            ))
            .initial_connection_handler(InitialConnectionHandlerSeam::VerifyRole(
                VerifyRoleOnConnect::new("random", true),
            ))
            .connection_update_policy(ConnectionUpdatePolicySeam::RoleBased(RoleBasedUpdatePolicy))
            .build();
    }
}
