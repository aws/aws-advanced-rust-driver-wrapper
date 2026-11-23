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
///
/// Every seam is required, so a variant's factory builds the bundle as a struct
/// literal: a missing seam is a compile error rather than a runtime panic.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::read_write_splitting::seams::{
        DefaultCachePolicy, ReadOnlyFlagSignal, RoleBasedUpdatePolicy, TopologyReaderResolver,
        TopologyRefresherImpl, TopologyRoleClassifier, TopologyWriterResolver,
        TransactionAwareGate, VerifyRoleOnConnect,
    };

    fn helpers() -> RwSplitHelpers {
        RwSplitHelpers {
            role_classifier: RoleClassifierSeam::Topology(TopologyRoleClassifier),
            routing_signal: RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal),
            switch_gate: SwitchGateSeam::TransactionAware(TransactionAwareGate::new(false, false)),
            topology_refresher: TopologyRefresherSeam::Topology(TopologyRefresherImpl),
            writer_resolver: WriterResolverSeam::Topology(TopologyWriterResolver),
            reader_resolver: ReaderResolverSeam::Topology(TopologyReaderResolver::new("random")),
            cache_policy: ConnectionCachePolicySeam::Default(DefaultCachePolicy::from_millis(0)),
            initial_connection_handler: InitialConnectionHandlerSeam::VerifyRole(
                VerifyRoleOnConnect::new("random", true),
            ),
            connection_update_policy: ConnectionUpdatePolicySeam::RoleBased(RoleBasedUpdatePolicy),
        }
    }

    #[test]
    fn bundle_holds_the_supplied_seams() {
        assert_eq!(helpers().reader_resolver.name(), "TopologyReaderResolver");
    }

    #[test]
    fn bundle_is_equatable_and_cloneable() {
        // Enum dispatch (vs Box<dyn>) gives the bundle Clone/PartialEq/Eq for free.
        let helpers = helpers();
        assert_eq!(helpers.clone(), helpers);
    }
}
