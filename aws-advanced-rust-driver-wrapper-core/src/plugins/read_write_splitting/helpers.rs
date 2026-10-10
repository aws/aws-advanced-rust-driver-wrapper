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
//! the engine holds it and delegates every varying decision to it. The nine seams are
//! stored as boxed trait objects so a variant is just a different assembly, with no
//! change to the engine.

use super::seams::{
    ConnectionCachePolicy, ConnectionUpdatePolicy, InitialConnectionHandler, ReaderResolver,
    RoleClassifier, RoutingSignal, SwitchGate, TopologyRefresher, WriterResolver,
};

/// Immutable bundle of the nine seams for a read/write splitting assembly.
pub struct RwSplitHelpers {
    pub role_classifier: Box<dyn RoleClassifier>,
    pub routing_signal: Box<dyn RoutingSignal>,
    pub switch_gate: Box<dyn SwitchGate>,
    pub topology_refresher: Box<dyn TopologyRefresher>,
    pub writer_resolver: Box<dyn WriterResolver>,
    pub reader_resolver: Box<dyn ReaderResolver>,
    pub cache_policy: Box<dyn ConnectionCachePolicy>,
    pub initial_connection_handler: Box<dyn InitialConnectionHandler>,
    pub connection_update_policy: Box<dyn ConnectionUpdatePolicy>,
}

impl RwSplitHelpers {
    /// Start a builder. All nine seams must be supplied before [`Builder::build`].
    pub fn builder() -> Builder {
        Builder::default()
    }
}

/// Builder for [`RwSplitHelpers`]. Each setter takes a boxed seam; [`build`](Builder::build)
/// panics if any seam is missing, which can only happen through a programming error in a
/// variant's factory (never from user input).
#[derive(Default)]
pub struct Builder {
    role_classifier: Option<Box<dyn RoleClassifier>>,
    routing_signal: Option<Box<dyn RoutingSignal>>,
    switch_gate: Option<Box<dyn SwitchGate>>,
    topology_refresher: Option<Box<dyn TopologyRefresher>>,
    writer_resolver: Option<Box<dyn WriterResolver>>,
    reader_resolver: Option<Box<dyn ReaderResolver>>,
    cache_policy: Option<Box<dyn ConnectionCachePolicy>>,
    initial_connection_handler: Option<Box<dyn InitialConnectionHandler>>,
    connection_update_policy: Option<Box<dyn ConnectionUpdatePolicy>>,
}

impl Builder {
    pub fn role_classifier(mut self, v: Box<dyn RoleClassifier>) -> Self {
        self.role_classifier = Some(v);
        self
    }

    pub fn routing_signal(mut self, v: Box<dyn RoutingSignal>) -> Self {
        self.routing_signal = Some(v);
        self
    }

    pub fn switch_gate(mut self, v: Box<dyn SwitchGate>) -> Self {
        self.switch_gate = Some(v);
        self
    }

    pub fn topology_refresher(mut self, v: Box<dyn TopologyRefresher>) -> Self {
        self.topology_refresher = Some(v);
        self
    }

    pub fn writer_resolver(mut self, v: Box<dyn WriterResolver>) -> Self {
        self.writer_resolver = Some(v);
        self
    }

    pub fn reader_resolver(mut self, v: Box<dyn ReaderResolver>) -> Self {
        self.reader_resolver = Some(v);
        self
    }

    pub fn cache_policy(mut self, v: Box<dyn ConnectionCachePolicy>) -> Self {
        self.cache_policy = Some(v);
        self
    }

    pub fn initial_connection_handler(mut self, v: Box<dyn InitialConnectionHandler>) -> Self {
        self.initial_connection_handler = Some(v);
        self
    }

    pub fn connection_update_policy(mut self, v: Box<dyn ConnectionUpdatePolicy>) -> Self {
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
            routing_signal: self.routing_signal.expect("routing_signal seam is required"),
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
        DefaultCachePolicy, ReadOnlyFlagSignal, RoleBasedUpdatePolicy, TopologyReaderResolver,
        TopologyRefresherImpl, TopologyRoleClassifier, TopologyWriterResolver,
        TransactionAwareGate, VerifyRoleOnConnect,
    };

    fn full_builder() -> Builder {
        RwSplitHelpers::builder()
            .role_classifier(Box::new(TopologyRoleClassifier))
            .routing_signal(Box::new(ReadOnlyFlagSignal))
            .switch_gate(Box::new(TransactionAwareGate::new(false, false)))
            .topology_refresher(Box::new(TopologyRefresherImpl))
            .writer_resolver(Box::new(TopologyWriterResolver))
            .reader_resolver(Box::new(TopologyReaderResolver::new("random")))
            .cache_policy(Box::new(DefaultCachePolicy::from_millis(0)))
            .initial_connection_handler(Box::new(VerifyRoleOnConnect::new("random", true)))
            .connection_update_policy(Box::new(RoleBasedUpdatePolicy))
    }

    #[test]
    fn build_succeeds_when_all_seams_present() {
        let helpers = full_builder().build();
        assert_eq!(helpers.reader_resolver.name(), "TopologyReaderResolver");
    }

    #[test]
    #[should_panic(expected = "reader_resolver seam is required")]
    fn build_panics_when_a_seam_is_missing() {
        // Same as full_builder but without the reader resolver.
        RwSplitHelpers::builder()
            .role_classifier(Box::new(TopologyRoleClassifier))
            .routing_signal(Box::new(ReadOnlyFlagSignal))
            .switch_gate(Box::new(TransactionAwareGate::new(false, false)))
            .topology_refresher(Box::new(TopologyRefresherImpl))
            .writer_resolver(Box::new(TopologyWriterResolver))
            .cache_policy(Box::new(DefaultCachePolicy::from_millis(0)))
            .initial_connection_handler(Box::new(VerifyRoleOnConnect::new("random", true)))
            .connection_update_policy(Box::new(RoleBasedUpdatePolicy))
            .build();
    }
}
