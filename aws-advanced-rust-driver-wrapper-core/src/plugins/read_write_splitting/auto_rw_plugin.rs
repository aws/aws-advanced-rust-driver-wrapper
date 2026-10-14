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

//! `AutoReadWriteSplittingPlugin` — SQL-routed, topology-aware read/write splitting.
//!
//! Routes reads to a reader and writes to the writer based on SQL analysis produced by
//! the `sqlParser` plugin (which must be ordered ahead of it). Built on the shared
//! [`RwSplitEngine`] with the `auto` seam bundle.
//!
//! Stage 0/1 scope: this is a **pass-through** that constructs the engine and declares
//! its subscription set but relies on the trait's default `open`/`execute`
//! implementations — it makes no routing decisions and switches no connections yet.
//! Routing (Stage 3+), switching (Stage 5), and caching (Stage 6) are added in later
//! stages. Keeping the skeleton inert here makes each behavioral stage independently
//! reviewable.

use std::collections::HashSet;

use async_trait::async_trait;

use crate::plugins::connection_plugin_trait::ConnectionPlugin as ConnectionPluginTrait;

use super::engine::{RwSplitEngine, subscribed_method_names};

/// Plugin code for the automatic read/write splitting plugin.
pub const AUTO_READ_WRITE_SPLITTING_CODE: &str = "autoReadWriteSplitting";

/// Automatic (SQL-routed, topology-aware) read/write splitting plugin.
///
/// Equality and `Debug` are derived only over the subscription set: the engine holds no
/// user-visible identity (its seams are stateless config and its routing state starts
/// empty), and the `ConnectionPlugin` enum requires `PartialEq`/`Eq`/`Debug` on every
/// variant. Two freshly-built plugins compare equal, which is all the enum needs.
pub struct AutoReadWriteSplittingPlugin {
    subscribed_methods: HashSet<&'static str>,
    engine: RwSplitEngine,
}

impl Default for AutoReadWriteSplittingPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl AutoReadWriteSplittingPlugin {
    /// Build the plugin, assembling the `auto` engine.
    ///
    /// Prop-free so it matches the plugin-registry factory signature; configuration is
    /// read from the `PipelineContext` at call time in later stages.
    pub fn new() -> Self {
        Self {
            subscribed_methods: subscribed_method_names(),
            engine: RwSplitEngine::auto(),
        }
    }

    /// The shared orchestration engine. Exposed for later stages and tests.
    pub fn engine(&self) -> &RwSplitEngine {
        &self.engine
    }
}

impl std::fmt::Debug for AutoReadWriteSplittingPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoReadWriteSplittingPlugin")
            .field("subscribed_methods", &self.subscribed_methods)
            .finish_non_exhaustive()
    }
}

impl PartialEq for AutoReadWriteSplittingPlugin {
    fn eq(&self, other: &Self) -> bool {
        self.subscribed_methods == other.subscribed_methods
    }
}

impl Eq for AutoReadWriteSplittingPlugin {}

#[async_trait]
impl ConnectionPluginTrait for AutoReadWriteSplittingPlugin {
    fn subscribed_methods(&self) -> &HashSet<&'static str> {
        &self.subscribed_methods
    }

    // open / execute use the trait defaults (pure pass-through) in this stage.
    //
    // TODO(Stage 3): override `execute` to resolve the target role from the engine's
    //   routing signal and log the decision (no switch yet).
    // TODO(Stage 5): override `execute` to perform the connection switch (Option B:
    //   open the target, swap the in-flight wrapper, return the new one), gated by the
    //   switch gate and preceded by the topology refresh.
    // TODO(Stage 6): override `notify_connection_changed` for sticky-cache lifecycle
    //   (adopt/close cached writer/reader via the connection-update policy).
    // TODO(Stage 7): override `open` to verify the initial connection's role via the
    //   initial-connection handler.
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_subscribes_to_lifecycle_and_execute_methods() {
        let plugin = AutoReadWriteSplittingPlugin::new();
        let methods = plugin.subscribed_methods();
        // Lifecycle hooks.
        assert!(methods.contains(crate::db_method::INIT_HOST_PROVIDER));
        assert!(methods.contains(crate::db_method::OPEN));
        assert!(methods.contains(crate::db_method::NOTIFY_CONNECTION_CHANGED));
        // A representative execute-family method.
        assert!(methods.contains(crate::db_method::EXECUTE));
        // It must NOT subscribe to all methods (unlike the failover stub).
        assert!(!methods.contains(crate::db_method::ALL));
    }

    #[test]
    fn new_builds_auto_engine_with_default_state() {
        let plugin = AutoReadWriteSplittingPlugin::new();
        // Fresh engine: not splitting, no sticky hosts.
        plugin.engine().with_state(|state| {
            assert!(!state.is_in_read_write_split());
            assert!(state.writer_host().is_none());
            assert!(state.reader_host().is_none());
        });
    }

    #[test]
    fn freshly_built_plugins_compare_equal() {
        let a = AutoReadWriteSplittingPlugin::new();
        let b = AutoReadWriteSplittingPlugin::new();
        assert_eq!(a, b);
    }
}
