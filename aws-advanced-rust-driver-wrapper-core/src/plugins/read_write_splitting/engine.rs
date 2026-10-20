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

//! `RwSplitEngine` — shared orchestration for every read/write splitting variant.
//!
//! Rust analog of the JDBC `UnifiedReadWriteSplittingPlugin`. It owns the shared state
//! ([`RwSplitContext`]) and the seam bundle ([`RwSplitHelpers`]) and will drive the
//! route/switch/cache orchestration. The leaf plugins ([`AutoReadWriteSplittingPlugin`]
//! and future variants) hold an engine built with their own bundle and forward the
//! `ConnectionPlugin` hooks to it.
//!
//! Stage 1 establishes the engine's shape: it holds the bundle and state, exposes the
//! subscription set, and builds the `auto` assembly. Routing, switching, and caching
//! land in later stages.
//!
//! [`AutoReadWriteSplittingPlugin`]: super::auto_rw_plugin::AutoReadWriteSplittingPlugin

use std::collections::HashSet;
use std::sync::Mutex;

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::properties::Properties;

use super::context::RwSplitContext;
use super::helpers::RwSplitHelpers;
use super::seams::{
    CompositeSignal, ConnectionCachePolicySeam, ConnectionUpdatePolicySeam, DefaultCachePolicy,
    InitialConnectionHandlerSeam, ReadOnlyFlagSignal, ReaderResolverSeam, RoleBasedUpdatePolicy,
    RoleClassifierSeam, RoutingSignalSeam, SqlRoutingSignal, SwitchGateSeam,
    TopologyReaderResolver, TopologyRefresherImpl, TopologyRefresherSeam, TopologyRoleClassifier,
    TopologyWriterResolver, TransactionAwareGate, VerifyRoleOnConnect, WriterResolverSeam,
};
use super::{READER_HOST_SELECTOR_STRATEGY, VERIFY_INITIAL_CONNECTION_ROLE};

/// The methods a read/write splitting plugin subscribes to.
///
/// Lifecycle hooks (`init_host_provider`, `open`, `notify_connection_changed`) plus the
/// execute-family. `set_read_only` / `set_auto_commit` are intentionally absent: no such
/// routable method is wired through the pipeline yet (see the module deferral notes).
// TODO(Stage 3): the JDBC design composes the subscription set from the routing
// signal's `extra_subscribed_methods`. Here it is hardcoded; reconcile the two (have
// the signal contribute its methods) when `RoutingSignal` gains that member.
pub(crate) fn subscribed_method_names() -> HashSet<&'static str> {
    HashSet::from([
        db_method::INIT_HOST_PROVIDER,
        db_method::OPEN,
        db_method::NOTIFY_CONNECTION_CHANGED,
        db_method::EXECUTE,
        db_method::EXECUTE_WITH,
        db_method::QUERY,
        db_method::QUERY_ONE,
        db_method::QUERY_OPT,
        db_method::BATCH_EXECUTE,
        db_method::SIMPLE_QUERY,
        db_method::FETCH_MANY,
        db_method::FETCH_OPTIONAL,
    ])
}

/// Shared orchestration engine.
///
/// Non-generic so it can be held by the non-generic, enum-dispatched plugin struct. The
/// per-driver connection wrappers are not stored here (see [`RwSplitContext`]); the
/// engine tracks routing state and delegates every varying decision to the seams. It is
/// `Send + Sync` (the seams are, and the state is behind a `Mutex`).
pub struct RwSplitEngine {
    helpers: RwSplitHelpers,
    state: Mutex<RwSplitContext>,
    /// Test-only hook that forces the next `execute` to switch to this host.
    ///
    // TODO(Stage 3): remove this. Stage 2 has no routing logic, so tests use this to
    // drive the switch mechanism directly; Stage 3 computes the target from the routing
    // signal and this field goes away.
    #[cfg(test)]
    forced_switch_target: Mutex<Option<HostSpec>>,
}

// `Debug`/`PartialEq`/`Eq` compare only `helpers` (the engine's configured identity) and
// ignore the runtime `state`, which is behind a non-comparable `Mutex` and starts empty.
// This mirrors how the enclosing plugin compares equal when freshly built, and lets the
// plugin derive these traits (required by the `ConnectionPlugin` enum).
impl std::fmt::Debug for RwSplitEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RwSplitEngine")
            .field("helpers", &self.helpers)
            .finish_non_exhaustive()
    }
}

impl PartialEq for RwSplitEngine {
    fn eq(&self, other: &Self) -> bool {
        self.helpers == other.helpers
    }
}

impl Eq for RwSplitEngine {}

impl RwSplitEngine {
    /// Build an engine from a seam bundle.
    pub fn new(helpers: RwSplitHelpers) -> Self {
        Self {
            helpers,
            state: Mutex::new(RwSplitContext::new()),
            #[cfg(test)]
            forced_switch_target: Mutex::new(None),
        }
    }

    /// Test-only: force the next `execute` to switch to `host`.
    #[cfg(test)]
    pub fn force_switch_to(&self, host: HostSpec) {
        *self.forced_switch_target.lock().unwrap() = Some(host);
    }

    /// Test-only: take the pending forced switch target, if any.
    #[cfg(test)]
    pub(crate) fn take_forced_switch_target(&self) -> Option<HostSpec> {
        self.forced_switch_target.lock().unwrap().take()
    }

    /// Build the engine for the `auto` (SQL-routed, topology-aware) variant.
    ///
    /// Seams that depend on configuration are seeded from the property defaults here;
    /// the live per-call property values are read from the `PipelineContext` at call
    /// time in later stages, where routing and selection actually happen. This keeps
    /// construction prop-free so it fits the plugin-registry factory signature (which
    /// does not receive `Properties`).
    ///
    // TODO(Stage 3+): read per-call property values (reader strategy,
    // verifyInitialConnectionRole, etc.) from `PipelineContext` where routing and
    // selection run, rather than only from the defaults seeded at construction.
    pub fn auto() -> Self {
        Self::auto_from_props(&Properties::new())
    }

    /// Build the `auto` engine seeded from the given properties. Used by tests and,
    /// later, by call-time (re)configuration. Absent properties fall back to defaults.
    pub fn auto_from_props(props: &Properties) -> Self {
        let reader_strategy = READER_HOST_SELECTOR_STRATEGY
            .get_string(props)
            .unwrap_or(crate::host_selector::STRATEGY_RANDOM)
            .to_string();
        let verify_role = VERIFY_INITIAL_CONNECTION_ROLE.get_bool(props);

        // auto routing is SQL-first with a (currently no-op) setReadOnly fallback.
        let routing_signal = RoutingSignalSeam::Composite(CompositeSignal::new(vec![
            RoutingSignalSeam::Sql(SqlRoutingSignal::new(false)),
            RoutingSignalSeam::ReadOnlyFlag(ReadOnlyFlagSignal),
        ]));

        let helpers = RwSplitHelpers::builder()
            .role_classifier(RoleClassifierSeam::Topology(TopologyRoleClassifier))
            .routing_signal(routing_signal)
            .switch_gate(SwitchGateSeam::TransactionAware(TransactionAwareGate::new(
                true, true,
            )))
            .topology_refresher(TopologyRefresherSeam::Topology(TopologyRefresherImpl))
            .writer_resolver(WriterResolverSeam::Topology(TopologyWriterResolver))
            .reader_resolver(ReaderResolverSeam::Topology(TopologyReaderResolver::new(
                reader_strategy.clone(),
            )))
            .cache_policy(ConnectionCachePolicySeam::Default(
                DefaultCachePolicy::from_millis(0),
            ))
            .initial_connection_handler(InitialConnectionHandlerSeam::VerifyRole(
                VerifyRoleOnConnect::new(reader_strategy, verify_role),
            ))
            .connection_update_policy(ConnectionUpdatePolicySeam::RoleBased(RoleBasedUpdatePolicy))
            .build();

        Self::new(helpers)
    }

    /// The seam bundle this engine drives. Exposed for the enclosing plugin and tests.
    pub fn helpers(&self) -> &RwSplitHelpers {
        &self.helpers
    }

    /// Run a closure against the shared state under the lock. Used by later stages (and
    /// tests) to inspect or mutate the sticky-host/split state.
    pub fn with_state<R>(&self, f: impl FnOnce(&mut RwSplitContext) -> R) -> R {
        let mut state = self.state.lock().unwrap();
        f(&mut state)
    }

    /// Switch the current connection to `target_host` using a connection the caller has
    /// already opened, returning the new current wrapper and the old one.
    ///
    /// This is the core connection-swap *mechanism*. Ownership is subtle, so it is worth
    /// stating precisely:
    ///
    /// - During `execute` the live wrapper has been taken *out* of `PluginService` and
    ///   handed to the plugin as the owned `old_wrapper` argument. `PluginService`'s
    ///   `client_wrapper` slot is therefore empty for the duration of the call.
    /// - The pipeline (`with_client_wrapper_async`) stores back whatever wrapper the
    ///   plugin *returns* from `execute`. So the way to make a connection current is to
    ///   **return it** — not to call `set_current_connection`, which during `execute`
    ///   would take the initial-connection path and then be overwritten by the returned
    ///   wrapper anyway.
    ///
    /// Accordingly this helper takes the already-opened `new_wrapper`, records
    /// `target_host` as the current host, flags the split as in progress, and returns
    /// `(new_wrapper, old_wrapper)`. The caller must return `new_wrapper` from `execute`
    /// (so it becomes current) and decide the fate of `old_wrapper`.
    ///
    /// It is intentionally synchronous and does **not** open the connection itself:
    ///
    // TODO(Stage 5): open the target here via `plugin_service.connect(plugins,
    // target_host, ctx, skip=Some(self))` instead of taking a pre-opened wrapper. That
    // needs the plugin chain and a self-reference threaded into `execute`, which the
    // trait's `execute` does not yet provide on this branch. The dependency is satisfied
    // either by rebasing onto a merged `failover_plugin` (which adds `plugins` to
    // `execute`) or by making that trait change at Stage 5. Until then the mechanism is
    // proven with a caller-supplied wrapper.
    // TODO(Stage 6): cache `old_wrapper` in the sticky writer/reader slot (keyed by its
    // role) for reuse on the next flip, instead of the caller dropping it. That cache
    // holds `D::Wrapper`, which the non-generic engine/context cannot store directly;
    // resolving where it lives is part of Stage 6.
    pub fn switch_connection<D, P>(
        &self,
        old_wrapper: D::Wrapper,
        new_wrapper: D::Wrapper,
        target_host: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
    ) -> SwitchOutcome<D>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::debug!(
            "[RwSplit] switch_connection() -> {}:{} role={:?}",
            target_host.host,
            target_host.port,
            target_host.role
        );

        // Record the new current host and mark the split in progress. The *connection*
        // becomes current by being returned from `execute`; see the method docs.
        ctx.plugin_service.set_current_host(target_host.clone());
        self.with_state(|state| state.set_in_read_write_split(true));

        SwitchOutcome {
            new_wrapper,
            old_wrapper: Some(old_wrapper),
        }
    }
}

/// Result of [`RwSplitEngine::switch_connection`].
///
/// `new_wrapper` is the connection the caller must return from `execute` as the new
/// current connection. `old_wrapper` carries the previous connection back to the caller;
/// until Stage 6 adds sticky caching, the caller drops it, which closes it.
pub struct SwitchOutcome<D: DriverDialect> {
    pub new_wrapper: D::Wrapper,
    pub old_wrapper: Option<D::Wrapper>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_selector::STRATEGY_ROUND_ROBIN;

    #[test]
    fn subscribed_methods_cover_lifecycle_and_execute_family() {
        let methods = subscribed_method_names();
        assert!(methods.contains(db_method::INIT_HOST_PROVIDER));
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::NOTIFY_CONNECTION_CHANGED));
        assert!(methods.contains(db_method::EXECUTE));
        assert!(methods.contains(db_method::QUERY));
        assert!(methods.contains(db_method::FETCH_MANY));
        // Not a subscribe-to-everything plugin.
        assert!(!methods.contains(db_method::ALL));
    }

    #[test]
    fn auto_builds_a_complete_seam_bundle() {
        let engine = RwSplitEngine::auto();
        let helpers = engine.helpers();
        // Topology assembly: the writer/reader resolvers are the topology ones.
        assert_eq!(helpers.writer_resolver.name(), "TopologyWriterResolver");
        assert_eq!(helpers.reader_resolver.name(), "TopologyReaderResolver");
        // Topology refresher actually refreshes (unlike the endpoint no-op).
        assert!(helpers.topology_refresher.refreshes_topology());
        // Verification defaults to on (verifyInitialConnectionRole default "true").
        assert!(helpers.initial_connection_handler.verifies_role());
    }

    #[test]
    fn auto_reads_reader_strategy_from_props() {
        let mut props = Properties::new();
        props.set("readerHostSelectorStrategy", STRATEGY_ROUND_ROBIN);
        let engine = RwSplitEngine::auto_from_props(&props);
        assert_eq!(
            engine
                .helpers()
                .initial_connection_handler
                .reader_strategy(),
            STRATEGY_ROUND_ROBIN
        );
    }

    #[test]
    fn auto_respects_verify_initial_connection_role_false() {
        let mut props = Properties::new();
        props.set("verifyInitialConnectionRole", "false");
        let engine = RwSplitEngine::auto_from_props(&props);
        assert!(!engine.helpers().initial_connection_handler.verifies_role());
    }
}
