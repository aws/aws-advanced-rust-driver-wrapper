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
//! and future variants) hold an engine built for their variant and forward the
//! `ConnectionPlugin` hooks to it.
//!
//! Stage 1 establishes the engine's shape: it holds the bundle and state, exposes the
//! subscription set, and builds the `auto` assembly. Routing, switching, and caching
//! land in later stages.
//!
//! [`AutoReadWriteSplittingPlugin`]: super::auto_rw_plugin::AutoReadWriteSplittingPlugin

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use crate::connection_props::ConnectionStringParser;
use crate::db_method;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginType};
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
/// Lifecycle hooks (`open`, `notify_connection_changed`, `close`), the execute-family,
/// and the statement-preparation methods (`prepare`, `prepare_typed`, `describe`), which
/// also carry SQL. `set_read_only` / `set_auto_commit` are intentionally absent: no such
/// routable method is wired through the pipeline yet (see the module deferral notes).
// TODO(Stage 3): the JDBC design composes the subscription set from the routing
// signal's `extra_subscribed_methods`. Here it is hardcoded; reconcile the two (have
// the signal contribute its methods) when `RoutingSignal` gains that member.
pub(crate) fn subscribed_method_names() -> HashSet<&'static str> {
    HashSet::from([
        db_method::OPEN,
        db_method::NOTIFY_CONNECTION_CHANGED,
        db_method::CONNECTION_CLOSE,
        db_method::EXECUTE,
        db_method::EXECUTE_WITH,
        db_method::QUERY,
        db_method::QUERY_ONE,
        db_method::QUERY_OPT,
        db_method::BATCH_EXECUTE,
        db_method::SIMPLE_QUERY,
        db_method::FETCH_MANY,
        db_method::FETCH_OPTIONAL,
        db_method::PREPARE,
        db_method::PREPARE_TYPED,
        db_method::DESCRIBE,
    ])
}

/// The read/write splitting variant an engine is built for. Each variant assembles
/// its own seam bundle from the connection's properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RwSplitVariant {
    /// SQL-routed, topology-aware (`autoReadWriteSplitting`).
    Auto,
}

impl RwSplitVariant {
    /// Assemble this variant's seam bundle from `props`. Absent properties fall back to
    /// their defaults.
    pub fn build_helpers(self, props: &Properties) -> RwSplitHelpers {
        match self {
            RwSplitVariant::Auto => auto_helpers(props),
        }
    }
}

/// The `auto` (SQL-routed, topology-aware) seam bundle.
fn auto_helpers(props: &Properties) -> RwSplitHelpers {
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

    RwSplitHelpers {
        role_classifier: RoleClassifierSeam::Topology(TopologyRoleClassifier),
        routing_signal,
        switch_gate: SwitchGateSeam::TransactionAware(TransactionAwareGate::new(true, true)),
        topology_refresher: TopologyRefresherSeam::Topology(TopologyRefresherImpl),
        writer_resolver: WriterResolverSeam::Topology(TopologyWriterResolver),
        reader_resolver: ReaderResolverSeam::Topology(TopologyReaderResolver::new(
            reader_strategy.clone(),
        )),
        cache_policy: ConnectionCachePolicySeam::Default(DefaultCachePolicy::from_millis(0)),
        initial_connection_handler: InitialConnectionHandlerSeam::VerifyRole(
            VerifyRoleOnConnect::new(reader_strategy, verify_role),
        ),
        connection_update_policy: ConnectionUpdatePolicySeam::RoleBased(RoleBasedUpdatePolicy),
    }
}

/// Shared orchestration engine.
///
/// Non-generic so it can be held by the non-generic, enum-dispatched plugin struct. The
/// per-driver connection wrappers are not stored here (see [`RwSplitContext`]); the
/// engine tracks routing state and delegates every varying decision to the seams. It is
/// `Send + Sync` (the seams are, and the state is behind a `Mutex`).
pub struct RwSplitEngine {
    variant: RwSplitVariant,
    /// The seam bundle, built from the connection's properties on first use (see
    /// [`helpers_for`](Self::helpers_for)). Plugin factories receive no properties, so
    /// the bundle cannot be built at construction. Boxed because the nine-seam bundle is
    /// large, and the engine is held inline in the `ConnectionPlugin` enum variant.
    helpers: OnceLock<Box<RwSplitHelpers>>,
    state: Mutex<RwSplitContext>,
    /// Test-only hook that forces the next `execute` to switch to this host.
    ///
    // TODO(Stage 3): remove this. Stage 2 has no routing logic, so tests use this to
    // drive the switch mechanism directly; Stage 3 computes the target from the routing
    // signal and this field goes away.
    #[cfg(test)]
    forced_switch_target: Mutex<Option<HostSpec>>,
}

// `Debug`/`PartialEq`/`Eq` compare the variant and the bundle (the engine's configured
// identity) and ignore the runtime `state`, which is behind a non-comparable `Mutex`
// and starts empty. This mirrors how the enclosing plugin compares equal when freshly
// built, and lets the plugin derive these traits (required by the `ConnectionPlugin`
// enum).
impl std::fmt::Debug for RwSplitEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RwSplitEngine")
            .field("variant", &self.variant)
            .field("helpers", &self.helpers.get())
            .finish_non_exhaustive()
    }
}

impl PartialEq for RwSplitEngine {
    fn eq(&self, other: &Self) -> bool {
        self.variant == other.variant && self.helpers.get() == other.helpers.get()
    }
}

impl Eq for RwSplitEngine {}

impl RwSplitEngine {
    /// Build an engine for `variant`. Its seam bundle is built on first use.
    pub fn new(variant: RwSplitVariant) -> Self {
        Self {
            variant,
            helpers: OnceLock::new(),
            state: Mutex::new(RwSplitContext::new()),
            #[cfg(test)]
            forced_switch_target: Mutex::new(None),
        }
    }

    /// Build the engine for the `auto` (SQL-routed, topology-aware) variant.
    pub fn auto() -> Self {
        Self::new(RwSplitVariant::Auto)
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

    /// The seam bundle, built from `ctx`'s connection properties on the first call and
    /// reused afterwards. The properties are only read (and cloned) on that first call.
    pub fn helpers_for<D, P>(&self, ctx: &PipelineContext<'_, D, P>) -> &RwSplitHelpers
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.helpers
            .get_or_init(|| Box::new(self.variant.build_helpers(&ctx.props())))
    }

    /// The seam bundle, if it has been built yet.
    pub fn helpers(&self) -> Option<&RwSplitHelpers> {
        self.helpers.get().map(|helpers| &**helpers)
    }

    /// Run a closure against the shared state under the lock. Used by later stages (and
    /// tests) to inspect or mutate the sticky-host/split state.
    pub fn with_state<R>(&self, f: impl FnOnce(&mut RwSplitContext) -> R) -> R {
        let mut state = self.state.lock().unwrap();
        f(&mut state)
    }

    /// Switch the connection the pipeline is carrying to `target_host`.
    ///
    /// Opens the target through the plugin chain (skipping this plugin, so the open is
    /// not routed again), then installs it with
    /// [`set_current_connection`](crate::connection_plugin_service::PluginServiceHolder::set_current_connection).
    /// That replaces `current` in place, so the rest of the chain and the statement run
    /// on the new connection and the pipeline stores it back when it finishes. It also
    /// records `target_host` as the current host and notifies the plugins of the change.
    ///
    /// If the target cannot be opened, the error is returned and `current` is left
    /// unchanged, so the caller can keep running on it.
    ///
    // TODO(Stage 6): keep the old connection in the sticky writer/reader slot (keyed by
    // its role) for reuse on the next flip, instead of closing it. That cache holds
    // `D::Wrapper`, which the non-generic engine/context cannot store directly;
    // resolving where it lives is part of Stage 6.
    pub async fn switch_connection<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut D::Wrapper,
        target_host: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<(), PluginError>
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

        let new_wrapper = ctx
            .plugin_service
            .connect(
                plugins,
                target_host,
                ctx,
                Some(PluginType::AutoReadWriteSplittingPlugin),
            )
            .await?;
        let switch = ctx
            .plugin_service
            .set_current_connection(plugins, current, new_wrapper, target_host.clone(), None)
            .await;
        // A preserved old connection is not reused yet (see the Stage 6 TODO), so close
        // it now rather than when the statement finishes.
        drop(switch.old_connection);

        self.with_state(|state| state.set_in_read_write_split(true));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_selector::STRATEGY_ROUND_ROBIN;

    #[test]
    fn subscribed_methods_cover_lifecycle_and_execute_family() {
        let methods = subscribed_method_names();
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::NOTIFY_CONNECTION_CHANGED));
        assert!(methods.contains(db_method::EXECUTE));
        assert!(methods.contains(db_method::QUERY));
        assert!(methods.contains(db_method::FETCH_MANY));
        // Not a subscribe-to-everything plugin.
        assert!(!methods.contains(db_method::ALL));
    }

    #[test]
    fn subscribed_methods_cover_statement_preparation_and_close() {
        let methods = subscribed_method_names();
        assert!(methods.contains(db_method::PREPARE));
        assert!(methods.contains(db_method::PREPARE_TYPED));
        assert!(methods.contains(db_method::DESCRIBE));
        assert!(methods.contains(db_method::CONNECTION_CLOSE));
    }

    #[test]
    fn auto_builds_a_complete_seam_bundle() {
        let helpers = RwSplitVariant::Auto.build_helpers(&Properties::new());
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
        let helpers = RwSplitVariant::Auto.build_helpers(&props);
        assert_eq!(
            helpers.initial_connection_handler.reader_strategy(),
            STRATEGY_ROUND_ROBIN
        );
    }

    #[test]
    fn auto_respects_verify_initial_connection_role_false() {
        let mut props = Properties::new();
        props.set("verifyInitialConnectionRole", "false");
        let helpers = RwSplitVariant::Auto.build_helpers(&props);
        assert!(!helpers.initial_connection_handler.verifies_role());
    }

    #[test]
    fn a_new_engine_builds_its_bundle_on_first_use() {
        assert!(RwSplitEngine::auto().helpers().is_none());
    }
}
