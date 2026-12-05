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

use crate::client_wrapper::{ClientWrapper, SessionValues, TransactionState};
use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::plugin_error::PluginError;
use crate::host_info::HostSpec;
use crate::pipeline_context::PipelineContext;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginType};
use crate::properties::Properties;
use crate::{SessionStateMutable, db_method};

use super::context::RwSplitContext;
use super::helpers::RwSplitHelpers;
use super::seams::{
    ConnectionCachePolicySeam, ConnectionUpdatePolicySeam, DefaultCachePolicy,
    InitialConnectionHandlerSeam, ReaderResolution, ReaderResolverSeam, RefreshOutcome,
    RoleBasedUpdatePolicy, RoleClassifierSeam, RoutingSignalSeam, SqlRoutingSignal, SwitchContext,
    SwitchGateSeam, TargetRole, TopologyReaderResolver, TopologyRefresherImpl,
    TopologyRefresherSeam, TopologyRoleClassifier, TopologyWriterResolver, TransactionAwareGate,
    VerifyRoleOnConnect, WriterResolverSeam,
};
use super::{
    ASSUME_WRITE_TRANSACTION, READER_HOST_SELECTOR_STRATEGY, VERIFY_INITIAL_CONNECTION_ROLE,
};

/// The methods a read/write splitting plugin subscribes to.
///
/// Lifecycle hooks (`open`, `notify_connection_changed`), statement preparation
/// (`prepare`, `prepare_typed`), and the execute-family. No read-only or autocommit API
/// call is routed through the pipeline, so there is no such method to subscribe to (see
/// the module deferral notes).
//
// The set is kept fixed here rather than composed from the routing signal. The signal
// decides only on the methods it routes on (see `SqlRoutingSignal`) and abstains on the
// rest, so a method it does not use can still be subscribed.
pub(crate) fn subscribed_method_names() -> HashSet<&'static str> {
    HashSet::from([
        db_method::OPEN,
        db_method::NOTIFY_CONNECTION_CHANGED,
        db_method::PREPARE,
        db_method::PREPARE_TYPED,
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

    // auto routing is SQL-driven.
    let routing_signal = RoutingSignalSeam::Sql(SqlRoutingSignal::new(
        ASSUME_WRITE_TRANSACTION.get_bool(props),
    ));

    RwSplitHelpers {
        role_classifier: RoleClassifierSeam::Topology(TopologyRoleClassifier),
        routing_signal,
        switch_gate: SwitchGateSeam::TransactionAware(TransactionAwareGate::new(true)),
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
        }
    }

    /// Build the engine for the `auto` (SQL-routed, topology-aware) variant.
    pub fn auto() -> Self {
        Self::new(RwSplitVariant::Auto)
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

    /// Resolve the role the current call should run against, from the method being run,
    /// the parsed SQL analysis (`ctx.sql_context()`, produced by the `sqlParser`
    /// plugin), and the session of the connection the call runs on, by delegating to the
    /// configured routing-signal seam.
    ///
    /// This is the pure decision; it performs no switch.
    /// [`perform_switch`](Self::perform_switch) consumes the result to drive an actual
    /// connection switch.
    pub fn resolve_target_role<D, P>(
        &self,
        method: &DBMethod,
        in_transaction: bool,
        session: &SessionValues,
        ctx: &PipelineContext<'_, D, P>,
    ) -> TargetRole
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.helpers_for(ctx).routing_signal.resolve(
            method,
            &ctx.sql_context(),
            in_transaction,
            session,
        )
    }

    /// Resolve the concrete target host for a routing decision, by delegating to the
    /// writer/reader resolver seams.
    ///
    /// - `Writer` → the topology writer (or `None` if there is none yet).
    /// - `Reader` → a reader selected by the configured strategy, falling back to the
    ///   writer when no reader is available (single-host cluster / no readers).
    /// - `Keep` / `NoDecision` → `None`: stay on the current connection.
    ///
    /// Pure resolution — no connection is opened (Stage 5 does that).
    pub fn resolve_target_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: TargetRole,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Option<HostSpec>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let helpers = self.helpers_for(ctx);
        match role {
            TargetRole::Writer => helpers.writer_resolver.resolve_writer_host(ctx),
            TargetRole::Reader => match helpers.reader_resolver.resolve_reader_host(plugins, ctx) {
                ReaderResolution::Reader(host) | ReaderResolution::WriterFallback(host) => {
                    Some(host)
                }
                ReaderResolution::None => None,
            },
            TargetRole::Keep | TargetRole::NoDecision => None,
        }
    }

    /// Route the current call: decide the target role from the parsed SQL, resolve a
    /// target host, and, if a switch is warranted and allowed, switch the connection the
    /// pipeline is carrying to it (see [`switch_connection`](Self::switch_connection)).
    ///
    /// Returns whether the connection was switched. No switch happens when the call has
    /// no routing decision, the switch gate vetoes it (an open transaction), the topology
    /// refresh fails, `current` is already on a host with the target role, there is no
    /// target host, `current` is already on the target host, or the target cannot be
    /// opened. In all those cases `current` is left unchanged.
    ///
    /// `current` is `None` when the connection the pipeline carried was already closed;
    /// it is then treated as not being in a transaction.
    pub async fn perform_switch<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let helpers = self.helpers_for(ctx);

        // The routing decision and the gate both read the transaction state and the
        // session values from the wrapper the pipeline is carrying: during `execute` it
        // is out of the service, so the service cannot report them (the same reason the
        // failover plugin reads the transaction state off the wrapper it holds).
        // A closed connection (`current` is `None`) is not in a transaction and has no
        // tracked session values, so the defaults (nothing set) apply.
        let in_transaction = current
            .as_ref()
            .is_some_and(|w| w.transaction_state() == TransactionState::Active);
        let no_session_values = SessionValues::default();
        let session = current
            .as_ref()
            .map_or(&no_session_values, |w| w.session_values());

        // 1. Decide the target role from the method, the parsed SQL, and the session.
        let role = self.resolve_target_role(method, in_transaction, session, ctx);
        if matches!(role, TargetRole::Keep | TargetRole::NoDecision) {
            return false;
        }

        // 2. Gate: never switch mid-transaction (it would strand the transaction).
        let gate_cx = SwitchContext {
            in_transaction,
            // Unknown (`None`) means the default, autocommit on.
            autocommit_off: session.auto_commit == Some(false),
        };
        if !helpers.switch_gate.can_switch(role, gate_cx) {
            log::debug!("[RwSplit] perform_switch() - switch to {role:?} vetoed by gate");
            return false;
        }

        // 3. Refresh topology before selecting. Matching JDBC, an empty host list or a
        //    topology with no writer is fatal to the switch — a writer is required even
        //    when switching to a reader. Abort the switch (stay on the current
        //    connection) rather than route against an unusable topology.
        match helpers.topology_refresher.refresh(plugins, ctx).await {
            Ok(RefreshOutcome::Writer(writer)) => {
                // Record the confirmed writer host (JDBC `setWriterHostSpec`).
                self.with_state(|state| state.set_writer_host(Some(writer)));
            }
            // Endpoint variants have no topology; nothing to record.
            Ok(RefreshOutcome::NoTopology) => {}
            Err(error) => {
                log::debug!(
                    "[RwSplit] perform_switch() - topology refresh failed, not switching: {error}"
                );
                return false;
            }
        }

        // 4. Already on a host with the target role? Nothing to do. This is
        //    a role check, not a host match: a read already running on some reader stays
        //    there even if the reader strategy would pick a different one.
        let current_host = ctx.plugin_service.current_host();
        if let Some(current_host) = current_host.as_ref() {
            let already_on_role = match role {
                TargetRole::Reader => helpers.role_classifier.is_reader(current_host),
                TargetRole::Writer => helpers.role_classifier.is_writer(current_host),
                TargetRole::Keep | TargetRole::NoDecision => false,
            };
            if already_on_role {
                return false;
            }
        }

        // 5. Resolve the concrete target host.
        let Some(target_host) = self.resolve_target_host(plugins, role, ctx) else {
            log::debug!("[RwSplit] perform_switch() - no target host for {role:?}, staying put");
            return false;
        };

        // 6. Already on the resolved host? Nothing to do. This backstops the role check
        //    for the cases it cannot see: a read that falls back to the writer while we
        //    are already on that writer, and a current host whose role is unknown.
        if current_host.as_ref() == Some(&target_host) {
            return false;
        }

        // 7. Open the target and switch to it. On failure, keep the current connection.
        match self
            .switch_connection(plugins, current, &target_host, ctx)
            .await
        {
            Ok(()) => true,
            Err(error) => {
                log::debug!(
                    "[RwSplit] perform_switch() - failed to open {}: {error}; staying on current",
                    target_host.host
                );
                false
            }
        }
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
    //
    // The switch goes through `set_current_connection`, which also carries the session
    // state (autocommit, read_only, catalog, schema, isolation) over to the new connection.
    pub async fn switch_connection<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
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
    use crate::parser::routing_hint::RoutingHint;
    use crate::parser::sql_context::SqlContext;
    use crate::parser::statement_type::StatementType;

    /// The `auto` bundle's composite routing signal delegates to the SQL signal: a plain
    /// read resolves to Reader, a write to Writer, an explicit hint wins, and an empty
    /// analysis falls back to Writer.
    #[test]
    fn auto_bundle_resolves_role_via_sql_signal() {
        let signal = RwSplitVariant::Auto
            .build_helpers(&Properties::new())
            .routing_signal;
        let execute = DBMethod::new(db_method::EXECUTE, false, false, false, false);

        let read = SqlContext {
            statement_types: Some(vec![StatementType::Read]),
            for_update: Some(false),
            ..SqlContext::default()
        };
        assert_eq!(
            signal.resolve(&execute, &read, false, &SessionValues::default()),
            TargetRole::Reader
        );

        let write = SqlContext {
            statement_types: Some(vec![StatementType::Write]),
            ..SqlContext::default()
        };
        assert_eq!(
            signal.resolve(&execute, &write, false, &SessionValues::default()),
            TargetRole::Writer
        );

        let hinted = SqlContext {
            routing_hint: Some(RoutingHint::Reader),
            statement_types: Some(vec![StatementType::Write]),
            ..SqlContext::default()
        };
        assert_eq!(
            signal.resolve(&execute, &hinted, false, &SessionValues::default()),
            TargetRole::Reader
        );

        // No parse result → safe fallback to the writer.
        assert_eq!(
            signal.resolve(
                &execute,
                &SqlContext::default(),
                false,
                &SessionValues::default()
            ),
            TargetRole::Writer
        );
    }

    /// On a method the SQL signal does not route on, the `auto` bundle makes no decision,
    /// so the call stays on the current connection.
    #[test]
    fn auto_bundle_makes_no_decision_on_a_method_it_does_not_route() {
        let signal = RwSplitVariant::Auto
            .build_helpers(&Properties::new())
            .routing_signal;
        let describe = DBMethod::new(db_method::DESCRIBE, false, false, false, false);
        let write = SqlContext {
            statement_types: Some(vec![StatementType::Write]),
            ..SqlContext::default()
        };
        assert_eq!(
            signal.resolve(&describe, &write, false, &SessionValues::default()),
            TargetRole::NoDecision
        );
    }

    /// `assumeWriteTransaction` is off by default, and the bundle honors it when set: a
    /// plain read inside a transaction goes to a reader by default and to the writer
    /// when the setting is on.
    #[test]
    fn auto_bundle_reads_assume_write_transaction() {
        let execute = DBMethod::new(db_method::EXECUTE, false, false, false, false);
        let read = SqlContext {
            statement_types: Some(vec![StatementType::Read]),
            for_update: Some(false),
            ..SqlContext::default()
        };
        let session = SessionValues::default();

        let default_signal = RwSplitVariant::Auto
            .build_helpers(&Properties::new())
            .routing_signal;
        assert_eq!(
            default_signal.resolve(&execute, &read, true, &session),
            TargetRole::Reader
        );

        let mut props = Properties::new();
        props.set(ASSUME_WRITE_TRANSACTION.name, "true");
        let signal = RwSplitVariant::Auto.build_helpers(&props).routing_signal;
        assert_eq!(
            signal.resolve(&execute, &read, true, &session),
            TargetRole::Writer
        );
    }

    #[test]
    fn subscribed_methods_cover_lifecycle_and_execute_family() {
        let methods = subscribed_method_names();
        assert!(methods.contains(db_method::OPEN));
        assert!(methods.contains(db_method::NOTIFY_CONNECTION_CHANGED));
        assert!(methods.contains(db_method::PREPARE));
        assert!(methods.contains(db_method::PREPARE_TYPED));
        assert!(methods.contains(db_method::EXECUTE));
        assert!(methods.contains(db_method::QUERY));
        assert!(methods.contains(db_method::FETCH_MANY));
        // Statement metadata is not routed, so it is not subscribed.
        assert!(!methods.contains(db_method::DESCRIBE));
        // Not a subscribe-to-everything plugin.
        assert!(!methods.contains(db_method::ALL));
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
