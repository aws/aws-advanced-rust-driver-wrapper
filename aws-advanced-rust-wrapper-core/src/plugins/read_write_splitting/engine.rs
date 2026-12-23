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

//! `RwSplitEngine` — read/write splitting orchestration.
//!
//! The engine owns the seam bundle ([`RwSplitHelpers`]) and the parked-connection cache,
//! and drives the route/switch/cache orchestration. [`AutoReadWriteSplittingPlugin`]
//! holds an engine and forwards the `ConnectionPlugin` hooks to it.
//!
//! [`AutoReadWriteSplittingPlugin`]: super::auto_rw_plugin::AutoReadWriteSplittingPlugin

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

use enumset::EnumSet;

use crate::client_wrapper::{ClientWrapper, SessionValues, TransactionState};
use crate::connection_props::ConnectionStringParser;
use crate::db_method::DBMethod;
use crate::driver_dialect::DriverDialect;
use crate::errors::Error;
use crate::errors::error_handler::ErrorCategory;
use crate::host_info::{HostRole, HostSpec};
use crate::node_change_options::NodeChangeOptions;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugins::OpenFunc;
use crate::plugins::connection_plugin::{ConnectionPlugin, PluginType};
use crate::properties::Properties;
use crate::rds_utils::identify_rds_type;
use crate::{SessionStateMutable, db_method};

use super::connection_cache::{CacheSlot, ConnectionCache};
use super::helpers::RwSplitHelpers;
use super::seams::{
    ConnectionCachePolicySeam, DefaultCachePolicy, InitialConnectionHandlerSeam, ReaderResolution,
    ReaderResolverSeam, RefreshOutcome, RoleClassifierSeam, RoutingSignalSeam, SqlRoutingSignal,
    SwitchContext, SwitchGateSeam, TargetRole, TopologyReaderResolver, TopologyRefresherImpl,
    TopologyRefresherSeam, TopologyRoleClassifier, TopologyWriterResolver, TransactionAwareGate,
    VerifyRoleOnConnect, WriterResolverSeam,
};
use super::{
    ASSUME_WRITE_TRANSACTION, CACHED_READER_KEEP_ALIVE_TIMEOUT_MS, READER_HOST_SELECTOR_STRATEGY,
    VERIFY_INITIAL_CONNECTION_ROLE,
};

/// The methods a read/write splitting plugin subscribes to.
///
/// Lifecycle hooks (`open`, `notify_connection_changed`), statement preparation
/// (`prepare`, `prepare_typed`), and the execute-family. No read-only or autocommit API
/// call is routed through the pipeline, so there is no such method to subscribe to
/// (routing is SQL-driven only; see the module docs).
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
    /// SQL-routed, topology-aware (`auto_read_write_splitting`).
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
    let cached_reader_keep_alive_ms = CACHED_READER_KEEP_ALIVE_TIMEOUT_MS
        .get_u64(props)
        .unwrap_or(0);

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
        cache_policy: ConnectionCachePolicySeam::Default(DefaultCachePolicy::from_millis(
            cached_reader_keep_alive_ms,
        )),
        initial_connection_handler: InitialConnectionHandlerSeam::VerifyRole(
            VerifyRoleOnConnect::new(reader_strategy, verify_role),
        ),
    }
}

/// Shared orchestration engine.
///
/// Non-generic so it can be held by the non-generic, enum-dispatched plugin struct. The
/// current connection and host live in the plugin service, and parked connections in the
/// type-erased [`ConnectionCache`]; the engine delegates every varying decision to the
/// seams. It is `Send + Sync` (the seams are, and the cache is behind a `Mutex`).
pub struct RwSplitEngine {
    variant: RwSplitVariant,
    /// The seam bundle, built from the connection's properties on first use (see
    /// [`helpers_for`](Self::helpers_for)). Plugin factories receive no properties, so
    /// the bundle cannot be built at construction. Boxed because the nine-seam bundle is
    /// large, and the engine is held inline in the `ConnectionPlugin` enum variant.
    helpers: OnceLock<Box<RwSplitHelpers>>,
    /// Role-keyed cache of parked reader/writer connections, for reuse across read↔write
    /// flips instead of reopening each time. Type-erased (`Box<dyn Any + Send>` inside)
    /// so the non-generic engine can hold the generic `D::Wrapper`; see
    /// [`ConnectionCache`]. Behind a `Mutex` so the `&self` plugin hooks can park and
    /// reuse through interior mutability. Boxed, like
    /// the seam bundle, because the engine is held inline in the `ConnectionPlugin` enum.
    conn_cache: Box<Mutex<ConnectionCache>>,
    /// Set while this engine's own [`install_connection`](Self::install_connection) is
    /// installing a connection, so its connection-change handler votes to preserve the
    /// outgoing connection (which is then parked) instead of letting it be closed.
    own_switch_in_progress: AtomicBool,
}

// `Debug`/`PartialEq`/`Eq` compare the variant and the bundle (the engine's configured
// identity) and ignore the runtime connection cache, which is behind a non-comparable
// `Mutex` and starts empty. This mirrors how the enclosing plugin compares equal when freshly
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
            conn_cache: Box::new(Mutex::new(ConnectionCache::default())),
            own_switch_in_progress: AtomicBool::new(false),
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

    /// The seam bundle, if it has been built yet. Test-only inspector.
    #[cfg(test)]
    pub fn helpers(&self) -> Option<&RwSplitHelpers> {
        self.helpers.get().map(|helpers| &**helpers)
    }

    /// Run a closure against the parked-connection cache under its lock. The park and
    /// reuse paths in `perform_switch` (and the `notify_connection_changed` handling) go
    /// through here, so the cache lock is never held across an `.await`.
    fn with_conn_cache<R>(&self, f: impl FnOnce(&mut ConnectionCache) -> R) -> R {
        let mut cache = self.conn_cache.lock().unwrap();
        f(&mut cache)
    }

    /// The host of the connection parked in `slot`, if any. Test-only inspector for the
    /// parked-connection cache (the cache itself is private engine state).
    #[cfg(test)]
    pub(crate) fn cached_host(&self, slot: CacheSlot) -> Option<HostSpec> {
        self.with_conn_cache(|cache| cache.host_in(slot).cloned())
    }

    /// The cache slot a host's role maps to, if any. `Keep`/`NoDecision`/`Unknown` name
    /// no slot. Shared by the park, reuse, and `notify_connection_changed` paths.
    fn slot_for_role(role: TargetRole) -> Option<CacheSlot> {
        match role {
            TargetRole::Writer => Some(CacheSlot::Writer),
            TargetRole::Reader => Some(CacheSlot::Reader),
            TargetRole::Keep | TargetRole::NoDecision => None,
        }
    }

    /// Handle a connection change notified by the pipeline (the plugin's
    /// `notify_connection_changed` hook delegates here).
    ///
    /// The current connection may have changed underneath the plugin — most importantly
    /// after a failover, where a reader can be **promoted to writer** (or the reverse).
    /// When that happens, a connection parked in a role slot can become stale: it is now
    /// attached to a host whose role no longer matches the slot it sits in, and reusing
    /// it would route a read to a writer (or vice versa).
    ///
    /// This hook receives no [`PipelineContext`], so it cannot read the live topology to
    /// learn a host's *new* role. (The `HostSpec` parked with each connection only carries
    /// the role snapshot from park time, which never reflects a later promotion.) The
    /// authoritative staleness check therefore lives at reuse time in
    /// [`take_valid_cached`](Self::take_valid_cached), which runs right after a topology
    /// refresh and does have the live roles.
    ///
    /// What this hook can safely do on a role-changing event is **conservatively drop both
    /// cached connections**, so nothing possibly-stale survives to be reused; the next
    /// switch re-validates and reopens as needed. The engine's own switch is exempt: it
    /// is not a role change, and dropping the cache there would defeat the cache.
    ///
    /// Returns an [`OldConnectionSuggestedAction`] about the pipeline's old connection:
    /// `Preserve` while this engine's own switch is installing a connection, so the
    /// outgoing connection is handed back for parking (see
    /// [`install_connection`](Self::install_connection)), and `NoOpinion` for any other
    /// change (a failover, another plugin's switch), matching the trait default.
    pub fn handle_connection_changed(
        &self,
        changes: EnumSet<NodeChangeOptions>,
    ) -> OldConnectionSuggestedAction {
        if self.own_switch_in_progress.load(Ordering::Acquire) {
            return OldConnectionSuggestedAction::Preserve;
        }

        // Role-changing events are the ones that can make a cached connection stale.
        let role_may_have_changed = changes.contains(NodeChangeOptions::PromotedToWriter)
            || changes.contains(NodeChangeOptions::PromotedToReader)
            || changes.contains(NodeChangeOptions::ConnectionObjectChanged);
        if role_may_have_changed {
            log::debug!(
                "[RwSplit] handle_connection_changed() - role-changing event {changes:?}; \
                 dropping cached connections (reuse re-validates against live topology)"
            );
            self.with_conn_cache(|cache| {
                cache.invalidate(CacheSlot::Writer);
                cache.invalidate(CacheSlot::Reader);
            });
        }

        OldConnectionSuggestedAction::NoOpinion
    }

    /// Open a connection through the open pipeline, verifying the initial connection's
    /// role when configured. Delegates to the initial-connection-handler seam; the
    /// plugin's `open` hook forwards here. See
    /// [`InitialConnectionHandlerSeam::on_connect`](super::seams::InitialConnectionHandlerSeam::on_connect).
    pub async fn verify_initial_connection<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        is_initial_connection: bool,
        open_func: &OpenFunc<'_, D>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        self.helpers_for(ctx)
            .initial_connection_handler
            .on_connect(plugins, host_spec, ctx, is_initial_connection, open_func)
            .await
    }

    /// Resolve the role the current call should run against, from the method being run,
    /// the parsed SQL analysis (`ctx.sql_context()`, produced by the `sql_parser`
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
    /// - `Writer` → `Ok(Some(writer))`; no writer in the topology is an `Err` (a write
    ///   cannot be routed).
    /// - `Reader` → a reader selected by the configured strategy over the allowed host
    ///   list; a single-host cluster falls back to the writer. No reader (multi-host) or
    ///   no writer (single-host) is an `Err` — the read cannot be routed.
    /// - `Keep` / `NoDecision` → `Ok(None)`: stay on the current connection.
    ///
    /// `tried` lists reader hosts that already failed to open during the current switch;
    /// they are excluded from reader selection (ignored for the writer).
    ///
    /// Pure resolution — no connection is opened (`perform_switch` does that).
    pub fn resolve_target_host<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: TargetRole,
        tried: &[HostSpec],
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<Option<HostSpec>, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let helpers = self.helpers_for(ctx);
        match role {
            TargetRole::Writer => Ok(Some(helpers.writer_resolver.resolve_writer_host(ctx)?)),
            TargetRole::Reader => {
                let host = match helpers
                    .reader_resolver
                    .resolve_reader_host(plugins, ctx, tried)?
                {
                    ReaderResolution::Reader(host) | ReaderResolution::WriterFallback(host) => host,
                };
                Ok(Some(host))
            }
            TargetRole::Keep | TargetRole::NoDecision => Ok(None),
        }
    }

    /// Route the current call: decide the target role from the parsed SQL, resolve a
    /// target host, and, if a switch is warranted and allowed, switch the connection the
    /// pipeline is carrying to it (see [`install_connection`](Self::install_connection)).
    ///
    /// Returns `Ok(true)` when the connection was switched and `Ok(false)` when it was
    /// not: the call has no routing decision, the switch gate vetoes it (an open
    /// transaction), `current` is already on a host with the target role or on the target
    /// host, there is no target host, or a read could be served by neither a reader nor
    /// the writer.
    ///
    /// A read whose reader fails to open is **retried against another reader**, chosen by
    /// the configured strategy from the candidates minus every reader already tried. A
    /// read that cannot be served by a reader falls back to the **writer**: no reader can
    /// be selected, every reader has failed to open, or a reader rejected the login (which
    /// also stops the retries, since the other readers would most likely reject it too).
    /// If the writer cannot be opened either, the read runs on the current connection.
    ///
    /// Returns `Err` when a warranted switch **fails fatally**, rather than running the
    /// statement on the wrong connection:
    /// - the topology refresh fails (empty host list / no writer),
    /// - a write's target host cannot be resolved (no writer), and
    /// - opening the target **writer** connection fails.
    ///
    /// The caller surfaces the error *instead of* executing the statement. In every case
    /// `current` is left as it was unless the switch succeeded, so the pipeline always
    /// keeps a live connection.
    ///
    /// `current` is `None` when the connection the pipeline carried was already closed;
    /// it is then treated as not being in a transaction.
    pub async fn perform_switch<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        method: &DBMethod,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<bool, Error>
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
            return Ok(false);
        }

        // 2. Gate: never switch mid-transaction (it would strand the transaction).
        let gate_cx = SwitchContext {
            in_transaction,
            // Unknown (`None`) means the default, autocommit on.
            autocommit_off: session.auto_commit == Some(false),
        };
        if !helpers.switch_gate.can_switch(role, gate_cx) {
            log::debug!("[RwSplit] perform_switch() - switch to {role:?} vetoed by gate");
            return Ok(false);
        }

        // 3. Refresh topology before selecting. An empty host list or a
        //    topology with no writer is fatal to the switch — a writer is required even
        //    when switching to a reader. Surface the error rather than route against an
        //    unusable topology.
        match helpers.topology_refresher.refresh(plugins, ctx).await {
            // A confirmed writer: carry on. The resolvers below read the refreshed
            // topology themselves.
            Ok(RefreshOutcome::Writer(_)) => {}
            Err(error) => {
                log::debug!(
                    "[RwSplit] perform_switch() - topology refresh failed: {error}; surfacing error"
                );
                return Err(error);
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
                return Ok(false);
            }
        }

        // 5. Reuse: if a live connection to the target role is parked and still valid,
        //    swap it back in without resolving or opening anything — the point of the
        //    cache (reuse the cached connection whenever it is usable, before any host
        //    selection). The parked connection's own host becomes current. "Valid"
        //    means its host still carries the slot's role in the freshly refreshed
        //    topology (so a failover promotion that moved the role invalidates it) and,
        //    for the reader slot, it is within keep-alive. A connection that fails this
        //    check is dropped and we open fresh.
        if let Some(slot) = Self::slot_for_role(role)
            && let Some((parked, parked_host)) = self.take_valid_cached(slot, ctx)
        {
            // Already on that exact connection's host? Then no switch is needed.
            if current_host.as_ref() == Some(&parked_host) {
                self.with_conn_cache(|cache| cache.park(slot, parked, parked_host));
                return Ok(false);
            }
            log::debug!(
                "[RwSplit] perform_switch() - reusing cached {}:{} role={:?}",
                parked_host.host,
                parked_host.port,
                parked_host.role
            );
            self.install_connection(plugins, current, parked, &parked_host, ctx)
                .await;
            return Ok(true);
        }

        // No usable parked connection. Open one, retrying other readers on failure.
        //
        // Readers that failed to open during this switch. Each is excluded from the next
        // selection, so the loop below visits every reader at most once and ends when the
        // candidates run out.
        let mut tried: Vec<HostSpec> = Vec::new();

        loop {
            // 6. Resolve the concrete target host, excluding readers already tried. For a
            //    read, a resolution error falls back to the writer below, on the first
            //    attempt as on later ones: no reader could be selected (e.g. a multi-host
            //    cluster with no eligible reader), or every reader has been tried. For a
            //    write, a resolution error (no writer) is fatal: surface it rather than
            //    run the write on the current, non-writer connection.
            let resolved = match self.resolve_target_host(plugins, role, &tried, ctx) {
                // A strategy that returns a host we already excluded would never end;
                // treat it as exhausted rather than loop.
                Ok(Some(host)) if tried.contains(&host) => {
                    Err(format!("no reader could be opened ({} tried)", tried.len()))
                }
                Ok(Some(host)) => Ok(host),
                Ok(None) => {
                    log::debug!(
                        "[RwSplit] perform_switch() - no target host for {role:?}, staying put"
                    );
                    return Ok(false);
                }
                Err(error) if role == TargetRole::Reader => Err(if tried.is_empty() {
                    format!("no reader could be selected: {error}")
                } else {
                    format!("no reader could be opened ({} tried)", tried.len())
                }),
                Err(error) => {
                    log::debug!(
                        "[RwSplit] perform_switch() - could not resolve a {role:?} host: \
                         {error}; surfacing error"
                    );
                    return Err(error);
                }
            };
            let target_host = match resolved {
                Ok(host) => host,
                Err(reason) => {
                    return Ok(self
                        .fall_back_to_writer(plugins, current, ctx, &reason)
                        .await);
                }
            };

            // 7. Already on the resolved host? Nothing to do. This backstops the role
            //    check for the cases it cannot see: a read that falls back to the writer
            //    while we are already on that writer, and a current host whose role is
            //    unknown.
            if current_host.as_ref() == Some(&target_host) {
                return Ok(false);
            }

            // 8. Reuse a parked connection to this exact host, else open one, and switch
            //    to it.
            match self.acquire_target(plugins, ctx, &target_host).await {
                Ok(new_wrapper) => {
                    self.install_connection(plugins, current, new_wrapper, &target_host, ctx)
                        .await;
                    return Ok(true);
                }
                Err(error) => {
                    // A failed switch to the **writer** is fatal
                    // (`errorSwitchingToWriter`): a write must not run on the current
                    // (non-writer) connection.
                    if target_host.role == HostRole::Writer {
                        log::debug!(
                            "[RwSplit] perform_switch() - failed to open writer {}: {error}; \
                             surfacing error",
                            target_host.host
                        );
                        return Err(error);
                    }
                    // A login failure would most likely fail the same way on every other
                    // reader (e.g. bad credentials), so stop trying readers. It does not
                    // prove the writer would reject the login (an IAM token, say, is
                    // generated per host), and the session may already be on the writer,
                    // so fall back to it rather than fail the read.
                    if ctx.plugin_service.classify_wrapper_error(&error) == ErrorCategory::Login {
                        let reason =
                            format!("login failed on reader {}: {error}", target_host.host);
                        return Ok(self
                            .fall_back_to_writer(plugins, current, ctx, &reason)
                            .await);
                    }
                    // Any other failure: drop this reader from the candidates and retry
                    // with another.
                    log::debug!(
                        "[RwSplit] perform_switch() - failed to open reader {}: {error}; \
                         trying another reader",
                        target_host.host
                    );
                    tried.push(target_host);
                }
            }
        }
    }

    /// Reuse a parked connection to `target_host` if one is still valid, otherwise open a
    /// fresh one through the plugin chain (skipping this plugin so its own `open` hook is
    /// not re-entered).
    ///
    /// The cache slot comes from the target host's role (not the requested role), so a
    /// read that falls back to the writer reuses a parked *writer*. A parked connection to
    /// a different host (topology moved the reader, say) or one past its keep-alive is
    /// dropped, and a fresh one is opened.
    async fn acquire_target<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        ctx: &PipelineContext<'_, D, P>,
        target_host: &HostSpec,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // `perform_switch` already tried to reuse a parked connection for the *requested*
        // role before the retry loop. This second check covers a target whose role differs
        // from the requested one: a read that falls back to the writer can reuse a parked
        // writer. `take_valid_cached` re-validates the parked host against the live
        // topology and honors the reader-only keep-alive, as the first check does.
        if let Some(slot) = Self::slot_for_role(role_as_target(target_host.role))
            && let Some((reused_wrapper, parked_host)) = self.take_valid_cached(slot, ctx)
        {
            if parked_host == *target_host {
                log::debug!(
                    "[RwSplit] perform_switch() - reused cached {}:{} role={:?}",
                    target_host.host,
                    target_host.port,
                    target_host.role
                );
                return Ok(reused_wrapper);
            }
            // Parked on a different host than the one selected: drop it and open fresh.
            drop(reused_wrapper);
        }

        let wrapper = ctx
            .plugin_service
            .connect(
                plugins,
                target_host,
                ctx,
                Some(PluginType::AutoReadWriteSplittingPlugin),
            )
            .await?;
        log::debug!(
            "[RwSplit] perform_switch() - opened {}:{} role={:?}",
            target_host.host,
            target_host.port,
            target_host.role
        );
        Ok(wrapper)
    }

    /// A read could not be served by a reader: fall back to the writer and serve the read
    /// from it. Returns whether `current` was switched. `reason` says why no reader was
    /// used (none could be selected, every reader failed to open, or a reader rejected
    /// the login) and is logged.
    ///
    /// If the writer cannot be resolved or opened either, stay on the current connection
    /// and run the read there.
    async fn fall_back_to_writer<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        ctx: &PipelineContext<'_, D, P>,
        reason: &str,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::warn!("[RwSplit] perform_switch() - {reason}; falling back to the writer");

        let writer = match self
            .helpers_for(ctx)
            .writer_resolver
            .resolve_writer_host(ctx)
        {
            Ok(writer) => writer,
            Err(error) => {
                log::debug!(
                    "[RwSplit] perform_switch() - writer fallback unavailable: {error}; \
                     staying on current"
                );
                return false;
            }
        };

        // Already on the writer: the read runs there with no switch.
        if ctx.plugin_service.current_host().as_ref() == Some(&writer) {
            return false;
        }

        match self.acquire_target(plugins, ctx, &writer).await {
            Ok(new_wrapper) => {
                self.install_connection(plugins, current, new_wrapper, &writer, ctx)
                    .await;
                true
            }
            Err(error) => {
                log::debug!(
                    "[RwSplit] perform_switch() - writer fallback {} failed to open: {error}; \
                     staying on current",
                    writer.host
                );
                false
            }
        }
    }

    /// Make `new_wrapper` (attached to `new_host`) the connection the pipeline carries,
    /// and park the outgoing one for reuse on the next flip.
    ///
    /// Installs it with
    /// [`set_current_connection`](crate::connection_plugin_service::PluginServiceHolder::set_current_connection),
    /// which replaces `current` in place (so the rest of the chain and the statement run
    /// on it), records `new_host` as the current host, carries the session state over to
    /// it, and notifies the plugins of the change. Shared by the reuse path (a parked
    /// connection) and the fresh-open path.
    ///
    /// The outgoing connection is parked in its role's slot (see
    /// [`park_outgoing`](Self::park_outgoing)). To get it back from
    /// `set_current_connection`, this plugin votes to preserve it while its own switch is
    /// in progress (see [`handle_connection_changed`](Self::handle_connection_changed)).
    async fn install_connection<D, P>(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        new_wrapper: D::Wrapper,
        new_host: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
    ) where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // The connection we are switching *away from*: its host (captured now, before
        // `current_host` is overwritten) and the cache slot its role maps to.
        let outgoing_host = ctx.plugin_service.current_host();
        let outgoing_slot = outgoing_host
            .as_ref()
            .and_then(|h| Self::slot_for_role(role_as_target(h.role)));

        // Vote to preserve the outgoing connection for this switch only, so
        // `set_current_connection` hands it back for parking instead of closing it.
        self.own_switch_in_progress.store(true, Ordering::Release);
        let switch = ctx
            .plugin_service
            .set_current_connection(plugins, current, new_wrapper, new_host.clone(), None)
            .await;
        self.own_switch_in_progress.store(false, Ordering::Release);

        if let Some(outgoing) = switch.old_connection {
            self.park_outgoing(outgoing, outgoing_host, outgoing_slot);
        }
    }

    /// Take the connection parked in `slot` for reuse **only if it is still valid**, else
    /// leave the slot empty (the stale/expired entry is dropped) and return `None`.
    ///
    /// Validity has two parts, both evaluated against the freshly refreshed topology
    /// (`perform_switch` refreshes it just before this):
    ///
    /// 1. **Role still matches the slot.** The parked host is looked up in the live
    ///    topology by host and port; its *current* role must still map to `slot`. This is
    ///    the fix for the stale-after-failover case: a reader promoted to writer (or the
    ///    reverse) no longer matches the slot it was parked in, so reusing it would route
    ///    a read to a writer. Such an entry is invalidated instead. A parked host that has
    ///    left the topology entirely also fails this check.
    /// 2. **Within keep-alive** (reader slot only; the writer never expires). Enforced by
    ///    [`ConnectionCache::take_for_reuse`] using the configured keep-alive.
    ///
    /// Re-validating here, at reuse time, rather than in `notify_connection_changed` is
    /// deliberate: the notify hook has no `PipelineContext` and so cannot read the live
    /// topology, whereas every reuse runs right after a refresh and does.
    fn take_valid_cached<D, P>(
        &self,
        slot: CacheSlot,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Option<(D::Wrapper, HostSpec)>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Is there a parked host at all, and does its current role still fit the slot?
        let parked_host = self.with_conn_cache(|cache| cache.host_in(slot).cloned())?;
        let live_hosts = ctx.plugin_service.hosts(&ctx.core_services);
        let live_role = live_hosts
            .iter()
            .find(|h| h.host == parked_host.host && h.port == parked_host.port)
            .map(|h| h.role);

        if !Self::cached_entry_is_valid(slot, &parked_host, live_role) {
            log::debug!(
                "[RwSplit] take_valid_cached() - invalidating {slot:?} cached connection: \
                 host {}:{} no longer carries the slot's role (now {:?})",
                parked_host.host,
                parked_host.port,
                live_role
            );
            self.with_conn_cache(|cache| cache.invalidate(slot));
            return None;
        }

        // Role still fits; take it, honoring the (reader-only) keep-alive deadline.
        let keep_alive = self.helpers_for(ctx).cache_policy.keep_alive();
        self.with_conn_cache(|cache| cache.take_for_reuse::<D::Wrapper>(slot, keep_alive))
    }

    /// Whether a connection parked in `slot` may still be reused, given the role the
    /// live topology carries for its host (`None` when the topology does not list it).
    ///
    /// A host listed under a role that maps to the other slot was promoted or demoted,
    /// so reusing it would route a call to the wrong kind of host.
    ///
    /// A host the topology does not list has usually left the cluster, so the entry is
    /// stale. A cluster endpoint is the exception: the topology carries instance
    /// endpoints alone, so a writer, reader, custom or global cluster endpoint is absent
    /// from it however healthy the cluster is. Its connection is still attached to the
    /// host it reached and still fills the slot it was parked in, and rejecting it would
    /// discard the parked connection of every application that opened through a cluster
    /// endpoint, which is the usual case.
    fn cached_entry_is_valid(
        slot: CacheSlot,
        parked_host: &HostSpec,
        live_role: Option<HostRole>,
    ) -> bool {
        match live_role {
            Some(role) => Self::slot_for_role(role_as_target(role)) == Some(slot),
            None => identify_rds_type(&parked_host.host).is_rds_cluster(),
        }
    }

    /// Park the outgoing connection of a switch in its role's slot for reuse on the next
    /// flip, or drop it (closing it / returning it to its pool).
    ///
    /// Parking is safe because the switch gate refuses to switch mid-transaction, so the
    /// outgoing connection never has a transaction stranded on it. As a defensive measure
    /// a connection whose transaction state is not `None`, or whose host/slot is unknown,
    /// is dropped rather than parked.
    fn park_outgoing<W>(&self, outgoing: W, host: Option<HostSpec>, slot: Option<CacheSlot>)
    where
        W: ClientWrapper + 'static,
    {
        if let (Some(slot), Some(host)) = (slot, host)
            && outgoing.transaction_state() == TransactionState::None
        {
            self.with_conn_cache(|cache| cache.park(slot, outgoing, host));
        }
        // Otherwise `outgoing` is dropped here.
    }
}

/// Map a host [`HostRole`](crate::host_info::HostRole) to the [`TargetRole`] used for
/// cache-slot selection. `Unknown` names no slot, so it maps to `NoDecision`.
fn role_as_target(role: crate::host_info::HostRole) -> TargetRole {
    match role {
        crate::host_info::HostRole::Writer => TargetRole::Writer,
        crate::host_info::HostRole::Reader => TargetRole::Reader,
        crate::host_info::HostRole::Unknown => TargetRole::NoDecision,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_selector::{STRATEGY_RANDOM, STRATEGY_ROUND_ROBIN};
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

    /// `assume_write_transaction` is off by default, and the bundle honors it when set: a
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
        // Topology assembly: the refresher and the writer/reader resolvers are the
        // topology ones, and the reader strategy defaults to random.
        assert_eq!(
            helpers.topology_refresher,
            TopologyRefresherSeam::Topology(TopologyRefresherImpl)
        );
        assert_eq!(
            helpers.writer_resolver,
            WriterResolverSeam::Topology(TopologyWriterResolver)
        );
        assert_eq!(
            helpers.reader_resolver,
            ReaderResolverSeam::Topology(TopologyReaderResolver::new(STRATEGY_RANDOM))
        );
        // Verification defaults to on (verify_initial_connection_role default "true").
        assert_eq!(
            helpers.initial_connection_handler,
            InitialConnectionHandlerSeam::VerifyRole(VerifyRoleOnConnect::new(
                STRATEGY_RANDOM,
                true
            ))
        );
    }

    #[test]
    fn auto_reads_reader_strategy_from_props() {
        let mut props = Properties::new();
        props.set("reader_host_selector_strategy", STRATEGY_ROUND_ROBIN);
        let helpers = RwSplitVariant::Auto.build_helpers(&props);
        // Both the reader resolver and the initial-connection handler get the strategy.
        assert_eq!(
            helpers.reader_resolver,
            ReaderResolverSeam::Topology(TopologyReaderResolver::new(STRATEGY_ROUND_ROBIN))
        );
        assert_eq!(
            helpers.initial_connection_handler,
            InitialConnectionHandlerSeam::VerifyRole(VerifyRoleOnConnect::new(
                STRATEGY_ROUND_ROBIN,
                true
            ))
        );
    }

    #[test]
    fn auto_respects_verify_initial_connection_role_false() {
        let mut props = Properties::new();
        props.set("verify_initial_connection_role", "false");
        let helpers = RwSplitVariant::Auto.build_helpers(&props);
        assert_eq!(
            helpers.initial_connection_handler,
            InitialConnectionHandlerSeam::VerifyRole(VerifyRoleOnConnect::new(
                STRATEGY_RANDOM,
                false
            ))
        );
    }

    #[test]
    fn a_new_engine_builds_its_bundle_on_first_use() {
        assert!(RwSplitEngine::auto().helpers().is_none());
    }

    fn parked(host: &str, role: HostRole) -> HostSpec {
        HostSpec::new(host.to_string(), host.to_string(), 5432, role, 0)
    }

    /// A writer parked under a cluster endpoint stays reusable. The topology lists
    /// instance endpoints only, so a cluster endpoint is absent from it by
    /// construction, and rejecting it would discard the parked writer of every
    /// connection opened through one.
    #[test]
    fn a_parked_cluster_endpoint_missing_from_the_topology_stays_valid() {
        let host = parked(
            "database-pg.cluster-cwpu2jclcwdc.us-east-2.rds.amazonaws.com",
            HostRole::Writer,
        );
        assert!(RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Writer,
            &host,
            None
        ));
    }

    /// A reader parked under the reader cluster endpoint stays reusable for the same
    /// reason the writer's cluster endpoint does.
    #[test]
    fn a_parked_reader_cluster_endpoint_missing_from_the_topology_stays_valid() {
        let host = parked(
            "database-pg.cluster-ro-cwpu2jclcwdc.us-east-2.rds.amazonaws.com",
            HostRole::Reader,
        );
        assert!(RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Reader,
            &host,
            None
        ));
    }

    /// An instance endpoint the topology no longer lists has left the cluster, so the
    /// entry is stale and reusing it would hold a connection to a host that is gone.
    #[test]
    fn a_parked_instance_endpoint_missing_from_the_topology_is_stale() {
        let host = parked(
            "database-pg-instance-1.cwpu2jclcwdc.us-east-2.rds.amazonaws.com",
            HostRole::Writer,
        );
        assert!(!RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Writer,
            &host,
            None
        ));
    }

    /// A host that is not an RDS endpoint at all gives no reason to believe the topology
    /// should have omitted it, so its absence is treated as stale like an instance's.
    #[test]
    fn a_parked_non_rds_host_missing_from_the_topology_is_stale() {
        let host = parked("reader-1.example.com", HostRole::Reader);
        assert!(!RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Reader,
            &host,
            None
        ));
    }

    /// A parked host the topology now lists under the other slot's role was promoted or
    /// demoted, so reusing it would route a call to the wrong kind of host.
    #[test]
    fn a_parked_host_whose_role_moved_to_the_other_slot_is_stale() {
        let host = parked(
            "database-pg-instance-1.cwpu2jclcwdc.us-east-2.rds.amazonaws.com",
            HostRole::Writer,
        );
        assert!(!RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Writer,
            &host,
            Some(HostRole::Reader)
        ));
    }

    /// A parked host the topology still lists under the slot's own role is reusable.
    #[test]
    fn a_parked_host_that_kept_its_role_stays_valid() {
        let host = parked(
            "database-pg-instance-1.cwpu2jclcwdc.us-east-2.rds.amazonaws.com",
            HostRole::Writer,
        );
        assert!(RwSplitEngine::cached_entry_is_valid(
            CacheSlot::Writer,
            &host,
            Some(HostRole::Writer)
        ));
    }
}
