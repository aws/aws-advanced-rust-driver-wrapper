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

//! Pipeline state — shared connection state accessible to all plugins via Mutex.
//!
//! State is behind Mutex to allow re-entrant access in async contexts:
//! the plugin chain borrows &self while plugins can call back into state methods.
//! All locks are short-lived (never held across .await) to prevent deadlocks.

use crate::client_wrapper::{AbandonSignal, ClientWrapper, TransactionState};
use crate::connection_plugin_service::traits::PluginServiceTrait;
use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::{DatabaseDialect, dialect_manager};
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::driver_dialect::{DatabaseFamily, DriverDialect};
use crate::errors::error_handler::ErrorCategory;
use crate::errors::plugin_error::PluginError;
use crate::host_availability_cache::{
    CACHE as HOST_AVAILABILITY_CACHE, DEFAULT_EXPIRE as HOST_AVAILABILITY_CACHE_EXPIRE,
};
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::host_list_provider::traits::HostListProvider;
use crate::node_change_options::NodeChangeOptions;
use crate::node_list_diff;
use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager;
use crate::plugins::connection_plugin::PluginType;
use crate::properties::Properties;
use crate::states::{
    session_state_service::{SessionStateFn, SessionStateService},
    session_state_service_impl::SessionStateServiceImpl,
};
use crate::{ConnectionPlugin, HostAvailability};
use enumset::EnumSet;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Default timeout for topology queries during a force refresh (5 seconds).
const DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS: u64 = 5000;

/// Upper bound on restoring the pristine session state of a connection that a switch
/// is closing, so a connection that stopped responding cannot hold up the switch.
const PRISTINE_RESTORE_TIMEOUT: Duration = Duration::from_secs(5);

/// Outcome of [`PluginService::set_current_connection`].
///
/// `changes` is the set of [`NodeChangeOptions`] that plugins were notified
/// about. `old_connection` carries the previous wrapper back to the caller when
/// it must **not** be disposed (a plugin voted `Preserve`); it is `None` when the
/// old connection was disposed (dropped/closed) or there was nothing to change.
pub struct ConnectionSwitchResult<D: DriverDialect> {
    pub changes: EnumSet<NodeChangeOptions>,
    pub old_connection: Option<D::Wrapper>,
}

/// Decide whether the old connection should be disposed after a switch.
fn should_dispose_old_connection(
    changes: EnumSet<NodeChangeOptions>,
    old_is_closed: bool,
    opinions: EnumSet<OldConnectionSuggestedAction>,
) -> bool {
    changes.contains(NodeChangeOptions::ConnectionObjectChanged)
        && !old_is_closed
        && !opinions.contains(OldConnectionSuggestedAction::Preserve)
}

/// Mark a pooled connection to be discarded when dropped instead of returned to its
/// pool. A direct connection has no signal; dropping it closes it.
fn abandon(wrapper: &impl ClientWrapper) {
    if let Some(signal) = wrapper.abandon_signal() {
        signal.abandon();
    }
}

/// Inner mutable state, behind Mutex in the pipeline.
pub struct PipelineState<D: DriverDialect> {
    pub(crate) client_wrapper: Option<D::Wrapper>,
    pub(crate) props: Properties,
    pub(crate) current_host: Option<HostSpec>,
    pub(crate) hosts: Vec<HostSpec>,
    pub(crate) host_list_provider: Option<Arc<dyn HostListProvider>>,
    pub(crate) initial_connection_host: Option<HostSpec>,
    pub(crate) routed_host: Option<HostSpec>,
    pub(crate) dialect: DatabaseDialect,
    pub(crate) is_dialect_confirmed: bool,
    pub(crate) can_update_dialect: bool,
    /// Set by a plugin that has determined the current connection must not be used
    /// again. The wrapper is dropped instead of restored when the in-flight call
    /// returns, and the reason is reported for every call afterwards, until a new
    /// connection is installed.
    pub(crate) dispose_reason: Option<String>,
    /// Abandon signal of the wrapper an in-flight call is carrying. Updated when
    /// a plugin switches connections mid-call, so a cancelled call abandons the
    /// connection it actually holds.
    pub(crate) in_flight_signal: Option<AbandonSignal>,
}

impl<D: DriverDialect> std::fmt::Debug for PipelineState<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineState")
            .field("has_wrapper", &self.client_wrapper.is_some())
            .field("current_host", &self.current_host)
            .field("host_count", &self.hosts.len())
            .finish()
    }
}

/// Shared state store for the plugin chain, wrapped in Mutex.
/// All methods take &self — locks are acquired briefly and released
/// before returning, never held across plugin calls or .await points.
pub struct PluginService<D: DriverDialect> {
    state: Mutex<PipelineState<D>>,
    original_url: String,
    host_url: String,
    /// Shared flag for dialect confirmation, accessible without locking PipelineState.
    dialect_confirmed_flag: Arc<AtomicBool>,
    /// Database family, used to derive the driver protocol for provider resolution.
    family: DatabaseFamily,
    /// Session-state tracker. Deliberately **not** inside `state`: applying session state
    /// to a connection is I/O, so it must be held across `.await`, which the `std` mutex
    /// guarding `state` must never be (and a `std` guard would make the future `!Send`).
    /// A `tokio` mutex can be held across awaits and keeps the future `Send`.
    session_state_service: tokio::sync::Mutex<Box<dyn Send + Sync + SessionStateService>>,
    _transfer_session_state_on_switch: Option<SessionStateFn>,
    _reset_session_state_on_close: Option<SessionStateFn>,
    /// Type-erased connection factory for topology monitors.
    /// Set once during container initialization; used when re-creating the host
    /// list provider after dialect upgrades.
    monitoring_connect_fn: Mutex<Option<crate::host_list_provider::MonitoringConnectFn>>,
}

impl<D: DriverDialect> std::fmt::Debug for PluginService<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Ok(state) = self.state.try_lock() {
            f.debug_struct("PluginService")
                .field("state", &*state)
                .field("dialect", &state.dialect)
                .field("is_dialect_confirmed", &state.is_dialect_confirmed)
                .finish()
        } else {
            f.debug_struct("PluginService")
                .field("state", &"<locked>")
                .finish()
        }
    }
}

impl<D: DriverDialect + 'static> PluginService<D> {
    pub fn new(
        props: Properties,
        original_url: String,
        family: DatabaseFamily,
        profile_dialect: Option<DatabaseDialect>,
    ) -> Result<Self, PluginError> {
        let host = props.get("host").unwrap_or("localhost");
        let host_url = host.to_string();

        // TODO: initialize ErrorHandler from configuration profile if present
        let session_state_service: Box<dyn Send + Sync + SessionStateService> =
            Box::new(SessionStateServiceImpl::new(props.clone()));

        // A profile-supplied dialect is treated as confirmed and overrides
        // detection. Otherwise resolve from props/cache/host pattern (no live
        // connection yet).
        let (dialect, is_confirmed, can_update) = match profile_dialect {
            Some(dialect) => (dialect, true, false),
            None => {
                let info = dialect_manager::get_dialect(&original_url, &props, family)?;
                (info.dialect, info.confirmed, info.can_update)
            }
        };

        let dialect_confirmed_flag = Arc::new(AtomicBool::new(is_confirmed));

        Ok(Self {
            state: Mutex::new(PipelineState {
                client_wrapper: None,
                props,
                current_host: None,
                hosts: Vec::new(),
                host_list_provider: None,
                initial_connection_host: None,
                routed_host: None,
                dialect,
                is_dialect_confirmed: is_confirmed,
                can_update_dialect: can_update,
                dispose_reason: None,
                in_flight_signal: None,
            }),
            original_url,
            host_url,
            dialect_confirmed_flag,
            family,
            session_state_service: tokio::sync::Mutex::new(session_state_service),
            _reset_session_state_on_close: None,
            _transfer_session_state_on_switch: None,
            monitoring_connect_fn: Mutex::new(None),
        })
    }

    /// Driver protocol string used for connection-provider URL acceptance checks.
    pub fn protocol(&self) -> &'static str {
        match self.family {
            DatabaseFamily::Postgres => "postgresql",
            DatabaseFamily::Mysql => "mysql",
        }
    }

    /// Get a clone of the shared dialect confirmation flag.
    pub fn dialect_confirmed_flag(&self) -> Arc<AtomicBool> {
        self.dialect_confirmed_flag.clone()
    }

    /// Store the monitoring connection factory for use during dialect upgrades.
    pub fn set_monitoring_connect_fn(
        &self,
        connect_fn: crate::host_list_provider::MonitoringConnectFn,
    ) {
        *self.monitoring_connect_fn.lock().unwrap() = Some(connect_fn);
    }

    // -- Connection state (short locks only) --

    /// Take the wrapper out of state so it can be moved through the execute
    /// plugin chain without holding the Mutex across `.await`.
    fn take_client_wrapper(&self) -> Option<D::Wrapper> {
        let result = self.state.lock().unwrap().client_wrapper.take();
        log::trace!(
            "PluginService::take_client_wrapper() → {}",
            if result.is_some() { "Some" } else { "None" }
        );
        result
    }

    /// Restore the wrapper previously removed by [`take_client_wrapper`].
    fn set_client_wrapper(&self, wrapper: D::Wrapper) {
        log::trace!("PluginService::set_client_wrapper() — restoring wrapper");
        self.state.lock().unwrap().client_wrapper = Some(wrapper);
    }

    /// Whether no connection has been registered yet, so the next open is the
    /// initial connection.
    ///
    /// Reads the current host rather than the wrapper slot: the slot is empty
    /// while a pipeline carries the wrapper, but the current host is registered
    /// with the first connection and stays set.
    fn has_no_registered_connection(&self) -> bool {
        self.state.lock().unwrap().current_host.is_none()
    }

    /// Check if a wrapper is present.
    pub fn has_client_wrapper(&self) -> bool {
        self.state.lock().unwrap().client_wrapper.is_some()
    }

    /// Run a closure with &mut D::Wrapper for sync-only paths (e.g. Drop).
    /// Takes the wrapper out, runs the closure, puts it back.
    /// Uses a drop guard so the wrapper is restored even if `f` panics.
    pub fn with_client_wrapper_mut<F, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut D::Wrapper) -> R,
    {
        let wrapper = self.take_client_wrapper()?;
        let mut guard = WrapperGuard {
            service: self,
            wrapper: Some(wrapper),
        };
        let result = f(guard.wrapper.as_mut().unwrap());
        // Explicitly restore before guard drops (guard.drop is a no-op if already taken).
        self.set_client_wrapper(guard.wrapper.take().unwrap());
        Some(result)
    }

    /// Run an async closure with owned D::Wrapper.
    /// Takes the wrapper out, passes ownership to the closure, puts it back.
    ///
    /// If a plugin called [`request_dispose`](Self::request_dispose) during the
    /// call, the wrapper is dropped rather than restored, which closes the
    /// underlying connection. A closure that returns no wrapper (the call was
    /// abandoned and its connection closed) leaves nothing to restore.
    ///
    /// If the caller drops this future before it completes (a timeout, `select!`,
    /// or an aborted task), the in-flight wrapper is abandoned and dropped, and
    /// [`CANCELLED_CALL_REASON`] is recorded so later calls report why the
    /// connection is gone.
    ///
    /// If the call panics, [`PANICKED_CALL_REASON`] is recorded, but the wrapper
    /// is not abandoned: unwinding drops it inside the call before the guard
    /// runs, so a pooled connection goes back to its pool.
    pub async fn with_client_wrapper_async<F, Fut, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(D::Wrapper) -> Fut,
        Fut: Future<Output = (Option<D::Wrapper>, R)>,
    {
        let wrapper = self.take_client_wrapper()?;
        self.state.lock().unwrap().in_flight_signal = wrapper.abandon_signal();
        let mut call = std::pin::pin!(f(wrapper));
        // Declared after `call` so that on cancellation it drops first, and the
        // abandon signal is set before the wrapper inside `call` is dropped. A
        // panic unwinds `call` first, so this ordering only holds for cancellation.
        let mut guard = CancelGuard {
            service: self,
            armed: true,
        };
        // The closure hands back whichever connection the call ended on. A plugin
        // that switched connections mid-call (e.g. failover) replaced the wrapper
        // in place, so this is the new connection and is the one to keep.
        let (wrapper, result) = call.as_mut().await;
        guard.disarm();
        let Some(wrapper) = wrapper else {
            log::debug!("PluginService::with_client_wrapper_async(): the call closed its wrapper");
            return Some(result);
        };
        if self.dispose_requested() {
            log::debug!("PluginService::with_client_wrapper_async() - disposing wrapper");
            drop(wrapper);
        } else {
            self.set_client_wrapper(wrapper);
        }
        Some(result)
    }

    /// Mark the current connection as unusable. The wrapper is dropped when the
    /// in-flight call unwinds, and `reason` is reported for every later call until
    /// a new connection is installed, which clears it.
    ///
    /// Idempotent: the first reason recorded is kept.
    pub fn request_dispose(&self, reason: impl Into<String>) {
        let mut state = self.state.lock().unwrap();
        if state.dispose_reason.is_none() {
            let reason = reason.into();
            log::debug!("PluginService::request_dispose() — {reason}");
            state.dispose_reason = Some(reason);
        }
    }

    /// Why the connection was disposed, if it was.
    pub fn dispose_reason(&self) -> Option<String> {
        self.state.lock().unwrap().dispose_reason.clone()
    }

    fn dispose_requested(&self) -> bool {
        self.state.lock().unwrap().dispose_reason.is_some()
    }

    // -- Connection properties --

    pub fn set_props(&self, props: Properties) {
        self.state.lock().unwrap().props = props;
    }

    // -- Connect pipelines (use free functions from plugin_manager) --

    /// Register the first connection for this service, notifying plugins with
    /// [`NodeChangeOptions::InitialConnection`].
    ///
    /// Used after the open pipeline, when no connection exists yet. A switch
    /// during a running pipeline goes through
    /// [`PluginServiceTrait::set_current_connection`] instead, which replaces the
    /// wrapper the pipeline is carrying.
    ///
    /// Async because the session-state service lives behind a `tokio` mutex.
    pub async fn set_initial_connection(
        &self,
        plugins: &[ConnectionPlugin],
        wrapper: D::Wrapper,
        host: HostSpec,
        skip: Option<PluginType>,
    ) -> EnumSet<NodeChangeOptions> {
        {
            let mut state = self.state.lock().unwrap();
            state.client_wrapper = Some(wrapper);
            state.current_host = Some(host);
            // The disposal verdict belongs to the connection that was disposed,
            // not to the one replacing it.
            state.dispose_reason = None;
        }
        // A brand-new session starts with nothing tracked.
        self.session_state_service.lock().await.reset();
        let changes: EnumSet<NodeChangeOptions> = NodeChangeOptions::InitialConnection.into();
        plugin_manager::notify_connection_changed(plugins, changes, skip);
        changes
    }

    /// Implementation of [`PluginServiceTrait::set_current_connection`]; kept as
    /// an inherent helper so it can borrow `&self` without the trait's generic `D`
    /// bounds getting in the way.
    async fn set_current_connection_impl(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        mut new_wrapper: D::Wrapper,
        new_host: HostSpec,
        skip: Option<PluginType>,
    ) -> ConnectionSwitchResult<D> {
        // The pipeline holds a connection, and current_host is set together with
        // it, so it is present here.
        let old_host = self
            .current_host()
            .expect("current_host is set whenever a connection is present");
        let changes = node_list_diff::compare_connection(true, &old_host, &new_host);

        if changes.is_empty() {
            return ConnectionSwitchResult {
                changes,
                old_connection: None,
            };
        }

        let _was_in_transaction = current
            .as_ref()
            .is_some_and(|w| w.transaction_state() == TransactionState::Active);

        // Transfer tracked session state onto the new connection *before* it is swapped
        // in: the service (not the old connection) is the source of truth, so the old
        // wrapper is not needed yet. `begin()` snapshots the state that
        // `apply_pristine_session_state` reads later, so `complete()` must follow on
        // every path once `begin()` succeeded. A failed transfer is logged, not fatal:
        // the switch itself has already been decided.
        let session_transfer_started = {
            let mut service = self.session_state_service.lock().await;
            match service.begin() {
                Ok(()) => {
                    if let Err(error) = service
                        .apply_current_session_state(&mut new_wrapper, None)
                        .await
                    {
                        log::warn!(
                            "[PluginService] applying session state to the new connection failed: {error}"
                        );
                    }
                    true
                }
                Err(error) => {
                    log::warn!("[PluginService] session state transfer failed to star: {error}");
                    false
                }
            }
        };

        // Swap the new connection into the pipeline and keep the old one here.
        new_wrapper.set_transaction_state(TransactionState::None);
        let new_signal = new_wrapper.abandon_signal();
        let old_wrapper = current.replace(new_wrapper);
        {
            let mut state = self.state.lock().unwrap();
            state.current_host = Some(new_host);
            // The in-flight call now carries the new connection, so cancelling it
            // must abandon this one.
            state.in_flight_signal = new_signal;
            // The disposal verdict belongs to the connection being swapped out,
            // not to the one replacing it.
            state.dispose_reason = None;
        }

        // TODO: if _was_in_transaction && ROLLBACK_ON_SWITCH, roll back the old
        //       connection (async) before disposing it.

        let opinions = plugin_manager::notify_connection_changed(plugins, changes, skip);

        // A wrapper is open until dropped, so the old connection is closed only
        // when the failed call already dropped it.
        let Some(mut old_wrapper) = old_wrapper else {
            if session_transfer_started {
                self.session_state_service.lock().await.complete();
            }
            return ConnectionSwitchResult {
                changes,
                old_connection: None,
            };
        };
        let old_is_closed = false;
        let old_connection = if should_dispose_old_connection(changes, old_is_closed, opinions) {
            // Reset the old connection to its pristine session state before it goes.
            if session_transfer_started {
                self.restore_pristine_before_close(&mut old_wrapper).await;
            }
            // Dropping the wrapper closes the underlying connection.
            drop(old_wrapper);
            None
        } else {
            // A Preserve vote: hand the old connection back so the caller
            // controls its lifetime.
            Some(old_wrapper)
        };

        if session_transfer_started {
            self.session_state_service.lock().await.complete();
        }

        ConnectionSwitchResult {
            changes,
            old_connection,
        }
    }

    /// Reset a connection that is about to be closed to its pristine session state.
    ///
    /// A connection in an `Unknown` transaction state could not be rolled back, so no
    /// settings are sent to it. Otherwise the restore is bounded by
    /// [`PRISTINE_RESTORE_TIMEOUT`], so a connection that stopped responding cannot
    /// hold up the switch. A pooled connection that is skipped or times out is
    /// abandoned, so it is not returned to the pool with its settings half restored.
    async fn restore_pristine_before_close(&self, old_wrapper: &mut D::Wrapper) {
        if old_wrapper.transaction_state() == TransactionState::Unknown {
            log::debug!(
                "[PluginService] not restoring pristine session state: the old connection's transaction state is unknown"
            );
            abandon(old_wrapper);
            return;
        }

        let outcome = {
            let service = self.session_state_service.lock().await;
            tokio::time::timeout(
                PRISTINE_RESTORE_TIMEOUT,
                service.apply_pristine_session_state(old_wrapper, None),
            )
            .await
        };
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log::warn!(
                "[PluginService] applying pristine session state to the old connection failed: {error}"
            ),
            Err(_) => {
                log::warn!(
                    "[PluginService] restoring pristine session state on the old connection timed out after {PRISTINE_RESTORE_TIMEOUT:?}"
                );
                abandon(old_wrapper);
            }
        }
    }

    // -- Host topology --

    /// Re-create the host list provider based on the current dialect and refresh.
    /// Called after dialect upgrades to swap from static → dynamic provider.
    pub async fn update_host_list_provider(
        &self,
        plugins: &[ConnectionPlugin],
        core_services: Arc<CoreServicesContainer>,
    ) -> Result<(), PluginError> {
        let (db_dialect, props) = {
            let state = self.state.lock().unwrap();
            (state.dialect, state.props.clone())
        };

        let connect_fn = self.monitoring_connect_fn.lock().unwrap().clone();
        let provider = crate::host_list_provider::create_host_list_provider(
            db_dialect,
            &props,
            self.dialect_confirmed_flag.clone(),
            connect_fn,
            core_services,
        )?;
        self.state.lock().unwrap().host_list_provider = Some(provider);
        self.refresh_host_list(plugins, &props).await
    }

    /// Confirm or upgrade the dialect by probing the live connection.
    ///
    /// Called after the first successful connection (Phase 2). Delegates to
    /// `dialect_manager::get_dialect_on_connect()`, then atomically stores the result
    /// and sets `is_dialect_confirmed = true`.
    ///
    /// If the dialect changed, re-creates the host list provider and refreshes.
    pub async fn update_dialect(
        &self,
        plugins: &[ConnectionPlugin],
        executor: &mut impl QueryExecutor,
        core_services: Arc<CoreServicesContainer>,
    ) -> Result<(), PluginError> {
        // 1. Read current state (short lock)
        let (current_dialect, can_update) = {
            let state = self.state.lock().unwrap();
            (state.dialect, state.can_update_dialect)
        };

        // 2. Phase 2: probe + cache (no lock held across await)
        let confirmed = dialect_manager::get_dialect_on_connect(
            current_dialect,
            can_update,
            &self.original_url,
            &self.host_url,
            executor,
        )
        .await?;

        // 3. Atomically update state (short lock)
        let dialect_changed = {
            let mut state = self.state.lock().unwrap();
            let changed = state.dialect != confirmed;
            state.dialect = confirmed;
            state.is_dialect_confirmed = true;
            state.can_update_dialect = false;
            changed
        };

        // 4. Update shared atomic flag
        self.dialect_confirmed_flag.store(true, Ordering::Release);

        // 5. If dialect changed, re-create provider and refresh (async, no lock)
        if dialect_changed {
            self.update_host_list_provider(plugins, core_services)
                .await?;
        }

        Ok(())
    }

    /// Refresh the host list from the current provider.
    pub async fn refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<(), PluginError> {
        // This and the unchanged-topology line below are per-call: a failover polls
        // here ten times a second, so at debug they bury everything else.
        log::trace!("[PluginService] refresh_host_list() called");
        let provider = self.state.lock().unwrap().host_list_provider.clone();
        let Some(provider) = provider else {
            log::debug!("[PluginService] refresh_host_list() - no provider set, skipping");
            return Ok(());
        };
        let updated_hosts = provider.refresh(props).await?;

        let current_hosts = self.state.lock().unwrap().hosts.clone();
        if updated_hosts == current_hosts {
            log::trace!(
                "[PluginService] refresh_host_list() - topology unchanged ({} hosts)",
                current_hosts.len()
            );
            return Ok(());
        }

        node_list_diff::update_host_availability(&updated_hosts);

        log::debug!(
            "[PluginService] refresh_host_list() - topology updated: {} -> {} hosts",
            current_hosts.len(),
            updated_hosts.len()
        );
        for h in &updated_hosts {
            log::debug!(
                "[PluginService] refresh_host_list() - host: {}:{} role={:?}",
                h.host,
                h.port,
                h.role
            );
        }

        if let Some(changes) =
            node_list_diff::compute_node_list_changes(&current_hosts, &updated_hosts)
        {
            self.state.lock().unwrap().hosts = updated_hosts;
            plugin_manager::notify_node_list_changed(plugins, changes);
        }

        log::debug!("[PluginService] refresh_host_list() done");
        Ok(())
    }

    /// Force-refresh the host list, bypassing any cached topology.
    pub async fn force_refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<bool, PluginError> {
        self.force_refresh_host_list_with_timeout(
            plugins,
            props,
            false,
            DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS,
        )
        .await
    }

    /// Force-refresh the host list with verification and timeout options.
    ///
    /// Returns `true` when the topology was refreshed, and `false` when no host list provider
    /// has been set or the topology was not refreshed in time.
    pub async fn force_refresh_host_list_with_timeout(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<bool, PluginError> {
        log::debug!("[PluginService] force_refresh_host_list() called");
        let provider = self.state.lock().unwrap().host_list_provider.clone();
        let Some(provider) = provider else {
            log::debug!("[PluginService] force_refresh_host_list() - no provider set, skipping");
            return Ok(false);
        };
        // Provider is a cloned Arc so the Mutex is not held across .await
        let Some(updated_hosts) = provider
            .force_refresh_with_timeout(props, verify_writer, timeout_ms)
            .await?
        else {
            log::debug!(
                "[PluginService] force_refresh_host_list() - topology not refreshed in time"
            );
            return Ok(false);
        };

        node_list_diff::update_host_availability(&updated_hosts);

        let current_hosts = self.state.lock().unwrap().hosts.clone();
        if let Some(changes) =
            node_list_diff::compute_node_list_changes(&current_hosts, &updated_hosts)
        {
            self.state.lock().unwrap().hosts = updated_hosts;
            plugin_manager::notify_node_list_changed(plugins, changes);
        }

        log::debug!("[PluginService] force_refresh_host_list() done");
        Ok(true)
    }
}

/// Drop guard that restores the wrapper to PluginService if it hasn't been
/// taken back yet (e.g. due to a panic in the closure).
struct WrapperGuard<'a, D: DriverDialect + 'static> {
    service: &'a PluginService<D>,
    wrapper: Option<D::Wrapper>,
}

impl<D: DriverDialect + 'static> Drop for WrapperGuard<'_, D> {
    fn drop(&mut self) {
        if let Some(wrapper) = self.wrapper.take() {
            self.service.set_client_wrapper(wrapper);
        }
    }
}

/// Dispose reason recorded when a caller cancels an in-flight call.
pub const CANCELLED_CALL_REASON: &str = "the previous call on this connection was cancelled before it completed; \
     the connection was closed. Open a new connection.";

/// Dispose reason recorded when an in-flight call panics.
pub const PANICKED_CALL_REASON: &str = "the previous call on this connection panicked before it completed; \
     the connection was released. Open a new connection.";

/// Armed while [`PluginService::with_client_wrapper_async`] has the wrapper out.
/// Dropped while still armed means the call never finished, so the wrapper it
/// owned is lost along with it.
///
/// On cancellation the guard drops before the wrapper, so it abandons the
/// connection first. On a panic the wrapper has already been dropped by the
/// time the guard runs, so the guard only records the reason.
// TODO: pass the chain a lease that puts the wrapper back into the service when
// dropped, so a cancelled call keeps its connection instead of closing it. This
// guard would then only cover wrappers the lease cannot restore. The lease could
// also abandon the connection on a panic, since it drops with the wrapper.
struct CancelGuard<'a, D: DriverDialect + 'static> {
    service: &'a PluginService<D>,
    armed: bool,
}

impl<D: DriverDialect + 'static> CancelGuard<'_, D> {
    /// The call completed and handed its wrapper back.
    fn disarm(&mut self) {
        self.armed = false;
        self.service.state.lock().unwrap().in_flight_signal = None;
    }
}

impl<D: DriverDialect + 'static> Drop for CancelGuard<'_, D> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let reason = if std::thread::panicking() {
            PANICKED_CALL_REASON
        } else {
            CANCELLED_CALL_REASON
        };
        // Never panic here: this can run while unwinding.
        let mut state = self
            .service
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // The call stopped mid-request, so the connection it carries must be
        // closed rather than returned to a pool or kept alive.
        if let Some(signal) = state.in_flight_signal.take() {
            signal.abandon();
        }
        // A connection switched in mid-call (e.g. by failover) replaces the wrapper
        // the call carries, so it is lost here too. Only a connection stored in the
        // service during the call survives, and recording a reason would then
        // dispose of it on the next call.
        if state.client_wrapper.is_none() && state.dispose_reason.is_none() {
            log::warn!("PluginService: {reason}");
            state.dispose_reason = Some(reason.to_string());
        }
    }
}

impl<D: DriverDialect + 'static> HostListProviderService for PluginService<D> {
    fn is_static_host_list_provider(&self) -> bool {
        // TODO: implement once StaticHostListProvider has concrete implementations.
        // Also remove related note in [`crate::plugins::read_write_splitting::seams::InitialConnectionHandler`]
        false
    }

    fn set_host_list_provider(&self, provider: Arc<dyn HostListProvider>) {
        self.state.lock().unwrap().host_list_provider = Some(provider);
    }

    fn initial_connection_host_spec(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().initial_connection_host.clone()
    }

    fn set_initial_connection_host_spec(&self, host_spec: HostSpec) {
        self.state.lock().unwrap().initial_connection_host = Some(host_spec);
    }

    fn current_host_spec(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().current_host.clone()
    }

    fn dialect(&self) -> DatabaseDialect {
        self.state.lock().unwrap().dialect
    }
}

impl<D: DriverDialect + 'static> PluginServiceTrait<D> for PluginService<D> {
    fn current_host(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().current_host.clone()
    }

    fn set_current_host(&self, host: HostSpec) {
        self.state.lock().unwrap().current_host = Some(host);
    }

    fn routed_host_spec(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().routed_host.clone()
    }

    fn set_routed_host_spec(&self, host_spec: Option<HostSpec>) {
        self.state.lock().unwrap().routed_host = host_spec;
    }

    async fn connect<P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        skip: Option<PluginType>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::debug!(
            "[PluginService] connect() - running open pipeline for {}:{}",
            host_spec.host,
            host_spec.port
        );
        let is_initial_connection = self.has_no_registered_connection();
        plugin_manager::run_open::<D, P>(plugins, host_spec, ctx, skip, is_initial_connection).await
    }

    async fn force_connect<P>(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        ctx: &PipelineContext<'_, D, P>,
        skip: Option<PluginType>,
    ) -> Result<D::Wrapper, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        log::debug!(
            "[PluginService] force_connect() - running force_open pipeline for {}:{}",
            host_spec.host,
            host_spec.port
        );
        let is_initial_connection = self.has_no_registered_connection();
        plugin_manager::run_force_open::<D, P>(plugins, host_spec, ctx, skip, is_initial_connection)
            .await
    }

    async fn refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<(), PluginError> {
        self.refresh_host_list(plugins, props).await
    }

    async fn force_refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<bool, PluginError> {
        self.force_refresh_host_list(plugins, props).await
    }

    async fn force_refresh_host_list_with_timeout(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<bool, PluginError> {
        self.force_refresh_host_list_with_timeout(plugins, props, verify_writer, timeout_ms)
            .await
    }

    async fn set_current_connection(
        &self,
        plugins: &[ConnectionPlugin],
        current: &mut Option<D::Wrapper>,
        new_wrapper: D::Wrapper,
        new_host: HostSpec,
        skip: Option<PluginType>,
    ) -> ConnectionSwitchResult<D> {
        self.set_current_connection_impl(plugins, current, new_wrapper, new_host, skip)
            .await
    }

    async fn with_session_state_service<R, F>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut dyn SessionStateService) -> R + Send,
        R: Send,
    {
        let mut service = self.session_state_service.lock().await;
        Some(f(&mut **service))
    }

    fn all_hosts(&self) -> Vec<HostSpec> {
        self.state.lock().unwrap().hosts.clone()
    }

    fn hosts(&self, core_services: &CoreServicesContainer) -> Vec<HostSpec> {
        let all_hosts = self.all_hosts();

        // The permissions cache is keyed by the initial connection URL. Without
        // an initial host spec there's nothing to look up, so return everything.
        let Some(initial_host) = self.initial_connection_host_spec() else {
            return all_hosts;
        };

        match core_services
            .storage_service
            .get_allowed_and_blocked_hosts(&initial_host.url(), false)
        {
            Some(permissions) => permissions.filter(&all_hosts),
            None => all_hosts,
        }
    }

    fn set_hosts(&self, hosts: Vec<HostSpec>) {
        self.state.lock().unwrap().hosts = hosts;
    }

    fn writer(&self) -> Option<HostSpec> {
        self.state
            .lock()
            .unwrap()
            .hosts
            .iter()
            .find(|h| h.role == HostRole::Writer)
            .cloned()
    }

    fn readers(&self) -> Vec<HostSpec> {
        self.state
            .lock()
            .unwrap()
            .hosts
            .iter()
            .filter(|h| h.role == HostRole::Reader)
            .cloned()
            .collect()
    }

    fn host_list_provider(&self) -> Option<Arc<dyn HostListProvider>> {
        self.state.lock().unwrap().host_list_provider.clone()
    }

    fn accepts_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        plugin_manager::accepts_strategy(plugins, role, strategy, ctx)
    }

    fn get_host_spec_by_strategy<P>(
        &self,
        plugins: &[ConnectionPlugin],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        let hosts = self.hosts(&ctx.core_services);
        plugin_manager::get_host_spec_by_strategy_from_hosts(plugins, &hosts, role, strategy, ctx)
    }

    fn get_host_spec_by_strategy_from_hosts<P>(
        &self,
        plugins: &[ConnectionPlugin],
        hosts: &[HostSpec],
        role: Option<&HostRole>,
        strategy: &str,
        ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, PluginError>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        plugin_manager::get_host_spec_by_strategy_from_hosts(plugins, hosts, role, strategy, ctx)
    }

    fn dialect(&self) -> DatabaseDialect {
        self.state.lock().unwrap().dialect
    }

    fn is_dialect_confirmed(&self) -> bool {
        self.state.lock().unwrap().is_dialect_confirmed
    }

    fn props(&self) -> Properties {
        self.state.lock().unwrap().props.clone()
    }

    fn original_url(&self) -> &str {
        &self.original_url
    }

    fn transaction_state(&self) -> TransactionState {
        self.state
            .lock()
            .unwrap()
            .client_wrapper
            .as_ref()
            .map(|w| w.transaction_state())
            .unwrap_or(TransactionState::None)
    }

    fn set_transaction_state(&self, state: TransactionState) {
        self.with_client_wrapper_mut(|w| w.set_transaction_state(state));
    }

    fn set_availability(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        availability: HostAvailability,
    ) {
        let hosts_to_change: Vec<HostSpec> = self
            .all_hosts()
            .into_iter()
            .filter(|host| {
                host_spec.host_id == host.host_id || host_spec.host.eq_ignore_ascii_case(&host.host)
            })
            .collect::<HashSet<HostSpec>>()
            .into_iter()
            .collect();

        if hosts_to_change.is_empty() {
            return;
        }

        let mut changes: HashMap<String, EnumSet<NodeChangeOptions>> = HashMap::new();
        for host in hosts_to_change {
            let current_availability: HostAvailability = host.availability();
            host.set_availability(availability);
            HOST_AVAILABILITY_CACHE.put(host.url(), availability, HOST_AVAILABILITY_CACHE_EXPIRE);
            if current_availability != availability {
                let host_changes: EnumSet<NodeChangeOptions> = match availability {
                    HostAvailability::Available => {
                        NodeChangeOptions::WentUp | NodeChangeOptions::NodeChanged
                    }
                    _ => NodeChangeOptions::WentDown | NodeChangeOptions::NodeChanged,
                };
                changes.insert(host.url(), host_changes);
            }
        }

        if !changes.is_empty() {
            plugin_manager::notify_node_list_changed(plugins, changes);
        }
    }

    fn classify_error(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory {
        crate::error_manager::classify(PluginServiceTrait::dialect(self), sql_state, error_code)
    }

    fn classify_plugin_error(&self, error: &PluginError) -> ErrorCategory {
        let info = error.error_info();
        match info.sql_state.as_deref() {
            Some(sql_state) => self.classify_error(sql_state, info.error_code),
            None => ErrorCategory::None,
        }
    }

    async fn get_host_role(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<HostRole, PluginError> {
        let dialect = self.state.lock().unwrap().dialect;
        dialect.host_role(executor).await
    }

    async fn identify_connection(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<HostSpec>, PluginError> {
        let dialect = self.state.lock().unwrap().dialect;
        let host_id_pair = dialect.host_id(executor).await?;
        let Some((instance_id, instance_name)) = host_id_pair else {
            return Ok(None);
        };

        let provider = self.state.lock().unwrap().host_list_provider.clone();
        let Some(provider) = provider else {
            return Ok(None);
        };

        let props = self.state.lock().unwrap().props.clone();

        // Refresh topology from provider (returns cached if valid).
        let mut topology = provider.refresh(&props).await?;
        if topology.is_empty() {
            topology = provider.force_refresh(&props).await?;
        }

        if topology.is_empty() {
            return Ok(None);
        }

        let matched = topology.into_iter().find(|h| {
            h.host_id == instance_id
                || (!instance_name.is_empty()
                    && (instance_name == h.host_id || instance_name == h.host))
        });
        Ok(matched)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_wrapper::{AbandonSignal, SessionValues};
    use crate::old_connection_suggested_action::OldConnectionSuggestedAction;
    use crate::tests::mock::MockWrapper;
    use crate::tests::plugin_env::{PluginEnv, host};
    use rstest::rstest;

    const OLD_HOST: &str = "instance-1.xyz.us-east-1.rds.amazonaws.com";
    const NEW_HOST: &str = "instance-2.xyz.us-east-1.rds.amazonaws.com";

    #[rstest]
    #[case(OldConnectionSuggestedAction::NoOpinion.into(), true)]
    #[case(OldConnectionSuggestedAction::Dispose.into(), true)]
    #[case(OldConnectionSuggestedAction::Preserve.into(), false)]
    #[case(
        OldConnectionSuggestedAction::NoOpinion
            | OldConnectionSuggestedAction::Preserve
            | OldConnectionSuggestedAction::Dispose,
        false
    )]
    fn dispose_decision_matches_opinions(
        #[case] opinions: EnumSet<OldConnectionSuggestedAction>,
        #[case] expect_dispose: bool,
    ) {
        let changes: EnumSet<NodeChangeOptions> = NodeChangeOptions::ConnectionObjectChanged
            | NodeChangeOptions::NodeChanged
            | NodeChangeOptions::Hostname;
        let old_is_closed = false;
        assert_eq!(
            should_dispose_old_connection(changes, old_is_closed, opinions),
            expect_dispose
        );
    }

    // An already-closed old connection is never disposed again.
    #[test]
    fn dispose_decision_skips_already_closed() {
        let changes: EnumSet<NodeChangeOptions> =
            NodeChangeOptions::ConnectionObjectChanged | NodeChangeOptions::NodeChanged;
        assert!(!should_dispose_old_connection(
            changes,
            true,
            OldConnectionSuggestedAction::Dispose.into()
        ));
    }

    /// A wrapper tagged with `marker`, so a test can tell which connection ended
    /// up where.
    fn tagged(marker: u8) -> MockWrapper {
        let mut wrapper = MockWrapper::new();
        wrapper.inner_mut().push(marker);
        wrapper
    }

    // A switch while a pipeline holds the connection replaces the carried wrapper,
    // is reported as a host change rather than an initial connection, and the
    // pipeline stores the new wrapper when it finishes.
    #[tokio::test]
    async fn switch_inside_a_pipeline_replaces_the_carried_wrapper() {
        let env = PluginEnv::new(OLD_HOST, [])
            .connected(OLD_HOST, HostRole::Writer, false)
            .await;
        let service = env.holder.expect_full();
        let holder = &env.holder;
        let plugins = &env.plugins;

        let (changes, parked_mid_call) = service
            .with_client_wrapper_async(|w| async move {
                let mut w = Some(w);
                let switch = holder
                    .set_current_connection(
                        plugins,
                        &mut w,
                        tagged(2),
                        host(NEW_HOST, HostRole::Writer),
                        None,
                    )
                    .await;
                (w, (switch.changes, service.has_client_wrapper()))
            })
            .await
            .expect("a connection is attached");

        assert!(
            !parked_mid_call,
            "nothing is stored in the service mid-call"
        );
        assert!(!changes.contains(NodeChangeOptions::InitialConnection));
        assert!(changes.contains(NodeChangeOptions::ConnectionObjectChanged));
        assert!(changes.contains(NodeChangeOptions::NodeChanged));
        assert_eq!(
            service.with_client_wrapper_mut(|w| w.inner_mut().clone()),
            Some(vec![2])
        );
        assert_eq!(
            service.current_host().map(|h| h.host),
            Some(NEW_HOST.into())
        );
    }

    // The switch resets the carried connection's transaction state, since the new
    // connection has no transaction open.
    #[tokio::test]
    async fn switch_clears_the_transaction_state_of_the_new_connection() {
        let env = PluginEnv::new(OLD_HOST, [])
            .connected(OLD_HOST, HostRole::Writer, false)
            .await;
        let mut carried = Some(MockWrapper::in_transaction());

        let _ = env
            .holder
            .set_current_connection(
                &env.plugins,
                &mut carried,
                MockWrapper::in_transaction(),
                host(NEW_HOST, HostRole::Writer),
                None,
            )
            .await;

        assert_eq!(
            carried.map(|w| w.transaction_state()),
            Some(TransactionState::None)
        );
    }

    /// How the connection being closed by a switch behaves during the pristine
    /// restore.
    #[derive(Debug, Clone, Copy)]
    enum OldConnection {
        Responsive,
        Unresponsive,
        TransactionUnknown,
    }

    // The connection a switch closes is reset to its pristine session state, unless
    // its transaction state is unknown. The restore is bounded, so an unresponsive
    // connection cannot hold up the switch. A pooled connection that is skipped or
    // times out is abandoned instead of returned to its pool.
    #[rstest]
    #[case::responsive(OldConnection::Responsive, 1, false)]
    #[case::unresponsive(OldConnection::Unresponsive, 1, true)]
    #[case::transaction_unknown(OldConnection::TransactionUnknown, 0, true)]
    #[tokio::test(start_paused = true)]
    async fn closing_switch_restores_pristine_state_within_bounds(
        #[case] old: OldConnection,
        #[case] expected_restores: usize,
        #[case] expect_abandoned: bool,
    ) {
        let env = PluginEnv::new(OLD_HOST, [])
            .connected(OLD_HOST, HostRole::Writer, false)
            .await;
        env.holder
            .with_session_state_service(|service| {
                service.set_session_values(SessionValues {
                    read_only: Some(true),
                    ..SessionValues::default()
                })
            })
            .await;

        // The first switch records the new connection's local value as pristine, so
        // closing that connection in the second switch has a value to restore.
        let signal = AbandonSignal::new();
        let first = MockWrapper::with_abandon_signal(signal.clone()).with_read_only(false);
        let read_only_calls = first.read_only_calls();
        let mut carried = Some(MockWrapper::new());
        let _ = env
            .holder
            .set_current_connection(
                &env.plugins,
                &mut carried,
                first,
                host(NEW_HOST, HostRole::Writer),
                None,
            )
            .await;
        // The transfer onto the first connection also calls `set_read_only`; only
        // the calls made while closing it count as restores.
        let calls_before_close = read_only_calls.load(Ordering::SeqCst);
        let first = carried.as_mut().expect("the first connection is current");
        match old {
            OldConnection::Responsive => {}
            OldConnection::Unresponsive => first.hang_read_only(),
            OldConnection::TransactionUnknown => {
                first.set_transaction_state(TransactionState::Unknown)
            }
        }

        let switch = tokio::time::timeout(
            PRISTINE_RESTORE_TIMEOUT * 2,
            env.holder.set_current_connection(
                &env.plugins,
                &mut carried,
                MockWrapper::new(),
                host(OLD_HOST, HostRole::Writer),
                None,
            ),
        )
        .await
        .expect("restoring the old connection must not hold up the switch");

        assert!(
            switch.old_connection.is_none(),
            "the old connection is closed"
        );
        assert_eq!(
            read_only_calls.load(Ordering::SeqCst) - calls_before_close,
            expected_restores
        );
        assert_eq!(signal.is_abandoned(), expect_abandoned);
    }

    // A call that already closed its connection carries no wrapper; the switch
    // still installs the new connection and moves the current host.
    #[tokio::test]
    async fn switch_without_a_carried_wrapper_installs_the_new_connection() {
        let env = PluginEnv::new(OLD_HOST, [])
            .connected(OLD_HOST, HostRole::Writer, false)
            .await;
        let service = env.holder.expect_full();
        let mut carried: Option<MockWrapper> = None;

        let switch = env
            .holder
            .set_current_connection(
                &env.plugins,
                &mut carried,
                tagged(2),
                host(NEW_HOST, HostRole::Writer),
                None,
            )
            .await;

        assert!(
            switch
                .changes
                .contains(NodeChangeOptions::ConnectionObjectChanged)
        );
        assert!(switch.old_connection.is_none());
        assert_eq!(carried.map(|mut w| w.inner_mut().clone()), Some(vec![2]));
        assert_eq!(
            service.current_host().map(|h| h.host),
            Some(NEW_HOST.into())
        );
    }

    // A reconnect made while a pipeline carries the wrapper is not an initial
    // connection, even though the wrapper slot is empty for the duration.
    #[tokio::test]
    async fn reconnect_during_a_pipeline_is_not_initial() {
        let env = PluginEnv::new(OLD_HOST, []);
        let service = env.holder.expect_full();
        assert!(service.has_no_registered_connection());

        env.holder
            .set_initial_connection(
                &env.plugins,
                tagged(1),
                host(OLD_HOST, HostRole::Writer),
                None,
            )
            .await;
        let mid_call = service
            .with_client_wrapper_async(|w| async move {
                (Some(w), service.has_no_registered_connection())
            })
            .await
            .expect("a connection is attached");

        assert!(!mid_call);
        assert!(!service.has_no_registered_connection());
    }

    // The initial connection is stored in the service and reported as such.
    #[tokio::test]
    async fn initial_connection_is_stored_and_reported() {
        let env = PluginEnv::new(OLD_HOST, []);
        let service = env.holder.expect_full();

        let changes = env
            .holder
            .set_initial_connection(
                &env.plugins,
                tagged(1),
                host(OLD_HOST, HostRole::Writer),
                None,
            )
            .await;

        assert_eq!(changes, EnumSet::only(NodeChangeOptions::InitialConnection));
        assert_eq!(
            service.with_client_wrapper_mut(|w| w.inner_mut().clone()),
            Some(vec![1])
        );
        assert_eq!(
            service.current_host().map(|h| h.host),
            Some(OLD_HOST.into())
        );
    }

    // Without ConnectionObjectChanged there is nothing to dispose.
    #[test]
    fn dispose_decision_requires_connection_object_changed() {
        let changes: EnumSet<NodeChangeOptions> = NodeChangeOptions::WentDown.into();
        assert!(!should_dispose_old_connection(
            changes,
            false,
            OldConnectionSuggestedAction::Dispose.into()
        ));
    }
}

/// Compile-time assertions that the async switch path stays `Send`, so it can be awaited
/// from `#[async_trait]` plugin methods and spawned onto a multi-threaded runtime. These
/// have no runtime behavior; a regression is a compile error.
#[cfg(test)]
mod send_assertions {
    use super::*;
    use crate::tests::mock::ScriptedDialect;

    fn assert_send<T: Send>(_: &T) {}

    #[allow(dead_code)]
    fn set_current_connection_future_is_send(
        service: &PluginService<ScriptedDialect>,
        plugins: &[ConnectionPlugin],
        current: &mut Option<<ScriptedDialect as DriverDialect>::Wrapper>,
        new_wrapper: <ScriptedDialect as DriverDialect>::Wrapper,
        host: HostSpec,
    ) {
        let future = service.set_current_connection_impl(plugins, current, new_wrapper, host, None);
        assert_send(&future);
    }

    #[allow(dead_code)]
    fn set_initial_connection_future_is_send(
        service: &PluginService<ScriptedDialect>,
        plugins: &[ConnectionPlugin],
        wrapper: <ScriptedDialect as DriverDialect>::Wrapper,
        host: HostSpec,
    ) {
        let future = service.set_initial_connection(plugins, wrapper, host, None);
        assert_send(&future);
    }
}
