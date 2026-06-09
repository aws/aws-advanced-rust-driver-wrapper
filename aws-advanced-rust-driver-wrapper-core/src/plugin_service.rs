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

use crate::client_wrapper::{ClientWrapper, TransactionState};
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::host_list_provider::HostListProvider;
use crate::host_list_provider::HostListProviderService;
use crate::plugins::PluginError;
use crate::plugin_service_trait::PluginServiceTrait;
use crate::properties::Properties;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// Inner mutable state, behind Mutex in the pipeline.
pub struct PipelineState<D: DriverDialect> {
    pub(crate) client_wrapper: Option<D::Wrapper>,
    pub(crate) props: Properties,
    pub(crate) current_host: Option<HostSpec>,
    pub(crate) hosts: Vec<HostSpec>,
    pub(crate) host_list_provider: Option<Box<dyn HostListProvider>>,
    pub(crate) initial_connection_host: Option<HostSpec>,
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
///
/// Holds an `Arc<ConnectionPluginManager>` to allow plugins to initiate
/// new connections (e.g. during failover) by calling `connect()` or
/// `force_connect()`. This is a one-way reference (no cycle) since
/// `ConnectionPluginManager` does not hold a reference back to `PluginService`.
pub struct PluginService<D: DriverDialect + std::fmt::Debug + 'static> {
    state: Mutex<PipelineState<D>>,
    dialect: DatabaseDialect,
    original_url: String,
    plugin_manager: Mutex<Option<Arc<crate::plugin_manager::ConnectionPluginManager<D>>>>,
}

impl<D: DriverDialect + std::fmt::Debug + 'static> std::fmt::Debug for PluginService<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Ok(state) = self.state.try_lock() {
            f.debug_struct("PluginService")
                .field("state", &*state)
                .field("dialect", &self.dialect)
                .field("has_plugin_manager", &self.plugin_manager.lock().unwrap().is_some())
                .finish()
        } else {
            f.debug_struct("PluginService")
                .field("state", &"<locked>")
                .field("dialect", &self.dialect)
                .finish()
        }
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static> PluginService<D> {
    pub fn new(props: Properties, original_url: String) -> Self {
        // Guess the initial dialect from the connection URL.
        let host = props.get("host").unwrap_or("localhost");
        // TODO: detect is_postgres from the driver protocol/connection string
        let (dialect, _can_upgrade) = DatabaseDialect::guess_from_host(host, true);

        // TODO: initialize ExceptionManager (classifies errors via dialect: network, login, read-only)
        // TODO: initialize ExceptionHandler from configuration profile if present
        // TODO: initialize SessionStateService (tracks autoCommit, readOnly, isolation, schema, etc.
        //       for transfer-on-switch and reset-on-close)

        Self {
            state: Mutex::new(PipelineState {
                client_wrapper: None,
                props,
                current_host: None,
                hosts: Vec::new(),
                host_list_provider: None,
                initial_connection_host: None,
            }),
            dialect,
            original_url,
            plugin_manager: Mutex::new(None),
        }
    }

    /// Set the plugin manager reference. Called by `FullServiceContainer` after
    /// both `PluginService` and `ConnectionPluginManager` are constructed.
    pub fn set_plugin_manager(&self, pm: Arc<crate::plugin_manager::ConnectionPluginManager<D>>) {
        *self.plugin_manager.lock().unwrap() = Some(pm);
    }

    /// Get a clone of the Arc<ConnectionPluginManager> for use in connect/force_connect.
    fn get_plugin_manager(&self) -> Option<Arc<crate::plugin_manager::ConnectionPluginManager<D>>> {
        self.plugin_manager.lock().unwrap().clone()
    }


    // -- Connection state (short locks only) --

    /// Take the wrapper out of state. Used by execute to avoid holding 
    /// the Mutex lock across the async plugin chain.
    pub fn take_client_wrapper(&self) -> Option<D::Wrapper> {
        let result = self.state.lock().unwrap().client_wrapper.take();
        log::trace!("PluginService::take_client_wrapper() → {}", if result.is_some() { "Some" } else { "None" });
        result
    }

    /// Put the wrapper back after execute completes.
    pub fn set_client_wrapper(&self, wrapper: D::Wrapper) {
        log::trace!("PluginService::set_client_wrapper() — restoring wrapper");
        self.state.lock().unwrap().client_wrapper = Some(wrapper);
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
        let mut guard = WrapperGuard { service: self, wrapper: Some(wrapper) };
        let result = f(guard.wrapper.as_mut().unwrap());
        // Explicitly restore before guard drops (guard.drop is a no-op if already taken).
        self.set_client_wrapper(guard.wrapper.take().unwrap());
        Some(result)
    }

    /// Run an async closure with owned D::Wrapper.
    /// Takes the wrapper out, passes ownership to the closure, puts it back.
    pub async fn with_client_wrapper_async<F, Fut, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(D::Wrapper) -> Fut,
        Fut: Future<Output = (D::Wrapper, R)>,
    {
        let wrapper = self.take_client_wrapper()?;
        let (wrapper, result) = f(wrapper).await;
        self.set_client_wrapper(wrapper);
        Some(result)
    }

    // -- Connection properties --

    pub fn set_props(&self, props: Properties) {
        self.state.lock().unwrap().props = props;
    }

    // -- Connect pipelines (delegates to plugin manager) --

    /// Establish a new connection to the given host through the full plugin chain.
    /// Mirrors Java's `PluginServiceImpl.connect(hostSpec, props)`.
    ///
    /// This runs the open pipeline on the plugin manager, allowing all plugins
    /// (IAM, secrets manager, failover, etc.) to participate in connection creation.
    pub async fn connect(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Result<D::Wrapper, PluginError> {
        let pm = self.get_plugin_manager()
            .ok_or_else(|| -> PluginError { "plugin manager not set on PluginService".into() })?;
        log::debug!(
            "[PluginService] connect() - delegating to plugin manager for {}:{}",
            host_spec.host, host_spec.port
        );
        pm.open(host_spec, props).await
    }

    /// Establish a new connection bypassing custom connection providers.
    /// Mirrors Java's `PluginServiceImpl.forceConnect(hostSpec, props)`.
    ///
    /// Uses only the default connection provider, ignoring any user-configured
    /// custom providers. Used internally by failover handlers to ensure reliable
    /// reconnection even if a custom provider is misconfigured.
    ///
    /// TODO: Once connection providers are implemented, differentiate from `connect()`
    /// by passing a flag to the open pipeline so DefaultConnectionPlugin uses only
    /// the default provider.
    pub async fn force_connect(
        &self,
        host_spec: &HostSpec,
        props: &Properties,
    ) -> Result<D::Wrapper, PluginError> {
        let pm = self.get_plugin_manager()
            .ok_or_else(|| -> PluginError { "plugin manager not set on PluginService".into() })?;
        log::debug!(
            "[PluginService] force_connect() - delegating to plugin manager for {}:{}",
            host_spec.host, host_spec.port
        );
        // TODO: pass force-connect flag to distinguish from regular connect
        pm.open(host_spec, props).await
    }

    // -- Host topology --

    /// Create and set the host list provider.
    /// The provider is generic over D and creates its own connection to query topology.
    /// Does NOT refresh — call `refresh_host_list()` separately.
    pub fn init_host_list_provider(&self, driver_dialect: Arc<D>) {
        let props = self.state.lock().unwrap().props.clone();
        let cluster_id = props
            .get("clusterInstanceHostPattern")
            .map(|s| s.to_string())
            .unwrap_or_else(|| "1".to_string());

        let topology_query = self.dialect.topology_query()
            .unwrap_or_default()
            .to_string();

        let provider = crate::host_list_provider::RdsHostListProvider::new(
            driver_dialect,
            topology_query,
            props,
            cluster_id,
            Vec::new(),
        );
        self.state.lock().unwrap().host_list_provider = Some(Box::new(provider));
    }


    /// Create and set the host list provider, then do an initial refresh.
    /// Mirrors Java's `updateHostListProvider()` + `refreshHostList()`.
    pub async fn update_host_list_provider(&self, driver_dialect: Arc<D>) -> Result<(), PluginError> {
        self.init_host_list_provider(driver_dialect);
        self.refresh_host_list().await
    }

    /// Refresh the host list from the current provider.
    /// Only updates if the topology changed. Mirrors Java's `refreshHostList()`:
    /// 1. provider.refresh()
    /// 2. Compare with current hosts — skip if unchanged
    /// 3. Update host availability from cache
    /// 4. Compute diff and notify plugins of node list changes
    pub async fn refresh_host_list(&self) -> Result<(), PluginError> {
        log::debug!("[PluginService] refresh_host_list() called");
        let provider = self.state.lock().unwrap().host_list_provider.take();
        let Some(provider) = provider else {
            log::debug!("[PluginService] refresh_host_list() - no provider set, skipping");
            return Ok(());
        };
        // Provider is taken out so the Mutex is not held across .await
        let result = provider.refresh().await;
        // Always restore provider before inspecting the result
        {
            let mut state = self.state.lock().unwrap();
            state.host_list_provider = Some(provider);
        }
        let updated_hosts = result?;

        let current_hosts = self.state.lock().unwrap().hosts.clone();
        if updated_hosts == current_hosts {
            log::debug!("[PluginService] refresh_host_list() - topology unchanged ({} hosts)", current_hosts.len());
            return Ok(());
        }

        // TODO: updateHostAvailability — apply cached availability status to new hosts
        // TODO: setNodeList — compute diff (NODE_ADDED, NODE_DELETED, PROMOTED_TO_WRITER,
        //       PROMOTED_TO_READER, WENT_UP, WENT_DOWN) and call
        //       pluginManager.notifyNodeListChanged(changes)

        log::debug!("[PluginService] refresh_host_list() - topology updated: {} -> {} hosts", current_hosts.len(), updated_hosts.len());
        for h in &updated_hosts {
            log::debug!("[PluginService] refresh_host_list() - host: {}:{} role={:?}", h.host, h.port, h.role);
        }
        self.state.lock().unwrap().hosts = updated_hosts;
        log::debug!("[PluginService] refresh_host_list() done");
        Ok(())
    }

    /// Get the current transaction state from the wrapper.
    pub fn transaction_state(&self) -> TransactionState {
        self.state
            .lock()
            .unwrap()
            .client_wrapper
            .as_ref()
            .map(|w| w.transaction_state())
            .unwrap_or(TransactionState::None)
    }
}

/// Drop guard that restores the wrapper to PluginService if it hasn't been
/// taken back yet (e.g. due to a panic in the closure).
struct WrapperGuard<'a, D: DriverDialect + std::fmt::Debug + 'static> {
    service: &'a PluginService<D>,
    wrapper: Option<D::Wrapper>,
}

impl<D: DriverDialect + std::fmt::Debug + 'static> Drop for WrapperGuard<'_, D> {
    fn drop(&mut self) {
        if let Some(wrapper) = self.wrapper.take() {
            self.service.set_client_wrapper(wrapper);
        }
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static> HostListProviderService for PluginService<D> {
    fn is_static_host_list_provider(&self) -> bool {
        // TODO: implement once StaticHostListProvider has concrete implementations
        false
    }

    fn set_host_list_provider(&self, provider: Box<dyn HostListProvider>) {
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
        self.dialect
    }
}

impl<D: DriverDialect + std::fmt::Debug + 'static> PluginServiceTrait for PluginService<D> {
    fn current_host(&self) -> Option<HostSpec> {
        self.state.lock().unwrap().current_host.clone()
    }

    fn set_current_host(&self, host: HostSpec) {
        self.state.lock().unwrap().current_host = Some(host);
    }

    fn hosts(&self) -> Vec<HostSpec> {
        self.state.lock().unwrap().hosts.clone()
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

    fn dialect(&self) -> DatabaseDialect {
        self.dialect
    }

    fn props(&self) -> Properties {
        self.state.lock().unwrap().props.clone()
    }

    fn original_url(&self) -> &str {
        &self.original_url
    }

    fn is_in_transaction(&self) -> bool {
        self.transaction_state() == TransactionState::Active
    }
}
