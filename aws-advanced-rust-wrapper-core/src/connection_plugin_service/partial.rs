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

//! PartialPluginService — a stripped-down PluginService for use by monitors.
//!
//! Monitors (e.g. ClusterTopologyMonitor, NodeMonitoringWorker) need access to
//! topology, host availability, dialect, and error classification. However, they
//! should NOT access the user's connection or session state.
//!
//! Supported: host list management, availability tracking, error classification,
//! dialect access, properties, original URL.
//!
//! Unsupported operations return an error, or the answer that is true for a
//! connection with no session: no transaction, and no host selection by strategy.

use crate::client_wrapper::TransactionState;
use crate::connection_plugin_service::traits::PluginServiceTrait;
use crate::connection_props::ConnectionStringParser;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::errors::error_handler::ErrorCategory;
use crate::host_availability_cache::{
    CACHE as HOST_AVAILABILITY_CACHE, DEFAULT_EXPIRE as HOST_AVAILABILITY_CACHE_EXPIRE,
};
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::HostListProviderService;
use crate::host_list_provider::traits::HostListProvider;
use crate::node_change_options::NodeChangeOptions;
use crate::node_list_diff;
use crate::pipeline_context::PipelineContext;
use crate::plugin_manager;
use crate::plugins::connection_plugin::PluginType;
use crate::properties::Properties;
use crate::states::session_state_service::SessionStateService;
use crate::{ConnectionPlugin, HostAvailability};
use enumset::EnumSet;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

const DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS: u64 = 5000;

/// Inner mutable state for PartialPluginService.
struct PartialState {
    props: Properties,
    current_host: Option<HostSpec>,
    hosts: Vec<HostSpec>,
    host_list_provider: Option<Arc<dyn HostListProvider>>,
    initial_connection_host: Option<HostSpec>,
    routed_host: Option<HostSpec>,
}

/// A stripped-down PluginService for use by monitors.
///
/// Implements `PluginServiceTrait` and [`HostListProviderService`] with
/// the subset of operations monitors need. A connection-dependent operation
/// reports that it is unsupported instead of acting on a connection the
/// monitor does not own.
pub struct PartialPluginService {
    state: Mutex<PartialState>,
    dialect: DatabaseDialect,
    original_url: String,
}

impl std::fmt::Debug for PartialPluginService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Ok(state) = self.state.try_lock() {
            f.debug_struct("PartialPluginService")
                .field("current_host", &state.current_host)
                .field("host_count", &state.hosts.len())
                .field("dialect", &self.dialect)
                .finish()
        } else {
            f.debug_struct("PartialPluginService")
                .field("state", &"<locked>")
                .field("dialect", &self.dialect)
                .finish()
        }
    }
}

impl PartialPluginService {
    /// Create a new PartialPluginService with the given properties and dialect.
    pub fn new(props: Properties, original_url: String, dialect: DatabaseDialect) -> Self {
        Self {
            state: Mutex::new(PartialState {
                props,
                current_host: None,
                hosts: Vec::new(),
                host_list_provider: None,
                initial_connection_host: None,
                routed_host: None,
            }),
            dialect,
            original_url,
        }
    }

    /// Force-refresh the host list, bypassing any cached topology.
    ///
    /// Uses the default topology query timeout (5000ms).
    pub(crate) async fn force_refresh_host_list(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
    ) -> Result<bool, Error> {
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
    pub(crate) async fn force_refresh_host_list_with_timeout(
        &self,
        plugins: &[ConnectionPlugin],
        props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<bool, Error> {
        log::debug!("[PartialPluginService] force_refresh_host_list() called");
        let provider = self.state.lock().unwrap().host_list_provider.clone();
        let Some(provider) = provider else {
            log::debug!(
                "[PartialPluginService] force_refresh_host_list() - no provider set, skipping"
            );
            return Ok(false);
        };

        let result = provider
            .force_refresh_with_timeout(props, verify_writer, timeout_ms)
            .await;

        match result {
            Ok(None) => {
                log::debug!(
                    "[PartialPluginService] force_refresh_host_list() - topology not refreshed in time"
                );
                Ok(false)
            }
            Ok(Some(updated_hosts)) => {
                node_list_diff::update_host_availability(&updated_hosts);

                let current_hosts = self.state.lock().unwrap().hosts.clone();
                let changes =
                    node_list_diff::compute_node_list_changes(&current_hosts, &updated_hosts);
                if let Some(changes) = changes {
                    self.state.lock().unwrap().hosts = updated_hosts;
                    plugin_manager::notify_node_list_changed(plugins, changes);
                }
                Ok(true)
            }
            Err(e) => {
                log::debug!(
                    "[PartialPluginService] force_refresh_host_list() - failed: {}",
                    e
                );
                Err(e)
            }
        }
    }
}

// ─── HostListProviderService ─────────────────────────────────────────────────

impl HostListProviderService for PartialPluginService {
    fn is_static_host_list_provider(&self) -> bool {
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
        self.dialect
    }
}

// ─── PluginServiceTrait ──────────────────────────────────────────────────────

impl<D: DriverDialect + 'static> PluginServiceTrait<D> for PartialPluginService {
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
        _plugins: &[ConnectionPlugin],
        _host_spec: &HostSpec,
        _ctx: &PipelineContext<'_, D, P>,
        _skip: Option<PluginType>,
    ) -> Result<D::Wrapper, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // Monitors must bypass custom connection providers; use force_connect.
        Err(Error::configuration(
            "PartialPluginService: connect() is not supported for monitors; use force_connect()",
        ))
    }

    async fn set_current_connection(
        &self,
        _plugins: &[ConnectionPlugin],
        _current: &mut Option<D::Wrapper>,
        _new_wrapper: D::Wrapper,
        _new_host: HostSpec,
        _skip: Option<PluginType>,
    ) -> crate::connection_plugin_service::full::ConnectionSwitchResult<D>
    where
        D: DriverDialect + 'static,
    {
        panic!("PartialPluginService: set_current_connection() is not supported for monitors");
    }

    /// Monitor connections track no session state. Unlike the other unsupported methods
    /// this is a no-op rather than a panic: the execute pipeline calls it for every
    /// statement, and a monitor connection must not fail because of it.
    async fn with_session_state_service<R, F>(&self, _f: F) -> Option<R>
    where
        F: FnOnce(&mut dyn SessionStateService) -> R + Send,
        R: Send,
    {
        None
    }

    async fn refresh_host_list(
        &self,
        _plugins: &[ConnectionPlugin],
        _props: &Properties,
    ) -> Result<(), Error> {
        Err(Error::configuration(
            "PartialPluginService: refresh_host_list() is not supported for monitors; use \
             force_refresh_host_list()",
        ))
    }

    fn all_hosts(&self) -> Vec<HostSpec> {
        self.state.lock().unwrap().hosts.clone()
    }

    fn hosts(&self, core_services: &CoreServicesContainer) -> Vec<HostSpec> {
        let (all_hosts, initial_host) = {
            let state = self.state.lock().unwrap();
            (state.hosts.clone(), state.initial_connection_host.clone())
        };

        let Some(initial_host) = initial_host else {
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
        _plugins: &[ConnectionPlugin],
        _role: Option<&HostRole>,
        _strategy: &str,
        _ctx: &PipelineContext<'_, D, P>,
    ) -> bool
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        // A monitor selects no host by strategy, so it accepts none.
        false
    }

    fn get_host_spec_by_strategy_from_hosts<P>(
        &self,
        _plugins: &[ConnectionPlugin],
        _hosts: &[HostSpec],
        _role: Option<&HostRole>,
        _strategy: &str,
        _ctx: &PipelineContext<'_, D, P>,
    ) -> Result<HostSpec, Error>
    where
        D: DriverDialect + 'static,
        P: ConnectionStringParser + 'static,
    {
        Err(Error::HostSelection(
            "PartialPluginService: get_host_spec_by_strategy() is not supported for monitors"
                .to_string(),
        ))
    }

    fn set_availability(
        &self,
        plugins: &[ConnectionPlugin],
        host_spec: &HostSpec,
        availability: HostAvailability,
    ) {
        let hosts_to_change: Vec<HostSpec> = self
            .state
            .lock()
            .unwrap()
            .hosts
            .iter()
            .filter(|host| {
                host_spec.host_id == host.host_id || host_spec.host.eq_ignore_ascii_case(&host.host)
            })
            .cloned()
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

    fn dialect(&self) -> DatabaseDialect {
        self.dialect
    }

    fn is_dialect_confirmed(&self) -> bool {
        // Monitors receive the dialect from the parent container after confirmation.
        // It's always considered confirmed in this context.
        true
    }

    fn props(&self) -> Properties {
        self.state.lock().unwrap().props.clone()
    }

    fn original_url(&self) -> &str {
        &self.original_url
    }

    fn transaction_state(&self) -> TransactionState {
        // A monitor connection runs no application transaction. This is the same
        // answer the full service gives when no connection is attached.
        TransactionState::None
    }

    fn set_transaction_state(&self, _state: TransactionState) {}

    fn classify_error(&self, sql_state: &str, error_code: Option<u32>) -> ErrorCategory {
        crate::error_manager::classify(self.dialect, sql_state, error_code)
    }

    fn classify_wrapper_error(&self, error: &Error) -> ErrorCategory {
        let info = error.error_info();
        match info.sql_state.as_deref() {
            Some(sql_state) => {
                crate::error_manager::classify(self.dialect, sql_state, info.error_code)
            }
            None => ErrorCategory::None,
        }
    }

    async fn get_host_role(&self, executor: &mut dyn QueryExecutor) -> Result<HostRole, Error> {
        self.dialect.host_role(executor).await
    }

    async fn identify_connection(
        &self,
        executor: &mut dyn QueryExecutor,
    ) -> Result<Option<HostSpec>, Error> {
        let host_id_pair = self.dialect.host_id(executor).await?;
        let Some((instance_id, instance_name)) = host_id_pair else {
            return Err(Error::configuration(
                "identify_connection: dialect returned no host ID",
            ));
        };

        let provider = self.state.lock().unwrap().host_list_provider.clone();
        let Some(provider) = provider else {
            return Ok(None);
        };

        let props = self.state.lock().unwrap().props.clone();

        // First attempt: use refresh (returns cached if valid).
        let topology = provider.refresh(&props).await?;
        let mut is_forced_refresh = false;

        let topology = if topology.is_empty() {
            is_forced_refresh = true;
            provider.force_refresh(&props).await?
        } else {
            topology
        };

        if topology.is_empty() {
            return Ok(None);
        }

        let find_host = |hosts: &[HostSpec]| -> Option<HostSpec> {
            hosts
                .iter()
                .find(|h| {
                    h.host_id == instance_id
                        || (!instance_name.is_empty()
                            && (instance_name == h.host_id || instance_name == h.host))
                })
                .cloned()
        };

        if let Some(found) = find_host(&topology) {
            return Ok(Some(found));
        }

        // Retry with force refresh if we haven't already.
        if !is_forced_refresh {
            let topology = provider.force_refresh(&props).await?;
            if topology.is_empty() {
                return Ok(None);
            }
            return Ok(find_host(&topology));
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_plugin_service::PluginServiceHolder;
    use crate::connection_provider::ConnectionProviderManager;
    use crate::tests::mock::{MockDialect, MockParser};
    use crate::tests::plugin_env::host;

    const MONITOR_URL: &str = "mock://partial-monitor-host:5432";

    fn holder() -> PluginServiceHolder<MockDialect> {
        PluginServiceHolder::Partial(PartialPluginService::new(
            Properties::new(),
            MONITOR_URL.to_string(),
            DatabaseDialect::from_code("aurora_pg").unwrap(),
        ))
    }

    #[tokio::test]
    async fn connect_reports_unsupported() {
        let holder = holder();
        let dialect = MockDialect;
        let providers = ConnectionProviderManager::new();
        let ctx = PipelineContext::new(
            Properties::new(),
            &dialect,
            &MockParser,
            &holder,
            Arc::new(crate::CoreServicesContainer::new()),
            &providers,
            #[cfg(feature = "iam")]
            None,
        );

        let result = holder
            .connect(
                &[],
                &host("partial-monitor-host", HostRole::Writer),
                &ctx,
                None,
            )
            .await;

        match result {
            Err(Error::Configuration(msg)) => assert!(
                msg.contains("force_connect"),
                "the error should name the supported alternative: {msg}"
            ),
            other => panic!("expected a configuration error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn host_selection_by_strategy_reports_unsupported() {
        let holder = holder();
        let dialect = MockDialect;
        let providers = ConnectionProviderManager::new();
        let ctx = PipelineContext::new(
            Properties::new(),
            &dialect,
            &MockParser,
            &holder,
            Arc::new(crate::CoreServicesContainer::new()),
            &providers,
            #[cfg(feature = "iam")]
            None,
        );
        let hosts = [host("partial-monitor-host", HostRole::Writer)];

        assert!(
            !holder.accepts_strategy(&[], Some(&HostRole::Reader), "random", &ctx),
            "a monitor accepts no selection strategy"
        );

        let result = holder.get_host_spec_by_strategy_from_hosts(&[], &hosts, None, "random", &ctx);
        assert!(
            matches!(result, Err(Error::HostSelection(_))),
            "expected a host selection error, got {result:?}"
        );
    }

    #[test]
    fn transaction_state_is_none_and_setting_it_is_ignored() {
        let holder = holder();

        assert_eq!(holder.transaction_state(), TransactionState::None);

        holder.set_transaction_state(TransactionState::Active);

        assert_eq!(
            holder.transaction_state(),
            TransactionState::None,
            "a monitor holds no transaction state to set"
        );
    }

    #[tokio::test]
    async fn refresh_host_list_reports_unsupported() {
        let holder = holder();

        let result = holder.refresh_host_list(&[], &Properties::new()).await;

        match result {
            Err(Error::Configuration(msg)) => assert!(
                msg.contains("force_refresh_host_list"),
                "the error should name the supported alternative: {msg}"
            ),
            other => panic!("expected a configuration error, got {other:?}"),
        }
        assert!(holder.all_hosts().is_empty());
    }

    #[tokio::test]
    async fn the_holder_reports_no_client_wrapper_for_a_monitor() {
        let holder = holder();

        assert!(!holder.has_client_wrapper());
        assert!(holder.with_client_wrapper_mut(|_| ()).is_none());
        assert!(
            holder
                .with_client_wrapper_async(|w| async move { (Some(w), ()) })
                .await
                .is_none()
        );
    }
}
