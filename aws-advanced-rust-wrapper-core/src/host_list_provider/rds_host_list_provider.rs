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

//! RdsHostListProvider — dynamic topology discovery for Aurora clusters.
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::OnceCell;

use crate::connection_url_parser;
use crate::core_services_container::CoreServicesContainer;
use crate::database_dialect::DatabaseDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::errors::Error;
use crate::events::DataClass;
use crate::events::MonitorStopEvent;
use crate::host_info::{HostRole, HostSpec};
use crate::host_list_provider::topology_utils::TopologyUtils;
use crate::host_list_provider::traits::{DynamicHostListProvider, HostListProvider};
use crate::monitoring::{
    Monitor, MonitorClass, MonitorErrorResponse, MonitorInitContext, MonitorServiceError,
    MonitorTypeConfig,
};
use crate::properties::Properties;
use crate::property_definition;
use crate::rds_utils::{self, RdsUrlType};

#[cfg(test)]
use super::cluster_topology_monitor::ClusterTopology;
use super::cluster_topology_monitor::ClusterTopologyMonitor;
#[cfg(test)]
use super::cluster_topology_monitor_impl::TOPOLOGY_CACHE_TTL;
use super::cluster_topology_monitor_impl::{
    ClusterTopologyMonitorConfig, ClusterTopologyMonitorImpl, MonitoringConnectFn,
};

const DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS: u64 = 5000;
/// How long a topology monitor survives without its topology being read. It must outlast
/// any ordinary gap between host list refreshes: a monitor retired in that gap takes the
/// cached topology with it, and the next failover can then only probe the initial host.
const TOPOLOGY_MONITOR_EXPIRATION: Duration = Duration::from_secs(15 * 60);
/// How long a running topology monitor may go without a loop heartbeat before it is
/// treated as stuck and recreated.
const TOPOLOGY_MONITOR_INACTIVE_TIMEOUT: Duration = Duration::from_secs(3 * 60);

pub struct RdsHostListProvider {
    props: Properties,
    initial_host_list: Vec<HostSpec>,
    initial_host_spec: HostSpec,
    cluster_id: String,
    instance_template: HostSpec,
    rds_url_type: RdsUrlType,
    refresh_rate_ns: u64,
    high_refresh_rate_ns: u64,
    core_services: Arc<CoreServicesContainer>,
    monitor: OnceCell<Arc<dyn ClusterTopologyMonitor>>,
    dialect_confirmed: Arc<AtomicBool>,
    dialect: DatabaseDialect,
    connect_fn: Mutex<Option<MonitoringConnectFn>>,
    topology_utils: Mutex<Option<Arc<dyn TopologyUtils>>>,
    accessible_regions: Option<Arc<HashSet<String>>>,
}

impl RdsHostListProvider {
    pub fn new(
        props: Properties,
        dialect_confirmed: Arc<AtomicBool>,
        dialect: DatabaseDialect,
        core_services: Arc<CoreServicesContainer>,
    ) -> Result<Self, Error> {
        // 1. Resolve the initial host from the already-parsed connection
        //    properties.
        let host = property_definition::HOST
            .get_string(&props)
            .filter(|h| !h.is_empty())
            .ok_or_else(|| {
                Error::configuration(
                    "Connection properties are missing the 'host' property required for the RDS host list provider",
                )
            })?
            .to_string();
        let port = property_definition::PORT
            .get_string(&props)
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or_else(|| dialect.default_port());

        let role = if rds_utils::identify_rds_type(&host) == RdsUrlType::RdsReaderCluster {
            HostRole::Reader
        } else {
            HostRole::Writer
        };
        let host_id = rds_utils::get_rds_instance_id(&host).unwrap_or_default();
        let initial_host_spec = HostSpec::new(host_id, host, port, role, 0);
        let initial_host_list = vec![initial_host_spec.clone()];

        // 2. Resolve instance template.
        let instance_template =
            match property_definition::CLUSTER_INSTANCE_HOST_PATTERN.get_string(&props) {
                Some(pattern) => connection_url_parser::parse_host_port_pair(pattern),
                None => {
                    let pattern = rds_utils::get_rds_instance_host_pattern(&initial_host_spec.host);
                    connection_url_parser::parse_host_port_pair_with_role(
                        &format!("{}:{}", pattern, initial_host_spec.port),
                        initial_host_spec.role,
                    )
                }
            };

        // 3. Validate host pattern.
        if !rds_utils::is_dns_pattern_valid(&instance_template.host) {
            return Err(Error::configuration(format!(
                "Invalid host pattern: '{}'. Must contain a '?' placeholder.",
                instance_template.host
            )));
        }
        let pattern_type = rds_utils::identify_rds_type(&instance_template.host);
        if matches!(
            pattern_type,
            RdsUrlType::RdsProxy | RdsUrlType::RdsProxyEndpoint | RdsUrlType::RdsCustomCluster
        ) {
            return Err(Error::configuration(format!(
                "Host pattern '{}' resolves to unsupported type: {:?}",
                instance_template.host, pattern_type
            )));
        }

        // 4. Resolve cluster ID.
        let cluster_id = property_definition::CLUSTER_ID
            .get_string(&props)
            .map(|s| s.to_string())
            .or_else(|| rds_utils::get_rds_cluster_id(&instance_template.host))
            // A global endpoint yields no instance pattern, leaving the bare placeholder
            // every global cluster shares. The endpoint itself names the cluster.
            .or_else(|| {
                if rds_utils::is_bare_instance_pattern(&instance_template.host) {
                    rds_utils::get_rds_cluster_id(&initial_host_spec.host)
                } else {
                    None
                }
            })
            .unwrap_or_else(|| instance_template.host.clone());

        // 5. Identify RDS URL type.
        let rds_url_type = rds_utils::identify_rds_type(&initial_host_spec.host);

        // 6. Refresh rates (ms → ns).
        let refresh_rate_ms =
            property_definition::CLUSTER_TOPOLOGY_REFRESH_RATE_MS.get_positive_ms(&props, 30_000);
        let high_refresh_rate_ms =
            property_definition::CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS.get_positive_ms(&props, 100);

        let spans_regions = dialect.spans_regions();

        // Only a cluster whose topology spans regions can have inaccessible ones, so a
        // regional cluster ignores the property rather than risking a stray value filtering
        // its single region away.
        let accessible_regions = if spans_regions {
            rds_utils::parse_accessible_regions(
                property_definition::GDB_ACCESSIBLE_REGIONS.get_string(&props),
            )
            .map(Arc::new)
        } else {
            None
        };

        Ok(Self {
            props,
            initial_host_list,
            initial_host_spec,
            cluster_id,
            instance_template,
            rds_url_type,
            refresh_rate_ns: refresh_rate_ms * 1_000_000,
            high_refresh_rate_ns: high_refresh_rate_ms * 1_000_000,
            core_services,
            monitor: OnceCell::new(),
            dialect_confirmed,
            dialect,
            connect_fn: Mutex::new(None),
            topology_utils: Mutex::new(None),
            accessible_regions,
        })
    }

    pub fn rds_url_type(&self) -> RdsUrlType {
        self.rds_url_type
    }

    pub fn instance_template(&self) -> &HostSpec {
        &self.instance_template
    }

    pub fn initial_host_spec(&self) -> &HostSpec {
        &self.initial_host_spec
    }

    pub fn set_connect_fn(&self, connect_fn: MonitoringConnectFn) {
        *self.connect_fn.lock() = Some(connect_fn);
    }

    /// Override how the topology monitor reads topology.
    ///
    /// Must be called before the monitor is created, since the utils are captured in the
    /// monitor's configuration. Leaving it unset keeps single-region Aurora topology.
    pub(crate) fn set_topology_utils(&self, topology_utils: Arc<dyn TopologyUtils>) {
        *self.topology_utils.lock() = Some(topology_utils);
    }

    /// Regions the application can reach, as resolved for this provider's dialect.
    ///
    /// `None` places no restriction, which is also what a regional dialect always gets:
    /// the property is only read for a cluster whose topology spans regions.
    pub(crate) fn accessible_regions(&self) -> Option<Arc<HashSet<String>>> {
        self.accessible_regions.clone()
    }

    async fn get_topology(&self) -> Result<Vec<HostSpec>, Error> {
        if let Some(topology) = self.get_stored_topology() {
            return Ok(topology);
        }

        if !self.dialect_confirmed.load(Ordering::Acquire) {
            return Ok(self.initial_host_list.clone());
        }

        if let Some(hosts) = self
            .force_refresh_monitor(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS)
            .await
            && !hosts.is_empty()
        {
            return Ok(hosts);
        }

        // The monitor may have stored topology even if it returned None (e.g., on timeout).
        if let Some(cached) = self.get_stored_topology() {
            return Ok(cached);
        }

        Ok(self.initial_host_list.clone())
    }

    /// Read the stored topology. The read counts as use of the topology monitor that
    /// produces it, which keeps that monitor from expiring while connections rely on it.
    pub fn get_stored_topology(&self) -> Option<Vec<HostSpec>> {
        self.core_services
            .storage_service
            .get_cluster_topology(&self.cluster_id, true)
            .map(|topology| topology.hosts)
    }

    pub fn clear(&self) {
        self.core_services
            .storage_service
            .remove_cluster_topology(&self.cluster_id);
    }

    /// Resolve the topology monitor for this cluster.
    ///
    /// The monitor is looked up through the `MonitorService` on every call rather than
    /// being cached on this provider. The service may retire a monitor it considers
    /// unused, and a cached handle would then refer to a stopped monitor whose
    /// `force_refresh` never completes — permanently, for the life of this provider.
    /// Resolving each time lets a retired monitor be replaced transparently, and also
    /// renews its expiration, so an actively used monitor is far less likely to be
    /// retired in the first place.
    async fn get_or_create_monitor(&self) -> Result<Arc<dyn ClusterTopologyMonitor>, Error> {
        // Tests inject a monitor directly; nothing in production sets this.
        if let Some(injected) = self.monitor.get() {
            return Ok(Arc::clone(injected));
        }

        let core = &self.core_services;

        // Register with MonitorService for lifecycle management.
        core.monitor_service.register_monitor_type_if_absent(
            MonitorClass::ClusterTopologyMonitor,
            MonitorTypeConfig {
                expiration_timeout: TOPOLOGY_MONITOR_EXPIRATION,
                inactive_timeout: TOPOLOGY_MONITOR_INACTIVE_TIMEOUT,
                error_responses: vec![MonitorErrorResponse::Recreate],
                produced_data_class: Some(DataClass::ClusterTopology),
            },
        );

        let cluster_id = self.cluster_id.clone();
        let initial_host_spec = self.initial_host_spec.clone();
        let instance_template = self.instance_template.clone();
        let props = self.props.clone();
        let refresh_rate_ns = self.refresh_rate_ns;
        let high_refresh_rate_ns = self.high_refresh_rate_ns;
        let dialect = self.dialect;
        let connect_fn = self
            .connect_fn
            .lock()
            .clone()
            .expect("connect_fn must be set before monitor creation");
        let topology_utils = self.topology_utils.lock().clone();
        let accessible_regions = self.accessible_regions.clone();

        // run_if_absent ensures only one monitor per cluster ID globally.
        // If a monitor already exists, the closure is not called and the
        // existing shared monitor is returned.
        let registered = core
            .monitor_service
            .run_if_absent(
                MonitorClass::ClusterTopologyMonitor,
                &self.cluster_id,
                MonitorInitContext {
                    core_services: Some(Arc::downgrade(core)),
                    original_url: None,
                    properties: Some(self.props.clone()),
                    database_dialect: Some(dialect),
                },
                Arc::new(move |ctx| {
                    let core = ctx
                        .core_services
                        .as_ref()
                        .and_then(Weak::upgrade)
                        .ok_or_else(|| {
                            MonitorServiceError::InitializationFailed(
                                "core services were dropped before the monitor started".to_string(),
                            )
                        })?;
                    Ok(Arc::new(ClusterTopologyMonitorImpl::new(
                        ClusterTopologyMonitorConfig {
                            core_services: Arc::downgrade(&core),
                            cluster_id: cluster_id.clone(),
                            initial_host_spec: initial_host_spec.clone(),
                            instance_template: instance_template.clone(),
                            props: props.clone(),
                            refresh_rate_ns,
                            high_refresh_rate_ns,
                            dialect,
                            connect_fn: connect_fn.clone(),
                            topology_utils: topology_utils.clone(),
                            accessible_regions: accessible_regions.clone(),
                        },
                    )) as Arc<dyn Monitor>)
                }),
            )
            .map_err(|e| Error::configuration(format!("monitor registration failed: {}", e)))?;

        // Downcast to ClusterTopologyMonitor — safe because all monitors
        // at this key are ClusterTopologyMonitorImpl.
        let any = registered.as_any_arc();
        let concrete = any
            .downcast::<ClusterTopologyMonitorImpl>()
            .map_err(|_| Error::configuration("ClusterTopologyMonitor downcast failed"))?;
        Ok(concrete as Arc<dyn ClusterTopologyMonitor>)
    }

    async fn force_refresh_monitor(
        &self,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Option<Vec<HostSpec>> {
        let monitor = self.get_or_create_monitor().await.ok()?;
        match monitor.force_refresh(verify_writer, timeout_ms).await {
            Ok(hosts) => hosts,
            Err(e) => {
                log::debug!(
                    "[RdsHostListProvider] force_refresh failed for cluster '{}': {}",
                    self.cluster_id,
                    e
                );
                None
            }
        }
    }

    fn stop_monitor_impl(&self) {
        self.core_services
            .event_publisher
            .publish(MonitorStopEvent::new(
                MonitorClass::ClusterTopologyMonitor,
                self.cluster_id.clone(),
            ));
    }

    #[cfg(test)]
    fn store_topology(&self, hosts: &[HostSpec]) {
        let ttl = TOPOLOGY_CACHE_TTL;
        self.core_services.storage_service.set_cluster_topology(
            self.cluster_id.clone(),
            ClusterTopology {
                hosts: hosts.to_vec(),
            },
            ttl,
        );
    }
}

impl DynamicHostListProvider for RdsHostListProvider {}

#[async_trait]
impl HostListProvider for RdsHostListProvider {
    async fn refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, Error> {
        let hosts = self.get_topology().await?;
        if !hosts.is_empty() {
            return Ok(hosts);
        }

        Ok(self.initial_host_list.clone())
    }

    async fn force_refresh(&self, _props: &Properties) -> Result<Vec<HostSpec>, Error> {
        if !self.dialect_confirmed.load(Ordering::Acquire) {
            return Ok(self.initial_host_list.clone());
        }

        match self
            .force_refresh_monitor(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS)
            .await
        {
            Some(hosts) if !hosts.is_empty() => Ok(hosts),
            _ => Ok(self.initial_host_list.clone()),
        }
    }

    async fn force_refresh_with_timeout(
        &self,
        _props: &Properties,
        verify_writer: bool,
        timeout_ms: u64,
    ) -> Result<Option<Vec<HostSpec>>, Error> {
        if !self.dialect_confirmed.load(Ordering::Acquire) {
            return Ok(Some(self.initial_host_list.clone()));
        }

        // No fallback to stored topology: writer failover relies on this call returning hosts
        // only once the monitor has re-verified the writer, and topology stored before the
        // failure would send it straight back to the old writer. A monitor that cannot run
        // reports its error.
        let monitor = self.get_or_create_monitor().await?;
        match monitor.force_refresh(verify_writer, timeout_ms).await {
            Ok(hosts) => Ok(hosts),
            Err(Error::Timeout(msg)) => {
                log::debug!(
                    "[RdsHostListProvider] force_refresh timed out for cluster '{}': {}",
                    self.cluster_id,
                    msg
                );
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    async fn get_current_topology(
        &self,
        executor: &mut dyn QueryExecutor,
        topology_utils: &dyn TopologyUtils,
    ) -> Result<Vec<HostSpec>, Error> {
        let result = topology_utils
            .query_for_topology(executor, &self.initial_host_spec, &self.instance_template)
            .await?;
        Ok(result.unwrap_or_default())
    }

    fn stop_monitor(&self) {
        self.stop_monitor_impl();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_info::HostRole;
    use crate::host_list_provider::cluster_topology_monitor::MockClusterTopologyMonitor;
    use rstest::rstest;
    use std::sync::atomic::AtomicU64;

    // The initial host is now sourced from `props` (as populated by the driver's
    // ConnectionStringParser), not re-parsed from a connection string. Tests set
    // host/port directly on `props`.
    const CLUSTER_HOST: &str = "my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com";
    const CLUSTER_PORT: u16 = 3306;

    fn test_dialect() -> DatabaseDialect {
        DatabaseDialect::AuroraMysql(
            crate::database_dialect::aurora_mysql_dialect::AuroraMysqlDialect,
        )
    }

    /// Generate a unique cluster ID for test isolation.
    /// Tests run concurrently and share the global StorageService singleton,
    /// so each test needs its own cluster ID to avoid interference.
    fn unique_cluster_id() -> String {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        format!("test-cluster-{}", COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    /// Build a `Properties` bag with host/port set (mirroring the driver parser)
    /// plus a unique cluster ID for test isolation.
    fn props_for(host: &str, port: u16) -> Properties {
        let mut props = Properties::new();
        props.set("host", host);
        props.set("port", port.to_string());
        props.set("cluster_id", unique_cluster_id());
        props
    }

    /// Helper: construct a fresh, isolated `CoreServicesContainer` for tests.
    fn test_core_services() -> Arc<CoreServicesContainer> {
        Arc::new(CoreServicesContainer::new())
    }

    /// Helper: construct a provider for a given dialect, with extra properties applied.
    /// Unique cluster id per call, and dialect_confirmed = false.
    fn make_provider_with(
        dialect: DatabaseDialect,
        extra_props: &[(&str, &str)],
    ) -> RdsHostListProvider {
        let mut props = props_for(CLUSTER_HOST, CLUSTER_PORT);
        for (key, value) in extra_props {
            props.set(*key, *value);
        }
        RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            dialect,
            test_core_services(),
        )
        .unwrap()
    }

    /// Helper: construct a provider with the default test dialect and no extra properties.
    fn make_provider() -> RdsHostListProvider {
        make_provider_with(test_dialect(), &[])
    }

    fn global_dialect() -> DatabaseDialect {
        DatabaseDialect::GlobalAuroraMysql(
            crate::database_dialect::global_aurora_mysql_dialect::GlobalAuroraMysqlDialect,
        )
    }

    /// Helper: construct a provider with dialect_confirmed = true and a mock monitor injected.
    fn make_provider_with_mock_monitor(
        host: &str,
        port: u16,
        mock: MockClusterTopologyMonitor,
    ) -> RdsHostListProvider {
        let dialect_confirmed = Arc::new(AtomicBool::new(true));
        let provider = RdsHostListProvider::new(
            props_for(host, port),
            dialect_confirmed,
            test_dialect(),
            test_core_services(),
        )
        .unwrap();

        let arc_monitor: Arc<dyn ClusterTopologyMonitor> = Arc::new(mock);
        assert!(
            provider.monitor.set(arc_monitor).is_ok(),
            "monitor OnceCell was already set"
        );
        provider
    }

    // ─── Construction tests ─────────────────────────────────────────────────────

    #[test]
    fn test_new_valid_cluster_host() {
        let provider = make_provider();
        assert_eq!(provider.rds_url_type(), RdsUrlType::RdsWriterCluster);
        assert!(!provider.cluster_id.is_empty());
        assert_eq!(provider.initial_host_spec.port, CLUSTER_PORT);
    }

    // ─── Cross-region defaults ──────────────────────────────────────────────────

    #[test]
    fn test_global_cluster_honours_accessible_regions() {
        let provider =
            make_provider_with(global_dialect(), &[("gdb_accessible_regions", "us-east-1")]);

        let regions = provider.accessible_regions.as_ref().unwrap();
        assert_eq!(regions.len(), 1);
        assert!(regions.contains("us-east-1"));
    }

    /// A single-region cluster has no inaccessible regions to exclude, so a stray value
    /// must not be able to filter its only region away.
    #[test]
    fn test_regional_cluster_ignores_accessible_regions() {
        let provider =
            make_provider_with(test_dialect(), &[("gdb_accessible_regions", "ap-south-1")]);

        assert!(provider.accessible_regions.is_none());
    }

    #[test]
    fn test_accessible_regions_is_unset_when_the_property_is_absent() {
        let provider = make_provider_with(global_dialect(), &[]);

        assert!(provider.accessible_regions.is_none());
    }

    #[test]
    fn test_new_missing_host_returns_error() {
        // No `host` in props (the driver parser would normally populate it) → error.
        let result = RdsHostListProvider::new(
            Properties::new(),
            Arc::new(AtomicBool::new(false)),
            test_dialect(),
            test_core_services(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_new_rejects_invalid_host_pattern_without_placeholder() {
        let mut props = props_for(CLUSTER_HOST, CLUSTER_PORT);
        props.set(
            "cluster_instance_host_pattern",
            "no-placeholder.us-east-1.rds.amazonaws.com",
        );
        let result = RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            test_dialect(),
            test_core_services(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_new_with_custom_cluster_instance_host_pattern() {
        let mut props = props_for(CLUSTER_HOST, CLUSTER_PORT);
        props.set(
            "cluster_instance_host_pattern",
            "?.custom-xyz.us-east-1.rds.amazonaws.com",
        );
        let dialect_confirmed = Arc::new(AtomicBool::new(false));
        let provider = RdsHostListProvider::new(
            props,
            dialect_confirmed,
            test_dialect(),
            test_core_services(),
        )
        .unwrap();

        assert_eq!(
            provider.instance_template().host,
            "?.custom-xyz.us-east-1.rds.amazonaws.com"
        );
    }

    #[test]
    fn test_cluster_id_uses_property_when_set() {
        let mut props = Properties::new();
        props.set("host", CLUSTER_HOST);
        props.set("port", CLUSTER_PORT.to_string());
        props.set("cluster_id", "my-explicit-cluster");
        let provider = RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            test_dialect(),
            test_core_services(),
        )
        .unwrap();
        assert_eq!(provider.cluster_id, "my-explicit-cluster");
    }

    #[test]
    fn test_cluster_id_derived_when_no_property() {
        // Host set, but no cluster_id property → cluster_id is derived from the host.
        let mut props = Properties::new();
        props.set("host", CLUSTER_HOST);
        props.set("port", CLUSTER_PORT.to_string());
        let provider = RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            test_dialect(),
            test_core_services(),
        )
        .unwrap();
        // The instance template names no cluster, so the template itself is the id.
        assert!(!provider.cluster_id.is_empty());
    }

    /// Group endpoints front no cluster topology, so they yield no instance pattern.
    /// Like a global endpoint, the endpoint itself names the cluster, because the bare
    /// `?` would otherwise be an id every such cluster shares.
    #[rstest]
    #[case::data_group(
        "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com",
        "database-test-name"
    )]
    #[case::cluster_group(
        "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com",
        "group-test-name"
    )]
    fn test_group_endpoint_derives_its_cluster_id_from_the_endpoint(
        #[case] host: &str,
        #[case] expected: &str,
    ) {
        let mut props = Properties::new();
        props.set("host", host);
        props.set("port", "5432");
        let provider = RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            test_dialect(),
            test_core_services(),
        )
        .unwrap();

        assert_eq!(provider.instance_template().host, "?");
        assert_eq!(provider.cluster_id, expected);
    }

    /// A global endpoint yields no instance pattern, so without a fallback every global
    /// cluster in the process would share the bare placeholder as its id — and therefore
    /// one topology cache and one monitor.
    #[test]
    fn test_global_endpoint_derives_its_cluster_id_from_the_endpoint() {
        let mut props = Properties::new();
        props.set(
            "host",
            "my-global-db.global-abc123.global.rds.amazonaws.com",
        );
        props.set("port", "5432");
        let provider = RdsHostListProvider::new(
            props,
            Arc::new(AtomicBool::new(false)),
            global_dialect(),
            test_core_services(),
        )
        .unwrap();

        assert_eq!(provider.cluster_id, "my-global-db");
    }

    #[test]
    fn test_instance_template_contains_placeholder() {
        let provider = make_provider();
        assert!(provider.instance_template().host.contains('?'));
    }

    #[test]
    fn test_initial_host_spec_from_props() {
        let provider = make_provider();
        assert_eq!(provider.initial_host_spec().host, CLUSTER_HOST);
        assert_eq!(provider.initial_host_spec().port, CLUSTER_PORT);
    }

    #[test]
    fn portless_connection_uses_dialect_default_port() {
        let pg =
            DatabaseDialect::AuroraPg(crate::database_dialect::aurora_pg_dialect::AuroraPgDialect);
        for (dialect, expected) in [(test_dialect(), 3306), (pg, 5432)] {
            let mut props = Properties::new();
            props.set("host", CLUSTER_HOST);
            props.set("cluster_id", unique_cluster_id());
            let provider = RdsHostListProvider::new(
                props,
                Arc::new(AtomicBool::new(false)),
                dialect,
                test_core_services(),
            )
            .unwrap();
            assert_eq!(provider.initial_host_spec().port, expected);
            assert_eq!(provider.instance_template().port, expected);
        }
    }

    // ─── Topology caching tests ─────────────────────────────────────────────────

    #[test]
    fn test_get_stored_topology_returns_none_when_empty() {
        let provider = make_provider();
        assert!(provider.get_stored_topology().is_none());
    }

    #[test]
    fn test_get_stored_topology_returns_cached_topology() {
        let provider = make_provider();
        let hosts = vec![
            HostSpec::new(
                "host1".into(),
                "host1.com".into(),
                3306,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                "host2".into(),
                "host2.com".into(),
                3306,
                HostRole::Reader,
                0,
            ),
        ];
        provider.store_topology(&hosts);

        let result = provider.get_stored_topology().unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].host_id, "host1");
        assert_eq!(result[1].host_id, "host2");
    }

    #[test]
    fn test_clear_removes_cached_topology() {
        let provider = make_provider();
        let hosts = vec![HostSpec::new(
            "host1".into(),
            "host1.com".into(),
            3306,
            HostRole::Writer,
            0,
        )];
        provider.store_topology(&hosts);
        assert!(provider.get_stored_topology().is_some());

        provider.clear();
        assert!(provider.get_stored_topology().is_none());
    }

    // ─── get_topology tests ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_get_topology_returns_cached_topology() {
        let provider = make_provider();
        let hosts = vec![
            HostSpec::new(
                "host1".into(),
                "host1.com".into(),
                3306,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                "host2".into(),
                "host2.com".into(),
                3306,
                HostRole::Reader,
                0,
            ),
        ];
        provider.store_topology(&hosts);

        let result = provider.get_topology().await.unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].host_id, "host1");
        assert_eq!(result[1].host_id, "host2");
    }

    #[tokio::test]
    async fn test_get_topology_returns_initial_host_list_when_dialect_not_confirmed() {
        let provider = make_provider();

        let result = provider.get_topology().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].host,
            "my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com"
        );
    }

    // ─── force_refresh_monitor tests (with mock) ────────────────────────────────

    #[tokio::test]
    async fn test_get_topology_uses_monitor_when_no_cache_and_dialect_confirmed() {
        let new_hosts = vec![HostSpec::new(
            "new1".into(),
            "new1.com".into(),
            3306,
            HostRole::Writer,
            0,
        )];
        let expected = new_hosts.clone();

        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh()
            .returning(move |_, _| Ok(Some(new_hosts.clone())));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider.get_topology().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].host_id, "new1");
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn test_get_topology_falls_back_to_initial_when_monitor_returns_none() {
        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh().returning(|_, _| Ok(None));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider.get_topology().await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].host,
            "my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com"
        );
    }

    #[tokio::test]
    async fn test_get_topology_returns_cache_without_calling_monitor() {
        let cached_hosts = vec![
            HostSpec::new(
                "cached1".into(),
                "cached1.com".into(),
                3306,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                "cached2".into(),
                "cached2.com".into(),
                3306,
                HostRole::Reader,
                0,
            ),
        ];

        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh().times(0);
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);
        provider.store_topology(&cached_hosts);

        let result = provider.get_topology().await.unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].host_id, "cached1");
    }

    #[tokio::test]
    async fn test_force_refresh_monitor_returns_hosts() {
        let refreshed = vec![
            HostSpec::new("w1".into(), "writer.com".into(), 3306, HostRole::Writer, 0),
            HostSpec::new("r1".into(), "reader.com".into(), 3306, HostRole::Reader, 0),
        ];
        let expected = refreshed.clone();

        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh()
            .withf(|verify, timeout| *verify && *timeout == 10_000)
            .returning(move |_, _| Ok(Some(refreshed.clone())));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider.force_refresh_monitor(true, 10_000).await;
        assert_eq!(result, Some(expected));
    }

    #[tokio::test]
    async fn test_force_refresh_monitor_returns_none_on_error() {
        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh()
            .returning(|_, _| Err(Error::timeout("timed out")));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider.force_refresh_monitor(false, 5000).await;
        assert_eq!(result, None);
    }

    // ─── force_refresh_with_timeout tests ───────────────────────────────────────

    fn writer_and_reader(writer: &str, reader: &str) -> Vec<HostSpec> {
        vec![
            HostSpec::new(
                writer.into(),
                format!("{writer}.com"),
                3306,
                HostRole::Writer,
                0,
            ),
            HostSpec::new(
                reader.into(),
                format!("{reader}.com"),
                3306,
                HostRole::Reader,
                0,
            ),
        ]
    }

    /// An expired wait reports no topology rather than the topology held before the
    /// failure: that topology still names the old writer.
    #[tokio::test]
    async fn test_force_refresh_with_timeout_reports_no_topology_when_the_wait_expires() {
        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh()
            .withf(|verify, timeout| *verify && *timeout == 1_000)
            .returning(|_, _| Err(Error::timeout("topology not updated within 1000ms")));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);
        provider.store_topology(&writer_and_reader("old-writer", "reader"));

        let result = provider
            .force_refresh_with_timeout(&Properties::new(), true, 1_000)
            .await
            .unwrap();
        assert_eq!(result, None);
    }

    /// No stored topology is substituted when the monitor has none to return.
    #[tokio::test]
    async fn test_force_refresh_with_timeout_returns_none_when_the_monitor_has_none() {
        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh().returning(|_, _| Ok(None));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider
            .force_refresh_with_timeout(&Properties::new(), false, 0)
            .await
            .unwrap();
        assert_eq!(result, None);
    }

    /// A monitor error other than an expired wait is reported, not swallowed.
    #[tokio::test]
    async fn test_force_refresh_with_timeout_reports_monitor_errors() {
        let mut mock = MockClusterTopologyMonitor::new();
        mock.expect_force_refresh()
            .returning(|_, _| Err(Error::configuration("fatal")));
        mock.expect_can_dispose().return_const(true);
        mock.expect_stop().return_const(());

        let provider = make_provider_with_mock_monitor(CLUSTER_HOST, CLUSTER_PORT, mock);

        let result = provider
            .force_refresh_with_timeout(&Properties::new(), true, 1_000)
            .await;
        assert!(
            matches!(result, Err(Error::Configuration(_))),
            "got {result:?}"
        );
    }

    // ─── Monitor lifetime tests ─────────────────────────────────────────────────

    struct EventRecorder {
        events: Arc<Mutex<Vec<crate::events::EventEnvelope>>>,
    }

    impl crate::events::EventSubscriber for EventRecorder {
        fn subscriber_id(&self) -> u64 {
            u64::MAX
        }

        fn process_event(&self, event: &crate::events::EventEnvelope) {
            self.events.lock().push(event.clone());
        }
    }

    /// Reading stored topology must renew the monitor that produces it. Otherwise a
    /// connection that only reads the cache lets the monitor expire, and the next
    /// failover starts from a monitor with no topology and only the initial host.
    #[test]
    fn test_get_stored_topology_registers_data_access() {
        let provider = make_provider();
        let events = Arc::new(Mutex::new(Vec::new()));
        let publisher = provider.core_services.storage_service.publisher();
        publisher.subscribe(
            EventRecorder {
                events: Arc::clone(&events),
            },
            [crate::events::EventType::DataAccess].into_iter().collect(),
        );
        provider.store_topology(&writer_and_reader("w1", "r1"));

        assert!(provider.get_stored_topology().is_some());
        // Data-access events are batched; releasing the publisher flushes the batch.
        publisher.release_resources();

        let expected = crate::events::EventEnvelope::DataAccess(
            crate::events::DataAccessEvent::new(DataClass::ClusterTopology, &provider.cluster_id),
        );
        assert!(
            events.lock().contains(&expected),
            "no data-access event for the cluster topology"
        );
    }

    /// The monitor and its cached topology must outlive the refresh interval by a wide
    /// margin; tying them to it retired the monitor between two topology reads.
    #[test]
    fn test_monitor_and_topology_lifetimes_exceed_the_refresh_rate() {
        let refresh_rate = Duration::from_millis(
            property_definition::CLUSTER_TOPOLOGY_REFRESH_RATE_MS
                .default_value
                .unwrap()
                .parse()
                .unwrap(),
        );
        assert_eq!(TOPOLOGY_MONITOR_EXPIRATION, Duration::from_secs(15 * 60));
        assert_eq!(TOPOLOGY_CACHE_TTL, Duration::from_secs(5 * 60));
        assert!(TOPOLOGY_CACHE_TTL > refresh_rate * 2);
    }
}
