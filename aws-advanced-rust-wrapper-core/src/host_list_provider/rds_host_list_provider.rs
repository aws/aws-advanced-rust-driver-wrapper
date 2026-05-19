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
//!
//! Generic over `D: DriverDialect` so it can create its own connection
//! and run the topology query directly, just like DefaultConnectionPlugin.
//!
//! ## JDBC parity TODOs (grouped by area)
//!
//! ### Initialization / lazy init
//! - TODO: implement lazy `init()` with double-checked locking (`is_initialized` flag + Mutex),
//!   so that `refresh`, `force_refresh`, `cluster_id`, and `get_rds_url_type` all call `init()`
//!   before doing any work (mirrors `RdsHostListProvider.init()` / `initSettings()`).
//!
//! ### Connection URL parsing
//! - TODO: accept `original_url: String` in the constructor and use `ConnectionUrlParser` (Rust
//!   equivalent) to parse the initial host list from it (`getHostsFromConnectionUrl`).
//! - TODO: error if the parsed initial host list is empty.
//! - TODO: set `initial_host_spec` (first host) and call
//!   `host_list_provider_service.set_initial_connection_host_spec(initial_host_spec)`.
//!
//! ### Instance host pattern / instance template
//! - TODO: read `CLUSTER_INSTANCE_HOST_PATTERN` property; if set, parse it into an
//!   `instance_template: HostSpec` via `ConnectionUrlParser::parse_host_port_pair`.
//! - TODO: if not set, derive the instance host pattern from the initial host using
//!   `RdsUtils::get_rds_instance_host_pattern` and build the instance template from it.
//! - TODO: validate the host pattern via `validate_host_pattern_setting`:
//!   - reject if `RdsUtils::is_dns_pattern_valid` returns false
//!   - reject if the pattern resolves to `RdsUrlType::RdsProxy` or `RdsUrlType::RdsProxyEndpoint`
//!   - reject if the pattern resolves to `RdsUrlType::RdsCustomCluster`
//!
//! ### RDS URL type detection
//! - TODO: add `RdsUrlType` enum (IpAddress, RdsWriterCluster, RdsReaderCluster,
//!   RdsCustomCluster, RdsProxy, RdsProxyEndpoint, RdsInstance,
//!   RdsAuroraLimitlessDbShardGroup, RdsGlobalWriterCluster, Other) with
//!   `is_rds`, `is_rds_cluster`, `has_region` predicates.
//! - TODO: add `RdsUtils` helper with regex-based URL classification
//!   (`identify_rds_type`, `get_rds_instance_host_pattern`, `is_dns_pattern_valid`).
//! - TODO: store `rds_url_type` on the provider, derived from `initial_host_spec.host`
//!   during `init_settings()`. Expose via `pub fn rds_url_type(&self) -> RdsUrlType`.
//!
//! ### Cluster ID
//! - TODO: add `CLUSTER_ID` WrapperProperty (default "1") and read it from properties
//!   during `init_settings()` instead of deriving from `clusterInstanceHostPattern`.
//!
//! ### Configurable refresh rates
//! - TODO: add `CLUSTER_TOPOLOGY_REFRESH_RATE_MS` WrapperProperty (default 30000).
//! - TODO: add `CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS` WrapperProperty (default 100).
//! - TODO: store `refresh_rate_ns` and `high_refresh_rate_ns` (converted from ms) on the provider.
//!
//! ### Topology caching (StorageService integration)
//! - TODO: integrate with a `StorageService` (shared across providers with the same cluster ID)
//!   to cache `Topology` (list of `HostSpec` + timestamp).
//! - TODO: in `get_stored_topology()`, return `None` if cache is missing or expired
//!   (age > `refresh_rate_ns`).
//! - TODO: in `get_topology()`, return cached data if fresh; otherwise trigger a monitor refresh.
//! - TODO: in `clear()`, remove the cached topology for this cluster ID.
//!
//! ### ClusterTopologyMonitor integration
//! - TODO: implement `get_or_create_monitor()` that uses `MonitorService::run_if_absent`
//!   to lazily create a `ClusterTopologyMonitorImpl` keyed by `cluster_id`.
//! - TODO: the monitor should own its own connection, run periodic background topology queries
//!   at `refresh_rate_ns`, and store results in the `StorageService`.
//! - TODO: `force_refresh_monitor(verify_topology, timeout_ms)` delegates to
//!   `monitor.force_refresh(verify_topology, timeout_ms)` and handles `TimeoutException`.
//! - TODO: implement `stop_monitor()` that publishes a `MonitorStopEvent` to shut down
//!   the background monitor for this cluster.
//!
//! ### TopologyUtils integration
//! - TODO: accept a `TopologyUtils` (or Rust equivalent) in the constructor.
//! - TODO: `query_for_topology(conn, initial_host_spec, instance_template)` should:
//!   1. set a network timeout on the connection if none is set (DEFAULT_QUERY_TIMEOUT_MS = 1000)
//!   2. execute `dialect.topology_query()`
//!   3. parse ALL rows (not just one) into `Vec<HostSpec>` using `create_host()`:
//!      - columns: SERVER_ID, IS_WRITER, CPU_UTILIZATION, REPLICA_LAG, LAST_UPDATE_TIMESTAMP
//!      - weight = round(replica_lag) * 100 + round(cpu_utilization)
//!      - endpoint = instance_template.host.replace("?", server_id)
//!      - port from instance_template or initial_host_spec
//!   4. deduplicate by host, keeping the record with the latest `last_update_time`
//!   5. call `verify_writer()` to ensure exactly one writer is at position 0:
//!      - if 0 writers → return None (invalid topology)
//!      - if 1 writer → place it at the end (JDBC convention: writer last in list, then moved)
//!      - if multiple writers → pick the one with the latest `last_update_time`
//!   6. restore the original network timeout
//! - TODO: implement `is_writer_instance(conn)` using `dialect.writer_id_query()`.
//!
//! ### Dialect confirmation gate
//! - TODO: in `get_topology()` and `force_refresh()`, check
//!   `plugin_service.is_dialect_confirmed()` before creating the topology monitor.
//!   If the dialect is not yet confirmed, return `initial_host_list` instead of querying.
//!   This prevents using the wrong SQL queries before the dialect is identified.
//!
//! ### PluginService connection reuse
//! - TODO: reuse the existing connection from `PluginService` (via
//!   `get_current_topology(conn, initial_host_spec)`) instead of creating a new connection
//!   each time topology is queried. Only create a new connection if none is available.
//!
//! ### identify_connection
//! - TODO: implement `identify_connection(host)` by querying the database to determine
//!   which instance the current connection is actually connected to (e.g., via
//!   `SELECT @@server_id` or Aurora-specific query), then match against the topology.
//!
//! ### Resource cleanup
//! - TODO: implement `CanReleaseResources` equivalent — `release_resources()` method
//!   for cleanup when the provider is no longer needed.
//! - TODO: implement `Drop` to stop the monitor and release resources.
//!
//! ### HostListProvider trait additions
//! - TODO: add `get_current_topology(conn, initial_host_spec) -> Vec<HostSpec>` to the
//!   `HostListProvider` trait (or as a method on this provider) for direct topology query
//!   using an existing connection.
//! - TODO: add `stop_monitor()` to the `HostListProvider` or `DynamicHostListProvider` trait.

use crate::database_dialect::Dialect;
use crate::driver_dialect::DriverDialect;
use crate::host_info::HostSpec;
use crate::host_list_provider::host_list_provider::{
    DynamicHostListProvider, HostListProvider, HostListProviderError,
};
use crate::properties::Properties;
use crate::property_definition;
use crate::rds_utils::RdsUtils;
use async_trait::async_trait;
use std::sync::Arc;

pub struct RdsHostListProvider<D: DriverDialect> {
    driver_dialect: Arc<D>,
    dialect: Arc<dyn Dialect>,
    props: Properties,
    cluster_id: String,
    initial_hosts: Vec<HostSpec>,
    // TODO: add fields:
    //   original_url: String,
    //   initial_host_spec: Option<HostSpec>,
    //   instance_template: Option<HostSpec>,
    //   rds_url_type: RdsUrlType,
    //   refresh_rate_ns: u64,
    //   high_refresh_rate_ns: u64,
    //   is_initialized: AtomicBool,
    //   topology_utils: Arc<dyn TopologyUtils>,
    //   services_container: Arc<FullServiceContainer<D>>,  (for StorageService + MonitorService)
    //   plugin_service: Arc<dyn PluginServiceTrait>,        (for dialect confirmation + connection reuse)
}

impl<D: DriverDialect> RdsHostListProvider<D> {
    pub fn new(
        driver_dialect: Arc<D>,
        dialect: Arc<dyn Dialect>,
        props: Properties,
        cluster_id: String,
        initial_hosts: Vec<HostSpec>,
    ) -> Self {
        Self {
            driver_dialect,
            dialect,
            props,
            cluster_id,
            initial_hosts,
        }
    }

    // TODO: add `fn init(&self)` with double-checked locking that calls `init_settings()`
    // TODO: add `fn init_settings(&self)` that:
    //   1. parses initial_host_list from original_url via ConnectionUrlParser
    //   2. sets initial_host_spec and notifies host_list_provider_service
    //   3. reads CLUSTER_ID property
    //   4. builds instance_template from CLUSTER_INSTANCE_HOST_PATTERN or derives it
    //   5. validates host pattern
    //   6. identifies rds_url_type

    // TODO: add `fn get_or_create_monitor(&self) -> Result<Arc<ClusterTopologyMonitor>, ...>`
    // TODO: add `fn force_refresh_monitor(&self, verify: bool, timeout_ms: u64) -> Result<Vec<HostSpec>, ...>`
    // TODO: add `fn get_topology(&self) -> Result<FetchTopologyResult, ...>` with caching logic
    // TODO: add `fn get_stored_topology(&self) -> Option<Vec<HostSpec>>` from StorageService cache
    // TODO: add `fn clear(&self)` to remove cached topology
    // TODO: add `fn validate_host_pattern_setting(&self, pattern: &str)` with RdsProxy/CustomCluster rejection
    // TODO: add `pub fn rds_url_type(&self) -> RdsUrlType`
    // TODO: add `pub fn stop_monitor(&self)`

    async fn query_topology(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        let host = property_definition::HOST.get_string(&self.props).map(|s| s.to_string());
        let port = property_definition::PORT.get_i64(&self.props).map(|p| p as u16);
        let rds_utils = RdsUtils::new();
        let pattern = host.as_deref().map(|h| rds_utils.get_rds_instance_host_pattern(h));

        let Some(pattern) = pattern else {
            return Ok(Vec::new());
        };
        let default_port = port.unwrap_or(5432);

        // TODO: reuse existing connection from pluginService instead of creating a new one each time
        let mut wrapper = self
            .driver_dialect
            .create_client_wrapper(&self.props)
            .await
            .map_err(|e| Box::new(e) as HostListProviderError)?;

        // TODO: replace with TopologyUtils.query_for_topology() that:
        //   - sets network timeout (DEFAULT_QUERY_TIMEOUT_MS = 1000) if not already set
        //   - executes dialect.topology_query()
        //   - parses ALL rows (SERVER_ID, IS_WRITER, CPU, REPLICA_LAG, LAST_UPDATE_TIMESTAMP)
        //   - computes weight = round(replica_lag) * 100 + round(cpu_utilization)
        //   - builds endpoint from instance_template.host.replace("?", server_id)
        //   - deduplicates by host, keeping latest last_update_time
        //   - calls verify_writer() to ensure exactly one writer
        //   - restores original network timeout
        let host_spec = self
            .driver_dialect
            .query_topology_row(&mut wrapper, &*self.dialect, &pattern, default_port)
            .await
            .map_err(|e| Box::new(e) as HostListProviderError)?;

        Ok(host_spec.into_iter().collect())
    }
}

impl<D: DriverDialect + 'static> DynamicHostListProvider for RdsHostListProvider<D> {}

#[async_trait]
impl<D: DriverDialect + 'static> HostListProvider for RdsHostListProvider<D> {
    async fn refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        // TODO: call init() first (lazy initialization)
        // TODO: replace with get_topology() that:
        //   1. checks StorageService cache — return cached if fresh (age < refresh_rate_ns)
        //   2. if cache is stale/missing, check plugin_service.is_dialect_confirmed()
        //      - if not confirmed, return initial_host_list (can't query with wrong SQL)
        //   3. call force_refresh_monitor(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS)
        //   4. if monitor returns hosts, return them
        //   5. otherwise fall back to initial_host_list
        let hosts = self.query_topology().await?;
        if !hosts.is_empty() {
            return Ok(hosts);
        }
        Ok(self.initial_hosts.clone())
    }

    async fn force_refresh(&self) -> Result<Vec<HostSpec>, HostListProviderError> {
        // TODO: call init() first (lazy initialization)
        // TODO: check plugin_service.is_dialect_confirmed() — return initial_host_list if not
        // TODO: delegate to force_refresh_monitor(false, DEFAULT_TOPOLOGY_QUERY_TIMEOUT_MS)
        //       instead of calling refresh()
        self.refresh().await
    }

    async fn force_refresh_with_timeout(
        &self,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, HostListProviderError> {
        // TODO: call init() first (lazy initialization)
        // TODO: check plugin_service.is_dialect_confirmed() — return initial_host_list if not
        // TODO: delegate to force_refresh_monitor(verify_writer, timeout_ms)
        // TODO: handle timeout — if TimeoutException, return None/empty or cached data
        self.refresh().await
    }

    fn cluster_id(&self) -> &str {
        // TODO: call init() first (lazy initialization) — JDBC's getClusterId() calls init()
        &self.cluster_id
    }

    async fn identify_connection(
        &self,
        _host: &HostSpec,
    ) -> Result<Option<HostSpec>, HostListProviderError> {
        // TODO: query the database to identify which instance we're connected to:
        //   1. use an Aurora-specific query (e.g. SELECT @@aurora_server_id or equivalent)
        //   2. match the result against the current topology to find the corresponding HostSpec
        //   3. return the matched HostSpec, or None if not found
        Ok(None)
    }

    // TODO: add stop_monitor() to the trait or as a separate trait method
    // TODO: implement CanReleaseResources / Drop to clean up monitor and connections
}

// TODO: add FetchTopologyResult struct:
//   pub struct FetchTopologyResult {
//       pub is_cached_data: bool,
//       pub hosts: Vec<HostSpec>,
//   }
