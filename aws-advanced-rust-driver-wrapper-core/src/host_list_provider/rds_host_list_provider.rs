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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;

use crate::driver_dialect::DriverDialect;
use crate::driver_dialect::query_executor::QueryExecutor;
use crate::host_info::HostSpec;
use crate::host_list_provider::traits::{DynamicHostListProvider, HostListProvider};
use crate::plugins::PluginError;
use crate::properties::Properties;
use crate::property_definition;
use crate::rds_utils;

pub struct RdsHostListProvider {
    topology_query: String,
    props: Properties,
    cluster_id: String,
    initial_hosts: Vec<HostSpec>,
    dialect_confirmed: Arc<AtomicBool>,
}

impl RdsHostListProvider {
    pub fn new(
        topology_query: String,
        props: Properties,
        cluster_id: String,
        initial_hosts: Vec<HostSpec>,
        dialect_confirmed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            topology_query,
            props,
            cluster_id,
            initial_hosts,
            dialect_confirmed,
        }
    }

    fn is_dialect_confirmed(&self) -> bool {
        self.dialect_confirmed.load(Ordering::Acquire)
    }

    async fn query_topology<D: DriverDialect>(
        &self,
        dialect: &D,
        props: &Properties,
    ) -> Result<Vec<HostSpec>, PluginError> {
        if !self.is_dialect_confirmed() {
            log::debug!("[RdsHostListProvider] dialect not confirmed, returning initial hosts");
            return Ok(self.initial_hosts.clone());
        }

        let host = property_definition::HOST
            .get_string(&self.props)
            .map(|s| s.to_string());
        let port = property_definition::PORT
            .get_i64(&self.props)
            .map(|p| p as u16);
        let rds_utils_pattern = host
            .as_deref()
            .map(rds_utils::get_rds_instance_host_pattern);

        let Some(pattern) = rds_utils_pattern else {
            return Ok(Vec::new());
        };
        let default_port = port.unwrap_or(5432);

        let mut wrapper = dialect
            .create_client_wrapper(props)
            .await
            .map_err(PluginError::driver)?;

        let mut executor = dialect.query_executor(&mut wrapper);
        let hosts = executor
            .query_topology(&self.topology_query, &pattern, default_port)
            .await?;

        Ok(hosts)
    }
}

impl<D: DriverDialect + 'static> DynamicHostListProvider<D> for RdsHostListProvider {}

#[async_trait]
impl<D: DriverDialect + 'static> HostListProvider<D> for RdsHostListProvider {
    async fn refresh(&self, dialect: &D, props: &Properties) -> Result<Vec<HostSpec>, PluginError> {
        let hosts = self.query_topology(dialect, props).await?;
        if !hosts.is_empty() {
            return Ok(hosts);
        }
        Ok(self.initial_hosts.clone())
    }

    async fn force_refresh(
        &self,
        dialect: &D,
        props: &Properties,
    ) -> Result<Vec<HostSpec>, PluginError> {
        self.refresh(dialect, props).await
    }

    async fn force_refresh_with_timeout(
        &self,
        dialect: &D,
        props: &Properties,
        _verify_writer: bool,
        _timeout_ms: u64,
    ) -> Result<Vec<HostSpec>, PluginError> {
        self.refresh(dialect, props).await
    }

    fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    async fn identify_connection(
        &self,
        _dialect: &D,
        _props: &Properties,
        _host: &HostSpec,
    ) -> Result<Option<HostSpec>, PluginError> {
        Ok(None)
    }
}
